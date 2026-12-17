//! Synthetic single-writer/four-reader durable-load qualification.
//!
//! Run against a fresh volume path, for example:
//! `cargo run --release --example qualify_durable_load -- /tmp/banyan-load --files 10000 --readers 4`
//!
//! Sustained-soak mode with pass/fail thresholds:
//! `qualify_durable_load /tmp/banyan-soak --seconds 1800 --readers 4 --window 2000 \
//!    --min-writes-per-s 20 --max-write-p99-ms 500 --max-read-p99-ms 250 \
//!    --max-rss-mib 4096 --max-degradation 2.0`
//!
//! Window metrics are sampled every `--window` committed files: wall time,
//! per-window writes/s and write p99, process RSS (Linux /proc), and slab
//! directory bytes. Comparing the first and last windows surfaces throughput
//! and latency degradation across the soak.
//!
//! Resume mode (`--resume`, `--start-index N`) reopens an existing volume and
//! continues file indices at N, so a driver can kill the process mid-run,
//! verify the volume reopens cleanly, and resume the same load — the
//! load-under-fault soak pattern.

use banyan::{Durability, Volume, WriteFile, WriteOptions};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

fn percentile(values: &mut [u64], percentile: f64) -> u64 {
    values.sort_unstable();
    let index = ((values.len() as f64 * percentile).ceil() as usize).saturating_sub(1);
    values[index.min(values.len() - 1)]
}

fn report_latency(label: &str, values: &mut [u64]) {
    let p50 = percentile(values, 0.50);
    let p95 = percentile(values, 0.95);
    let p99 = percentile(values, 0.99);
    let max = values[values.len() - 1];
    println!(
        "{label}: n={} p50={:.3}ms p95={:.3}ms p99={:.3}ms max={:.3}ms",
        values.len(),
        p50 as f64 / 1e6,
        p95 as f64 / 1e6,
        p99 as f64 / 1e6,
        max as f64 / 1e6
    );
}

fn rss_mib() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    Some(resident_pages * 4096 / (1024 * 1024))
}

fn dir_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    total += meta.len();
                }
            }
        }
    }
    total
}

fn synthetic_file(seed: u64) -> Vec<u8> {
    let mut data = vec![0u8; 4096];
    let mut state = seed ^ 0x9e37_79b9_7f4a_7c15;
    for chunk in data.chunks_mut(8) {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = state;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let bytes = (value ^ (value >> 31)).to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
    data
}

#[derive(Default)]
struct Thresholds {
    min_writes_per_s: Option<f64>,
    max_write_p99_ms: Option<f64>,
    max_read_p99_ms: Option<f64>,
    max_rss_mib: Option<u64>,
    // Worst allowed ratio of last-window to first-window throughput-inverse
    // and p99 (e.g. 2.0 permits the tail to double over the soak).
    max_degradation: Option<f64>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let root = args.next().ok_or("expected a new volume path")?;
    let mut files = 10_000usize;
    let mut readers = 4usize;
    let mut seconds: Option<u64> = None;
    let mut window = 2000usize;
    let mut resume = false;
    let mut start_index = 0usize;
    let mut thresholds = Thresholds::default();
    while let Some(arg) = args.next() {
        if arg == "--resume" {
            resume = true;
            continue;
        }
        let value = args.next().ok_or("expected a value after option")?;
        match arg.as_str() {
            "--files" => files = value.parse()?,
            "--readers" => readers = value.parse()?,
            "--seconds" => seconds = Some(value.parse()?),
            "--start-index" => start_index = value.parse()?,
            "--window" => window = value.parse()?,
            "--min-writes-per-s" => thresholds.min_writes_per_s = Some(value.parse()?),
            "--max-write-p99-ms" => thresholds.max_write_p99_ms = Some(value.parse()?),
            "--max-read-p99-ms" => thresholds.max_read_p99_ms = Some(value.parse()?),
            "--max-rss-mib" => thresholds.max_rss_mib = Some(value.parse()?),
            "--max-degradation" => thresholds.max_degradation = Some(value.parse()?),
            _ => return Err(format!("unknown option: {arg}").into()),
        }
    }
    if readers == 0 || window == 0 || (start_index > 0 && !resume) {
        return Err(
            "readers and window must be greater than zero, and --start-index requires --resume"
                .into(),
        );
    }
    let root = Path::new(&root);
    if root.exists() != resume {
        return Err(format!(
            "path {} {} volume",
            root.display(),
            if resume {
                "does not hold an existing"
            } else {
                "already exists; refusing to reuse"
            }
        )
        .into());
    }

    let volume = Arc::new(if resume {
        Volume::open(root)?
    } else {
        Volume::create(root)?
    });
    let slab_dir = root.join("slabs");
    let available = Arc::new(AtomicUsize::new(start_index));
    let finished = Arc::new(AtomicBool::new(false));
    let cursor = Arc::new(AtomicUsize::new(0));
    let read_latencies = Arc::new(Mutex::new(Vec::<u64>::new()));
    let mut reader_threads = Vec::with_capacity(readers);

    for _ in 0..readers {
        let volume = Arc::clone(&volume);
        let available = Arc::clone(&available);
        let finished = Arc::clone(&finished);
        let cursor = Arc::clone(&cursor);
        let latencies = Arc::clone(&read_latencies);
        reader_threads.push(thread::spawn(move || loop {
            let count = available.load(Ordering::Acquire);
            if count == 0 {
                if finished.load(Ordering::Acquire) {
                    break;
                }
                thread::yield_now();
                continue;
            }

            let index = cursor.fetch_add(1, Ordering::Relaxed) % count;
            let start = Instant::now();
            let bytes = volume
                .get("main", &format!("load/file-{index:08}.bin"))
                .expect("read of a committed file");
            assert_eq!(bytes.len(), 4096);
            latencies
                .lock()
                .expect("read latency mutex")
                .push(start.elapsed().as_nanos() as u64);

            if finished.load(Ordering::Acquire) && cursor.load(Ordering::Relaxed) > count * 4 {
                break;
            }
        }));
    }

    let mut write_latencies = Vec::new();
    let mut window_latencies = Vec::with_capacity(window);
    let mut windows: Vec<(f64, u64, u64, u64)> = Vec::new(); // (secs, p99_ns, rss_mib, slab_bytes)
    let mut window_start = Instant::now();
    let write_start = Instant::now();
    let mut written = start_index;
    loop {
        if let Some(limit) = seconds {
            if write_start.elapsed().as_secs() >= limit {
                break;
            }
        } else if written >= files {
            break;
        }
        let index = written;
        let start = Instant::now();
        volume.put_batch_with_options(
            "main",
            vec![WriteFile::new(
                format!("load/file-{index:08}.bin"),
                synthetic_file(index as u64),
            )],
            WriteOptions {
                durability: Durability::DataAndJournal,
            },
        )?;
        let elapsed = start.elapsed().as_nanos() as u64;
        write_latencies.push(elapsed);
        window_latencies.push(elapsed);
        written += 1;
        available.store(written, Ordering::Release);
        if window_latencies.len() == window {
            windows.push((
                window_start.elapsed().as_secs_f64(),
                percentile(&mut window_latencies, 0.99),
                rss_mib().unwrap_or(0),
                dir_bytes(&slab_dir),
            ));
            window_latencies.clear();
            window_start = Instant::now();
        }
    }
    if !window_latencies.is_empty() {
        windows.push((
            window_start.elapsed().as_secs_f64(),
            percentile(&mut window_latencies, 0.99),
            rss_mib().unwrap_or(0),
            dir_bytes(&slab_dir),
        ));
    }
    let write_elapsed = write_start.elapsed();
    finished.store(true, Ordering::Release);
    for reader in reader_threads {
        reader.join().expect("reader thread");
    }
    if written == 0 {
        return Err("no files were committed; nothing to qualify".into());
    }

    let writes_per_s = written as f64 / write_elapsed.as_secs_f64();
    println!(
        "files={written} bytes_per_file=4096 readers={readers} durability=DataAndJournal elapsed_s={:.3} writes_per_s={:.1}",
        write_elapsed.as_secs_f64(),
        writes_per_s
    );
    println!(
        "{:<8} {:>10} {:>12} {:>12} {:>10} {:>14}",
        "window", "secs", "writes/s", "w_p99_ms", "rss_mib", "slab_bytes"
    );
    for (i, (secs, p99, rss, slab)) in windows.iter().enumerate() {
        println!(
            "{:<8} {:>10.1} {:>12.1} {:>12.3} {:>10} {:>14}",
            i + 1,
            secs,
            window as f64 / secs,
            *p99 as f64 / 1e6,
            rss,
            slab
        );
    }
    report_latency("durable_write_latency", &mut write_latencies);
    let mut reads = read_latencies.lock().expect("read latency mutex").clone();
    report_latency("concurrent_read_latency", &mut reads);
    println!("verify={:?}", volume.verify()?);
    println!("doctor={:?}", volume.doctor()?);

    // Pass/fail gate. Each threshold is optional; any breach fails the run.
    let mut failures = Vec::new();
    let mut write_sorted = write_latencies.clone();
    let write_p99_ms = percentile(&mut write_sorted, 0.99) as f64 / 1e6;
    let read_p99_ms = if reads.is_empty() {
        0.0
    } else {
        percentile(&mut reads, 0.99) as f64 / 1e6
    };
    let max_rss = windows.iter().map(|w| w.2).max().unwrap_or(0);
    if let Some(min) = thresholds.min_writes_per_s {
        if writes_per_s < min {
            failures.push(format!("writes/s {writes_per_s:.1} < {min}"));
        }
    }
    if let Some(max) = thresholds.max_write_p99_ms {
        if write_p99_ms > max {
            failures.push(format!("write p99 {write_p99_ms:.1}ms > {max}ms"));
        }
    }
    if let Some(max) = thresholds.max_read_p99_ms {
        if read_p99_ms > max {
            failures.push(format!("read p99 {read_p99_ms:.1}ms > {max}ms"));
        }
    }
    if let Some(max) = thresholds.max_rss_mib {
        if max_rss > max {
            failures.push(format!("RSS {max_rss} MiB > {max} MiB"));
        }
    }
    if let Some(max_ratio) = thresholds.max_degradation {
        if windows.len() >= 2 {
            let (first_secs, first_p99, ..) = windows[0];
            let (last_secs, last_p99, ..) = *windows.last().expect("windows non-empty");
            let tput_ratio = first_secs / last_secs; // writes/s_last / writes/s_first
            let p99_ratio = last_p99 as f64 / first_p99.max(1) as f64;
            if tput_ratio > 0.0 && 1.0 / tput_ratio > max_ratio {
                failures.push(format!(
                    "throughput degradation {:.2}x > {max_ratio}x (first {:.1}/s, last {:.1}/s)",
                    1.0 / tput_ratio,
                    window as f64 / first_secs,
                    window as f64 / last_secs
                ));
            }
            if p99_ratio > max_ratio {
                failures.push(format!(
                    "write p99 degradation {p99_ratio:.2}x > {max_ratio}x"
                ));
            }
        }
    }
    if failures.is_empty() {
        println!("thresholds: PASS");
        return Ok(());
    }
    for failure in &failures {
        eprintln!("threshold breach: {failure}");
    }
    Err(format!("{} threshold(s) breached", failures.len()).into())
}
