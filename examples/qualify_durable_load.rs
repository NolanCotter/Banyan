//! Synthetic single-writer/four-reader durable-load qualification.
//!
//! Run against a fresh volume path, for example:
//! `cargo run --release --example qualify_durable_load -- /tmp/agentfs-load --files 10000 --readers 4`

use agentfs::{Durability, Volume, WriteFile, WriteOptions};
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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let root = args.next().ok_or("expected a new volume path")?;
    let mut files = 10_000usize;
    let mut readers = 4usize;
    while let Some(arg) = args.next() {
        let value = args.next().ok_or("expected a value after option")?;
        match arg.as_str() {
            "--files" => files = value.parse()?,
            "--readers" => readers = value.parse()?,
            _ => return Err(format!("unknown option: {arg}").into()),
        }
    }
    if files == 0 || readers == 0 {
        return Err("files and readers must be greater than zero".into());
    }
    let root = Path::new(&root);
    if root.exists() {
        return Err(format!("refusing to use existing path {}", root.display()).into());
    }

    let volume = Arc::new(Volume::create(root)?);
    let available = Arc::new(AtomicUsize::new(0));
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

    let mut write_latencies = Vec::with_capacity(files);
    let write_start = Instant::now();
    for index in 0..files {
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
        write_latencies.push(start.elapsed().as_nanos() as u64);
        available.store(index + 1, Ordering::Release);
    }
    let write_elapsed = write_start.elapsed();
    finished.store(true, Ordering::Release);
    for reader in reader_threads {
        reader.join().expect("reader thread");
    }

    println!(
        "files={files} bytes_per_file=4096 readers={readers} durability=DataAndJournal elapsed_s={:.3} writes_per_s={:.1}",
        write_elapsed.as_secs_f64(),
        files as f64 / write_elapsed.as_secs_f64()
    );
    report_latency("durable_write_latency", &mut write_latencies);
    report_latency(
        "concurrent_read_latency",
        &mut read_latencies.lock().expect("read latency mutex"),
    );
    println!("verify={:?}", volume.verify()?);
    println!("doctor={:?}", volume.doctor()?);
    Ok(())
}
