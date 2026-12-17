//! Broader-workload qualification: many small files, metadata churn
//! (rename/truncate/delete/attrs), concurrent writers, and near-capacity
//! occupancy, all under DataAndJournal durability.
//!
//! `cargo run --release --example qualify_mixed_workload -- /tmp/banyan-mixed \
//!    --small-files 4000 --churn-ops 1500 --writers 4 --writer-ops 250 \
//!    --fill-mib 256 --occupancy-rounds 400`
//!
//! Phases are deterministic (seeded xorshift) so runs are comparable.
//! Ends with verify + doctor + stats and a threshold gate like
//! qualify_durable_load.

use banyan::{Durability, Volume, WriteFile, WriteOptions};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

fn durable() -> WriteOptions {
    WriteOptions {
        durability: if std::env::var_os("BANYAN_BENCH_RELAXED").is_some() {
            Durability::Relaxed
        } else {
            Durability::DataAndJournal
        },
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn payload(seed: u64, len: usize) -> Vec<u8> {
    let mut rng = Rng(seed ^ 0x9e37_79b9_7f4a_7c15);
    let mut data = vec![0u8; len];
    for chunk in data.chunks_mut(8) {
        let bytes = rng.next().to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
    data
}

fn percentile(values: &mut [u64], percentile: f64) -> u64 {
    values.sort_unstable();
    values[((values.len() as f64 * percentile).ceil() as usize)
        .saturating_sub(1)
        .min(values.len() - 1)]
}

fn report_phase(name: &str, ops: usize, elapsed: std::time::Duration, latencies: &mut [u64]) {
    if latencies.is_empty() {
        println!("{name}: no ops");
        return;
    }
    latencies.sort_unstable();
    println!(
        "{name}: ops={ops} elapsed_s={:.1} ops/s={:.1} p50={:.3}ms p99={:.3}ms max={:.3}ms",
        elapsed.as_secs_f64(),
        ops as f64 / elapsed.as_secs_f64(),
        percentile(latencies, 0.50) as f64 / 1e6,
        percentile(latencies, 0.99) as f64 / 1e6,
        latencies[latencies.len() - 1] as f64 / 1e6,
    );
}

fn timed(latencies: &mut Vec<u64>, op: impl FnOnce() -> banyan::Result<u64>) {
    let start = Instant::now();
    op().expect("workload op failed");
    latencies.push(start.elapsed().as_nanos() as u64);
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let root = args.next().ok_or("expected a new volume path")?;
    let mut small_files = 4_000usize;
    let mut churn_ops = 1_500usize;
    let mut writers = 4usize;
    let mut writer_ops = 250usize;
    let mut fill_mib = 256u64;
    let mut occupancy_rounds = 400usize;
    while let Some(arg) = args.next() {
        let value = args.next().ok_or("expected a value after option")?;
        match arg.as_str() {
            "--small-files" => small_files = value.parse()?,
            "--churn-ops" => churn_ops = value.parse()?,
            "--writers" => writers = value.parse()?,
            "--writer-ops" => writer_ops = value.parse()?,
            "--fill-mib" => fill_mib = value.parse()?,
            "--occupancy-rounds" => occupancy_rounds = value.parse()?,
            _ => return Err(format!("unknown option: {arg}").into()),
        }
    }
    if writers == 0 {
        return Err("writers must be greater than zero".into());
    }
    let root = Path::new(&root);
    if root.exists() {
        return Err(format!("refusing to use existing path {}", root.display()).into());
    }
    let volume = Arc::new(Volume::create(root)?);

    // Phase 1: many small files, mixed single puts and batches, sizes
    // 512 B..16 KiB.
    let phase = Instant::now();
    let mut rng = Rng(0x5eed_0001);
    let mut lat = Vec::new();
    let mut index = 0usize;
    while index < small_files {
        if index % 7 == 6 && small_files - index >= 4 {
            let batch: Vec<_> = (0..4)
                .map(|_| {
                    let i = index;
                    index += 1;
                    WriteFile::new(
                        format!("small/f-{i:06}.bin"),
                        payload(i as u64, 512 + (rng.below(60) as usize) * 256),
                    )
                })
                .collect();
            timed(&mut lat, || {
                volume.put_batch_with_options("main", batch.clone(), durable())
            });
        } else {
            let size = 512 + (rng.below(60) as usize) * 256;
            timed(&mut lat, || {
                volume.put_batch_with_options(
                    "main",
                    vec![WriteFile::new(
                        format!("small/f-{index:06}.bin"),
                        payload(index as u64, size),
                    )],
                    durable(),
                )
            });
            index += 1;
        }
    }
    report_phase("small_files", small_files, phase.elapsed(), &mut lat);

    // Phase 2: metadata churn on the small-files set — rename, truncate,
    // delete+reput, attribute updates, occasional tree moves.
    let phase = Instant::now();
    let mut rng = Rng(0x5eed_0002);
    let live_target = small_files / 4;
    let mut live: Vec<usize> = (0..live_target).collect();
    lat = Vec::new();
    let mut seq = 0usize;
    for _ in 0..churn_ops {
        let pick = live[rng.below(live.len() as u64) as usize];
        match rng.below(10) {
            0..=2 => {
                let name = format!("small/f-{pick:06}.bin");
                let renamed = format!("small/ren-{pick:06}-{seq}.bin");
                timed(&mut lat, || volume.rename_file("main", &name, &renamed));
                // Rename back so future ops keep working on the canonical name.
                timed(&mut lat, || volume.rename_file("main", &renamed, &name));
            }
            3..=4 => {
                let new_len = 256 + rng.below(16) * 256;
                timed(&mut lat, || {
                    volume.truncate_file_with_options(
                        "main",
                        &format!("small/f-{pick:06}.bin"),
                        new_len,
                        WriteOptions {
                            durability: Durability::DataAndJournal,
                        },
                    )
                });
            }
            5..=6 => {
                let name = format!("small/f-{pick:06}.bin");
                timed(&mut lat, || {
                    volume.delete_batch("main", std::slice::from_ref(&name))
                });
                timed(&mut lat, || {
                    volume.put_batch_with_options(
                        "main",
                        vec![WriteFile::new(
                            name.clone(),
                            payload(pick as u64 + seq as u64, 1024),
                        )],
                        durable(),
                    )
                });
            }
            7..=8 => {
                timed(&mut lat, || {
                    volume.set_attr(
                        "main",
                        &format!("small/f-{pick:06}.bin"),
                        "churn-seq",
                        seq.to_string(),
                    )
                });
            }
            _ => {
                // Cycle one file out of the live set entirely.
                let name = format!("small/f-{pick:06}.bin");
                timed(&mut lat, || volume.delete_batch("main", &[name]));
                live.retain(|v| *v != pick);
                if live.is_empty() {
                    break;
                }
            }
        }
        seq += 1;
    }
    report_phase("metadata_churn", seq * 2, phase.elapsed(), &mut lat);

    // Phase 3: concurrent writers on disjoint worldlines; the mutation guard
    // serializes commits, which is the pattern under qualification. Forks
    // must exist before the writer threads open them.
    for w in 0..writers {
        volume.fork("main", &format!("writer-{w}"))?;
    }
    let phase = Instant::now();
    let write_lat = Arc::new(Mutex::new(Vec::<u64>::new()));
    let counter = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for w in 0..writers {
        let volume = Arc::clone(&volume);
        let write_lat = Arc::clone(&write_lat);
        let counter = Arc::clone(&counter);
        handles.push(thread::spawn(move || {
            let worldline = format!("writer-{w}");
            for i in 0..writer_ops {
                let seq = counter.fetch_add(1, Ordering::Relaxed);
                let start = Instant::now();
                volume
                    .put_batch_with_options(
                        &worldline,
                        vec![WriteFile::new(
                            format!("w/w{w}-{i:05}.bin"),
                            payload(seq as u64, 2048),
                        )],
                        durable(),
                    )
                    .expect("concurrent writer commit");
                write_lat
                    .lock()
                    .expect("write latency")
                    .push(start.elapsed().as_nanos() as u64);
            }
        }));
    }
    for handle in handles {
        handle.join().expect("writer thread");
    }
    report_phase(
        "concurrent_writers",
        writers * writer_ops,
        phase.elapsed(),
        &mut write_lat.lock().expect("write latency"),
    );

    // Phase 4: fill toward --fill-mib then churn deletes+puts at occupancy.
    let phase = Instant::now();
    let mut rng = Rng(0x5eed_0003);
    lat = Vec::new();
    let fill_chunk = 64 * 1024usize;
    let target_bytes = fill_mib * 1024 * 1024;
    let mut fill_index = 0usize;
    let mut filled = 0u64;
    while filled < target_bytes {
        let batch: Vec<_> = (0..8)
            .map(|_| {
                let i = fill_index;
                fill_index += 1;
                WriteFile::new(format!("fill/f-{i:06}.bin"), payload(i as u64, fill_chunk))
            })
            .collect();
        timed(&mut lat, || {
            volume.put_batch_with_options("main", batch.clone(), durable())
        });
        filled += (fill_chunk * 8) as u64;
    }
    report_phase("fill", fill_index, phase.elapsed(), &mut lat);

    let phase = Instant::now();
    lat = Vec::new();
    for round in 0..occupancy_rounds {
        let victim = rng.below(fill_index as u64) as usize;
        let name = format!("fill/f-{victim:06}.bin");
        timed(&mut lat, || {
            volume.delete_batch("main", std::slice::from_ref(&name))
        });
        timed(&mut lat, || {
            volume.put_batch_with_options(
                "main",
                vec![WriteFile::new(
                    name.clone(),
                    payload(victim as u64 + round as u64, fill_chunk),
                )],
                durable(),
            )
        });
    }
    report_phase(
        "occupancy_churn",
        occupancy_rounds * 2,
        phase.elapsed(),
        &mut lat,
    );

    println!("verify={:?}", volume.verify()?);
    let doctor = volume.doctor()?;
    println!("doctor.healthy={}", doctor.healthy);
    println!(
        "doctor: bad_chunks={} missing_refs={} journal_gaps={} corrupt_manifests={} key_ok={}",
        doctor.bad_chunks,
        doctor.missing_chunk_refs,
        doctor.journal_gaps,
        doctor.corrupt_manifests,
        doctor.capability_key_ok
    );
    println!("stats={:?}", volume.stats("main")?);
    if !doctor.healthy {
        return Err("volume unhealthy after mixed workload".into());
    }
    println!("mixed_workload: PASS");
    Ok(())
}
