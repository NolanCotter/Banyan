use banyan::{Durability, Volume, WriteFile, WriteOptions};

use rayon::prelude::*;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::time::Instant;

fn cpu_time_seconds() -> f64 {
    // utime + stime from /proc/self/stat (fields 14,15), in clock ticks.
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let after_paren = stat.rsplit(')').next().unwrap_or("");
    let fields: Vec<&str> = after_paren.split_whitespace().collect();
    // fields[0] is state (field 3); utime is field 14 -> index 11, stime field 15 -> index 12
    let utime: u64 = fields.get(11).and_then(|v| v.parse().ok()).unwrap_or(0);
    let stime: u64 = fields.get(12).and_then(|v| v.parse().ok()).unwrap_or(0);
    (utime + stime) as f64 / 100.0
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}

fn synthetic_file(seed: u64, size: usize) -> Vec<u8> {
    let mut out = vec![0u8; size];
    let mut state = splitmix64(seed);
    for chunk in out.chunks_mut(8) {
        state = splitmix64(state);
        let bytes = state.to_le_bytes();
        let len = chunk.len().min(8);
        chunk[..len].copy_from_slice(&bytes[..len]);
    }
    let token = format!("banyan-bench-token seed={seed:016x}\n");
    let len = token.len().min(size);
    out[..len].copy_from_slice(&token.as_bytes()[..len]);
    out
}

fn host_paths(root: &std::path::Path, files: usize) -> io::Result<Vec<PathBuf>> {
    let dir = root.join("bench");
    fs::create_dir_all(&dir)?;
    Ok((0..files)
        .map(|index| dir.join(format!("file-{index:08}.bin")))
        .collect())
}

fn write_host_serial(root: &std::path::Path, data: &[Vec<u8>]) -> io::Result<(f64, f64)> {
    let paths = host_paths(root, data.len())?;
    let start = Instant::now();
    for (path, bytes) in paths.iter().zip(data) {
        fs::write(path, bytes)?;
    }
    let write_seconds = start.elapsed().as_secs_f64();

    let start = Instant::now();
    let mut read_bytes = 0usize;
    for path in &paths {
        read_bytes += fs::read(path)?.len();
    }
    let read_seconds = start.elapsed().as_secs_f64();
    assert_eq!(read_bytes, data.iter().map(Vec::len).sum::<usize>());
    Ok((write_seconds, read_seconds))
}

fn write_host_parallel(root: &std::path::Path, data: &[Vec<u8>]) -> io::Result<(f64, f64)> {
    let paths = host_paths(root, data.len())?;
    let start = Instant::now();
    let writes: Vec<io::Result<()>> = paths
        .par_iter()
        .zip(data.par_iter())
        .map(|(path, bytes)| fs::write(path, bytes))
        .collect();
    for result in writes {
        result?;
    }
    let write_seconds = start.elapsed().as_secs_f64();

    let start = Instant::now();
    let reads: Vec<io::Result<Vec<u8>>> = paths.par_iter().map(fs::read).collect();
    let mut read_bytes = 0usize;
    for result in reads {
        read_bytes += result?.len();
    }
    let read_seconds = start.elapsed().as_secs_f64();
    assert_eq!(read_bytes, data.iter().map(Vec::len).sum::<usize>());
    Ok((write_seconds, read_seconds))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let files = std::env::args()
        .nth(1)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(2000);
    let size = std::env::args()
        .nth(2)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(4096);
    let rounds = std::env::args()
        .nth(3)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(5);

    for round in 0..rounds {
        let temp = tempfile::tempdir()?;
        let seed = round as u64 + 1;
        let data: Vec<Vec<u8>> = (0..files)
            .into_par_iter()
            .map(|index| synthetic_file(seed ^ index as u64, size))
            .collect();
        let rel_paths: Vec<String> = (0..files)
            .map(|index| format!("bench/file-{index:08}.bin"))
            .collect();

        let volume_root = temp.path().join("banyan-volume");
        let volume = Volume::create(&volume_root)?;
        let writes: Vec<WriteFile> = rel_paths
            .iter()
            .cloned()
            .zip(data.iter().cloned())
            .map(|(path, bytes)| WriteFile::new(path, bytes))
            .collect();
        let cpu0 = cpu_time_seconds();
        let start = Instant::now();
        volume.put_batch_with_options(
            "main",
            writes,
            WriteOptions {
                durability: Durability::Relaxed,
            },
        )?;
        let banyan_write_seconds = start.elapsed().as_secs_f64();
        let banyan_write_cpu = cpu_time_seconds() - cpu0;

        let cpu0 = cpu_time_seconds();
        let start = Instant::now();
        let reads: Vec<banyan::Result<Vec<u8>>> = rel_paths
            .par_iter()
            .map(|path| volume.get("main", path))
            .collect();
        let mut read_bytes = 0usize;
        for result in reads {
            read_bytes += result?.len();
        }
        let banyan_read_seconds = start.elapsed().as_secs_f64();
        let banyan_read_cpu = cpu_time_seconds() - cpu0;
        assert_eq!(read_bytes, data.iter().map(Vec::len).sum::<usize>());
        drop(volume);

        let volume = Volume::open(&volume_root)?;
        let cpu0 = cpu_time_seconds();
        let start = Instant::now();
        let reads: Vec<banyan::Result<Vec<u8>>> = rel_paths
            .par_iter()
            .map(|path| volume.get("main", path))
            .collect();
        let mut reopen_read_bytes = 0usize;
        for result in reads {
            reopen_read_bytes += result?.len();
        }
        let banyan_reopen_read_seconds = start.elapsed().as_secs_f64();
        let banyan_reopen_cpu = cpu_time_seconds() - cpu0;
        assert_eq!(reopen_read_bytes, data.iter().map(Vec::len).sum::<usize>());
        drop(volume);

        let cpu_hs = cpu_time_seconds();
        let (host_serial_write, host_serial_read) =
            write_host_serial(&temp.path().join("host-serial"), &data)?;
        let cpu_hs = cpu_time_seconds() - cpu_hs;
        let cpu_hp = cpu_time_seconds();
        let (host_parallel_write, host_parallel_read) =
            write_host_parallel(&temp.path().join("host-parallel"), &data)?;
        let cpu_hp = cpu_time_seconds() - cpu_hp;

        println!(
            "{}",
            serde_json::json!({
                "round": round,
                "files": files,
                "bytes_per_file": size,
                "banyan_write_seconds": banyan_write_seconds,
                "banyan_read_seconds": banyan_read_seconds,
                "banyan_reopen_read_seconds": banyan_reopen_read_seconds,
                "host_serial_write_seconds": host_serial_write,
                "host_serial_read_seconds": host_serial_read,
                "host_parallel_write_seconds": host_parallel_write,
                "host_parallel_read_seconds": host_parallel_read,
                "banyan_write_files_per_second": files as f64 / banyan_write_seconds,
                "banyan_write_cpu_seconds": banyan_write_cpu,
                "banyan_read_cpu_seconds": banyan_read_cpu,
                "banyan_reopen_cpu_seconds": banyan_reopen_cpu,
                "banyan_read_files_per_second": files as f64 / banyan_read_seconds,
                "banyan_reopen_read_files_per_second": files as f64 / banyan_reopen_read_seconds,
                "host_serial_write_files_per_second": files as f64 / host_serial_write,
                "host_serial_cpu_seconds": cpu_hs,
                "host_parallel_cpu_seconds": cpu_hp,
                "host_serial_read_files_per_second": files as f64 / host_serial_read,
                "host_parallel_write_files_per_second": files as f64 / host_parallel_write,
                "host_parallel_read_files_per_second": files as f64 / host_parallel_read,
                "serial_write_ratio": host_serial_write / banyan_write_seconds,
                "serial_read_ratio": host_serial_read / banyan_read_seconds,
                "parallel_write_ratio": host_parallel_write / banyan_write_seconds,
                "parallel_read_ratio": host_parallel_read / banyan_read_seconds,
                "serial_reopen_read_ratio": host_serial_read / banyan_reopen_read_seconds,
                "parallel_reopen_read_ratio": host_parallel_read / banyan_reopen_read_seconds,
            })
        );
    }
    Ok(())
}
