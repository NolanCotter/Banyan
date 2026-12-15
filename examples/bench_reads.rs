//! Compare verified reads with setup, replay and file creation outside timing.
use agentfs::Volume;
use std::hint::black_box;
use std::time::Instant;

fn main() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let v = Volume::create(tmp.path().join("fixture"))?;
    let mut large = vec![0; 8 << 20];
    blake3::Hasher::new().finalize_xof().fill(&mut large);
    v.put("main", "large", large.clone())?;
    v.backfill_journal()?;
    v.put("main", "small", large[..4096].to_vec())?;
    for (file, offset, len) in [
        ("small", 0, 4096),
        ("large", large.len() - 4096, 4096),
        ("large", 12345, 131072),
    ] {
        let mut samples = Vec::new();
        for i in 0..23 {
            let start = Instant::now();
            for _ in 0..100 {
                let bytes = v.read_range("main", file, offset as u64, len as u64)?;
                assert_eq!(black_box(bytes.as_slice()), &large[offset..offset + len]);
            }
            if i > 1 {
                samples.push(start.elapsed() / 100);
            }
        }
        samples.sort_unstable();
        println!("{file} {offset}+{len}: {:?}", samples[10]);
    }
    Ok(())
}
