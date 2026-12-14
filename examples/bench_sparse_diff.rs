use agentfs::{Volume, WriteFile};
use std::time::Instant;

fn main() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let volume = Volume::create(dir.path().join("volume"))?;
    for batch in 0..10 {
        let files = (batch * 1000..(batch + 1) * 1000)
            .map(|i| WriteFile::new(format!("p{i:06}"), format!("{i}\n").into_bytes()))
            .collect();
        volume.put_batch("main", files)?;
    }
    volume.fork("main", "trial")?;
    volume.put("trial", "p005000", b"changed\n".to_vec())?;
    let mut samples = Vec::new();
    for i in 0..105 {
        let start = Instant::now();
        let diff = volume.diff("main", "trial")?;
        let elapsed = start.elapsed();
        assert_eq!(diff.len(), 1);
        assert_eq!(diff[0].path, "p005000");
        if i >= 4 {
            samples.push(elapsed);
        }
    }
    samples.sort_unstable();
    println!("Open volume diff median: {:?}", samples[50]);
    Ok(())
}
