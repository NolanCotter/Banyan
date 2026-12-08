use crate::types::Event;
use crate::{Error, Result};
use crc32fast::Hasher as CrcHasher;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

const MAX_FRAME_LEN: u32 = 512 * 1024 * 1024;

pub(crate) struct JournalWriter {
    pub id: u64,
    file: File,
}

impl JournalWriter {
    pub(crate) fn open(id: u64, path: PathBuf) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        Ok(Self { id, file })
    }

    pub(crate) fn append(&mut self, event: &Event) -> Result<()> {
        let payload = bincode::serialize(event)?;
        if payload.len() > MAX_FRAME_LEN as usize {
            return Err(Error::CorruptJournal(format!(
                "event payload too large: {} bytes",
                payload.len()
            )));
        }
        let mut crc = CrcHasher::new();
        crc.update(&payload);
        let checksum = crc.finalize();

        let mut frame = Vec::with_capacity(payload.len() + 8);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&checksum.to_le_bytes());
        frame.extend_from_slice(&payload);
        self.file.write_all(&frame)?;
        Ok(())
    }

    pub(crate) fn sync(&self) -> std::io::Result<()> {
        self.file.sync_data()
    }

    pub(crate) fn truncate(&self, len: u64) -> std::io::Result<()> {
        self.file.set_len(len)
    }
}

pub(crate) fn journal_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:016x}.journal"))
}

pub(crate) fn journal_id_from_path(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(".journal")?;
    u64::from_str_radix(stem, 16).ok()
}

pub(crate) fn journal_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut segments = Vec::new();
    if dir.exists() {
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if let Some(id) = journal_id_from_path(&path) {
                segments.push((id, path));
            }
        }
    }
    segments.sort_by_key(|(id, _)| *id);
    Ok(segments)
}

pub(crate) struct JournalScan {
    pub events: Vec<Event>,
    pub end_offset: u64,
}

pub(crate) fn scan_journal(path: &Path) -> Result<JournalScan> {
    let bytes = std::fs::read(path)?;
    let mut events = Vec::new();
    let mut pos = 0usize;
    let mut committed_end = 0usize;

    while pos < bytes.len() {
        let frame_start = pos;
        if bytes.len() - pos < 8 {
            break;
        }
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("slice len")) as usize;
        let checksum = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().expect("slice len"));
        pos += 8;
        if len == 0 || len > MAX_FRAME_LEN as usize {
            break;
        }
        if bytes.len() - pos < len {
            break;
        }
        let payload = &bytes[pos..pos + len];
        let mut crc = CrcHasher::new();
        crc.update(payload);
        if crc.finalize() != checksum {
            break;
        }
        let event: Event = match bincode::deserialize(payload) {
            Ok(event) => event,
            Err(_) => break,
        };
        events.push(event);
        pos += len;
        committed_end = pos;
        debug_assert!(committed_end > frame_start);
    }

    Ok(JournalScan {
        events,
        end_offset: committed_end as u64,
    })
}
