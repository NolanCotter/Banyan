use crate::types::{CommitBatchData, Event, FileMeta};
use crate::{Error, Result};
use crc32fast::Hasher as CrcHasher;
use std::fs::{File, OpenOptions};
use std::io::{IoSlice, Read as _, Write};
use std::path::{Path, PathBuf};

const MAX_FRAME_LEN: u32 = 512 * 1024 * 1024;

/// Maximum stored-entry length (48-byte slab entry header + tagged
/// payload) for a chunk to ride inside a `CommitGroupV2` journal record
/// instead of being written to a slab in the commit path. Larger chunks
/// keep the slab-first ordering.
pub(crate) const WAL_MAX_INLINE: usize = 128 * 1024;

pub(crate) struct JournalWriter {
    pub id: u64,
    pub len: u64,
    /// True when this writer appends to a `.journal2` segment (the N8 WAL
    /// stream). Derived from the segment path suffix at open so rotation
    /// and upgrade paths always create the next segment in the same
    /// stream.
    journal2: bool,
    file: File,
    /// Set when a frame write failed partway. The segment tail is then torn
    /// and any later valid frame would sit after it: reopen recovery stops
    /// at the torn frame and truncates the tail, silently dropping the later
    /// (acknowledged) transactions. Refuse further appends until reopen.
    poisoned: bool,
}

/// Serialize one journal event. Most events use the canonical bincode
/// implementation. `CommitGroupV2` can carry megabytes of inline chunk
/// payloads, and deriving that variant field-by-field makes bincode encode
/// every payload byte as an individual serde sequence item. The manual
/// encoder below emits the identical fixed-width bincode layout while
/// copying byte strings in bulk.
fn serialize_event(event: &Event) -> bincode::Result<Vec<u8>> {
    match event {
        Event::CommitGroupV2 {
            tx,
            batches,
            payloads,
        } => Ok(serialize_commit_group_v2(*tx, batches, payloads)),
        _ => bincode::serialize(event),
    }
}

fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_len(out: &mut Vec<u8>, len: usize) {
    push_u64(out, len as u64);
}

fn push_str(out: &mut Vec<u8>, value: &str) {
    push_len(out, value.len());
    out.extend_from_slice(value.as_bytes());
}

fn push_file_meta(out: &mut Vec<u8>, meta: &FileMeta) {
    push_u64(out, meta.object);
    push_u64(out, meta.size);
    push_len(out, meta.chunks.len());
    for chunk in &meta.chunks {
        out.extend_from_slice(&chunk.hash);
        push_u32(out, chunk.len);
    }
    push_len(out, meta.attrs.len());
    for (key, value) in &meta.attrs {
        push_str(out, key);
        push_str(out, value);
    }
    push_len(out, meta.provenance.len());
    for provenance in &meta.provenance {
        push_str(out, &provenance.kind);
        push_str(out, &provenance.reference);
    }
    push_u64(out, meta.created_tx);
    push_u64(out, meta.modified_tx);
}

fn push_commit_batch(out: &mut Vec<u8>, batch: &CommitBatchData) {
    push_str(out, &batch.worldline);
    push_len(out, batch.upserts.len());
    for (path, meta) in &batch.upserts {
        push_str(out, path);
        push_file_meta(out, meta);
    }
    push_len(out, batch.deletes.len());
    for path in &batch.deletes {
        push_str(out, path);
    }
}

fn serialize_commit_group_v2_prefix(
    tx: u64,
    batches: &[CommitBatchData],
    payload_count: usize,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 8 + 8 + batches.len() * 64);
    // CommitGroupV2 is the seventh Event variant. Bincode's fixed-width
    // encoding uses a little-endian u32 discriminant.
    push_u32(&mut out, 6);
    push_u64(&mut out, tx);
    push_len(&mut out, batches.len());
    for batch in batches {
        push_commit_batch(&mut out, batch);
    }
    push_len(&mut out, payload_count);
    out
}

fn serialize_commit_group_v2(
    tx: u64,
    batches: &[CommitBatchData],
    payloads: &[(crate::types::Hash, Vec<u8>)],
) -> Vec<u8> {
    let payload_bytes = payloads
        .iter()
        .map(|(_, bytes)| bytes.len() + 32 + 8)
        .sum::<usize>();
    let mut out = Vec::with_capacity(4 + 8 + 8 + payload_bytes + batches.len() * 64);
    out.extend_from_slice(&serialize_commit_group_v2_prefix(
        tx,
        batches,
        payloads.len(),
    ));
    for (hash, bytes) in payloads {
        out.extend_from_slice(hash);
        push_len(&mut out, bytes.len());
        out.extend_from_slice(bytes);
    }
    out
}

struct EventCursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

fn event_decode_error(message: impl Into<String>) -> Box<bincode::ErrorKind> {
    bincode::ErrorKind::Custom(message.into()).into()
}

impl<'a> EventCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.position
    }

    fn take(&mut self, len: usize) -> bincode::Result<&'a [u8]> {
        if len > self.remaining() {
            return Err(event_decode_error("truncated journal event encoding"));
        }
        let start = self.position;
        self.position += len;
        Ok(&self.bytes[start..start + len])
    }

    fn read_u32(&mut self) -> bincode::Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("slice len"),
        ))
    }

    fn read_u64(&mut self) -> bincode::Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("slice len"),
        ))
    }

    fn read_len(&mut self) -> bincode::Result<usize> {
        let len = self.read_u64()?;
        let len = usize::try_from(len)
            .map_err(|_| event_decode_error("journal event length overflows usize"))?;
        if len > self.remaining() {
            return Err(event_decode_error("journal event length exceeds frame"));
        }
        Ok(len)
    }

    /// Read a serialized element count, bounded by the smallest possible
    /// wire size of one element. `read_len` alone only bounds the count by
    /// total remaining bytes; without the element-size divisor a corrupt but
    /// checksummed frame could ask `Vec::with_capacity` for memory wildly
    /// disproportionate to the frame.
    fn read_count(&mut self, minimum_element_bytes: usize) -> bincode::Result<usize> {
        let count = self.read_len()?;
        if count > self.remaining() / minimum_element_bytes {
            return Err(event_decode_error(
                "journal event element count exceeds frame",
            ));
        }
        Ok(count)
    }

    fn read_bytes(&mut self) -> bincode::Result<Vec<u8>> {
        let len = self.read_len()?;
        Ok(self.take(len)?.to_vec())
    }

    fn read_string(&mut self) -> bincode::Result<String> {
        let len = self.read_len()?;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| event_decode_error("journal event string is not utf-8"))
    }

    fn finish(self) -> bincode::Result<()> {
        if self.remaining() != 0 {
            return Err(event_decode_error("trailing bytes in journal event"));
        }
        Ok(())
    }
}

fn read_file_meta(cursor: &mut EventCursor<'_>) -> bincode::Result<FileMeta> {
    let object = cursor.read_u64()?;
    let size = cursor.read_u64()?;
    let chunk_count = cursor.read_count(36)?;
    let mut chunks = Vec::with_capacity(chunk_count);
    for _ in 0..chunk_count {
        let mut hash = [0u8; 32];
        hash.copy_from_slice(cursor.take(32)?);
        let len = cursor.read_u32()?;
        chunks.push(crate::types::ChunkDesc { hash, len });
    }
    let attr_count = cursor.read_count(16)?;
    let mut attrs = std::collections::BTreeMap::new();
    for _ in 0..attr_count {
        let key = cursor.read_string()?;
        let value = cursor.read_string()?;
        attrs.insert(key, value);
    }
    let provenance_count = cursor.read_count(16)?;
    let mut provenance = Vec::with_capacity(provenance_count);
    for _ in 0..provenance_count {
        provenance.push(crate::types::Provenance {
            kind: cursor.read_string()?,
            reference: cursor.read_string()?,
        });
    }
    let created_tx = cursor.read_u64()?;
    let modified_tx = cursor.read_u64()?;
    Ok(FileMeta {
        object,
        size,
        chunks,
        attrs,
        provenance,
        created_tx,
        modified_tx,
    })
}

fn read_commit_batch(cursor: &mut EventCursor<'_>) -> bincode::Result<CommitBatchData> {
    let worldline = cursor.read_string()?;
    let upsert_count = cursor.read_count(64)?;
    let mut upserts = Vec::with_capacity(upsert_count);
    for _ in 0..upsert_count {
        let path = cursor.read_string()?;
        let meta = read_file_meta(cursor)?;
        upserts.push((path, meta));
    }
    let delete_count = cursor.read_count(8)?;
    let mut deletes = Vec::with_capacity(delete_count);
    for _ in 0..delete_count {
        deletes.push(cursor.read_string()?);
    }
    Ok(CommitBatchData {
        worldline,
        upserts,
        deletes,
    })
}

fn deserialize_commit_group_v2(bytes: &[u8]) -> bincode::Result<Event> {
    let mut cursor = EventCursor::new(bytes);
    let discriminant = cursor.read_u32()?;
    if discriminant != 6 {
        return Err(event_decode_error("not a CommitGroupV2 journal event"));
    }
    let tx = cursor.read_u64()?;
    let batch_count = cursor.read_count(24)?;
    let mut batches = Vec::with_capacity(batch_count);
    for _ in 0..batch_count {
        batches.push(read_commit_batch(&mut cursor)?);
    }
    let payload_count = cursor.read_count(40)?;
    let mut payloads = Vec::with_capacity(payload_count);
    for _ in 0..payload_count {
        let mut hash = [0u8; 32];
        hash.copy_from_slice(cursor.take(32)?);
        let bytes = cursor.read_bytes()?;
        payloads.push((hash, bytes));
    }
    cursor.finish()?;
    Ok(Event::CommitGroupV2 {
        tx,
        batches,
        payloads,
    })
}

/// Deserialize one journal event, bulk-copying CommitGroupV2 payload byte
/// strings rather than walking them one serde byte at a time. All other
/// variants remain canonical bincode.
pub(crate) fn deserialize_event(bytes: &[u8]) -> bincode::Result<Event> {
    if bytes.len() >= 4 && u32::from_le_bytes(bytes[..4].try_into().expect("slice len")) == 6 {
        deserialize_commit_group_v2(bytes)
    } else {
        bincode::deserialize(bytes)
    }
}

fn write_all_vectored(file: &mut File, pieces: &mut [IoSlice<'_>]) -> std::io::Result<()> {
    let mut remaining_pieces = pieces;
    while !remaining_pieces.is_empty() {
        let written = file.write_vectored(remaining_pieces)?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "short vectored journal write",
            ));
        }
        IoSlice::advance_slices(&mut remaining_pieces, written);
    }
    Ok(())
}

impl JournalWriter {
    pub(crate) fn open(id: u64, path: PathBuf) -> Result<Self> {
        let journal2 = is_journal2_path(&path);
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            id,
            file,
            len,
            journal2,
            poisoned: false,
        })
    }

    pub(crate) fn is_journal2(&self) -> bool {
        self.journal2
    }

    /// Open without creating or requesting write access, so read-only
    /// volume opens work on read-only media. A directory path is accepted
    /// as a never-written placeholder (length 0) for volumes whose journal
    /// has no segments yet.
    pub(crate) fn open_readonly(id: u64, path: PathBuf) -> Result<Self> {
        let journal2 = is_journal2_path(&path);
        let file = OpenOptions::new().read(true).open(path)?;
        let metadata = file.metadata()?;
        let len = if metadata.is_file() {
            metadata.len()
        } else {
            0
        };
        Ok(Self {
            id,
            file,
            len,
            journal2,
            poisoned: false,
        })
    }

    pub(crate) fn append(&mut self, event: &Event) -> Result<()> {
        if self.poisoned {
            return Err(Error::CorruptJournal(format!(
                "journal segment {} has a torn tail from a failed write; reopen the volume to recover it before appending",
                self.id
            )));
        }
        if let Event::CommitGroupV2 {
            tx,
            batches,
            payloads,
        } = event
        {
            return self.append_commit_group_v2(*tx, batches, payloads);
        }

        let payload = serialize_event(event)?;
        if payload.len() > MAX_FRAME_LEN as usize {
            return Err(Error::CorruptJournal(format!(
                "event payload too large: {} bytes",
                payload.len()
            )));
        }
        let mut crc = CrcHasher::new();
        crc.update(&payload);
        let checksum = crc.finalize();

        let mut header = [0u8; 8];
        header[0..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        header[4..8].copy_from_slice(&checksum.to_le_bytes());
        let mut pieces = [IoSlice::new(&header), IoSlice::new(&payload)];
        if let Err(error) = write_all_vectored(&mut self.file, &mut pieces) {
            self.poisoned = true;
            return Err(error.into());
        }
        self.len += payload.len() as u64 + 8;
        Ok(())
    }

    /// Append a WAL commit without first materializing one contiguous
    /// bincode frame. Large inline chunk payloads are already independent
    /// encrypted vectors; referencing them as iovecs avoids a full
    /// payload-sized copy while preserving the exact byte format checked by
    /// `fast_v2_encoding_matches_bincode_exactly`.
    fn append_commit_group_v2(
        &mut self,
        tx: u64,
        batches: &[CommitBatchData],
        payloads: &[(crate::types::Hash, Vec<u8>)],
    ) -> Result<()> {
        let timing = std::env::var_os("BANYAN_TIMING").is_some();
        let detail_start = std::time::Instant::now();
        let prefix = serialize_commit_group_v2_prefix(tx, batches, payloads.len());
        let payload_len = prefix.len()
            + payloads
                .iter()
                .map(|(_, bytes)| 32 + 8 + bytes.len())
                .sum::<usize>();
        if payload_len > MAX_FRAME_LEN as usize {
            return Err(Error::CorruptJournal(format!(
                "event payload too large: {payload_len} bytes"
            )));
        }

        let mut payload_headers = Vec::with_capacity(payloads.len());
        for (hash, bytes) in payloads {
            let mut header = [0u8; 40];
            header[..32].copy_from_slice(hash);
            header[32..].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
            payload_headers.push(header);
        }

        let headers_elapsed = detail_start.elapsed();
        let crc_start = std::time::Instant::now();
        let mut crc = CrcHasher::new();
        crc.update(&prefix);
        for (header, (_, bytes)) in payload_headers.iter().zip(payloads) {
            crc.update(header);
            crc.update(bytes);
        }
        let checksum = crc.finalize();
        let crc_elapsed = crc_start.elapsed();

        let mut frame_header = [0u8; 8];
        frame_header[0..4].copy_from_slice(&(payload_len as u32).to_le_bytes());
        frame_header[4..8].copy_from_slice(&checksum.to_le_bytes());
        let mut pieces = Vec::with_capacity(2 + payloads.len() * 2);
        pieces.push(IoSlice::new(&frame_header));
        pieces.push(IoSlice::new(&prefix));
        for (header, (_, bytes)) in payload_headers.iter().zip(payloads) {
            pieces.push(IoSlice::new(header));
            pieces.push(IoSlice::new(bytes));
        }

        // Linux caps one writev at IOV_MAX (1024) pieces. Complete each
        // bounded group before starting the next; partial writes inside a
        // group are handled by write_all_vectored, and a crash anywhere in
        // the sequence leaves the same CRC-invalid torn frame a contiguous
        // write could leave.
        const WRITE_VECTOR_LIMIT: usize = 1024;
        let write_start = std::time::Instant::now();
        let result = (|| {
            for pieces in pieces.chunks_mut(WRITE_VECTOR_LIMIT) {
                write_all_vectored(&mut self.file, pieces)?;
            }
            Ok::<(), std::io::Error>(())
        })();
        if timing {
            eprintln!(
                "banyan journal detail: payload_len={payload_len} headers={headers_elapsed:?} crc={crc_elapsed:?} write={:?}",
                write_start.elapsed()
            );
        }
        if let Err(error) = result {
            self.poisoned = true;
            return Err(error.into());
        }
        self.len += payload_len as u64 + 8;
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

/// N8 WAL segment path. `.journal2` names are deliberately invisible to
/// `journal_id_from_path` (the v1 glob) so an old binary sees only the
/// frozen `.journal` prefix — while `journal.anchor` records the
/// combined newest id, which makes it refuse loudly instead of silently
/// truncating at the first undecodable v2 frame.
pub(crate) fn journal2_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:016x}.journal2"))
}

pub(crate) fn segment_path(dir: &Path, id: u64, journal2: bool) -> PathBuf {
    if journal2 {
        journal2_path(dir, id)
    } else {
        journal_path(dir, id)
    }
}

pub(crate) fn is_journal2_path(path: &Path) -> bool {
    path.extension().is_some_and(|ext| ext == "journal2")
}

/// Durable record of the highest journal segment id this volume has ever
/// created and synced. Journal-only history has no manifest anchor, so
/// without this marker a missing trailing segment would silently rewind
/// head. The anchor is rewritten inside the same un-synced directory
/// window as the segment it records — one `sync_all` on `journal_dir`
/// commits both dentries atomically, so power loss can only lose them
/// together and never leaves the anchor ahead of the on-disk segments.
pub(crate) const JOURNAL_ANCHOR_FILE: &str = "journal.anchor";

/// Rewrite the anchor to `id` via tmp + `sync_data` + rename. The caller
/// MUST dir-sync `dir` in the same window that makes the corresponding
/// segment dentry durable — that shared sync is what keeps the two
/// outcomes inseparable under power loss.
pub(crate) fn write_journal_anchor(dir: &Path, id: u64) -> Result<()> {
    let tmp_path = dir.join(format!("{JOURNAL_ANCHOR_FILE}.tmp"));
    {
        let mut file = File::create(&tmp_path)?;
        let digits = id.to_string();
        let mut hasher = CrcHasher::new();
        hasher.update(digits.as_bytes());
        file.write_all(format!("{digits}\n{:08x}\n", hasher.finalize()).as_bytes())?;
        file.sync_data()?;
    }
    std::fs::rename(&tmp_path, dir.join(JOURNAL_ANCHOR_FILE))?;
    Ok(())
}

/// Highest created segment id recorded by the durable anchor, or `None`
/// when it is absent (pre-anchor volumes and fresh volumes). A corrupt
/// anchor fails loudly rather than being treated as absent.
pub(crate) fn read_journal_anchor(dir: &Path) -> Result<Option<u64>> {
    let path = dir.join(JOURNAL_ANCHOR_FILE);
    let corrupt =
        || Error::CorruptJournal(format!("unreadable journal anchor at {}", path.display()));
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let mut lines = text.lines();
            let digits = lines.next().ok_or_else(corrupt)?;
            let id: u64 = digits.trim().parse().map_err(|_| corrupt())?;
            // The anchor is new in this release — the CRC line is
            // mandatory so a flipped digit can never relax the check.
            let crc_line = lines.next().ok_or_else(corrupt)?;
            let mut hasher = CrcHasher::new();
            hasher.update(digits.trim().as_bytes());
            if crc_line.trim() != format!("{:08x}", hasher.finalize()) {
                return Err(corrupt());
            }
            Ok(Some(id))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Refuse to open when the durable anchor records a segment that no
/// longer exists. A synced directory entry cannot be lost to power
/// failure, so a recorded-but-missing segment means the filesystem or an
/// operator deleted durable state; replaying past it would silently
/// rewind head and drop acknowledged transactions.
pub(crate) fn verify_journal_anchor(dir: &Path, segments: &[(u64, PathBuf)]) -> Result<()> {
    let Some(anchor) = read_journal_anchor(dir)? else {
        return Ok(());
    };
    let newest = segments.last().map(|(id, _)| *id).unwrap_or(0);
    if newest < anchor {
        return Err(Error::CorruptJournal(format!(
            "journal segment {anchor} recorded by the anchor is missing (newest present: {newest}); refusing silent replay"
        )));
    }
    Ok(())
}

/// Refuse when present segment ids have a hole. Pruning only ever removes
/// a prefix of segments, so present ids must form a contiguous suffix;
/// a hole means a synced segment vanished and replaying past it (notably
/// when the newest segment is an empty post-checkpoint segment, where no
/// later event can reveal the gap) would silently rewind head.
pub(crate) fn verify_segment_contiguity(segments: &[(u64, PathBuf)]) -> Result<()> {
    for pair in segments.windows(2) {
        let (previous, next) = (pair[0].0, pair[1].0);
        if next != previous + 1 {
            return Err(Error::CorruptJournal(format!(
                "journal segment gap: segment {} is missing between present segments {previous} and {next}; refusing silent replay",
                previous + 1
            )));
        }
    }
    Ok(())
}

/// Writable opens adopt the anchor for volumes created before it existed
/// (recording the newest segment then present), heal a stale-low anchor
/// left by a crash between segment creation and anchor rename, and clear
/// `.tmp` residue left behind when a lost dir sync reverted the rename
/// but kept the early-synced tmp inode. Callers must run this only after
/// `verify_journal_anchor`, `verify_segment_contiguity`, and successful
/// replay — never before, or a failed open would bless a truncated head.
pub(crate) fn adopt_journal_anchor(dir: &Path, segments: &[(u64, PathBuf)]) -> Result<()> {
    let tmp = dir.join(format!("{JOURNAL_ANCHOR_FILE}.tmp"));
    match std::fs::remove_file(&tmp) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if let Some(newest) = segments.last().map(|(id, _)| *id) {
        if read_journal_anchor(dir)? != Some(newest) {
            write_journal_anchor(dir, newest)?;
            File::open(dir)?.sync_all()?;
        }
    }
    Ok(())
}

pub(crate) fn journal_id_from_path(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(".journal")?;
    u64::from_str_radix(stem, 16).ok()
}

pub(crate) fn journal2_id_from_path(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(".journal2")?;
    u64::from_str_radix(stem, 16).ok()
}

pub(crate) fn journal_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut segments = Vec::new();
    // `exists()` cannot distinguish "no journal dir" from "cannot stat
    // it" — replaying zero segments when the directory is merely
    // unreachable would rewind committed state silently.
    match std::fs::metadata(dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => {
            for entry in std::fs::read_dir(dir)? {
                let path = entry?.path();
                if let Some(id) = journal_id_from_path(&path) {
                    segments.push((id, path));
                }
            }
        }
    }
    segments.sort_by_key(|(id, _)| *id);
    Ok(segments)
}

/// Union of the v1 (`.journal`) and WAL (`.journal2`) segment streams in
/// one combined id space, sorted by id. `journal_segments` stays
/// v1-only: it is the old binary's view, and the anchor tripwire relies
/// on v2 segment ids being invisible to it. The same id appearing in
/// both suffixes is corruption (ids are allocated from one sequence), so
/// it fails loudly instead of replaying ambiguously.
pub(crate) fn combined_journal_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut segments = journal_segments(dir)?;
    match std::fs::metadata(dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => {
            for entry in std::fs::read_dir(dir)? {
                let path = entry?.path();
                if let Some(id) = journal2_id_from_path(&path) {
                    segments.push((id, path));
                }
            }
        }
    }
    segments.sort_by_key(|(id, _)| *id);
    for pair in segments.windows(2) {
        if pair[0].0 == pair[1].0 {
            return Err(Error::CorruptJournal(format!(
                "duplicate journal segment id {} in both streams ({} and {}); refusing ambiguous replay",
                pair[0].0,
                pair[0].1.display(),
                pair[1].1.display()
            )));
        }
    }
    Ok(segments)
}

/// Walk frame headers only (no CRC, no deserialization) and return the
/// `(first_tx, last_tx)` covered by a segment, stopping at the first
/// implausible frame. Every `Event` variant serializes its `tx` field
/// immediately after the 4-byte bincode variant discriminant, so the tx
/// sits at payload offset 4. Used solely to skip whole segments during
/// replay; correctness of retained segments always goes through the full
/// CRC-checked `for_each_journal_event` scan.
pub(crate) fn journal_segment_tx_range(path: &Path) -> Result<Option<(u64, u64)>> {
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut pos = 0u64;
    let mut first: Option<u64> = None;
    let mut last: Option<u64> = None;
    loop {
        // Need an 8-byte frame header plus discriminant (4) and tx (8).
        if len.saturating_sub(pos) < 20 {
            break;
        }
        let mut header = [0u8; 8];
        crate::slab::read_exact_at(&file, &mut header, pos)?;
        let frame_len = u32::from_le_bytes(header[0..4].try_into().expect("slice len")) as u64;
        if frame_len == 0 || frame_len > MAX_FRAME_LEN as u64 || pos + 8 + frame_len > len {
            break;
        }
        let mut tx_bytes = [0u8; 8];
        crate::slab::read_exact_at(&file, &mut tx_bytes, pos + 8 + 4)?;
        let tx = u64::from_le_bytes(tx_bytes);
        // Backfill markers carry tx == through_tx (<= the surrounding
        // commits), so the range is min/max over frames rather than
        // first/last: for monotonic v1 streams the two are identical,
        // and a segment ending in a Backfill marker must still report
        // the highest namespace tx it contains.
        first = Some(first.map_or(tx, |current: u64| current.min(tx)));
        last = Some(last.map_or(tx, |current: u64| current.max(tx)));
        pos += 8 + frame_len;
    }
    Ok(match (first, last) {
        (Some(first), Some(last)) => Some((first, last)),
        _ => None,
    })
}

/// Stream one journal segment frame-by-frame, invoking `f` per valid
/// event without materializing the whole segment (or all events) in
/// memory. Stops at the first torn/implausible frame. Returns the
/// committed byte offset.
pub(crate) fn for_each_journal_event<F: FnMut(Event)>(path: &Path, f: &mut F) -> Result<u64> {
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = std::io::BufReader::with_capacity(1024 * 1024, file);
    let mut committed_end = 0u64;
    let mut payload = Vec::new();
    loop {
        let mut header = [0u8; 8];
        if reader.read_exact(&mut header).is_err() {
            break;
        }
        let len = u32::from_le_bytes(header[0..4].try_into().expect("slice len")) as usize;
        let checksum = u32::from_le_bytes(header[4..8].try_into().expect("slice len"));
        // Bound the payload allocation by what the file actually holds: a
        // corrupt header must not be able to force a huge allocation.
        if len == 0 || len > MAX_FRAME_LEN as usize || committed_end + 8 + len as u64 > file_len {
            break;
        }
        payload.clear();
        payload.resize(len, 0);
        if reader.read_exact(&mut payload).is_err() {
            break;
        }
        let mut crc = CrcHasher::new();
        crc.update(&payload);
        if crc.finalize() != checksum {
            break;
        }
        let event: Event = match deserialize_event(&payload) {
            Ok(event) => event,
            Err(_) => break,
        };
        f(event);
        committed_end += 8 + len as u64;
    }
    Ok(committed_end)
}

#[cfg(test)]
mod tests {
    use super::{
        combined_journal_segments, for_each_journal_event, is_journal2_path, journal2_id_from_path,
        journal2_path, journal_id_from_path, journal_path,
    };
    use std::io::Write as _;

    #[test]
    fn oversized_frame_header_stops_without_events() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("segment.journal");
        let mut file = std::fs::File::create(&path).unwrap();
        // Header claims a 400 MiB frame; the file holds almost nothing.
        file.write_all(&(400u32 * 1024 * 1024).to_le_bytes())
            .unwrap();
        file.write_all(&0u32.to_le_bytes()).unwrap();
        file.write_all(b"x").unwrap();
        drop(file);

        let mut count = 0usize;
        let end = for_each_journal_event(&path, &mut |_| count += 1).unwrap();
        assert_eq!(end, 0);
        assert_eq!(count, 0);
    }

    /// The compat tripwire in miniature: a `.journal2` segment is
    /// invisible to the v1 scan (`journal_id_from_path` / `journal_segments`)
    /// but visible to the combined scan, in id order.
    #[test]
    fn journal2_segments_are_invisible_to_v1_scan_but_visible_combined() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        for name in [
            "0000000000000001.journal",
            "0000000000000002.journal2",
            "0000000000000003.journal2",
            // A fake .journal2 file that is not a segment name at all.
            "scratch.journal2",
        ] {
            std::fs::write(dir.join(name), b"").unwrap();
        }
        assert_eq!(journal_id_from_path(&journal2_path(dir, 2)), None);
        assert_eq!(journal2_id_from_path(&journal2_path(dir, 2)), Some(2));
        assert!(is_journal2_path(&journal2_path(dir, 2)));
        assert!(!is_journal2_path(&journal_path(dir, 2)));

        let v1 = super::journal_segments(dir).unwrap();
        assert_eq!(v1, vec![(1, journal_path(dir, 1))]);

        let combined = combined_journal_segments(dir).unwrap();
        assert_eq!(
            combined,
            vec![
                (1, journal_path(dir, 1)),
                (2, journal2_path(dir, 2)),
                (3, journal2_path(dir, 3)),
            ]
        );
    }

    #[test]
    fn fast_v2_encoding_matches_bincode_exactly() {
        use crate::types::{ChunkDesc, CommitBatchData, Event, FileMeta, Provenance};
        let mut attrs = std::collections::BTreeMap::new();
        attrs.insert("mode".to_string(), "100644".to_string());
        attrs.insert("owner".to_string(), "agent".to_string());
        let meta = FileMeta {
            object: 42,
            size: 8192,
            chunks: vec![
                ChunkDesc {
                    hash: [7u8; 32],
                    len: 4096,
                },
                ChunkDesc {
                    hash: [8u8; 32],
                    len: 4096,
                },
            ],
            attrs,
            provenance: vec![Provenance {
                kind: "test".to_string(),
                reference: "encoding-compat".to_string(),
            }],
            created_tx: 3,
            modified_tx: 4,
        };
        let event = Event::CommitGroupV2 {
            tx: 4,
            batches: vec![
                CommitBatchData {
                    worldline: "main".to_string(),
                    upserts: vec![("dir/file".to_string(), meta)],
                    deletes: vec!["old".to_string()],
                },
                CommitBatchData {
                    worldline: "branch".to_string(),
                    upserts: Vec::new(),
                    deletes: Vec::new(),
                },
            ],
            payloads: vec![
                ([7u8; 32], vec![0u8; 9000]),
                ([8u8; 32], b"short payload".to_vec()),
            ],
        };
        let encoded = super::serialize_event(&event).unwrap();
        assert_eq!(encoded, bincode::serialize(&event).unwrap());
        let decoded = super::deserialize_event(&encoded).unwrap();
        assert_eq!(super::serialize_event(&decoded).unwrap(), encoded);
    }

    #[test]
    fn streamed_v2_frame_bytes_match_contiguous_bincode_encoding() {
        use crate::types::Event;
        let temp = tempfile::tempdir().unwrap();
        let path = journal2_path(temp.path(), 8);
        let event = Event::CommitGroupV2 {
            tx: 11,
            batches: Vec::new(),
            payloads: vec![([3u8; 32], vec![7u8; 513]), ([4u8; 32], b"abc".to_vec())],
        };
        let mut writer = super::JournalWriter::open(8, path.clone()).unwrap();
        writer.append(&event).unwrap();
        writer.sync().unwrap();
        drop(writer);

        let payload = bincode::serialize(&event).unwrap();
        let mut crc = super::CrcHasher::new();
        crc.update(&payload);
        let mut expected = Vec::with_capacity(payload.len() + 8);
        expected.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        expected.extend_from_slice(&crc.finalize().to_le_bytes());
        expected.extend_from_slice(&payload);
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn v2_events_round_trip_through_journal2_frames() {
        use crate::types::Event;
        let temp = tempfile::tempdir().unwrap();
        let path = journal2_path(temp.path(), 7);
        let mut writer = super::JournalWriter::open(7, path.clone()).unwrap();
        assert!(writer.is_journal2());
        writer
            .append(&Event::Backfill {
                tx: 3,
                through_tx: 3,
            })
            .unwrap();
        writer
            .append(&Event::CommitGroupV2 {
                tx: 4,
                batches: Vec::new(),
                payloads: vec![([9u8; 32], vec![1, 2, 3, 4])],
            })
            .unwrap();
        writer.sync().unwrap();

        let mut seen = Vec::new();
        for_each_journal_event(&path, &mut |event| seen.push(event)).unwrap();
        assert_eq!(seen.len(), 2);
        match &seen[0] {
            Event::Backfill { tx, through_tx } => assert_eq!((*tx, *through_tx), (3, 3)),
            other => panic!("expected backfill marker, got {other:?}"),
        }
        match &seen[1] {
            Event::CommitGroupV2 {
                tx,
                batches,
                payloads,
            } => {
                assert_eq!(*tx, 4);
                assert!(batches.is_empty());
                assert_eq!(payloads, &vec![([9u8; 32], vec![1, 2, 3, 4])]);
            }
            other => panic!("expected WAL commit, got {other:?}"),
        }
    }

    #[test]
    fn v1_view_refuses_when_anchor_records_a_wal_segment() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        std::fs::write(journal_path(dir, 1), b"").unwrap();
        std::fs::write(journal2_path(dir, 2), b"").unwrap();
        super::write_journal_anchor(dir, 2).unwrap();

        // An old binary only scans `.journal` names: it sees newest 1 under
        // an anchor of 2 and must refuse instead of replaying a short head.
        let v1 = super::journal_segments(dir).unwrap();
        let error = super::verify_journal_anchor(dir, &v1).unwrap_err();
        assert!(
            format!("{error}").contains("refusing silent replay"),
            "{error}"
        );

        // The N8 combined view is complete and verifies.
        let combined = combined_journal_segments(dir).unwrap();
        super::verify_journal_anchor(dir, &combined).unwrap();
    }

    #[test]
    fn combined_scan_rejects_duplicate_segment_id_across_streams() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        std::fs::write(journal_path(dir, 4), b"").unwrap();
        std::fs::write(journal2_path(dir, 4), b"").unwrap();
        let error = combined_journal_segments(dir).unwrap_err();
        assert!(
            format!("{error}").contains("duplicate journal segment id 4"),
            "{error}"
        );
    }
}
