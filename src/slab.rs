use crate::types::{Hash, MAX_CHUNK_SIZE};
use crate::uring;
use crate::{Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) const SLAB_HEADER_LEN: u64 = 16;
pub(crate) const ENTRY_HEADER_LEN: u64 = 48;
pub(crate) const MAX_SLAB_BYTES: u64 = 1024 * 1024 * 1024;

const SLAB_MAGIC: u64 = u64::from_le_bytes(*b"AFSLAB01");
const SLAB_VERSION: u64 = 1;
const ENTRY_MAGIC: u32 = u32::from_le_bytes(*b"AFC1");
/// Version 1 entries store raw chunk bytes directly (legacy volumes).
pub(crate) const ENTRY_VERSION: u32 = 1;
/// Version 2 entries store a tagged payload: 1 codec byte, 4-byte logical
/// length, then raw or LZ4-block bytes. New writes always use version 2;
/// version 1 slabs remain readable and GC rewrites them forward.
pub(crate) const ENTRY_VERSION_TAGGED: u32 = 2;

const TAG_RAW: u8 = 0;
const TAG_LZ4: u8 = 1;
/// Tag 2 wraps a complete tag-0/tag-1 payload in XChaCha20-Poly1305:
/// `[2][logical_len:4][nonce:24][ciphertext+tag]`.
pub(crate) const TAG_ENCRYPTED: u8 = 2;
const PAYLOAD_PREFIX_LEN: usize = 5;
const ENCRYPTED_PREFIX_LEN: usize = 5 + 24;
/// Chunks smaller than this are stored raw (compression cannot pay off).
const MIN_COMPRESS_LEN: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChunkRef {
    pub slab_id: u64,
    pub offset: u64,
    /// Stored payload length in the slab (for tagged entries this includes
    /// the 5-byte codec prefix and is usually smaller than logical length).
    pub len: u32,
    /// True for version-2 tagged entries; false for legacy raw entries.
    pub compressed: bool,
}

#[derive(Debug)]
pub(crate) struct SlabScan {
    pub files: BTreeMap<u64, Arc<File>>,
    pub chunks: HashMap<Hash, ChunkRef>,
    pub end_offsets: BTreeMap<u64, u64>,
}

pub(crate) fn slab_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:016x}.slab"))
}

pub(crate) fn slab_id_from_path(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(".slab")?;
    u64::from_str_radix(stem, 16).ok()
}

fn open_slab(path: &Path, read_only: bool) -> std::io::Result<File> {
    if read_only {
        // O_RDONLY so read-only opens work on read-only media.
        OpenOptions::new().read(true).open(path)
    } else {
        // Slab writes are always positioned at journal-planned offsets.
        // Opening with plain write mode is required for pwrite-style writes
        // to honor that offset; O_APPEND forces them to EOF on Linux.
        OpenOptions::new().read(true).write(true).open(path)
    }
}

pub(crate) fn create_slab(dir: &Path, id: u64) -> Result<Arc<File>> {
    let path = slab_path(dir, id);
    let existed = path.exists();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    let mut wrote_header = false;
    if file.metadata()?.len() == 0 {
        let mut header = Vec::with_capacity(SLAB_HEADER_LEN as usize);
        header.extend_from_slice(&SLAB_MAGIC.to_le_bytes());
        header.extend_from_slice(&SLAB_VERSION.to_le_bytes());
        let mut writer = &file;
        writer.write_all(&header)?;
        wrote_header = true;
    }
    if !existed || wrote_header {
        // File data durability does not necessarily include the directory entry that
        // names the file. Persist both before the slab can carry committed chunks.
        file.sync_data()?;
    }
    if !existed {
        File::open(dir)?.sync_all()?;
    }
    Ok(Arc::new(file))
}

pub(crate) fn scan_slabs(dir: &Path, read_only: bool) -> Result<SlabScan> {
    let mut ids = Vec::new();
    // `exists()` cannot distinguish "no slab dir" from "cannot stat it"
    // — scanning zero slabs when the directory is merely unreachable
    // would report committed chunks as missing silently.
    match std::fs::metadata(dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => {
            for entry in std::fs::read_dir(dir)? {
                let path = entry?.path();
                if let Some(id) = slab_id_from_path(&path) {
                    ids.push(id);
                }
            }
        }
    }
    ids.sort_unstable();

    let mut files = BTreeMap::new();
    let mut chunks = HashMap::new();
    let mut end_offsets = BTreeMap::new();

    for id in ids {
        let path = slab_path(dir, id);
        let file = open_slab(&path, read_only)?;
        let end = scan_slab_file(id, &file, &mut chunks)?;
        end_offsets.insert(id, end);
        files.insert(id, Arc::new(file));
    }

    Ok(SlabScan {
        files,
        chunks,
        end_offsets,
    })
}

fn scan_slab_file(slab_id: u64, file: &File, chunks: &mut HashMap<Hash, ChunkRef>) -> Result<u64> {
    let file_len = file.metadata()?.len();
    if file_len < SLAB_HEADER_LEN {
        return Err(Error::CorruptSlab {
            slab_id,
            offset: 0,
            reason: "missing slab header".into(),
        });
    }

    let mut header = [0u8; SLAB_HEADER_LEN as usize];
    read_exact_at(file, &mut header, 0)?;
    let magic = u64::from_le_bytes(header[0..8].try_into().expect("slice len"));
    let version = u64::from_le_bytes(header[8..16].try_into().expect("slice len"));
    if magic != SLAB_MAGIC || version != SLAB_VERSION {
        return Err(Error::CorruptSlab {
            slab_id,
            offset: 0,
            reason: format!("bad header magic/version {magic:x}/{version}"),
        });
    }

    let mut offset = SLAB_HEADER_LEN;
    while offset + ENTRY_HEADER_LEN <= file_len {
        let mut entry_header = [0u8; ENTRY_HEADER_LEN as usize];
        read_exact_at(file, &mut entry_header, offset)?;
        let magic = u32::from_le_bytes(entry_header[0..4].try_into().expect("slice len"));
        let version = u32::from_le_bytes(entry_header[4..8].try_into().expect("slice len"));
        let len = u64::from_le_bytes(entry_header[8..16].try_into().expect("slice len"));
        if magic != ENTRY_MAGIC || (version != ENTRY_VERSION && version != ENTRY_VERSION_TAGGED) {
            // A crash can leave an incomplete trailing entry. Recovery truncates it.
            break;
        }
        let compressed = version == ENTRY_VERSION_TAGGED;
        // Tagged payloads add a 5-byte prefix and LZ4 framing can expand
        // incompressible data slightly, so allow slack above the logical max.
        let max_stored = if compressed {
            MAX_CHUNK_SIZE as u64 + 64 * 1024
        } else {
            MAX_CHUNK_SIZE as u64
        };
        if len == 0 || len > max_stored {
            return Err(Error::CorruptSlab {
                slab_id,
                offset,
                reason: format!("implausible chunk length {len}"),
            });
        }
        let end = offset + ENTRY_HEADER_LEN + len;
        if end > file_len {
            // Partial append at the tail.
            break;
        }
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&entry_header[16..48]);
        chunks.entry(hash).or_insert(ChunkRef {
            slab_id,
            offset,
            len: len as u32,
            compressed,
        });
        offset = end;
    }

    Ok(offset)
}

pub(crate) fn encode_entry_header(
    hash: &Hash,
    len: u32,
    version: u32,
) -> [u8; ENTRY_HEADER_LEN as usize] {
    let mut header = [0u8; ENTRY_HEADER_LEN as usize];
    header[0..4].copy_from_slice(&ENTRY_MAGIC.to_le_bytes());
    header[4..8].copy_from_slice(&version.to_le_bytes());
    header[8..16].copy_from_slice(&(len as u64).to_le_bytes());
    header[16..48].copy_from_slice(hash);
    header
}

/// Encode one logical chunk as a version-2 tagged payload: codec byte,
/// 4-byte little-endian logical length, then raw bytes (tag 0) or an
/// LZ4 block (tag 1) when compression shrinks the data. When `enc_key`
/// is present the whole tagged payload is additionally wrapped in
/// XChaCha20-Poly1305 under a fresh random nonce (tag 2).
pub(crate) fn encode_chunk_payload(data: &[u8], enc_key: Option<&[u8; 32]>) -> Result<Vec<u8>> {
    let mut inner = Vec::with_capacity(data.len() + PAYLOAD_PREFIX_LEN);
    let compressed = if data.len() >= MIN_COMPRESS_LEN {
        lz4_flex::block::compress(data)
    } else {
        Vec::new()
    };
    if !compressed.is_empty() && compressed.len() + PAYLOAD_PREFIX_LEN < data.len() {
        inner.push(TAG_LZ4);
        inner.extend_from_slice(&(data.len() as u32).to_le_bytes());
        inner.extend_from_slice(&compressed);
    } else {
        inner.push(TAG_RAW);
        inner.extend_from_slice(&(data.len() as u32).to_le_bytes());
        inner.extend_from_slice(data);
    }
    let Some(key) = enc_key else {
        return Ok(inner);
    };
    use chacha20poly1305::aead::{Aead, KeyInit};
    let mut nonce = [0u8; 24];
    rustix::rand::getrandom(&mut nonce, rustix::rand::GetRandomFlags::empty())
        .map_err(std::io::Error::from)?;
    let cipher = chacha20poly1305::XChaCha20Poly1305::new_from_slice(key)
        .map_err(|_| Error::InvalidInput("chunk encryption key rejected".into()))?;
    let ciphertext = cipher
        .encrypt(
            chacha20poly1305::XNonce::from_slice(&nonce),
            inner.as_slice(),
        )
        .map_err(|_| Error::InvalidInput("chunk encryption failed".into()))?;
    let mut payload = Vec::with_capacity(ENCRYPTED_PREFIX_LEN + ciphertext.len());
    payload.push(TAG_ENCRYPTED);
    payload.extend_from_slice(&(data.len() as u32).to_le_bytes());
    payload.extend_from_slice(&nonce);
    payload.extend_from_slice(&ciphertext);
    Ok(payload)
}

/// Decode a version-2 tagged payload back to logical chunk bytes.
/// `enc_keys` are tried in order for tag-2 (encrypted) payloads (the
/// rotation window holds current + previous keys); empty means encrypted
/// payloads cannot be decoded.
pub(crate) fn decode_chunk_payload(
    stored: &[u8],
    slab_id: u64,
    offset: u64,
    enc_keys: &[[u8; 32]],
) -> Result<Vec<u8>> {
    let corrupt = |reason: String| Error::CorruptSlab {
        slab_id,
        offset,
        reason,
    };
    if stored.len() < PAYLOAD_PREFIX_LEN {
        return Err(corrupt("tagged payload shorter than prefix".into()));
    }
    if stored[0] == TAG_ENCRYPTED {
        if enc_keys.is_empty() {
            return Err(corrupt(
                "encrypted chunk but volume key is unavailable".into(),
            ));
        }
        if stored.len() < ENCRYPTED_PREFIX_LEN {
            return Err(corrupt("encrypted payload shorter than nonce".into()));
        }
        use chacha20poly1305::aead::{Aead, KeyInit};
        let nonce: [u8; 24] = stored[5..ENCRYPTED_PREFIX_LEN]
            .try_into()
            .expect("slice len");
        let mut last_error = None;
        for key in enc_keys {
            let cipher = chacha20poly1305::XChaCha20Poly1305::new_from_slice(key)
                .map_err(|_| corrupt("chunk encryption key rejected".into()))?;
            match cipher.decrypt(
                chacha20poly1305::XNonce::from_slice(&nonce),
                &stored[ENCRYPTED_PREFIX_LEN..],
            ) {
                Ok(inner) => return decode_tagged_body(&inner, slab_id, offset),
                Err(error) => last_error = Some(error),
            }
        }
        let _ = last_error;
        return Err(corrupt("chunk authentication failed".into()));
    }
    decode_tagged_body(stored, slab_id, offset)
}

fn decode_tagged_body(stored: &[u8], slab_id: u64, offset: u64) -> Result<Vec<u8>> {
    let corrupt = |reason: String| Error::CorruptSlab {
        slab_id,
        offset,
        reason,
    };
    if stored.len() < PAYLOAD_PREFIX_LEN {
        return Err(corrupt("tagged payload shorter than prefix".into()));
    }
    let logical_len = u32::from_le_bytes(stored[1..5].try_into().expect("slice len")) as usize;
    // Logical chunk lengths are bounded by the chunker; anything larger is
    // corruption, and must not drive decompression allocation sizes.
    if logical_len > MAX_CHUNK_SIZE {
        return Err(corrupt(format!(
            "logical chunk length {logical_len} exceeds maximum {MAX_CHUNK_SIZE}"
        )));
    }
    match stored[0] {
        TAG_RAW => {
            let body = &stored[PAYLOAD_PREFIX_LEN..];
            if body.len() != logical_len {
                return Err(corrupt(format!(
                    "raw payload length {} != logical length {logical_len}",
                    body.len()
                )));
            }
            Ok(body.to_vec())
        }
        TAG_LZ4 => {
            let decoded = lz4_flex::block::decompress(&stored[PAYLOAD_PREFIX_LEN..], logical_len)
                .map_err(|err| corrupt(format!("lz4 decompress failed: {err}")))?;
            if decoded.len() != logical_len {
                return Err(corrupt(format!(
                    "lz4 output length {} != logical length {logical_len}",
                    decoded.len()
                )));
            }
            Ok(decoded)
        }
        tag => Err(corrupt(format!("unknown chunk codec tag {tag}"))),
    }
}

pub(crate) fn append_vectored_at(
    file: &File,
    pieces: &[&[u8]],
    offset: u64,
) -> std::io::Result<()> {
    if uring::writev_at(file, pieces, offset)? {
        return Ok(());
    }
    write_vectored_at_portable(file, pieces, offset)
}

fn write_vectored_at_portable(
    file: &File,
    pieces: &[&[u8]],
    mut offset: u64,
) -> std::io::Result<()> {
    // Stable Rust does not yet expose positioned vectored writes. The
    // portable path is therefore a sequence of positioned writes; io_uring
    // supplies the vectored fast path where available. Honoring the caller's
    // offset is correctness-critical: uncommitted trailing bytes may exist
    // beyond the journal-planned write position.
    for piece in pieces {
        let mut written = 0usize;
        while written < piece.len() {
            let n = file.write_at(&piece[written..], offset)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "short positioned slab write",
                ));
            }
            written += n;
            offset += n as u64;
        }
    }
    Ok(())
}

pub(crate) fn read_exact_at(file: &File, buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    let mut done = 0usize;
    while done < buf.len() {
        let read = file.read_at(&mut buf[done..], offset)?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "short slab read",
            ));
        }
        done += read;
        offset += read as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_vectored_write_honors_position_instead_of_appending() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("positioned.slab");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .unwrap();
        file.set_len(128).unwrap();
        write_vectored_at_portable(&file, &[b"head".as_slice(), b"payload".as_slice()], 16)
            .unwrap();
        write_vectored_at_portable(&file, &[b"tail".as_slice()], 96).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(&bytes[16..27], b"headpayload");
        assert_eq!(&bytes[96..100], b"tail");
        assert_eq!(&bytes[27..96], &[0u8; 69]);
    }

    #[test]
    fn scan_accepts_v1_raw_and_v2_tagged_entries() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        create_slab(dir, 1).unwrap();
        let path = slab_path(dir, 1);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();

        // v1 entry: raw bytes directly after a version-1 header.
        let v1_hash = *blake3::hash(b"legacy-chunk").as_bytes();
        let v1_header = encode_entry_header(&v1_hash, 12, ENTRY_VERSION);
        file.write_all(&v1_header).unwrap();
        file.write_all(b"legacy-chunk").unwrap();

        // v2 entry: tagged payload (raw codec, no encryption key).
        let v2_data = b"modern-chunk-bytes";
        let v2_hash = *blake3::hash(v2_data).as_bytes();
        let payload = encode_chunk_payload(v2_data, None).unwrap();
        let v2_header = encode_entry_header(&v2_hash, payload.len() as u32, ENTRY_VERSION_TAGGED);
        file.write_all(&v2_header).unwrap();
        file.write_all(&payload).unwrap();
        drop(file);

        let scan = scan_slabs(dir, false).unwrap();
        let v1_ref = scan.chunks.get(&v1_hash).expect("v1 chunk indexed");
        assert!(!v1_ref.compressed);
        assert_eq!(v1_ref.len, 12);
        let v2_ref = scan.chunks.get(&v2_hash).expect("v2 chunk indexed");
        assert!(v2_ref.compressed);
        assert_eq!(v2_ref.len as usize, payload.len());
        assert_eq!(
            decode_chunk_payload(&payload, 1, v2_ref.offset, &[]).unwrap(),
            v2_data
        );
    }

    #[test]
    fn decode_rejects_absurd_logical_length() {
        let mut payload = encode_chunk_payload(b"hello chunk", None).unwrap();
        payload[1..5].copy_from_slice(&u32::MAX.to_le_bytes());
        let error = decode_chunk_payload(&payload, 1, 0, &[]).unwrap_err();
        assert!(matches!(error, crate::Error::CorruptSlab { .. }), "{error}");
    }
}
