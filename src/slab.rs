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

/// HChaCha20 as used by the XChaCha20 construction. OpenSSL provides a
/// fast constant-time ChaCha20-Poly1305 implementation but not the
/// extended-nonce wrapper, so derive the subkey exactly as XChaCha20
/// specifies and use OpenSSL for the hot data path.
fn hchacha20(key: &[u8; 32], input: &[u8; 16]) -> [u8; 32] {
    fn quarter_round(a: usize, b: usize, c: usize, d: usize, state: &mut [u32; 16]) {
        state[a] = state[a].wrapping_add(state[b]);
        state[d] ^= state[a];
        state[d] = state[d].rotate_left(16);
        state[c] = state[c].wrapping_add(state[d]);
        state[b] ^= state[c];
        state[b] = state[b].rotate_left(12);
        state[a] = state[a].wrapping_add(state[b]);
        state[d] ^= state[a];
        state[d] = state[d].rotate_left(8);
        state[c] = state[c].wrapping_add(state[d]);
        state[b] ^= state[c];
        state[b] = state[b].rotate_left(7);
    }

    let mut state = [0u32; 16];
    // The constants are the four little-endian words of "expand 32-byte k".
    state[0] = u32::from_le_bytes(*b"expa");
    state[1] = u32::from_le_bytes(*b"nd 3");
    state[2] = u32::from_le_bytes(*b"2-by");
    state[3] = u32::from_le_bytes(*b"te k");
    for (word, chunk) in state[4..12].iter_mut().zip(key.chunks_exact(4)) {
        *word = u32::from_le_bytes(chunk.try_into().expect("slice len"));
    }
    for (word, chunk) in state[12..16].iter_mut().zip(input.chunks_exact(4)) {
        *word = u32::from_le_bytes(chunk.try_into().expect("slice len"));
    }
    for _ in 0..10 {
        quarter_round(0, 4, 8, 12, &mut state);
        quarter_round(1, 5, 9, 13, &mut state);
        quarter_round(2, 6, 10, 14, &mut state);
        quarter_round(3, 7, 11, 15, &mut state);
        quarter_round(0, 5, 10, 15, &mut state);
        quarter_round(1, 6, 11, 12, &mut state);
        quarter_round(2, 7, 8, 13, &mut state);
        quarter_round(3, 4, 9, 14, &mut state);
    }
    let mut output = [0u8; 32];
    for (chunk, word) in output[..16].chunks_exact_mut(4).zip(&state[..4]) {
        chunk.copy_from_slice(&word.to_le_bytes());
    }
    for (chunk, word) in output[16..].chunks_exact_mut(4).zip(&state[12..]) {
        chunk.copy_from_slice(&word.to_le_bytes());
    }
    output
}

fn xchacha20_openssl_parts(key: &[u8; 32], nonce: &[u8; 24]) -> ([u8; 32], [u8; 12]) {
    let subkey = hchacha20(key, nonce[..16].try_into().expect("slice len"));
    let mut iv = [0u8; 12];
    iv[4..].copy_from_slice(&nonce[16..]);
    (subkey, iv)
}

thread_local! {
    // EVP context creation dominates small-chunk encryption on OpenSSL 3
    // (roughly matching the cost of encrypting a 4 KiB chunk). Contexts are
    // stateful, so cache one per thread and explicitly reinitialize key+nonce
    // for every chunk. Rayon workers therefore each build at most one context
    // per batch rather than one per chunk.
    static XCHACHA_ENCRYPT_CTX: std::cell::RefCell<Option<openssl::cipher_ctx::CipherCtx>> =
        const { std::cell::RefCell::new(None) };
    static XCHACHA_DECRYPT_CTX: std::cell::RefCell<Option<openssl::cipher_ctx::CipherCtx>> =
        const { std::cell::RefCell::new(None) };
}

fn openssl_chunk_error(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

/// XChaCha20-Poly1305 requires nonce uniqueness, not nonce secrecy or
/// randomness. Generate one 96-bit process-local random identity, mix in the
/// live pid (so forked writers cannot continue the same sequence), and use a
/// process-wide atomic counter for the low 64 bits. Two writers that share one
/// volume key therefore have the same collision resistance as random nonces
/// across processes, while a single writer pays one getrandom syscall per
/// process instead of one per chunk.
static NONCE_PROCESS_RANDOM: std::sync::OnceLock<std::result::Result<[u8; 12], std::io::Error>> =
    std::sync::OnceLock::new();
static NONCE_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn next_xchacha_nonce() -> Result<[u8; 24]> {
    let process_random = NONCE_PROCESS_RANDOM.get_or_init(|| {
        let mut random = [0u8; 12];
        let mut filled = 0usize;
        while filled < random.len() {
            match rustix::rand::getrandom(
                &mut random[filled..],
                rustix::rand::GetRandomFlags::empty(),
            ) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "getrandom returned no nonce bytes",
                    ));
                }
                Ok(count) => filled += count,
                Err(error) => return Err(std::io::Error::from(error)),
            }
        }
        Ok(random)
    });
    let process_random = process_random
        .as_ref()
        .map_err(|error| Error::Io(std::io::Error::new(error.kind(), error.to_string())))?;
    let mut nonce = [0u8; 24];
    nonce[..12].copy_from_slice(process_random);
    nonce[12..16].copy_from_slice(&std::process::id().to_le_bytes());
    nonce[16..].copy_from_slice(
        &NONCE_COUNTER
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .to_le_bytes(),
    );
    Ok(nonce)
}

fn evp_len(len: usize) -> Result<std::ffi::c_int> {
    std::ffi::c_int::try_from(len)
        .map_err(|_| openssl_chunk_error("chunk too large for OpenSSL EVP"))
}

/// Write one encryption update into raw spare vector capacity. Keeping this
/// behind raw pointers avoids the otherwise redundant zero-initialisation of
/// every ciphertext byte before OpenSSL immediately overwrites it.
fn evp_encrypt_update_raw(
    ctx: &mut openssl::cipher_ctx::CipherCtx,
    input: &[u8],
    output: *mut u8,
) -> Result<usize> {
    use foreign_types::ForeignType;
    let mut written = 0 as std::ffi::c_int;
    let input_len = evp_len(input.len())?;
    // SAFETY: `output` must point at writable capacity large enough for this
    // input plus the cipher's update slack (the caller reserves that space).
    // OpenSSL writes through the raw pointer before the Vec length is
    // advanced; no Rust reference to uninitialised bytes is created.
    let rc = unsafe {
        openssl_sys::EVP_EncryptUpdate(
            ctx.as_ptr(),
            output,
            &mut written,
            input.as_ptr(),
            input_len,
        )
    };
    if rc != 1 || written < 0 || written as usize > input.len() {
        return Err(openssl_chunk_error("chunk encryption failed"));
    }
    Ok(written as usize)
}

fn evp_encrypt_final_raw(
    ctx: &mut openssl::cipher_ctx::CipherCtx,
    output: *mut u8,
) -> Result<usize> {
    use foreign_types::ForeignType;
    let mut written = 0 as std::ffi::c_int;
    // SAFETY: same output-capacity contract as `evp_encrypt_update_raw`;
    // finalization writes at most one cipher block for this AEAD.
    let rc = unsafe { openssl_sys::EVP_EncryptFinal_ex(ctx.as_ptr(), output, &mut written) };
    if rc != 1 || written < 0 {
        return Err(openssl_chunk_error("chunk encryption failed"));
    }
    Ok(written as usize)
}

fn evp_decrypt_update_raw(
    ctx: &mut openssl::cipher_ctx::CipherCtx,
    input: &[u8],
    output: *mut u8,
) -> Result<usize> {
    use foreign_types::ForeignType;
    let mut written = 0 as std::ffi::c_int;
    let input_len = evp_len(input.len())?;
    // SAFETY: `output` must point at writable capacity large enough for this
    // ciphertext plus the cipher's update slack. Authentication failure is
    // reported before the Vec length is advanced, so plaintext written here is
    // never exposed after a tag mismatch.
    let rc = unsafe {
        openssl_sys::EVP_DecryptUpdate(
            ctx.as_ptr(),
            output,
            &mut written,
            input.as_ptr(),
            input_len,
        )
    };
    if rc != 1 || written < 0 || written as usize > input.len() {
        return Err(openssl_chunk_error("chunk authentication failed"));
    }
    Ok(written as usize)
}

fn evp_decrypt_final_raw(
    ctx: &mut openssl::cipher_ctx::CipherCtx,
    output: *mut u8,
) -> Result<usize> {
    use foreign_types::ForeignType;
    let mut written = 0 as std::ffi::c_int;
    // SAFETY: same output-capacity contract as `evp_decrypt_update_raw`; the
    // caller advances the Vec length only when this authentication-finalizing
    // call succeeds.
    let rc = unsafe { openssl_sys::EVP_DecryptFinal_ex(ctx.as_ptr(), output, &mut written) };
    if rc != 1 || written < 0 {
        return Err(openssl_chunk_error("chunk authentication failed"));
    }
    Ok(written as usize)
}

fn xchacha20_encrypt_pieces_openssl_into(
    key: &[u8; 32],
    nonce: &[u8; 24],
    plaintext_pieces: &[&[u8]],
    output: &mut Vec<u8>,
) -> Result<()> {
    let (subkey, iv) = xchacha20_openssl_parts(key, nonce);
    let plaintext_len = plaintext_pieces
        .iter()
        .try_fold(0usize, |sum, piece| sum.checked_add(piece.len()))
        .ok_or_else(|| openssl_chunk_error("chunk plaintext length overflow"))?;
    let ciphertext_start = output.len();
    let cipher = openssl::cipher::Cipher::chacha20_poly1305();
    // Reserve one cipher-block of finalize slack without zeroing it. The raw
    // EVP calls below publish initialized bytes into spare capacity; advancing
    // the Vec length only after they succeed removes a full ciphertext-sized
    // memset from every encrypted chunk.
    let required = ciphertext_start
        .checked_add(plaintext_len)
        .and_then(|len| len.checked_add(cipher.block_size()))
        .ok_or_else(|| openssl_chunk_error("chunk ciphertext length overflow"))?;
    output.reserve(required.saturating_sub(output.len()));

    XCHACHA_ENCRYPT_CTX.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_none() {
            let mut ctx = openssl::cipher_ctx::CipherCtx::new()
                .map_err(|_| openssl_chunk_error("chunk encryption unavailable"))?;
            ctx.encrypt_init(Some(cipher), None, None)
                .map_err(|_| openssl_chunk_error("chunk encryption key rejected"))?;
            *slot = Some(ctx);
        }
        let ctx = slot.as_mut().expect("initialized encryption context");
        ctx.encrypt_init(None, Some(&subkey), Some(&iv))
            .map_err(|_| openssl_chunk_error("chunk encryption key rejected"))?;
        // Match encrypt_aead's empty-AAD sequence exactly, even though an
        // empty update is a no-op for the authentication state.
        ctx.cipher_update(b"", None)
            .map_err(|_| openssl_chunk_error("chunk encryption failed"))?;
        let mut offset = ciphertext_start;
        for piece in plaintext_pieces {
            // SAFETY: `offset` starts at the existing initialized length and
            // every preceding EVP write succeeded. `reserve` above provides at
            // least plaintext_len + cipher.block_size() bytes from
            // ciphertext_start, and this stream cipher writes no more than its
            // input length during updates.
            let out = unsafe { output.as_mut_ptr().add(offset) };
            offset += evp_encrypt_update_raw(ctx, piece, out)?;
        }
        // SAFETY: one cipher block of finalization slack remains inside the
        // reserved capacity after all update bytes.
        let finalized = evp_encrypt_final_raw(ctx, unsafe { output.as_mut_ptr().add(offset) })?;
        if finalized > cipher.block_size() {
            return Err(openssl_chunk_error(
                "chunk encryption finalization overflow",
            ));
        }
        let mut tag = [0u8; 16];
        ctx.tag(&mut tag)
            .map_err(|_| openssl_chunk_error("chunk encryption failed"))?;
        // SAFETY: the prefix up to ciphertext_start was already initialized,
        // and OpenSSL has written exactly offset + finalized - ciphertext_start
        // bytes into the contiguous spare capacity following it.
        unsafe { output.set_len(offset + finalized) };
        output.extend_from_slice(&tag);
        Ok(())
    })
}

#[cfg(test)]
fn xchacha20_encrypt_openssl(
    key: &[u8; 32],
    nonce: &[u8; 24],
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    let mut output = Vec::with_capacity(plaintext.len() + 16);
    xchacha20_encrypt_pieces_openssl_into(key, nonce, &[plaintext], &mut output)?;
    Ok(output)
}

fn xchacha20_decrypt_tagged_body_into(
    key: &[u8; 32],
    nonce: &[u8; 24],
    ciphertext: &[u8],
    output: &mut Vec<u8>,
    corrupt: &dyn Fn(String) -> Error,
) -> Result<bool> {
    if ciphertext.len() < PAYLOAD_PREFIX_LEN + 16 {
        return Err(corrupt(
            "encrypted tagged payload shorter than prefix".into(),
        ));
    }
    let (subkey, iv) = xchacha20_openssl_parts(key, nonce);
    let body_len = ciphertext.len() - PAYLOAD_PREFIX_LEN - 16;
    let cipher = openssl::cipher::Cipher::chacha20_poly1305();
    let mut header = [0u8; PAYLOAD_PREFIX_LEN];
    let mut body = Vec::new();

    XCHACHA_DECRYPT_CTX.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_none() {
            let mut ctx = openssl::cipher_ctx::CipherCtx::new()
                .map_err(|_| openssl_chunk_error("chunk decryption unavailable"))?;
            ctx.decrypt_init(Some(cipher), None, None)
                .map_err(|_| openssl_chunk_error("chunk decryption key rejected"))?;
            *slot = Some(ctx);
        }
        let ctx = slot.as_mut().expect("initialized decryption context");
        if ctx
            .decrypt_init(None, Some(&subkey), Some(&iv))
            .and_then(|_| ctx.cipher_update(b"", None))
            .is_err()
        {
            return Ok(false);
        }
        let header_written = match evp_decrypt_update_raw(
            ctx,
            &ciphertext[..PAYLOAD_PREFIX_LEN],
            header.as_mut_ptr(),
        ) {
            Ok(written) => written,
            Err(_) => return Ok(false),
        };
        if header_written != PAYLOAD_PREFIX_LEN {
            return Ok(false);
        }

        let direct_raw = header[0] == TAG_RAW;
        let body_ptr = if direct_raw {
            let capacity = body_len
                .checked_add(cipher.block_size())
                .ok_or_else(|| corrupt("chunk plaintext length overflow".into()))?;
            output.reserve(capacity);
            // SAFETY: reserve provides capacity for body_len plus finalization
            // slack; the Vec length is advanced only after AEAD finalization.
            unsafe { output.as_mut_ptr().add(output.len()) }
        } else {
            let capacity = body_len
                .checked_add(cipher.block_size())
                .ok_or_else(|| corrupt("chunk plaintext length overflow".into()))?;
            body.reserve(capacity);
            body.as_mut_ptr()
        };
        let body_written = match evp_decrypt_update_raw(
            ctx,
            &ciphertext[PAYLOAD_PREFIX_LEN..PAYLOAD_PREFIX_LEN + body_len],
            body_ptr,
        ) {
            Ok(written) => written,
            Err(_) => return Ok(false),
        };
        if ctx
            .set_tag(&ciphertext[PAYLOAD_PREFIX_LEN + body_len..])
            .is_err()
        {
            return Ok(false);
        }
        // SAFETY: the selected destination has one cipher block of
        // finalization slack after the bytes written by update.
        let finalized = match evp_decrypt_final_raw(ctx, unsafe { body_ptr.add(body_written) }) {
            Ok(written) => written,
            Err(_) => return Ok(false),
        };
        if finalized > cipher.block_size() {
            return Err(corrupt("chunk decryption finalization overflow".into()));
        }
        let plaintext_len = body_written + finalized;
        if direct_raw {
            let logical_len =
                u32::from_le_bytes(header[1..PAYLOAD_PREFIX_LEN].try_into().expect("slice len"))
                    as usize;
            if logical_len > MAX_CHUNK_SIZE {
                return Err(corrupt(format!(
                    "logical chunk length {logical_len} exceeds maximum {MAX_CHUNK_SIZE}"
                )));
            }
            if plaintext_len != logical_len {
                return Err(corrupt(format!(
                    "raw payload length {plaintext_len} != logical length {logical_len}"
                )));
            }
            // SAFETY: AEAD finalization succeeded and OpenSSL initialized
            // exactly plaintext_len bytes at the previous output length.
            unsafe { output.set_len(output.len() + plaintext_len) };
            return Ok(true);
        }
        // SAFETY: authentication succeeded and OpenSSL initialized exactly
        // plaintext_len contiguous body bytes from the temporary Vec start.
        unsafe { body.set_len(plaintext_len) };
        decode_tagged_body_parts_into(
            header[0],
            u32::from_le_bytes(header[1..PAYLOAD_PREFIX_LEN].try_into().expect("slice len"))
                as usize,
            &body,
            output,
            corrupt,
        )?;
        Ok(true)
    })
}

fn xchacha20_decrypt_openssl(
    key: &[u8; 32],
    nonce: &[u8; 24],
    ciphertext: &[u8],
) -> Result<Vec<u8>> {
    if ciphertext.len() < 16 {
        return Err(Error::InvalidInput(
            "encrypted chunk shorter than tag".into(),
        ));
    }
    let (subkey, iv) = xchacha20_openssl_parts(key, nonce);
    let body_len = ciphertext.len() - 16;
    let cipher = openssl::cipher::Cipher::chacha20_poly1305();
    let capacity = body_len
        .checked_add(cipher.block_size())
        .ok_or_else(|| openssl_chunk_error("chunk plaintext length overflow"))?;
    let mut output = Vec::with_capacity(capacity);

    XCHACHA_DECRYPT_CTX.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_none() {
            let mut ctx = openssl::cipher_ctx::CipherCtx::new()
                .map_err(|_| openssl_chunk_error("chunk decryption unavailable"))?;
            ctx.decrypt_init(Some(cipher), None, None)
                .map_err(|_| openssl_chunk_error("chunk decryption key rejected"))?;
            *slot = Some(ctx);
        }
        let ctx = slot.as_mut().expect("initialized decryption context");
        ctx.decrypt_init(None, Some(&subkey), Some(&iv))
            .map_err(|_| openssl_chunk_error("chunk decryption key rejected"))?;
        ctx.cipher_update(b"", None)
            .map_err(|_| openssl_chunk_error("chunk authentication failed"))?;
        // SAFETY: output has body_len + cipher.block_size() bytes of spare
        // capacity. The plaintext length is not exposed unless tag-verifying
        // finalization below succeeds.
        let written = evp_decrypt_update_raw(ctx, &ciphertext[..body_len], output.as_mut_ptr())?;
        ctx.set_tag(&ciphertext[body_len..])
            .map_err(|_| openssl_chunk_error("chunk authentication failed"))?;
        // SAFETY: one cipher block of finalization slack remains after the
        // bytes written by update.
        let finalized = evp_decrypt_final_raw(ctx, unsafe { output.as_mut_ptr().add(written) })?;
        if finalized > cipher.block_size() {
            return Err(openssl_chunk_error(
                "chunk decryption finalization overflow",
            ));
        }
        // SAFETY: authentication succeeded and OpenSSL initialized exactly
        // written + finalized contiguous plaintext bytes from output's start.
        unsafe { output.set_len(written + finalized) };
        Ok(output)
    })
}

pub(crate) static ENCODE_PROBE_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static ENCODE_FULL_COMPRESS_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static ENCODE_RANDOM_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static ENCODE_CRYPT_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static ENCODE_SETUP_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static ENCODE_TOTAL_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static ENCODE_CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn encode_timing_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("BANYAN_TIMING").is_some())
}

pub(crate) fn encode_timing_snapshot() -> (u64, u64, u64, u64, u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        ENCODE_PROBE_NANOS.load(Relaxed),
        ENCODE_FULL_COMPRESS_NANOS.load(Relaxed),
        ENCODE_RANDOM_NANOS.load(Relaxed),
        ENCODE_CRYPT_NANOS.load(Relaxed),
        ENCODE_SETUP_NANOS.load(Relaxed),
        ENCODE_TOTAL_NANOS.load(Relaxed),
        ENCODE_CALLS.load(Relaxed),
    )
}

fn add_encode_timing(counter: &std::sync::atomic::AtomicU64, start: Option<std::time::Instant>) {
    if let Some(start) = start {
        counter.fetch_add(
            start.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

/// Decide whether a full LZ4 attempt is likely to pay off from the first
/// 512 bytes. A byte-frequency entropy estimate is much cheaper than a second
/// compression implementation: high-entropy ciphertext-like input makes LZ4
/// scan the whole chunk only to discard the result, while the text and
/// structured data that dominate agent workspaces have much lower order-zero
/// entropy. This is only a heuristic; false negatives store a chunk raw and
/// false positives cost one compression attempt, never correctness.
fn worth_attempting_full_compression(data: &[u8]) -> bool {
    if data.len() < MIN_COMPRESS_LEN {
        return false;
    }
    const SAMPLE_LEN: usize = 512;
    if data.len() < SAMPLE_LEN {
        return true;
    }

    static ENTROPY_WEIGHTS: std::sync::OnceLock<[u32; SAMPLE_LEN + 1]> = std::sync::OnceLock::new();
    let weights = ENTROPY_WEIGHTS.get_or_init(|| {
        let mut weights = [0u32; SAMPLE_LEN + 1];
        for (count, weight) in weights.iter_mut().enumerate().skip(1) {
            // weight[count] = count * log2(SAMPLE_LEN / count), scaled by
            // 1024. Summing these weights avoids floating-point work and
            // division in every chunk probe.
            *weight =
                (count as f64 * (SAMPLE_LEN as f64 / count as f64).log2() * 1024.0).round() as u32;
        }
        weights
    });

    let mut counts = [0u16; 256];
    for byte in &data[..SAMPLE_LEN] {
        counts[usize::from(*byte)] += 1;
    }
    let entropy_scaled = counts
        .iter()
        .map(|count| weights[usize::from(*count)])
        .sum::<u32>();
    // Skip compression above 7 bits/byte of order-zero entropy. Truly random
    // 512-byte samples measure around 7.5 bits/byte; ordinary text and JSON
    // are typically below 6, so this leaves substantial margin for structured
    // compressible input while eliminating the worst wasted LZ4 scans.
    entropy_scaled <= 7 * SAMPLE_LEN as u32 * 1024
}

/// Encode one logical chunk as a version-2 tagged payload: codec byte,
/// 4-byte little-endian logical length, then raw bytes (tag 0) or an
/// LZ4 block (tag 1) when compression shrinks the data. When `enc_key`
/// is present the whole tagged payload is additionally wrapped in
/// XChaCha20-Poly1305 under a fresh random nonce (tag 2).
pub(crate) fn encode_chunk_payload(data: &[u8], enc_key: Option<&[u8; 32]>) -> Result<Vec<u8>> {
    // Compress when the entropy probe says the input is likely structured.
    // For encrypted chunks the codec header and body are then encrypted as
    // two separate input pieces, so incompressible plaintext never needs a
    // payload-sized copy before encryption. The emitted tagged byte format
    // is unchanged.
    let encrypted = enc_key.is_some();
    let outer_prefix = if encrypted { ENCRYPTED_PREFIX_LEN } else { 0 };
    let plaintext_start = outer_prefix;
    let body_start = plaintext_start + PAYLOAD_PREFIX_LEN;
    let timing = encode_timing_enabled();
    if timing {
        ENCODE_CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let total_start = timing.then(std::time::Instant::now);
    let probe_start = timing.then(std::time::Instant::now);
    let attempt_compression = worth_attempting_full_compression(data);
    add_encode_timing(&ENCODE_PROBE_NANOS, probe_start);

    let compress_start = timing.then(std::time::Instant::now);
    let compressed_storage = attempt_compression.then(|| lz4_flex::block::compress(data));
    add_encode_timing(&ENCODE_FULL_COMPRESS_NANOS, compress_start);
    let compressed_len = compressed_storage.as_ref().map_or(0, Vec::len);
    let use_compression = compressed_len != 0 && compressed_len + PAYLOAD_PREFIX_LEN < data.len();

    if let Some(key) = enc_key {
        let random_start = timing.then(std::time::Instant::now);
        let nonce = next_xchacha_nonce()?;
        add_encode_timing(&ENCODE_RANDOM_NANOS, random_start);
        let codec = if use_compression { TAG_LZ4 } else { TAG_RAW };
        let body_len = if use_compression {
            compressed_len
        } else {
            data.len()
        };
        let plaintext_len = PAYLOAD_PREFIX_LEN + body_len;
        let setup_start = timing.then(std::time::Instant::now);
        let mut payload = Vec::with_capacity(ENCRYPTED_PREFIX_LEN + plaintext_len + 16);
        payload.push(TAG_ENCRYPTED);
        payload.extend_from_slice(&(data.len() as u32).to_le_bytes());
        payload.extend_from_slice(&nonce);
        let mut codec_header = [0u8; PAYLOAD_PREFIX_LEN];
        codec_header[0] = codec;
        codec_header[1..].copy_from_slice(&(data.len() as u32).to_le_bytes());
        let body = if use_compression {
            compressed_storage
                .as_ref()
                .expect("compression selected")
                .as_slice()
        } else {
            data
        };
        add_encode_timing(&ENCODE_SETUP_NANOS, setup_start);
        let crypt_start = timing.then(std::time::Instant::now);
        xchacha20_encrypt_pieces_openssl_into(key, &nonce, &[&codec_header, body], &mut payload)?;
        add_encode_timing(&ENCODE_CRYPT_NANOS, crypt_start);
        add_encode_timing(&ENCODE_TOTAL_NANOS, total_start);
        return Ok(payload);
    }

    let body: &[u8] = if use_compression {
        compressed_storage
            .as_ref()
            .expect("compression selected")
            .as_slice()
    } else {
        data
    };
    let mut payload = Vec::with_capacity(body_start + body.len());
    payload.resize(body_start, 0);
    payload[plaintext_start] = if use_compression { TAG_LZ4 } else { TAG_RAW };
    payload[plaintext_start + 1..plaintext_start + PAYLOAD_PREFIX_LEN]
        .copy_from_slice(&(data.len() as u32).to_le_bytes());
    payload.extend_from_slice(body);
    add_encode_timing(&ENCODE_TOTAL_NANOS, total_start);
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
        let nonce: [u8; 24] = stored[5..ENCRYPTED_PREFIX_LEN]
            .try_into()
            .expect("slice len");
        for key in enc_keys {
            if let Ok(inner) =
                xchacha20_decrypt_openssl(key, &nonce, &stored[ENCRYPTED_PREFIX_LEN..])
            {
                return decode_tagged_body(&inner, slab_id, offset);
            }
        }
        return Err(corrupt("chunk authentication failed".into()));
    }
    decode_tagged_body(stored, slab_id, offset)
}

pub(crate) fn decode_chunk_payload_into(
    stored: &[u8],
    slab_id: u64,
    offset: u64,
    enc_keys: &[[u8; 32]],
    output: &mut Vec<u8>,
) -> Result<()> {
    // Defense in depth: no failed decode (auth, structural, or codec) may
    // leave partial bytes in the caller's buffer, regardless of which
    // per-key attempt appended them.
    let start_len = output.len();
    let result = decode_chunk_payload_into_inner(stored, slab_id, offset, enc_keys, output);
    if result.is_err() {
        output.truncate(start_len);
    }
    result
}

fn decode_chunk_payload_into_inner(
    stored: &[u8],
    slab_id: u64,
    offset: u64,
    enc_keys: &[[u8; 32]],
    output: &mut Vec<u8>,
) -> Result<()> {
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
        let nonce: [u8; 24] = stored[5..ENCRYPTED_PREFIX_LEN]
            .try_into()
            .expect("slice len");
        for key in enc_keys {
            match xchacha20_decrypt_tagged_body_into(
                key,
                &nonce,
                &stored[ENCRYPTED_PREFIX_LEN..],
                output,
                &corrupt,
            )? {
                true => return Ok(()),
                false => continue,
            }
        }
        return Err(corrupt("chunk authentication failed".into()));
    }
    decode_tagged_body_into(stored, output, &corrupt)
}

fn decode_tagged_body_into(
    stored: &[u8],
    output: &mut Vec<u8>,
    corrupt: &dyn Fn(String) -> Error,
) -> Result<()> {
    if stored.len() < PAYLOAD_PREFIX_LEN {
        return Err(corrupt("tagged payload shorter than prefix".into()));
    }
    decode_tagged_body_parts_into(
        stored[0],
        u32::from_le_bytes(stored[1..PAYLOAD_PREFIX_LEN].try_into().expect("slice len")) as usize,
        &stored[PAYLOAD_PREFIX_LEN..],
        output,
        corrupt,
    )
}

fn decode_tagged_body_parts_into(
    codec: u8,
    logical_len: usize,
    body: &[u8],
    output: &mut Vec<u8>,
    corrupt: &dyn Fn(String) -> Error,
) -> Result<()> {
    if logical_len > MAX_CHUNK_SIZE {
        return Err(corrupt(format!(
            "logical chunk length {logical_len} exceeds maximum {MAX_CHUNK_SIZE}"
        )));
    }
    match codec {
        TAG_RAW => {
            if body.len() != logical_len {
                return Err(corrupt(format!(
                    "raw payload length {} != logical length {logical_len}",
                    body.len()
                )));
            }
            output.extend_from_slice(body);
            Ok(())
        }
        TAG_LZ4 => {
            let decoded = lz4_flex::block::decompress(body, logical_len)
                .map_err(|err| corrupt(format!("lz4 decompress failed: {err}")))?;
            if decoded.len() != logical_len {
                return Err(corrupt(format!(
                    "lz4 output length {} != logical length {logical_len}",
                    decoded.len()
                )));
            }
            output.extend_from_slice(&decoded);
            Ok(())
        }
        tag => Err(corrupt(format!("unknown chunk codec tag {tag}"))),
    }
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
    fn openssl_xchacha20_matches_rustcrypto_exactly() {
        use chacha20poly1305::aead::{Aead, KeyInit};
        let key = [7u8; 32];
        let nonce = [
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
        ];
        let plaintext = b"xchacha20 interoperability plaintext; compressibility is irrelevant";
        let cipher = chacha20poly1305::XChaCha20Poly1305::new_from_slice(&key).unwrap();
        let expected = cipher
            .encrypt(
                chacha20poly1305::XNonce::from_slice(&nonce),
                plaintext.as_slice(),
            )
            .unwrap();
        let actual = super::xchacha20_encrypt_openssl(&key, &nonce, plaintext).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            super::xchacha20_decrypt_openssl(&key, &nonce, &actual).unwrap(),
            plaintext
        );
        let mut wrong_key = key;
        wrong_key[0] ^= 1;
        assert!(super::xchacha20_decrypt_openssl(&wrong_key, &nonce, &actual).is_err());
    }

    #[test]
    fn hchacha20_matches_published_vector() {
        let key: [u8; 32] = [
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
            24, 25, 26, 27, 28, 29, 30, 31,
        ];
        let input: [u8; 16] = [
            0x00, 0x00, 0x00, 0x09, 0x00, 0x00, 0x00, 0x4a, 0x00, 0x00, 0x00, 0x00, 0x31, 0x41,
            0x59, 0x27,
        ];
        let expected: [u8; 32] = [
            0x82, 0x41, 0x3b, 0x42, 0x27, 0xb2, 0x7b, 0xfe, 0xd3, 0x0e, 0x42, 0x50, 0x8a, 0x87,
            0x7d, 0x73, 0xa0, 0xf9, 0xe4, 0xd5, 0x8a, 0x74, 0xa8, 0x53, 0xc1, 0x2e, 0xc4, 0x13,
            0x26, 0xd3, 0xec, 0xdc,
        ];
        assert_eq!(super::hchacha20(&key, &input), expected);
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
    fn reused_openssl_contexts_reset_key_nonce_and_tag_state() {
        let key_a = [7u8; 32];
        let key_b = [8u8; 32];
        let nonce_a = [3u8; 24];
        let nonce_b = [4u8; 24];
        let plaintext_a = b"first plaintext body";
        let plaintext_b = b"different second plaintext body";

        let first_a = super::xchacha20_encrypt_openssl(&key_a, &nonce_a, plaintext_a).unwrap();
        let encrypted_b = super::xchacha20_encrypt_openssl(&key_b, &nonce_b, plaintext_b).unwrap();
        let second_a = super::xchacha20_encrypt_openssl(&key_a, &nonce_a, plaintext_a).unwrap();
        assert_eq!(first_a, second_a);
        assert_ne!(first_a, encrypted_b);
        assert_eq!(
            super::xchacha20_decrypt_openssl(&key_a, &nonce_a, &second_a).unwrap(),
            plaintext_a
        );
        assert_eq!(
            super::xchacha20_decrypt_openssl(&key_b, &nonce_b, &encrypted_b).unwrap(),
            plaintext_b
        );
        assert!(super::xchacha20_decrypt_openssl(&key_a, &nonce_a, &encrypted_b).is_err());
        assert_eq!(
            super::xchacha20_decrypt_openssl(&key_b, &nonce_b, &encrypted_b).unwrap(),
            plaintext_b,
            "decryption context must reinitialize cleanly after an authentication failure"
        );
    }

    #[test]
    fn decode_chunk_payload_into_matches_and_protects_output() {
        let key = [19u8; 32];
        let mut compressible = Vec::new();
        while compressible.len() < 8192 {
            compressible.extend_from_slice(
                b"banyan direct decode coverage
",
            );
        }
        compressible.truncate(8192);
        let mut random = Vec::with_capacity(8192);
        let mut state = 0x9e3779b97f4a7c15u64;
        while random.len() < 8192 {
            state = state
                .wrapping_add(0x9e3779b97f4a7c15)
                .rotate_left(17)
                .wrapping_mul(0xbf58476d1ce4e5b9);
            random.extend_from_slice(&state.to_le_bytes());
        }
        random.truncate(8192);

        for data in [compressible, random] {
            let payload = encode_chunk_payload(&data, Some(&key)).unwrap();
            let mut out = vec![0xaau8; 17];
            super::decode_chunk_payload_into(&payload, 1, 0, &[key], &mut out).unwrap();
            assert_eq!(&out[..17], &[0xaau8; 17]);
            assert_eq!(&out[17..], data.as_slice());

            let mut corrupted = payload.clone();
            let last = corrupted.len() - 1;
            corrupted[last] ^= 1;
            let mut failed = vec![0x55u8; 23];
            assert!(
                super::decode_chunk_payload_into(&corrupted, 1, 0, &[key], &mut failed).is_err()
            );
            assert_eq!(failed, vec![0x55u8; 23]);

            // Key rotation: a wrong key must leave the prefix byte-identical
            // before the correct key appends the plaintext.
            let mut rotated = vec![0x33u8; 11];
            super::decode_chunk_payload_into(&payload, 1, 0, &[[99u8; 32], key], &mut rotated)
                .unwrap();
            assert_eq!(&rotated[..11], &[0x33u8; 11]);
            assert_eq!(&rotated[11..], data.as_slice());
        }
    }

    #[test]
    fn compression_probe_keeps_compressible_data_compressed() {
        let mut data = Vec::new();
        while data.len() < 4096 {
            data.extend_from_slice(b"banyan repeated source text block\n");
        }
        data.truncate(4096);
        let payload = encode_chunk_payload(&data, None).unwrap();
        assert_eq!(payload[0], super::TAG_LZ4);
        assert!(payload.len() < data.len());
        assert_eq!(decode_chunk_payload(&payload, 1, 0, &[]).unwrap(), data);
    }

    #[test]
    fn compression_probe_skips_incompressible_data() {
        let mut data = Vec::with_capacity(4096);
        let mut state = 0x9e3779b97f4a7c15u64;
        while data.len() < 4096 {
            state = state
                .wrapping_add(0x9e3779b97f4a7c15)
                .rotate_left(17)
                .wrapping_mul(0xbf58476d1ce4e5b9);
            data.extend_from_slice(&state.to_le_bytes());
        }
        data.truncate(4096);
        let payload = encode_chunk_payload(&data, None).unwrap();
        assert_eq!(payload[0], super::TAG_RAW);
        assert_eq!(decode_chunk_payload(&payload, 1, 0, &[]).unwrap(), data);
    }

    #[test]
    fn decode_rejects_absurd_logical_length() {
        let mut payload = encode_chunk_payload(b"hello chunk", None).unwrap();
        payload[1..5].copy_from_slice(&u32::MAX.to_le_bytes());
        let error = decode_chunk_payload(&payload, 1, 0, &[]).unwrap_err();
        assert!(matches!(error, crate::Error::CorruptSlab { .. }), "{error}");
    }
}
