use serde::{Deserialize, Serialize};
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{
    DagOp, DagReport, Error, FileInfo, MergePreference, MergeReport, QueryFilter, QueryHit, Result,
    Volume, WriteFile, WriteOptions,
};

/// Where the volume's master capability/encryption key is stored.
///
/// `InVolume` preserves the original `<volume>/capability.key` behavior.
/// `External` reads the same CRC-protected key encoding from an operator-owned
/// file and binds it to the non-secret fingerprint in `<volume>/key.meta`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum KeySource {
    #[default]
    InVolume,
    External(std::path::PathBuf),
}

/// Open/create options for volume key management.
#[derive(Clone, Debug, Default)]
pub struct VolumeOpenOptions {
    pub key_source: KeySource,
}

impl VolumeOpenOptions {
    pub fn external_key_file(path: impl Into<std::path::PathBuf>) -> Self {
        Self {
            key_source: KeySource::External(path.into()),
        }
    }
}

/// Object-capability authority over one worldline.
///
/// Capabilities are intentionally in-process object capabilities: code that only receives
/// a `ScopedVolume` cannot escalate back to the parent `Volume` or mutate the capability.
/// The same authority also travels across processes as signed bearer tokens
/// (`issue_token`/`open_token`, journaled revocation), whose security rests on
/// token secrecy and protecting `capability.key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Capability {
    worldline: String,
    read: bool,
    write: bool,
    query: bool,
    fork: bool,
    merge: bool,
}

impl Capability {
    pub fn none(worldline: impl Into<String>) -> Self {
        Self {
            worldline: worldline.into(),
            read: false,
            write: false,
            query: false,
            fork: false,
            merge: false,
        }
    }

    pub fn read_only(worldline: impl Into<String>) -> Self {
        Self::none(worldline).with_read().with_query()
    }

    pub fn full(worldline: impl Into<String>) -> Self {
        Self::none(worldline)
            .with_read()
            .with_write()
            .with_query()
            .with_fork()
            .with_merge()
    }

    pub fn with_read(mut self) -> Self {
        self.read = true;
        self
    }

    pub fn with_write(mut self) -> Self {
        self.write = true;
        self
    }

    pub fn with_query(mut self) -> Self {
        self.query = true;
        self
    }

    pub fn with_fork(mut self) -> Self {
        self.fork = true;
        self
    }

    pub fn with_merge(mut self) -> Self {
        self.merge = true;
        self
    }

    pub fn worldline(&self) -> &str {
        &self.worldline
    }

    pub fn can_read(&self) -> bool {
        self.read
    }

    pub fn can_write(&self) -> bool {
        self.write
    }

    pub fn can_query(&self) -> bool {
        self.query
    }

    pub fn can_fork(&self) -> bool {
        self.fork
    }

    pub fn can_merge(&self) -> bool {
        self.merge
    }
}

/// A capability-checked view of a volume restricted to one worldline.
pub struct ScopedVolume<'v> {
    volume: &'v Volume,
    capability: Capability,
}

impl<'v> ScopedVolume<'v> {
    pub(crate) fn new(volume: &'v Volume, capability: Capability) -> Self {
        Self { volume, capability }
    }

    pub fn worldline(&self) -> &str {
        self.capability.worldline()
    }

    fn require(&self, allowed: bool, action: &str) -> Result<()> {
        if allowed {
            Ok(())
        } else {
            Err(Error::CapabilityDenied(format!(
                "{action} on worldline `{}`",
                self.capability.worldline()
            )))
        }
    }

    pub fn get(&self, path: &str) -> Result<Vec<u8>> {
        self.require(self.capability.read, "read")?;
        self.volume.get(self.worldline(), path)
    }

    pub fn read_range(&self, path: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.require(self.capability.read, "read range")?;
        self.volume.read_range(self.worldline(), path, offset, len)
    }

    pub fn stat(&self, path: &str) -> Result<FileInfo> {
        self.require(self.capability.read, "stat")?;
        self.volume.stat(self.worldline(), path)
    }

    pub fn list(&self, prefix: &str) -> Result<Vec<FileInfo>> {
        self.require(self.capability.read, "list")?;
        self.volume.list(self.worldline(), prefix)
    }

    pub fn query(&self, filter: QueryFilter) -> Result<Vec<QueryHit>> {
        self.require(self.capability.query, "query")?;
        self.volume.query(self.worldline(), filter)
    }

    pub fn put_batch_with_options(
        &self,
        writes: Vec<WriteFile>,
        options: WriteOptions,
    ) -> Result<u64> {
        self.require(self.capability.write, "write")?;
        self.volume
            .put_batch_with_options(self.worldline(), writes, options)
    }

    pub fn commit_batch_with_options(
        &self,
        writes: Vec<WriteFile>,
        deletes: Vec<String>,
        options: WriteOptions,
    ) -> Result<u64> {
        self.require(self.capability.write, "commit")?;
        self.volume
            .commit_batch_with_options(self.worldline(), writes, deletes, options)
    }

    pub fn delete_batch(&self, paths: &[String]) -> Result<u64> {
        self.require(self.capability.write, "delete")?;
        self.volume.delete_batch(self.worldline(), paths)
    }

    /// Execute a DAG with unqualified worldlines interpreted as this capability's worldline.
    ///
    /// Validation is conservative: reads, queries, writes, and deletes must stay inside the
    /// capability worldline. Forks may only fork this worldline; merges may only merge into
    /// it. Operations on a forked child require a separate capability derived by the parent.
    pub fn execute_dag(&self, operations: &[DagOp], options: WriteOptions) -> Result<DagReport> {
        let mut scoped = operations.to_vec();
        for op in &mut scoped {
            match op {
                DagOp::Read { worldline, .. } => {
                    self.scope_worldline(worldline)?;
                    self.require(self.capability.read, "dag read")?;
                }
                DagOp::Query { worldline, .. } => {
                    self.scope_worldline(worldline)?;
                    self.require(self.capability.query, "dag query")?;
                }
                DagOp::Wasm {
                    worldline,
                    write_effects,
                    ..
                } => {
                    self.scope_worldline(worldline)?;
                    self.require(self.capability.read, "dag wasm module read")?;
                    // A wasm op that can write through the overlay is a
                    // mutation: read authority alone must never create
                    // files (the guest stages upserts exactly like write
                    // ops once write effects are installed).
                    if !write_effects.is_empty() {
                        self.require(self.capability.write, "dag wasm write effect")?;
                    }
                }
                DagOp::Write { worldline, .. } => {
                    self.scope_worldline(worldline)?;
                    self.require(self.capability.write, "dag write")?;
                }
                DagOp::Delete { worldline, .. } => {
                    self.scope_worldline(worldline)?;
                    self.require(self.capability.write, "dag delete")?;
                }
                DagOp::Fork { source, .. } => {
                    if source != self.worldline() {
                        return Err(Error::CapabilityDenied(format!(
                            "dag fork source `{source}` outside worldline `{}`",
                            self.worldline()
                        )));
                    }
                    self.require(self.capability.fork, "dag fork")?;
                }
                DagOp::Merge { target, .. } => {
                    if target != self.worldline() {
                        return Err(Error::CapabilityDenied(format!(
                            "dag merge target `{target}` outside worldline `{}`",
                            self.worldline()
                        )));
                    }
                    self.require(self.capability.merge, "dag merge")?;
                }
                DagOp::Const { .. }
                | DagOp::Slice { .. }
                | DagOp::Concat { .. }
                | DagOp::Replace { .. }
                | DagOp::Hash { .. }
                | DagOp::HexEncode { .. }
                | DagOp::HexDecode { .. }
                | DagOp::Reverse { .. } => {}
            }
        }
        crate::execute_dag(self.volume, &scoped, options)
    }

    fn scope_worldline(&self, worldline: &mut Option<String>) -> Result<()> {
        match worldline {
            None => {
                *worldline = Some(self.worldline().to_string());
                Ok(())
            }
            Some(explicit) if explicit == self.worldline() => Ok(()),
            Some(explicit) => Err(Error::CapabilityDenied(format!(
                "worldline `{explicit}` outside capability `{}`",
                self.worldline()
            ))),
        }
    }

    /// Fork this capability's worldline. Fork authority implicitly permits creating
    /// the target namespace; it does not grant any authority over that target.
    pub fn fork(&self, target: &str) -> Result<u64> {
        self.require(self.capability.fork, "fork")?;
        self.volume.fork(self.worldline(), target)
    }

    /// Merge into this capability's worldline. Merge authority means the holder is
    /// allowed to accept source content into the target they control.
    pub fn merge_from(&self, source: &str, preference: MergePreference) -> Result<MergeReport> {
        self.require(self.capability.merge, "merge")?;
        self.volume.merge(source, self.worldline(), preference)
    }
}

const TOKEN_PREFIX: &str = "banyan1";
/// AgentFS v0.1.x tokens used this prefix. The MAC does not cover the
/// human-readable prefix, so accepting it preserves already-issued bearer
/// tokens without weakening token authentication; newly issued tokens always
/// use `TOKEN_PREFIX`.
const LEGACY_TOKEN_PREFIX: &str = "afs1";

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CapabilityTokenPayload {
    version: u32,
    token_id: u64,
    worldline: String,
    read: bool,
    write: bool,
    query: bool,
    fork: bool,
    merge: bool,
    expires_at_unix: Option<u64>,
}

impl Volume {
    /// Issue a signed bearer capability token for a worldline.
    ///
    /// The token is a secret. It is not journaled; possession of the token is the
    /// authority. Tokens can expire, and `revoke_token` revokes one immediately
    /// through a journaled revocation record checked on every `open_token`.
    pub fn issue_token(
        &self,
        capability: Capability,
        expires_at: Option<SystemTime>,
    ) -> Result<String> {
        self.scope(capability.clone())?;
        let expires_at_unix = expires_at
            .map(|time| {
                time.duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_secs())
                    .map_err(|_| Error::InvalidCapabilityToken("expiry predates Unix epoch".into()))
            })
            .transpose()?;
        let payload = CapabilityTokenPayload {
            version: 1,
            token_id: random_u64()?,
            worldline: capability.worldline().to_string(),
            read: capability.can_read(),
            write: capability.can_write(),
            query: capability.can_query(),
            fork: capability.can_fork(),
            merge: capability.can_merge(),
            expires_at_unix,
        };
        let payload_bytes = bincode::serialize(&payload)?;
        let key = self.capability_key()?;
        let mac = keyed_mac(&key, &payload_bytes);
        Ok(format!(
            "{TOKEN_PREFIX}:{}:{}",
            hex_encode_bytes(&payload_bytes),
            hex_encode_bytes(&mac)
        ))
    }

    /// Verify a bearer token and open its corresponding scoped worldline view.
    pub fn open_token(&self, token: &str) -> Result<ScopedVolume<'_>> {
        let payload = self.decode_token(token)?;
        if self.state_revoked_tokens().contains(&payload.token_id) {
            return Err(Error::InvalidCapabilityToken("token revoked".into()));
        }
        let mut capability = Capability::none(payload.worldline);
        if payload.read {
            capability = capability.with_read();
        }
        if payload.write {
            capability = capability.with_write();
        }
        if payload.query {
            capability = capability.with_query();
        }
        if payload.fork {
            capability = capability.with_fork();
        }
        if payload.merge {
            capability = capability.with_merge();
        }
        self.scope(capability)
    }

    /// Revoke a bearer token in one journaled transaction.
    ///
    /// Revocation is part of volume state, survives replay/checkpoint/reopen, and is
    /// checked before a token is converted back into a scoped object capability.
    pub fn revoke_token(&self, token: &str) -> Result<u64> {
        let payload = self.decode_token(token)?;
        if self.state_revoked_tokens().contains(&payload.token_id) {
            return Err(Error::InvalidCapabilityToken(
                "token already revoked".into(),
            ));
        }
        self.revoke_token_id(payload.token_id)
    }

    fn decode_token(&self, token: &str) -> Result<CapabilityTokenPayload> {
        let mut parts = token.split(':');
        let prefix = parts.next().unwrap_or_default();
        let payload_hex = parts.next().unwrap_or_default();
        let mac_hex = parts.next().unwrap_or_default();
        if (prefix != TOKEN_PREFIX && prefix != LEGACY_TOKEN_PREFIX)
            || parts.next().is_some()
            || payload_hex.is_empty()
            || mac_hex.is_empty()
        {
            return Err(Error::InvalidCapabilityToken("malformed token".into()));
        }
        let payload_bytes = hex_decode_bytes(payload_hex)?;
        let expected_mac = hex_decode_bytes(mac_hex)?;
        if expected_mac.len() != 32 {
            return Err(Error::InvalidCapabilityToken("bad MAC length".into()));
        }
        let key = self.capability_key()?;
        let actual_mac = keyed_mac(&key, &payload_bytes);
        if !constant_time_eq(&actual_mac, &expected_mac) {
            return Err(Error::InvalidCapabilityToken("signature mismatch".into()));
        }
        let payload: CapabilityTokenPayload = bincode::deserialize(&payload_bytes)
            .map_err(|_| Error::InvalidCapabilityToken("corrupt payload".into()))?;
        if payload.version != 1 {
            return Err(Error::InvalidCapabilityToken("unsupported version".into()));
        }
        if let Some(expiry) = payload.expires_at_unix {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| {
                    Error::InvalidCapabilityToken("system clock predates Unix epoch".into())
                })?
                .as_secs();
            if now >= expiry {
                return Err(Error::InvalidCapabilityToken("token expired".into()));
            }
        }
        Ok(payload)
    }

    fn capability_key(&self) -> Result<[u8; 32]> {
        self.capability_key_material()
    }
}

/// On-disk capability key encoding: the 32 raw key bytes plus a CRC32
/// trailer, so a torn write or flipped byte is detected instead of
/// silently deriving wrong encryption/token keys. Readers also accept
/// the legacy bare 32-byte form.
pub(crate) fn serialize_capability_key(key: &[u8; 32]) -> Vec<u8> {
    let mut out = key.to_vec();
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(key);
    out.extend_from_slice(&hasher.finalize().to_le_bytes());
    out
}

pub(crate) fn parse_capability_key(bytes: &[u8]) -> Option<[u8; 32]> {
    match bytes.len() {
        32 => <[u8; 32]>::try_from(bytes).ok(),
        36 => {
            let (key, crc_bytes) = bytes.split_at(32);
            let expected = u32::from_le_bytes(crc_bytes.try_into().expect("slice len"));
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(key);
            if hasher.finalize() != expected {
                return None;
            }
            <[u8; 32]>::try_from(key).ok()
        }
        _ => None,
    }
}

pub(crate) const KEY_META_FILE: &str = "key.meta";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyBinding {
    pub external: bool,
    pub current: [u8; 32],
    pub previous: Option<[u8; 32]>,
}

/// Non-secret fingerprint used to detect accidentally supplying a valid but
/// wrong key file. Domain-separated so the value is not itself the token MAC
/// or chunk-encryption key.
pub(crate) fn key_fingerprint(key: &[u8; 32]) -> [u8; 32] {
    blake3::derive_key("banyan external key fingerprint v1", key)
}

/// Pre-rename fingerprint domain. Key binding files written by AgentFS
/// v0.1.x releases store fingerprints derived under this string, and those
/// binding files are static until the next rotation — so verifications of a
/// presented key against a stored fingerprint must accept either domain.
/// Accepting both cannot weaken wrong-key detection: a wrong key matches
/// neither domain-separated value.
fn legacy_key_fingerprint(key: &[u8; 32]) -> [u8; 32] {
    blake3::derive_key("agentfs external key fingerprint v1", key)
}

pub(crate) fn key_fingerprint_matches(key: &[u8; 32], stored: &[u8; 32]) -> bool {
    &key_fingerprint(key) == stored || &legacy_key_fingerprint(key) == stored
}

fn serialize_key_binding(binding: &KeyBinding) -> String {
    let mode = if binding.external {
        "external"
    } else {
        "internal"
    };
    let mut body = format!(
        "banyan-key-binding-v1\nmode={mode}\ncurrent={}\n",
        hex_encode_bytes(&binding.current)
    );
    if let Some(previous) = &binding.previous {
        body.push_str(&format!("previous={}\n", hex_encode_bytes(previous)));
    }
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(body.as_bytes());
    format!("{body}crc={:08x}\n", hasher.finalize())
}

pub(crate) fn parse_key_binding(text: &str) -> Option<KeyBinding> {
    let mut lines = text.lines();
    // AgentFS v0.1.x wrote the same binding layout under the pre-rename
    // header; the format version is unchanged, so accept either. New
    // bindings are always serialized with the current header.
    match lines.next()? {
        "banyan-key-binding-v1" | "agentfs-key-binding-v1" => {}
        _ => return None,
    }
    let mode = lines.next()?.strip_prefix("mode=")?;
    let external = match mode {
        "external" => true,
        "internal" => false,
        _ => return None,
    };
    let current_hex = lines.next()?.strip_prefix("current=")?;
    let current_bytes = hex_decode_bytes(current_hex).ok()?;
    let current = <[u8; 32]>::try_from(current_bytes.as_slice()).ok()?;
    let mut previous = None;
    let mut crc_line = lines.next()?;
    if let Some(previous_hex) = crc_line.strip_prefix("previous=") {
        let previous_bytes = hex_decode_bytes(previous_hex).ok()?;
        previous = Some(<[u8; 32]>::try_from(previous_bytes.as_slice()).ok()?);
        crc_line = lines.next()?;
    }
    let crc_hex = crc_line.strip_prefix("crc=")?;
    if lines.next().is_some() || crc_hex.len() != 8 {
        return None;
    }
    let crc = u32::from_str_radix(crc_hex, 16).ok()?;
    let body_len = text.rfind("crc=")?;
    let body = &text[..body_len];
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(body.as_bytes());
    if hasher.finalize() != crc {
        return None;
    }
    Some(KeyBinding {
        external,
        current,
        previous,
    })
}

pub(crate) fn read_key_binding(root: &std::path::Path) -> Result<Option<KeyBinding>> {
    let path = root.join(KEY_META_FILE);
    match std::fs::read_to_string(&path) {
        Ok(text) => parse_key_binding(&text).map(Some).ok_or_else(|| {
            Error::InvalidInput(format!("key binding `{}` is corrupt", path.display()))
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn write_key_binding(root: &std::path::Path, binding: &KeyBinding) -> Result<()> {
    use std::io::Write;
    let final_path = root.join(KEY_META_FILE);
    let tmp_path = root.join(format!("{KEY_META_FILE}.tmp"));
    {
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(serialize_key_binding(binding).as_bytes())?;
        file.sync_data()?;
    }
    std::fs::rename(&tmp_path, &final_path)?;
    std::fs::File::open(root)?.sync_all()?;
    Ok(())
}

pub(crate) fn read_capability_key_file(path: &std::path::Path) -> Result<[u8; 32]> {
    let bytes = std::fs::read(path).map_err(|error| {
        Error::InvalidInput(format!(
            "cannot read capability key `{}`: {error}",
            path.display()
        ))
    })?;
    parse_capability_key(&bytes).ok_or_else(|| {
        Error::InvalidInput(format!(
            "capability key `{}` is corrupt or has an unsupported encoding",
            path.display()
        ))
    })
}

/// Write exact key material with create-new semantics. Unlike
/// `write_capability_key` (legacy generate-if-missing behavior), migration
/// uses this so an existing different key can never be silently adopted.
pub(crate) fn write_exact_capability_key(path: &std::path::Path, key: &[u8; 32]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(&serialize_capability_key(key))?;
    file.sync_data()?;
    if let Some(parent) = path.parent() {
        let dir = if parent.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            parent
        };
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

pub(crate) fn write_capability_key(path: &std::path::Path) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    if path.exists() {
        return Ok(());
    }
    let mut key = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut key)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(&serialize_capability_key(&key))?;
    file.sync_data()?;
    // The key's directory entry must be durable too: losing it to a power
    // failure would make a later open generate a fresh key and render
    // every encrypted chunk undecodable.
    if let Some(parent) = path.parent() {
        let dir = if parent.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            parent
        };
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

fn random_u64() -> Result<u64> {
    let mut bytes = [0u8; 8];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

fn keyed_mac(key: &[u8; 32], payload: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(payload);
    *hasher.finalize().as_bytes()
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (left, right) in left.iter().zip(right) {
        diff |= left ^ right;
    }
    diff == 0
}

fn hex_encode_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode_bytes(hex: &str) -> Result<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return Err(Error::InvalidCapabilityToken(
            "hex payload has odd length".into(),
        ));
    }
    let raw = hex.as_bytes();
    let mut out = Vec::with_capacity(raw.len() / 2);
    for pair in raw.chunks(2) {
        // Byte-based so multibyte UTF-8 in a supplied token errors instead
        // of panicking on a non-char-boundary split.
        let pair = std::str::from_utf8(pair)
            .map_err(|_| Error::InvalidCapabilityToken("invalid hex payload".into()))?;
        out.push(
            u8::from_str_radix(pair, 16)
                .map_err(|_| Error::InvalidCapabilityToken("invalid hex payload".into()))?,
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{
        hex_decode_bytes, hex_encode_bytes, key_fingerprint, key_fingerprint_matches,
        legacy_key_fingerprint, parse_capability_key, parse_key_binding, serialize_capability_key,
    };

    #[test]
    fn capability_key_encoding_roundtrips_and_detects_corruption() {
        let key = [7u8; 32];
        let encoded = serialize_capability_key(&key);
        assert_eq!(encoded.len(), 36);
        assert_eq!(parse_capability_key(&encoded), Some(key));

        // Legacy bare form still parses.
        assert_eq!(parse_capability_key(&key), Some(key));

        for offset in [0usize, 31, 35] {
            let mut corrupt = encoded.clone();
            corrupt[offset] ^= 0xff;
            assert_eq!(
                parse_capability_key(&corrupt),
                None,
                "offset {offset} must not parse"
            );
        }
        assert_eq!(parse_capability_key(&encoded[..20]), None);
    }

    #[test]
    fn legacy_key_binding_and_fingerprint_domain_remain_accepted() {
        let key = [9u8; 32];
        let legacy_fingerprint = hex_encode_bytes(&legacy_key_fingerprint(&key));
        let body = format!("agentfs-key-binding-v1\nmode=external\ncurrent={legacy_fingerprint}\n");
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(body.as_bytes());
        let text = format!("{body}crc={:08x}\n", hasher.finalize());
        let binding = parse_key_binding(&text).expect("legacy key binding parses");
        assert!(binding.external);
        assert!(key_fingerprint_matches(&key, &binding.current));
        assert!(!key_fingerprint_matches(&[8u8; 32], &binding.current));
        assert_ne!(key_fingerprint(&key), legacy_key_fingerprint(&key));
    }

    #[test]
    fn hex_decode_rejects_multibyte_without_panicking() {
        assert!(hex_decode_bytes("€a").is_err());
        assert!(hex_decode_bytes("zz").is_err());
        assert_eq!(hex_decode_bytes("00ff41").unwrap(), vec![0x00, 0xff, 0x41]);
    }
}
