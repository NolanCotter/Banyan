use super::*;

impl Volume {
    /// Build a frame from an already-held state guard for an event whose
    /// chunk bytes are durable but whose journal record is not yet committed.
    /// The final digest is computed on a cloned state, leaving the visible
    /// namespace untouched.
    pub(super) fn frame_for_event_in_state(
        &self,
        state: &State,
        event: &Event,
    ) -> Result<ReplicationFrame> {
        let base_state_digest = canonical_state_digest(state);
        let mut replay_state = state.clone();
        let mut hashes = BTreeSet::new();
        collect_event_chunk_hashes(event, &mut hashes);
        let inline = event_inline_payloads(event);
        let mut chunks = Vec::with_capacity(hashes.len());
        for hash in hashes {
            chunks.push(match inline.get(&hash) {
                Some(payload) => ReplicationChunk {
                    hash,
                    tagged: true,
                    payload: payload.clone(),
                },
                None => self.read_stored_replication_chunk(&hash)?,
            });
        }
        let event_bytes = bincode::serialize(event)?;
        apply_event(&mut replay_state, event)?;
        Ok(ReplicationFrame {
            version: REPLICATION_FRAME_VERSION,
            tx: event.tx(),
            base_state_digest,
            state_digest: canonical_state_digest(&replay_state),
            event: event_bytes,
            chunks,
        })
    }

    /// Export contiguous committed journal transactions as self-contained
    /// logical replication frames. This is the local, transport-independent
    /// foundation for synchronous replication: frame application preserves
    /// exact journal events while chunk bytes remain content-addressed and
    /// stored in their existing encrypted/compressed representation.
    ///
    /// The scan is deliberately fail-closed. If journal pruning or
    /// history-reclaiming GC has made part of the requested range
    /// unavailable, or an event references a chunk no longer present in the
    /// source slab index, replication must fall back to a generation copy
    /// rather than silently creating incomplete history.
    pub fn replication_frames_since(
        &self,
        after_tx: u64,
        max_frames: usize,
    ) -> Result<Vec<ReplicationFrame>> {
        let head = self.head_tx();
        if after_tx > head {
            return Err(Error::InvalidInput(format!(
                "replication base tx {after_tx} is ahead of source head {head}"
            )));
        }
        if after_tx == head || max_frames == 0 {
            return Ok(Vec::new());
        }

        let expected = after_tx + 1;
        let mut events = Vec::new();
        for (_, path) in combined_journal_segments(&self.root.join("journal"))? {
            if let Some((_, last_tx)) = journal_segment_tx_range(&path)? {
                if last_tx < expected {
                    continue;
                }
            }
            for_each_journal_event(&path, &mut |event| {
                // Maintenance markers mirror a past commit's tx: never a
                // replication frame of their own.
                if matches!(event, Event::Backfill { .. }) {
                    return;
                }
                if event.tx() >= expected && events.len() < max_frames {
                    events.push(event);
                }
            })?;
        }
        events.sort_by_key(Event::tx);
        if events.first().map(Event::tx) != Some(expected) {
            return Err(Error::InvalidInput(format!(
                "journal history for replication tx {expected} is unavailable (source head {head}); use generation replication"
            )));
        }
        let mut contiguous = Vec::new();
        for (tx, event) in (expected..).zip(events) {
            if event.tx() != tx {
                break;
            }
            contiguous.push(event);
        }
        if contiguous.is_empty() {
            return Err(Error::InvalidInput(format!(
                "journal history for replication tx {expected} is unavailable (source head {head}); use generation replication"
            )));
        }

        let base_volume = Volume::open_at(&self.root, after_tx)?;
        let mut replay_state = base_volume
            .state
            .read()
            .expect("state lock poisoned")
            .clone();
        let mut frames = Vec::with_capacity(contiguous.len());
        for event in contiguous {
            let base_state_digest = canonical_state_digest(&replay_state);
            let mut hashes = BTreeSet::new();
            collect_event_chunk_hashes(&event, &mut hashes);
            let inline = event_inline_payloads(&event);
            let mut chunks = Vec::with_capacity(hashes.len());
            for hash in hashes {
                chunks.push(match inline.get(&hash) {
                    Some(payload) => ReplicationChunk {
                        hash,
                        tagged: true,
                        payload: payload.clone(),
                    },
                    None => self.read_stored_replication_chunk(&hash)?,
                });
            }
            let event_bytes = bincode::serialize(&event)?;
            apply_event(&mut replay_state, &event)?;
            frames.push(ReplicationFrame {
                version: REPLICATION_FRAME_VERSION,
                tx: event.tx(),
                base_state_digest,
                state_digest: canonical_state_digest(&replay_state),
                event: event_bytes,
                chunks,
            });
        }
        Ok(frames)
    }

    /// Durably prepare one replication frame without committing it. This is
    /// the first phase of synchronous primary-backup replication: chunk bytes
    /// and the exact frame are stable on the replica before the primary
    /// commits locally, but replay cannot expose the transaction yet. A crash
    /// before the prepare rename leaves only unreferenced chunks; a crash
    /// after it leaves a recovery record that can either be completed by
    /// `commit_prepared_replication_frame` or explicitly reconciled during
    /// failover.
    pub fn prepare_replication_frame(
        &self,
        frame: &ReplicationFrame,
    ) -> Result<ReplicationApplyReport> {
        self.ensure_writable()?;
        validate_frame_header(frame)?;
        let event = decode_frame_event(frame)?;
        let canonical_event = bincode::serialize(&event)?;
        let _guard = self.mutation_guard()?;

        let prepare_path = self.root.join(PREPARE_FILE);
        if prepare_path.exists() {
            let existing = read_prepared_frame(&prepare_path)?;
            if &existing == frame {
                return Ok(ReplicationApplyReport {
                    tx: frame.tx,
                    chunks_written: 0,
                    chunks_already_present: frame.chunks.len(),
                    bytes_written: 0,
                    duplicate_transaction: true,
                });
            }
            return Err(Error::InvalidInput(format!(
                "conflicting prepared replication transaction already exists at tx {}",
                existing.tx
            )));
        }

        let head = self.head_tx();
        if frame.tx <= head {
            let existing = self.journal_event_bytes_at_tx(frame.tx)?;
            if existing.as_ref() == Some(&canonical_event) {
                return Ok(ReplicationApplyReport {
                    tx: frame.tx,
                    chunks_written: 0,
                    chunks_already_present: frame.chunks.len(),
                    bytes_written: 0,
                    duplicate_transaction: true,
                });
            }
            return Err(Error::InvalidInput(format!(
                "replication frame tx {} conflicts with replica journal history",
                frame.tx
            )));
        }
        if frame.tx != head + 1 {
            return Err(Error::InvalidInput(format!(
                "replication frame tx {} is not contiguous after replica head {head}",
                frame.tx
            )));
        }
        let current_digest = self.state_digest();
        if current_digest != frame.base_state_digest {
            return Err(Error::InvalidInput(format!(
                "replication base digest mismatch at tx {}: replica {current_digest}, frame {}",
                frame.tx, frame.base_state_digest
            )));
        }

        let mut report = self.ingest_replication_chunks(&frame.chunks)?;
        report.tx = frame.tx;
        // Gate the durable prepare record too. Chunk ingest has already
        // enforced its own per-entry ceiling, so this scan includes any new
        // chunk bytes before charging the exact prepare-file growth.
        let prepare_bytes = 16 + bincode::serialize(frame)?.len() as u64;
        self.check_physical_ceiling(prepare_bytes, "volume")?;
        write_prepared_frame(&self.root, frame)?;
        Ok(report)
    }

    /// Inspect the durable prepared transaction, if one exists. Recovery and
    /// fencing code must use this before deciding whether a replica may
    /// complete, discard, or treat the transaction as divergent. A malformed
    /// record fails closed instead of being ignored.
    pub fn prepared_replication_frame(&self) -> Result<Option<ReplicationFrame>> {
        let path = self.root.join(PREPARE_FILE);
        if !path.exists() {
            return Ok(None);
        }
        read_prepared_frame(&path).map(Some)
    }

    /// Abort a prepared transaction that is known not to exist in the
    /// primary's journal. Chunk payloads already written for the prepare are
    /// content-addressed and unreferenced; they become ordinary reclaimable
    /// garbage. Abort refuses a transaction already present in the journal so
    /// crash recovery cannot mistake the commit/abort decision.
    pub fn abort_prepared_replication_frame(&self) -> Result<ReplicationFrame> {
        self.ensure_writable()?;
        let prepare_path = self.root.join(PREPARE_FILE);
        if !prepare_path.exists() {
            return Err(Error::InvalidInput(
                "no prepared replication transaction exists".into(),
            ));
        }
        let _guard = self.mutation_guard()?;
        let frame = read_prepared_frame(&prepare_path)?;
        let head = self.head_tx();
        if frame.tx <= head {
            return Err(Error::InvalidInput(format!(
                "prepared replication transaction {} is already journaled; commit reconciliation is required",
                frame.tx
            )));
        }
        if frame.tx != head + 1 {
            return Err(Error::InvalidInput(format!(
                "prepared replication transaction {} is not contiguous with head {head}",
                frame.tx
            )));
        }
        std::fs::remove_file(&prepare_path)?;
        volume_fault("repl-abort-pre-dirsync");
        sync_directory(&self.root)?;
        Ok(frame)
    }

    /// Complete the currently prepared replication transaction. The prepare
    /// record is removed only after the journal commit and state digest are
    /// durable/verified. If a crash happens between commit and removal, a
    /// retry observes the identical journaled transaction as a duplicate and
    /// then removes the stale prepare record.
    pub fn commit_prepared_replication_frame(&self) -> Result<ReplicationApplyReport> {
        self.ensure_writable()?;
        let prepare_path = self.root.join(PREPARE_FILE);
        if !prepare_path.exists() {
            return Err(Error::InvalidInput(
                "no prepared replication transaction exists".into(),
            ));
        }
        let frame = read_prepared_frame(&prepare_path)?;
        let report = self.apply_replication_frame(&frame)?;
        volume_fault("repl-commit-pre-prepare-removal");
        std::fs::remove_file(&prepare_path)?;
        volume_fault("repl-commit-pre-dirsync");
        sync_directory(&self.root)?;
        Ok(report)
    }

    /// Apply one logical replication frame in commit order. Chunk bytes are
    /// written and synced before the exact journal event, preserving the same
    /// power-loss ordering as an ordinary local commit. Retrying a duplicate
    /// transaction is safe only when its canonical event bytes are identical;
    /// a different event at the same height is divergence and fails closed.
    ///
    /// This primitive is transport-independent. It is not yet a consensus or
    /// fencing protocol: callers remain responsible for ensuring only one
    /// replication writer applies frames to a replica.
    pub fn apply_replication_frame(
        &self,
        frame: &ReplicationFrame,
    ) -> Result<ReplicationApplyReport> {
        self.ensure_writable()?;
        validate_frame_header(frame)?;
        let event = decode_frame_event(frame)?;
        let canonical_event = bincode::serialize(&event)?;

        let _guard = self.mutation_guard()?;
        let head = self.head_tx();
        if frame.tx <= head {
            let existing = self.journal_event_bytes_at_tx(frame.tx)?;
            if existing.as_ref() == Some(&canonical_event) {
                return Ok(ReplicationApplyReport {
                    tx: frame.tx,
                    chunks_written: 0,
                    chunks_already_present: frame.chunks.len(),
                    bytes_written: 0,
                    duplicate_transaction: true,
                });
            }
            return Err(Error::InvalidInput(format!(
                "replication frame tx {} conflicts with replica journal history",
                frame.tx
            )));
        }
        if frame.tx != head + 1 {
            return Err(Error::InvalidInput(format!(
                "replication frame tx {} is not contiguous after replica head {head}",
                frame.tx
            )));
        }
        let current_digest = self.state_digest();
        if current_digest != frame.base_state_digest {
            return Err(Error::InvalidInput(format!(
                "replication base digest mismatch at tx {}: replica {current_digest}, frame {}",
                frame.tx, frame.base_state_digest
            )));
        }

        let mut report = self.ingest_replication_chunks(&frame.chunks)?;
        report.tx = frame.tx;
        // Replication publishes through append_journal directly rather than
        // the ordinary commit path, so it must carry the same physical
        // ceiling gate before publication. Chunk ingest is already reflected
        // in this scan; if the journal gate refuses, those bytes remain
        // counted unreferenced chunks and no transaction is published.
        if self.physical_limit().is_some() && !event_is_pure_delete(&event) {
            self.check_physical_ceiling(canonical_event.len() as u64 + 8, &event_scope(&event))?;
        }
        // Chunk bytes were already fdatasynced by ingest; the journal
        // fsync is still resolved through the sync group so ordering
        // matches ordinary commits.
        let sync = self.append_journal(&event, Durability::DataAndJournal)?;
        // `_guard` (the write lock) stays live until the state apply
        // below, so no concurrent section can append meanwhile:
        // join without the linger.
        self.join_commit_sync_holding_guard(sync)?;
        let mut state = self.state.write().expect("state lock poisoned");
        apply_event(&mut state, &event)?;
        let actual_digest = canonical_state_digest(&state);
        drop(state);
        if actual_digest != frame.state_digest {
            return Err(Error::InvalidInput(format!(
                "replication state digest mismatch after tx {}: replica {actual_digest}, frame {}",
                frame.tx, frame.state_digest
            )));
        }
        Ok(report)
    }

    fn journal_event_bytes_at_tx(&self, target_tx: u64) -> Result<Option<Vec<u8>>> {
        let mut found = None;
        for (_, path) in combined_journal_segments(&self.root.join("journal"))? {
            for_each_journal_event(&path, &mut |event| {
                if matches!(event, Event::Backfill { .. }) {
                    return;
                }
                if event.tx() == target_tx {
                    found = bincode::serialize(&event).ok();
                }
            })?;
        }
        Ok(found)
    }

    fn read_stored_replication_chunk(&self, hash: &Hash) -> Result<ReplicationChunk> {
        let chunk_ref = self
            .chunks
            .read()
            .expect("chunk lock poisoned")
            .get(hash)
            .copied();
        if let Some(chunk_ref) = chunk_ref {
            let file = self
                .slabs
                .read()
                .expect("slab lock poisoned")
                .get(&chunk_ref.slab_id)
                .cloned();
            if let Some(file) = file {
                let mut payload = vec![0u8; chunk_ref.len as usize];
                read_exact_at(&file, &mut payload, chunk_ref.offset + ENTRY_HEADER_LEN)?;
                let logical = if chunk_ref.compressed {
                    decode_chunk_payload(
                        &payload,
                        chunk_ref.slab_id,
                        chunk_ref.offset,
                        &self.enc_keys_snapshot(),
                    )?
                } else {
                    payload.clone()
                };
                if blake3::hash(&logical).as_bytes() != hash {
                    return Err(Error::MissingChunk(format!(
                        "{} (stored payload hash mismatch)",
                        hex32(hash)
                    )));
                }
                return Ok(ReplicationChunk {
                    hash: *hash,
                    tagged: chunk_ref.compressed,
                    payload,
                });
            }
        }
        // Not backfilled yet: the journal-resident payload already is the
        // exact stored entry the replica must receive.
        if let Some(pending) = self
            .pending_payloads
            .read()
            .expect("pending lock poisoned")
            .get(hash)
            .cloned()
        {
            return Ok(ReplicationChunk {
                hash: *hash,
                tagged: true,
                payload: (*pending.bytes).clone(),
            });
        }
        Err(Error::MissingChunk(hex32(hash)))
    }

    fn ingest_replication_chunks(
        &self,
        chunks: &[ReplicationChunk],
    ) -> Result<ReplicationApplyReport> {
        let mut already = 0usize;
        let mut missing = Vec::new();
        let mut seen = HashSet::new();
        {
            let index = self.chunks.read().expect("chunk lock poisoned");
            for chunk in chunks {
                if !seen.insert(chunk.hash) {
                    continue;
                }
                // Stored chunk payloads are bounded by the chunker. A loose
                // 1 KiB allowance covers codec/encryption headers while
                // preventing malicious frames from inducing oversized slab
                // records or u32 length truncation.
                if chunk.payload.len() > MAX_CHUNK_SIZE + 1024 {
                    return Err(Error::InvalidInput(format!(
                        "replication chunk {} payload exceeds maximum stored size",
                        hex32(&chunk.hash)
                    )));
                }
                // Authenticate/decode before trusting the content-addressed
                // payload, even when the replica already has the hash. This
                // keeps corrupt or wrong-key frames fail-closed.
                let logical = if chunk.tagged {
                    decode_chunk_payload(&chunk.payload, 0, 0, &self.enc_keys_snapshot())?
                } else {
                    chunk.payload.clone()
                };
                if blake3::hash(&logical).as_bytes() != &chunk.hash {
                    return Err(Error::ChecksumMismatch(hex32(&chunk.hash)));
                }
                if index.contains_key(&chunk.hash) {
                    already += 1;
                } else {
                    missing.push(chunk);
                }
            }
        }

        let mut written = 0usize;
        let mut bytes_written = 0u64;
        let mut placements = Vec::new();
        if !missing.is_empty() {
            let mut active = self.active_slab.lock().expect("slab lock poisoned");
            for chunk in missing {
                let entry_len = ENTRY_HEADER_LEN + chunk.payload.len() as u64;
                let rotation_bytes = if active.len + entry_len > active.max_bytes {
                    SLAB_HEADER_LEN
                } else {
                    0
                };
                self.check_physical_ceiling(entry_len + rotation_bytes, "volume")?;
                if active.len + entry_len > active.max_bytes {
                    self.rotate_active_slab(&mut active)?;
                }
                if active.len + entry_len > active.max_bytes {
                    return Err(Error::CorruptSlab {
                        slab_id: active.id,
                        offset: active.len,
                        reason: "replication chunk exceeds maximum slab capacity".into(),
                    });
                }
                let file = self
                    .slabs
                    .read()
                    .expect("slab lock poisoned")
                    .get(&active.id)
                    .cloned()
                    .ok_or_else(|| Error::CorruptSlab {
                        slab_id: active.id,
                        offset: 0,
                        reason: "active slab missing".into(),
                    })?;
                let version = if chunk.tagged {
                    ENTRY_VERSION_TAGGED
                } else {
                    ENTRY_VERSION
                };
                let header = encode_entry_header(&chunk.hash, chunk.payload.len() as u32, version);
                append_vectored_at(&file, &[&header[..], &chunk.payload[..]], active.len)?;
                placements.push((
                    chunk.hash,
                    ChunkRef {
                        slab_id: active.id,
                        offset: active.len,
                        len: chunk.payload.len() as u32,
                        compressed: chunk.tagged,
                    },
                ));
                active.len += entry_len;
                written += 1;
                bytes_written += entry_len;
            }

            let mut touched: Vec<u64> = placements.iter().map(|(_, r)| r.slab_id).collect();
            touched.sort_unstable();
            touched.dedup();
            volume_fault("commit-slab-written");
            for slab_id in touched {
                let file = self
                    .slabs
                    .read()
                    .expect("slab lock poisoned")
                    .get(&slab_id)
                    .cloned()
                    .ok_or_else(|| Error::CorruptSlab {
                        slab_id,
                        offset: 0,
                        reason: "active slab missing".into(),
                    })?;
                file.sync_data()?;
            }
            volume_fault("commit-slab-synced");
            let mut index = self.chunks.write().expect("chunk lock poisoned");
            for (hash, chunk_ref) in placements {
                index.insert(hash, chunk_ref);
            }
        }

        Ok(ReplicationApplyReport {
            tx: 0,
            chunks_written: written,
            chunks_already_present: already,
            bytes_written,
            duplicate_transaction: false,
        })
    }
}

const PREPARE_FILE: &str = "replication.prepare";
const PREPARE_TMP_FILE: &str = "replication.prepare.tmp";
const PREPARE_MAGIC: &[u8; 8] = b"AFSPREP1";

fn validate_frame_header(frame: &ReplicationFrame) -> Result<()> {
    if frame.version != REPLICATION_FRAME_VERSION {
        return Err(Error::InvalidInput(format!(
            "unsupported replication frame version {} (expected {REPLICATION_FRAME_VERSION})",
            frame.version
        )));
    }
    if frame.tx == 0 {
        return Err(Error::InvalidInput(
            "replication frame tx 0 is invalid".into(),
        ));
    }
    Ok(())
}

fn decode_frame_event(frame: &ReplicationFrame) -> Result<Event> {
    let event: Event = bincode::deserialize(&frame.event)?;
    if event.tx() != frame.tx {
        return Err(Error::InvalidInput(format!(
            "replication frame tx {} does not match event tx {}",
            frame.tx,
            event.tx()
        )));
    }
    Ok(event)
}

fn write_prepared_frame(root: &Path, frame: &ReplicationFrame) -> Result<()> {
    let payload = bincode::serialize(frame)?;
    let mut crc = crc32fast::Hasher::new();
    crc.update(&payload);
    let tmp = root.join(PREPARE_TMP_FILE);
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(PREPARE_MAGIC)?;
    file.write_all(&(payload.len() as u32).to_le_bytes())?;
    file.write_all(&crc.finalize().to_le_bytes())?;
    file.write_all(&payload)?;
    file.sync_all()?;
    drop(file);
    volume_fault("repl-prepare-tmp-synced");
    std::fs::rename(&tmp, root.join(PREPARE_FILE))?;
    volume_fault("repl-prepare-renamed");
    sync_directory(root)
}

fn read_prepared_frame(path: &Path) -> Result<ReplicationFrame> {
    let bytes = std::fs::read(path)?;
    if bytes.len() < 16 || &bytes[..8] != PREPARE_MAGIC {
        return Err(Error::InvalidInput(
            "prepared replication record is corrupt".into(),
        ));
    }
    let len = u32::from_le_bytes(bytes[8..12].try_into().expect("len")) as usize;
    let crc = u32::from_le_bytes(bytes[12..16].try_into().expect("crc"));
    if bytes.len() != 16 + len {
        return Err(Error::InvalidInput(
            "prepared replication record length mismatch".into(),
        ));
    }
    let payload = &bytes[16..];
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(payload);
    if hasher.finalize() != crc {
        return Err(Error::InvalidInput(
            "prepared replication record checksum mismatch".into(),
        ));
    }
    let frame: ReplicationFrame = bincode::deserialize(payload)?;
    validate_frame_header(&frame)?;
    decode_frame_event(&frame)?;
    Ok(frame)
}

fn collect_event_chunk_hashes(event: &Event, hashes: &mut BTreeSet<Hash>) {
    match event {
        Event::CommitBatch { upserts, .. } => {
            for (_, meta) in upserts {
                hashes.extend(meta.chunks.iter().map(|chunk| chunk.hash));
            }
        }
        Event::CommitGroup { batches, .. } | Event::CommitGroupV2 { batches, .. } => {
            for batch in batches {
                for (_, meta) in &batch.upserts {
                    hashes.extend(meta.chunks.iter().map(|chunk| chunk.hash));
                }
            }
        }
        Event::MergeCommit { upserts, .. } => {
            for (_, meta) in upserts {
                hashes.extend(meta.chunks.iter().map(|chunk| chunk.hash));
            }
        }
        Event::Fork { .. }
        | Event::DagExecution { .. }
        | Event::RevokeCapability { .. }
        | Event::Backfill { .. } => {}
    }
}

/// Inline stored payloads carried by a WAL commit event, keyed by chunk
/// hash. These are authoritative before backfill has run, so frame export
/// must prefer them over the (not yet existing) slab copy.
fn event_inline_payloads(event: &Event) -> BTreeMap<Hash, Vec<u8>> {
    match event {
        Event::CommitGroupV2 { payloads, .. } => payloads.iter().cloned().collect(),
        _ => BTreeMap::new(),
    }
}
