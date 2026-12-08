use super::*;

impl Volume {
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
        for (_, path) in journal_segments(&self.root.join("journal"))? {
            if let Some((_, last_tx)) = journal_segment_tx_range(&path)? {
                if last_tx < expected {
                    continue;
                }
            }
            for_each_journal_event(&path, &mut |event| {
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
            let mut chunks = Vec::with_capacity(hashes.len());
            for hash in hashes {
                chunks.push(self.read_stored_replication_chunk(&hash)?);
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
        let event: Event = bincode::deserialize(&frame.event)?;
        if event.tx() != frame.tx {
            return Err(Error::InvalidInput(format!(
                "replication frame tx {} does not match event tx {}",
                frame.tx,
                event.tx()
            )));
        }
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
        self.append_journal(&event, Durability::DataAndJournal)?;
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
        for (_, path) in journal_segments(&self.root.join("journal"))? {
            for_each_journal_event(&path, &mut |event| {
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
            .copied()
            .ok_or_else(|| Error::MissingChunk(hex32(hash)))?;
        let file = self
            .slabs
            .read()
            .expect("slab lock poisoned")
            .get(&chunk_ref.slab_id)
            .cloned()
            .ok_or_else(|| Error::MissingChunk(hex32(hash)))?;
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
        Ok(ReplicationChunk {
            hash: *hash,
            tagged: chunk_ref.compressed,
            payload,
        })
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

fn collect_event_chunk_hashes(event: &Event, hashes: &mut BTreeSet<Hash>) {
    match event {
        Event::CommitBatch { upserts, .. } => {
            for (_, meta) in upserts {
                hashes.extend(meta.chunks.iter().map(|chunk| chunk.hash));
            }
        }
        Event::CommitGroup { batches, .. } => {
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
        Event::Fork { .. } | Event::DagExecution { .. } | Event::RevokeCapability { .. } => {}
    }
}
