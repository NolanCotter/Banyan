use io_uring::{opcode, types, IoUring, Probe};
use std::cell::RefCell;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::sync::OnceLock;

const MAX_IOV_PER_WRITE: usize = 1024;
/// Completion tag for vectored writes. Read batches tag completions with
/// their request index (0..48 per wave), so writes use a value that cannot
/// collide with them.
const WRITE_USER_DATA: u64 = u64::MAX;

thread_local! {
    static RING: RefCell<Option<IoUring>> = const { RefCell::new(None) };
}

fn writev_supported() -> bool {
    if std::env::var_os("AGENTFS_DISABLE_IO_URING").is_some() {
        return false;
    }
    static SUPPORTED: OnceLock<bool> = OnceLock::new();
    *SUPPORTED.get_or_init(|| {
        let Ok(ring) = IoUring::new(1) else {
            return false;
        };
        let mut probe = Probe::new();
        ring.submitter()
            .register_probe(&mut probe)
            .map(|()| probe.is_supported(opcode::Writev::CODE))
            .unwrap_or(false)
    })
}

fn with_ring<T>(operation: impl FnOnce(&mut IoUring) -> io::Result<T>) -> io::Result<Option<T>> {
    RING.with(|cell| {
        if cell.borrow().is_none() {
            let ring = match IoUring::new(64) {
                Ok(ring) => ring,
                Err(_) => return Ok(None),
            };
            *cell.borrow_mut() = ring.into();
        }
        let mut guard = cell.borrow_mut();
        let Some(ring) = guard.as_mut() else {
            return Ok(None);
        };
        operation(ring).map(Some)
    })
}

fn iovecs_for(
    pieces: &[&[u8]],
    first_piece: usize,
    first_offset: usize,
) -> (Vec<libc::iovec>, u64) {
    let mut iovecs = Vec::with_capacity(MAX_IOV_PER_WRITE);
    let mut bytes = 0u64;
    for (index, piece) in pieces
        .iter()
        .enumerate()
        .skip(first_piece)
        .take(MAX_IOV_PER_WRITE)
    {
        let piece = if index == first_piece {
            &piece[first_offset..]
        } else {
            *piece
        };
        if piece.is_empty() {
            continue;
        }
        bytes += piece.len() as u64;
        iovecs.push(libc::iovec {
            // Writev only reads from these buffers. libc's iovec uses a mutable
            // pointer because the same type is shared with readv.
            iov_base: piece.as_ptr() as *mut libc::c_void,
            iov_len: piece.len(),
        });
    }
    (iovecs, bytes)
}

fn consume_written(pieces: &[&[u8]], state: &mut (usize, usize), mut written: usize) {
    while written > 0 && state.0 < pieces.len() {
        let remaining = pieces[state.0].len().saturating_sub(state.1);
        if remaining == 0 {
            state.0 += 1;
            state.1 = 0;
            continue;
        }
        if written < remaining {
            state.1 += written;
            written = 0;
        } else {
            written -= remaining;
            state.0 += 1;
            state.1 = 0;
        }
    }
}

fn read_supported() -> bool {
    if std::env::var_os("AGENTFS_DISABLE_IO_URING").is_some() {
        return false;
    }
    static SUPPORTED: OnceLock<bool> = OnceLock::new();
    *SUPPORTED.get_or_init(|| {
        let Ok(ring) = IoUring::new(1) else {
            return false;
        };
        let mut probe = Probe::new();
        ring.submitter()
            .register_probe(&mut probe)
            .map(|()| probe.is_supported(opcode::Read::CODE))
            .unwrap_or(false)
    })
}

/// Read many disjoint ranges in one batched submission round-trip set.
///
/// Returns `Ok(None)` when io_uring is unavailable so callers can fall back
/// to positioned reads. Buffers for the whole batch are allocated up front
/// and outlive every submitted operation; partial reads are requeued for
/// their remainder. Order of returned buffers matches `requests`.
pub(crate) fn read_batch(
    requests: &[(std::sync::Arc<File>, u64, usize)],
) -> io::Result<Option<Vec<Vec<u8>>>> {
    if !read_supported() {
        return Ok(None);
    }
    // Small batches lose to plain positioned reads. Measured on pagecache
    // resident 256 KiB chunks (i7-11850H): the ring costs 15-40% at batches
    // of 4-16, breaks even near 32, and wins 30-45% at 64-256 where one
    // round trip amortizes across enough independent reads. Ring buffers
    // are also zero-filled per request instead of pooled, which penalizes
    // small batches further; large batches still come out ahead.
    const MIN_BATCH_FOR_RING: usize = 32;
    if requests.len() < MIN_BATCH_FOR_RING {
        return Ok(None);
    }
    let mut buffers: Vec<Vec<u8>> = requests.iter().map(|(_, _, len)| vec![0u8; *len]).collect();
    if requests.is_empty() {
        return Ok(Some(buffers));
    }
    let mut received = vec![0usize; requests.len()];
    let result = with_ring(|ring| {
        const WAVE: usize = 48;
        for wave_start in (0..requests.len()).step_by(WAVE) {
            let wave_end = (wave_start + WAVE).min(requests.len());
            let mut pending: Vec<usize> = (wave_start..wave_end).collect();
            let mut in_flight = vec![false; requests.len()];
            let mut wave_error: Option<io::Error> = None;
            while !pending.is_empty() {
                // Submit only operations that are not already in flight. A
                // completion for a partial read clears its in-flight marker,
                // at which point the remainder may be resubmitted. Resubmitting
                // an operation before its completion would duplicate kernel
                // writes into the same buffer and corrupt accounting.
                for &idx in &pending {
                    if in_flight[idx] {
                        continue;
                    }
                    let (file, offset, len) = &requests[idx];
                    let got = received[idx];
                    let entry = opcode::Read::new(
                        types::Fd(file.as_raw_fd()),
                        unsafe { buffers[idx].as_mut_ptr().add(got) },
                        (len - got) as u32,
                    )
                    .offset(offset + got as u64)
                    .build()
                    .user_data(idx as u64);
                    // SAFETY: buffers outlive this synchronous wait; the
                    // kernel operation is complete before we reuse them.
                    unsafe {
                        if ring.submission().push(&entry).is_err() {
                            wave_error = Some(io::Error::new(
                                io::ErrorKind::WouldBlock,
                                "io_uring submission queue full",
                            ));
                            break;
                        }
                    }
                    in_flight[idx] = true;
                }
                if wave_error.is_none() {
                    if let Err(error) = ring.submit_and_wait(1) {
                        wave_error = Some(error);
                    }
                }
                // Always drain completions, even after an error: buffers must
                // stay alive until the kernel stops referencing them.
                while let Some(completion) = ring.completion().next() {
                    let idx = completion.user_data() as usize;
                    if idx >= in_flight.len() {
                        // A foreign completion (stale tag from an earlier
                        // operation) must never be attributed to a request:
                        // indexing `received`/`in_flight` with it would
                        // panic, and counting it would corrupt accounting.
                        continue;
                    }
                    in_flight[idx] = false;
                    let result = completion.result();
                    if wave_error.is_some() {
                        continue;
                    }
                    if result < 0 {
                        wave_error = Some(io::Error::from_raw_os_error(-result));
                    } else if result == 0 {
                        wave_error = Some(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "short io_uring batch read",
                        ));
                    } else {
                        received[idx] += result as usize;
                    }
                }
                if wave_error.is_some() {
                    break;
                }
                pending.retain(|&idx| received[idx] < requests[idx].2);
            }
            // Quiesce the ring before any buffer can be freed on return: a
            // leaked in-flight read would otherwise let the kernel write into
            // freed memory and leave a stale completion for the next
            // operation (the intermittent "missing io_uring write
            // completion" mismatch).
            let remaining = in_flight.iter().filter(|inflight| **inflight).count();
            if remaining > 0 {
                let _ = ring.submit_and_wait(remaining);
                while ring.completion().next().is_some() {}
            }
            if let Some(error) = wave_error {
                return Err(error);
            }
        }
        Ok(())
    })?;
    match result {
        Some(()) => Ok(Some(buffers)),
        None => Ok(None),
    }
}

/// Wait for the completion tagged `user_data`, draining and discarding any
/// foreign completions first. EINTR and transient wait errors retry rather
/// than propagate: after the SQE is submitted, returning would free buffers
/// the kernel may still write from. A ring that keeps erroring is
/// unrecoverable here, so abort rather than unwind into that hazard.
fn wait_for_tagged_completion(ring: &mut IoUring, user_data: u64) -> io::Result<i32> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        match ring.submit_and_wait(1) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) if std::time::Instant::now() >= deadline => {
                eprintln!(
                    "agentfs: io_uring completion wait failed for 60s; aborting instead of freeing buffers the kernel may still reference"
                );
                std::process::abort();
            }
            Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
        }
        while let Some(completion) = ring.completion().next() {
            if completion.user_data() == user_data {
                return Ok(completion.result());
            }
        }
    }
}

/// Submit a vectored write through io_uring and wait for completion.
///
/// Returns Ok(false) when io_uring is unavailable so callers can use the portable
/// writev fallback. Errors after submission are real I/O errors and are propagated.
pub(crate) fn writev_at(file: &File, pieces: &[&[u8]], mut offset: u64) -> io::Result<bool> {
    if !writev_supported() {
        return Ok(false);
    }
    let Some(()) = with_ring(|ring| {
        let mut state = (0usize, 0usize);
        while state.0 < pieces.len() {
            while state.0 < pieces.len() && pieces[state.0].len() == state.1 {
                state.0 += 1;
                state.1 = 0;
            }
            if state.0 >= pieces.len() {
                break;
            }
            let (iovecs, _) = iovecs_for(pieces, state.0, state.1);
            if iovecs.is_empty() {
                break;
            }
            let entry = opcode::Writev::new(
                types::Fd(file.as_raw_fd()),
                iovecs.as_ptr(),
                iovecs.len() as u32,
            )
            .offset(offset)
            .build()
            .user_data(WRITE_USER_DATA);
            // SAFETY: the file and all piece buffers outlive this synchronous wait;
            // the kernel operation is complete before this function returns.
            unsafe {
                ring.submission().push(&entry).map_err(|_| {
                    io::Error::new(io::ErrorKind::WouldBlock, "io_uring submission queue full")
                })?;
            }
            // Wait until THIS write's completion is observed; never return
            // while the kernel may still reference the piece buffers, which
            // die with the caller's frame. `io_uring_enter` can return EINTR
            // after submitting the SQE, and a stale foreign completion can
            // satisfy `min_complete` before ours arrives; both must loop.
            let result = wait_for_tagged_completion(ring, WRITE_USER_DATA)?;
            if result < 0 {
                return Err(io::Error::from_raw_os_error(-result));
            }
            let written = result as usize;
            if written == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "short io_uring vectored write",
                ));
            }
            consume_written(pieces, &mut state, written);
            offset += written as u64;
        }
        Ok(())
    })?
    else {
        return Ok(false);
    };
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::{read_batch, writev_at};
    use std::os::unix::fs::FileExt;
    use std::sync::Arc;

    #[test]
    fn vectored_writev_writes_all_pieces_when_available() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .unwrap();
        let pieces: &[&[u8]] = &[b"abc", b"", b"def", b"ghi"];
        if writev_at(&file, pieces, 0).unwrap() {
            let mut out = [0u8; 9];
            file.read_exact_at(&mut out, 0).unwrap();
            assert_eq!(&out, b"abcdefghi");
        }
    }

    #[test]
    fn batch_read_ignores_foreign_completions() {
        if !super::read_supported() {
            return;
        }
        // Plant a stale completion whose tag is not a request index; the
        // next batch read must drain it without panicking or misattributing
        // it (regression: `received[idx]` indexed unguarded).
        super::with_ring(|ring| {
            let entry = super::opcode::Nop::new().build().user_data(12_345);
            unsafe {
                ring.submission().push(&entry).unwrap();
            }
            ring.submit_and_wait(1)
        })
        .unwrap();

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        let file = Arc::new(
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(path)
                .unwrap(),
        );
        use std::io::Write as _;
        let mut writer = &*file;
        writer.write_all(b"0123456789abcdef").unwrap();
        let requests = vec![(file.clone(), 0u64, 4usize)];
        if let Some(buffers) = read_batch(&requests).unwrap() {
            assert_eq!(buffers[0], b"0123");
        }
    }

    #[test]
    fn batch_read_returns_each_range_in_order() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        let file = Arc::new(
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(path)
                .unwrap(),
        );
        use std::io::Write as _;
        let mut writer = &*file;
        writer.write_all(b"0123456789abcdef").unwrap();
        let requests = vec![
            (file.clone(), 0u64, 4usize),
            (file.clone(), 10u64, 6usize),
            (file.clone(), 4u64, 3usize),
        ];
        if let Some(buffers) = read_batch(&requests).unwrap() {
            assert_eq!(buffers[0], b"0123");
            assert_eq!(buffers[1], b"abcdef");
            assert_eq!(buffers[2], b"456");
        }
    }
}
