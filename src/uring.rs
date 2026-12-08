use io_uring::{opcode, types, IoUring, Probe};
use std::cell::RefCell;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::sync::OnceLock;

const MAX_IOV_PER_WRITE: usize = 1024;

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
            .user_data(1);
            // SAFETY: the file and all piece buffers outlive this synchronous wait;
            // the kernel operation is complete before this function returns.
            unsafe {
                ring.submission().push(&entry).map_err(|_| {
                    io::Error::new(io::ErrorKind::WouldBlock, "io_uring submission queue full")
                })?;
            }
            ring.submit_and_wait(1)?;
            let completion = ring
                .completion()
                .next()
                .ok_or_else(|| io::Error::other("missing io_uring write completion"))?;
            let result = completion.result();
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
    use super::writev_at;
    use std::os::unix::fs::FileExt;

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
}
