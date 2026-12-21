//! Length-prefixed framing: each frame is a 4-byte big-endian length
//! followed by that many payload bytes.
//!
//! Frames are capped at a maximum size so that a peer cannot make us
//! allocate an arbitrary amount of memory with a single length prefix, and
//! so that a payload whose length does not fit in the prefix is refused
//! rather than written with a wrapped (wrong) length.
//!
//! The first frame each way is a [`Hello`]: see [`greet`].

use lateen_core::{
    TransportError,
    hello::{Hello, Incompatible},
};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The largest frame payload, in bytes, that [`read_frame`] will accept and
/// [`write_frame`] will send: 16 MiB.
///
/// Use [`read_frame_with_limit`] and [`write_frame_with_limit`] to apply a
/// different limit.
pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// Builds the 4-byte big-endian length prefix for a payload of `len` bytes.
///
/// Returns an [`io::ErrorKind::InvalidInput`] error if `len` is over
/// `max_len` or does not fit in a `u32`.
pub fn encode_len_prefix(len: usize, max_len: usize) -> io::Result<[u8; 4]> {
    if len > max_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("frame of {len} bytes exceeds the maximum of {max_len} bytes"),
        ));
    }
    let len = u32::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("frame of {len} bytes does not fit in a 4-byte length prefix"),
        )
    })?;
    Ok(len.to_be_bytes())
}

/// Writes a length-prefixed (4-byte big-endian) frame of at most
/// [`DEFAULT_MAX_FRAME_SIZE`] bytes.
///
/// A larger payload is refused with [`io::ErrorKind::InvalidInput`] and
/// nothing is written.
pub async fn write_frame(writer: &mut (impl AsyncWrite + Unpin), data: &[u8]) -> io::Result<()> {
    write_frame_with_limit(writer, data, DEFAULT_MAX_FRAME_SIZE).await
}

/// Writes a length-prefixed (4-byte big-endian) frame of at most `max_len`
/// bytes.
///
/// A larger payload is refused with [`io::ErrorKind::InvalidInput`] and
/// nothing is written.
pub async fn write_frame_with_limit(
    writer: &mut (impl AsyncWrite + Unpin),
    data: &[u8],
    max_len: usize,
) -> io::Result<()> {
    let len = encode_len_prefix(data.len(), max_len)?;
    // One write, not two: a prefix written on its own goes out in a tiny TCP
    // segment, and with Nagle's algorithm on, the payload then waits for the
    // peer to ACK it, which a peer delaying its ACKs can take tens of
    // milliseconds to do.
    let mut frame = Vec::with_capacity(len.len() + data.len());
    frame.extend_from_slice(&len);
    frame.extend_from_slice(data);
    writer.write_all(&frame).await
}

/// Reads a length-prefixed (4-byte big-endian) frame of at most
/// [`DEFAULT_MAX_FRAME_SIZE`] bytes.
///
/// A larger length prefix is rejected with [`io::ErrorKind::InvalidData`]
/// before any buffer is allocated for the payload. The stream is then out of
/// sync, so callers should drop the connection.
pub async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    read_frame_with_limit(reader, DEFAULT_MAX_FRAME_SIZE).await
}

/// Reads a length-prefixed (4-byte big-endian) frame of at most `max_len`
/// bytes.
///
/// A larger length prefix is rejected with [`io::ErrorKind::InvalidData`]
/// before any buffer is allocated for the payload. The stream is then out of
/// sync, so callers should drop the connection.
pub async fn read_frame_with_limit(
    reader: &mut (impl AsyncRead + Unpin),
    max_len: usize,
) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await?;
    let prefix = u32::from_be_bytes(len_buf);
    let len = usize::try_from(prefix)
        .ok()
        .filter(|&len| len <= max_len)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("frame length prefix {prefix} exceeds the maximum of {max_len} bytes"),
            )
        })?;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

/// The largest hello frame [`read_hello`] accepts, in bytes.
const MAX_HELLO_SIZE: usize = 1024;

/// Sends `ours` as a frame, and flushes it.
pub async fn write_hello(writer: &mut (impl AsyncWrite + Unpin), ours: &Hello) -> io::Result<()> {
    write_frame(writer, &ours.to_bytes()).await?;
    writer.flush().await
}

/// Reads the peer's [`PeerHello`](lateen_core::hello::PeerHello) frame and
/// [checks](Hello::check) it against `ours`.
///
/// Fails with [`TransportError::Incompatible`] if it doesn't match, and with
/// [`TransportError::ConnectionClosed`] if the peer closes first.
pub async fn read_hello(
    reader: &mut (impl AsyncRead + Unpin),
    ours: &Hello,
) -> Result<(), TransportError> {
    let bytes = match read_frame_with_limit(reader, MAX_HELLO_SIZE).await {
        Ok(bytes) => bytes,
        // Over the limit: the peer speaks something else.
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            return Err(Incompatible::NoHello.into());
        }
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(TransportError::ConnectionClosed);
        }
        Err(e) => return Err(e.into()),
    };
    Ok(ours.check_bytes(&bytes)?)
}

/// The peer check over a byte stream: sends `ours`, then reads the peer's
/// [`PeerHello`](lateen_core::hello::PeerHello) and checks it, as
/// [`read_hello`] does. Each side of a connection greets the other before
/// sending anything else.
pub async fn greet(
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
    ours: &Hello,
) -> Result<(), TransportError> {
    // Each side writes before it reads, so neither waits on the other.
    write_hello(writer, ours).await?;
    read_hello(reader, ours).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::TestCase;
    use hegel::generators as gs;

    /// write_frame followed by read_frame returns the original bytes.
    #[tokio::test]
    #[hegel::test]
    async fn roundtrip(tc: TestCase) {
        let data = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(4096));
        let mut buf: Vec<u8> = Vec::new();
        write_frame(&mut buf, &data).await.unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let got = read_frame(&mut cursor).await.unwrap();
        assert_eq!(got, data);
    }

    /// The 4-byte prefix encodes the payload length as a big-endian u32.
    #[tokio::test]
    #[hegel::test]
    async fn length_prefix_encoding(tc: TestCase) {
        let data = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(4096));
        let mut buf: Vec<u8> = Vec::new();
        write_frame(&mut buf, &data).await.unwrap();
        let prefix = u32::from_be_bytes(buf[..4].try_into().unwrap());
        assert_eq!(prefix as usize, data.len());
        assert_eq!(buf.len(), 4 + data.len());
    }

    /// A frame exactly at the limit round-trips: the limit is inclusive.
    #[tokio::test]
    #[hegel::test]
    async fn frame_at_limit_roundtrips(tc: TestCase) {
        let data = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(4096));
        let max_len = data.len();
        let mut buf: Vec<u8> = Vec::new();
        write_frame_with_limit(&mut buf, &data, max_len)
            .await
            .unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let got = read_frame_with_limit(&mut cursor, max_len).await.unwrap();
        assert_eq!(got, data);
    }

    /// Any prefix and body read as the prefix says, and no allocation
    /// exceeds the limit beyond a few bytes for an error. A prefix over the
    /// limit is rejected as InvalidData after reading only the prefix.
    #[tokio::test]
    #[hegel::test(test_cases = 500)]
    async fn arbitrary_input_reads_within_the_limit(tc: TestCase) {
        let max_len = match tc.draw(gs::integers::<u8>().max_value(2)) {
            0 => tc.draw(gs::integers::<usize>().max_value(64)),
            1 => usize::try_from(tc.draw(gs::integers::<u32>())).unwrap(),
            _ => tc.draw(gs::integers::<usize>()),
        };
        let prefix = if tc.draw(gs::booleans()) {
            tc.draw(gs::integers::<u32>().max_value(64))
        } else {
            tc.draw(gs::integers::<u32>())
        };
        let len = usize::try_from(prefix).unwrap();
        // A frame within a large limit may rightly be large; keep it small.
        tc.assume(len <= 4096 || len > max_len);
        let mut input = prefix.to_be_bytes().to_vec();
        input.extend(tc.draw(gs::binary().max_size(80)));
        if tc.draw(gs::weighted_booleans(0.2)) {
            input.truncate(tc.draw(gs::integers::<usize>().max_value(4)));
        }

        let mut cursor = std::io::Cursor::new(input.clone());
        peak::start();
        let read = read_frame_with_limit(&mut cursor, max_len).await;
        let peak = peak::stop();
        assert!(peak <= max_len.max(256), "allocated {peak} bytes");

        if input.len() < 4 {
            assert_eq!(read.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        } else if len > max_len {
            assert_eq!(read.unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert_eq!(cursor.position(), 4);
        } else if input.len() - 4 < len {
            assert_eq!(read.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        } else {
            assert_eq!(read.unwrap(), input[4..4 + len]);
            assert_eq!(cursor.position(), u64::try_from(4 + len).unwrap());
        }
    }

    /// Records the largest allocation this thread makes between `start` and
    /// `stop`.
    mod peak {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::cell::Cell;

        struct Tracking;

        #[global_allocator]
        static ALLOCATOR: Tracking = Tracking;

        thread_local! {
            static PEAK: Cell<Option<usize>> = const { Cell::new(None) };
        }

        pub fn start() {
            PEAK.set(Some(0));
        }

        pub fn stop() -> usize {
            PEAK.replace(None).unwrap_or(0)
        }

        fn record(size: usize) {
            // Fails only while the thread is torn down, when nothing is
            // tracked.
            let _ = PEAK.try_with(|peak| {
                if let Some(most) = peak.get() {
                    peak.set(Some(most.max(size)));
                }
            });
        }

        // SAFETY: every call goes to `System` unchanged.
        unsafe impl GlobalAlloc for Tracking {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                record(layout.size());
                unsafe { System.alloc(layout) }
            }

            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                record(layout.size());
                unsafe { System.alloc_zeroed(layout) }
            }

            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
                record(new_size);
                unsafe { System.realloc(ptr, layout, new_size) }
            }

            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                unsafe { System.dealloc(ptr, layout) }
            }
        }
    }

    /// The default limit rejects a maximal `FF FF FF FF` prefix instead of
    /// allocating 4 GiB and waiting for the body.
    #[tokio::test]
    async fn read_frame_rejects_max_prefix_by_default() {
        let mut cursor = std::io::Cursor::new(vec![0xFF; 4]);
        let err = read_frame(&mut cursor).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    /// A payload over the limit is refused with InvalidInput and nothing is
    /// written.
    #[tokio::test]
    #[hegel::test]
    async fn oversized_write_is_refused(tc: TestCase) {
        let data = tc.draw(gs::vecs(gs::integers::<u8>()).min_size(1).max_size(4096));
        let max_len = tc.draw(gs::integers::<usize>().max_value(data.len() - 1));
        let mut buf: Vec<u8> = Vec::new();
        let err = write_frame_with_limit(&mut buf, &data, max_len)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(buf.is_empty());
    }

    /// write_frame applies DEFAULT_MAX_FRAME_SIZE.
    #[tokio::test]
    async fn write_frame_refuses_over_default_limit() {
        let data = vec![0u8; DEFAULT_MAX_FRAME_SIZE + 1];
        let mut buf: Vec<u8> = Vec::new();
        let err = write_frame(&mut buf, &data).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(buf.is_empty());
    }

    /// A length that does not fit in a u32 is refused, rather than wrapped,
    /// even when the limit would allow it.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn prefix_refuses_lengths_over_u32() {
        let err = encode_len_prefix(u32::MAX as usize + 1, usize::MAX).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            encode_len_prefix(u32::MAX as usize, usize::MAX).unwrap(),
            [0xFF; 4]
        );
    }
}
