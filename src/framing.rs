use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Writes a length-prefixed (4-byte big-endian) frame.
pub async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    data: &[u8],
) -> std::io::Result<()> {
    let len = (data.len() as u32).to_be_bytes();
    writer.write_all(&len).await?;
    writer.write_all(data).await
}

/// Reads a length-prefixed (4-byte big-endian) frame.
pub async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::generators as gs;
    use hegel::TestCase;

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
}
