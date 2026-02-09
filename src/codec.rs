use anyhow::Result;
use bytes::{BufMut, BytesMut};
use futures::io::{AsyncReadExt, AsyncWriteExt};

pub async fn write_frame<W>(w: &mut W, body: &[u8]) -> Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    let mut buf = BytesMut::with_capacity(4 + body.len());
    buf.put_u32(body.len() as u32);
    buf.extend_from_slice(body);
    w.write_all(&buf).await?;
    Ok(())
}

pub async fn read_frame<R>(r: &mut R) -> Result<Vec<u8>>
where
    R: AsyncReadExt + Unpin,
{
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;

    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    Ok(body)
}
