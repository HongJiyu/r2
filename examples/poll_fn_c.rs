use anyhow::Result;
use bytes::{BufMut, BytesMut};
use futures::{AsyncWriteExt, future::poll_fn};
use serde_json::json;
use tokio::{
    net::TcpStream,
    task::JoinSet,
    time::{Duration, sleep},
};
use tokio_util::compat::TokioAsyncReadCompatExt;
use yamux::{Config, Connection, Mode, Stream};

#[tokio::main]
async fn main() -> Result<()> {
    let socket = TcpStream::connect("127.0.0.1:9011").await?;
    let socket = socket.compat();

    let mut conn = Connection::new(socket, Config::default(), Mode::Client);
    let mut task = JoinSet::new();
    task.spawn(async {
        loop {
            match poll_fn(|ctx| conn.poll_next_inbound(ctx)).await {
                Some(Ok(stream)) => {
                    tokio::spawn(async move {
                        handle_stream(stream).await;
                    });
                }
                Some(Err(e)) => {
                    println!("error: {}", e)
                }
                None => {
                    println!("client stream closed");
                }
            }
        }
    });

    for _ in 0..2 {
        let poll_new_outbound =
            poll_fn(|ctx: &mut std::task::Context<'_>| conn.poll_new_outbound(ctx));
        match poll_new_outbound.await {
            Ok(stream) => {
                task.spawn(handle_stream(stream));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }

    task.join_all().await;

    Ok(())
}

async fn handle_stream(mut stream: Stream) -> Result<()> {
    let data = json!({
        "name": "test",
    });

    write_frame(&mut stream, data.to_string().as_bytes()).await?;
    println!("client send: {}", data);

    // ⚠️ 即使 sleep，也不会卡 connection
    sleep(Duration::from_secs(5)).await;

    Ok(())
}

//
// ================= framing =================
//

async fn write_frame<W>(w: &mut W, body: &[u8]) -> Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    let mut buf = BytesMut::with_capacity(4 + body.len());
    buf.put_u32(body.len() as u32);
    buf.extend_from_slice(body);

    w.write_all(&buf).await?;
    println!("write frame len: {}", body.len());
    Ok(())
}
