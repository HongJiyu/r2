use anyhow::Result;
use bytes::{BufMut, BytesMut};
use futures::{AsyncWriteExt, future::poll_fn};
use serde_json::json;
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{Duration, sleep},
};
use tokio_util::compat::TokioAsyncReadCompatExt;
use yamux::{Config, Connection, Mode, Stream};

#[tokio::main]
async fn main() -> Result<()> {
    let socket = TcpStream::connect("127.0.0.1:9011").await?;
    let socket = socket.compat();

    let conn = Connection::new(socket, Config::default(), Mode::Client);

    // 用 channel 和 connection driver 通信
    let (cmd_tx, cmd_rx) = mpsc::channel::<mpsc::Sender<Stream>>(8);

    // 🔑 启动 connection driver（核心）
    tokio::spawn(connection_driver(conn, cmd_rx));

    // 业务侧：请求创建 stream
    for i in 0..2 {
        let (reply_tx, mut reply_rx) = mpsc::channel(1);

        cmd_tx.send(reply_tx).await.unwrap();

        let stream = reply_rx.recv().await.unwrap();
        println!("client new stream {}", i + 1);

        tokio::spawn(handle_stream(stream));

        sleep(Duration::from_secs(1)).await;
    }

    Ok(())
}

//
// ================= connection driver =================
//

async fn connection_driver<T>(
    mut conn: Connection<T>,
    mut cmd_rx: mpsc::Receiver<mpsc::Sender<Stream>>,
) -> Result<()>
where
    T: futures::AsyncRead + futures::AsyncWrite + Unpin,
{
    loop {
        tokio::select! {
            // outbound：业务请求新 stream
            Some(reply) = cmd_rx.recv() => {
                let stream =
                    poll_fn(|cx| conn.poll_new_outbound(cx)).await?;
                let _ = reply.send(stream).await;
            }

            // inbound：必须持续 poll（ACK / window / data）
            inbound = poll_fn(|cx| conn.poll_next_inbound(cx)) => {
                match inbound {
                    Some(Ok(stream)) => {
                        println!("client got inbound stream (ignored)");
                        tokio::spawn(async move {
                            let _ = handle_stream(stream).await;
                        });
                    }
                    Some(Err(e)) => return Err(e.into()),
                    None => return Ok(()),
                }
            }
        }
    }
}

//
// ================= stream handler =================
//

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
