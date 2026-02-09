use anyhow::Result;
use bytes::{BufMut, BytesMut};
use futures::{AsyncReadExt, AsyncWriteExt, future::poll_fn};
use serde_json::{Value, json};
use std::result::Result::Ok;
use tokio::net::TcpListener;
use tokio_util::compat::TokioAsyncReadCompatExt;
use yamux::{Config, Connection, Mode, Stream};
#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:9011").await?;

    // tcp连接
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let socket = socket.compat();

        let mut conn: Connection<tokio_util::compat::Compat<tokio::net::TcpStream>> =
            Connection::new(socket, Config::default(), Mode::Server);

        tokio::spawn(async move {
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
                        break;
                    }
                }
            }
        });
    }

    // Ok(())
}

async fn handle_stream(mut stream: Stream) {
    loop {
        if let Some(body) = read_frame(&mut stream).await {
            let mut v: Value = match serde_json::from_slice(&body) {
                Ok(val) => val,
                Err(_) => continue, // 如果JSON解析失败，则继续等待下一条消息
            };
            println!("server got request: {}", v);
            if let Value::Object(map) = &mut v {
                map.insert("resp".into(), json!(true));
            }

            let out = serde_json::to_vec(&v).unwrap_or_default();
            if write_frame(&mut stream, &out).await.is_none() {
                break; // 如果写入失败则退出循环
            }
        } else {
            // 当 read_frame 返回 None 时，表示连接已关闭，退出循环
            break;
        }
    }
}

pub async fn read_frame<R>(r: &mut R) -> Option<Vec<u8>>
where
    R: AsyncReadExt + Unpin,
{
    // 用于存储长度字节的缓冲区
    let mut len_buf = [0u8; 4];
    let mut offset = 0;

    // 循环读取直到获得完整的长度头部
    while offset < 4 {
        match r.read(&mut len_buf[offset..]).await {
            Ok(0) => return None, // 连接已关闭
            Ok(n) => offset += n,
            Err(_) => return None, // 发生错误
        }
    }

    let len = u32::from_be_bytes(len_buf) as usize;
    println!("read frame len: {}", len);

    // 创建一个缓冲区用于接收数据
    let mut buffer = Vec::with_capacity(len);
    unsafe {
        buffer.set_len(len);
    } // 设置缓冲区长度而不初始化内容

    let mut offset = 0;
    // 循环读取直到获得完整的消息体
    while offset < len {
        match r.read(&mut buffer[offset..]).await {
            Ok(0) => return None, // 连接已关闭
            Ok(n) => offset += n,
            Err(_) => return None, // 发生错误
        }
    }

    Some(buffer)
}

pub async fn write_frame<W>(w: &mut W, body: &[u8]) -> Option<()>
where
    W: AsyncWriteExt + Unpin,
{
    let mut buf = BytesMut::with_capacity(4 + body.len());
    buf.put_u32(body.len() as u32);
    buf.extend_from_slice(body);
    match w.write_all(&buf).await {
        Ok(_) => Some(()),
        Err(_) => None, // 写入失败，返回None表示连接可能断开
    }
}
