use anyhow::Result;
use bytes::Bytes;
use chrono::Local;
use futures_util::SinkExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::StreamExt;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
static INVALID_JSON: &[u8] = b"{\"error\":\"Invalid JSON\",\"clientId\":\"opsAgent\"}\n";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RecvData {
    name: String,
    seq: u64,
}

async fn handle_message(
    writer: &mut Framed<TcpStream, LengthDelimitedCodec>,
    socket_id: usize,
    buffer: &[u8],
) -> Result<()> {
    println!(
        "Socket {}: Handling message data length: {}",
        socket_id,
        buffer.len()
    );

    let timestamp = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();

    let command: RecvData = match serde_json::from_slice(buffer) {
        Ok(v) => v,
        Err(_) => {
            writer.send(INVALID_JSON.into()).await?;
            return Ok(());
        }
    };

    let command_name = command.name;
    let command_seq = command.seq;

    let response_data = json!({
        "clientId": "opsAgent",
        "name": command_name,
        "seq": command_seq,
        "tmstamp": timestamp
    });

    writer
        .send(serialize_to_bytes(&response_data).unwrap())
        .await?;

    println!("Socket {}: Sent response", socket_id);

    Ok(())
}

async fn handle_connection(socket: TcpStream, socket_id: usize) -> Result<()> {
    let codec = LengthDelimitedCodec::builder()
        .length_field_length(4)
        .max_frame_length(16 * 1024 * 1024)
        .new_codec();
    let mut framed = Framed::new(socket, codec);

    while let Some(Ok(msg)) = framed.next().await {
        if let Err(e) = handle_message(&mut framed, socket_id, &msg).await {
            eprintln!("Error handling message for socket {}: {}", socket_id, e);
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("TCP Server listening on 127.0.0.1:8080");

    let mut socket_counter = 0;

    loop {
        let (socket, addr) = listener.accept().await?;
        socket_counter += 1;

        println!(
            "New connection from: {} (socket_id: {})",
            addr, socket_counter
        );

        // 为每个连接创建一个独立的任务
        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, socket_counter).await {
                eprintln!("Error handling connection {}: {}", socket_counter, e);
            }
        });
    }
}

fn serialize_to_bytes(value: &Value) -> Result<Bytes> {
    let mut buf = Vec::new();
    serde_json::to_writer(&mut buf, value)?;
    Ok(buf.into()) // Vec<u8> → Bytes（零拷贝）
}
