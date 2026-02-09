use anyhow::Result;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() -> Result<()> {
    println!("Connecting to server...");

    let mut stream = TcpStream::connect("127.0.0.1:8080").await?;
    println!("Connected to server!");

    // 构造测试消息 - 符合服务端期望的JSON格式
    let message_json = json!({
        "name": "test_command",
        "seq": 1
    });
    let message_data = message_json.to_string();
    let message_bytes = message_data.as_bytes();
    let message_size = message_bytes.len() as u64;

    let mut packet = Vec::new();
    packet.extend_from_slice(&message_size.to_be_bytes());
    // packet.extend_from_slice(&flags.to_be_bytes());
    packet.extend_from_slice(message_bytes);

    // 发送消息
    stream.write_all(&packet).await?;
    println!(
        "Sent message with size: {}, data: {}",
        message_size, message_data
    );

    // 接收服务器响应
    println!("Waiting for server response...");
    let mut response_buf = vec![0u8; 1024];
    let bytes_read = stream.read(&mut response_buf).await?;

    if bytes_read >= 8 {
        // 解析响应格式: [4字节长度][4字节flags][数据]
        let response_size = u64::from_be_bytes([
            response_buf[0],
            response_buf[1],
            response_buf[2],
            response_buf[3],
            response_buf[4],
            response_buf[5],
            response_buf[6],
            response_buf[7],
        ]) as usize;

        // let response_flags = i32::from_be_bytes([]);

        let response_data = String::from_utf8_lossy(&response_buf[8..8 + response_size]);

        println!(
            "Received response: size={}, data='{}'",
            response_size, response_data
        );
    }

    // 发送第二条消息测试分包处理
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let message_json2 = json!({
        "name": "heartbeat",
        "seq": 2
    });
    let message_data2 = message_json2.to_string();
    let message_bytes2 = message_data2.as_bytes();
    let message_size2 = message_bytes2.len() as u64;
    // let flags2 = -0x789ABCDEi32;

    let mut packet2 = Vec::new();
    packet2.extend_from_slice(&message_size2.to_be_bytes());
    // packet2.extend_from_slice(&flags2.to_be_bytes());
    packet2.extend_from_slice(message_bytes2);

    stream.write_all(&packet2).await?;
    println!(
        "Sent second message with size: {}, data: {}",
        message_size2, message_data2
    );

    // 接收第二个响应
    let bytes_read = stream.read(&mut response_buf).await?;

    if bytes_read >= 8 {
        let response_size = u64::from_be_bytes([
            response_buf[0],
            response_buf[1],
            response_buf[2],
            response_buf[3],
            response_buf[4],
            response_buf[5],
            response_buf[6],
            response_buf[7],
        ]) as usize;

        let response_data = String::from_utf8_lossy(&response_buf[8..8 + response_size]);

        println!(
            "Received second response: size={}, data='{}'",
            response_size, response_data
        );
    }

    // 等待一段时间让服务器处理
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    println!("Test completed!");
    Ok(())
}
