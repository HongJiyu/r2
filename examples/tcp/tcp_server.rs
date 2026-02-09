use anyhow::Result;
use chrono::Local;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
#[derive(Debug, Clone)]
struct ChunkBuffer {
    buffer_stack: Vec<u8>,
    message_size: usize,
}

impl Default for ChunkBuffer {
    fn default() -> Self {
        Self {
            buffer_stack: Vec::new(),
            message_size: 0,
        }
    }
}

impl ChunkBuffer {
    fn new() -> Self {
        Self::default()
    }

    fn receive(&mut self, data: &[u8]) -> Vec<Vec<u8>> {
        // 将新数据追加到缓冲区
        self.buffer_stack.extend_from_slice(data);

        let mut messages = Vec::new();
        let mut offset = 0;

        loop {
            // 如果消息大小为0且剩余缓冲区长度至少8字节，读取消息头
            if self.message_size == 0 && offset + 8 <= self.buffer_stack.len() {
                self.message_size = u64::from_be_bytes([
                    self.buffer_stack[offset],
                    self.buffer_stack[offset + 1],
                    self.buffer_stack[offset + 2],
                    self.buffer_stack[offset + 3],
                    self.buffer_stack[offset + 4],
                    self.buffer_stack[offset + 5],
                    self.buffer_stack[offset + 6],
                    self.buffer_stack[offset + 7],
                ]) as usize;

                println!("Received message header - size: {}", self.message_size);
            }

            // 如果消息大小不为0且剩余缓冲区有足够的数据
            if self.message_size != 0 && offset + 8 + self.message_size <= self.buffer_stack.len() {
                let message_data =
                    self.buffer_stack[offset + 8..offset + 8 + self.message_size].to_vec();

                // 重置消息大小
                self.message_size = 0;

                // 移动偏移量到下一个消息
                offset += 8 + message_data.len();

                // 添加消息到结果列表
                messages.push(message_data);

                // 检查剩余数据是否足够读取下一个消息头
                if offset + 8 > self.buffer_stack.len() {
                    break;
                }
            } else {
                break;
            }
        }

        // 只保留未处理的数据，避免频繁的内存重新分配
        if offset > 0 {
            self.buffer_stack.drain(0..offset);
        }

        messages
    }
}

// 用于封装返回数据的函数
fn encode_message(data: &[u8]) -> Vec<u8> {
    let mut packet = Vec::with_capacity(8 + data.len());

    // 前4个字节是数据长度（大端序）
    packet.extend_from_slice(&(data.len() as u64).to_be_bytes());

    // 最后是数据内容
    packet.extend_from_slice(data);

    packet
}

// 重载版本，方便使用 String 类型的数据
fn encode_message_string(data: &str) -> Vec<u8> {
    encode_message(data.as_bytes())
}

async fn handle_message(
    writer: &mut OwnedWriteHalf,
    socket_id: usize,
    buffer: &[u8],
) -> Result<()> {
    // 日志输出移到函数开始，减少重复调用
    println!(
        "Socket {}: Handling message data length: {}",
        socket_id,
        buffer.len()
    );

    // 优化1: 预分配时间戳字符串，避免重复格式化
    let timestamp = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();

    // 优化2: JSON 处理优化 - 错误处理和服务端保护
    let command: Value = match serde_json::from_slice(buffer) {
        Ok(cmd) => cmd,
        Err(e) => {
            eprintln!("Socket {}: JSON parsing error: {}", socket_id, e);
            // 返回错误响应
            let error_response = json!({
                "error": "Invalid JSON format",
                "clientId": "opsAgent",
                "tmstamp": &timestamp
            });

            let encoded_response = encode_message_string(&error_response.to_string());
            writer.write_all(&encoded_response).await?;
            return Ok(());
        }
    };

    // 优化3: 安全的字段访问，避免 panic
    let command_name = command["name"].as_str().unwrap_or("");
    let command_seq = command["seq"].as_u64().unwrap_or(0);

    // 优化4: 预计算 JSON 字符串长度，减少内存分配
    let response_data = json!({
        "clientId": "opsAgent",
        "name": command_name,
        "seq": command_seq,
        "tmstamp": timestamp  // 避免重复调用
    });

    // 优化5: 使用预格式化的字符串，减少重复转换
    let response_str = response_data.to_string();
    let encoded_response = encode_message_string(&response_str);

    // 优化6: 批量写入，减少 syscalls
    writer.write_all(&encoded_response).await?;

    println!("Socket {}: Sent response", socket_id);

    Ok(())
}

async fn handle_connection(socket: TcpStream, socket_id: usize) -> Result<()> {
    let mut chunk_buffer = ChunkBuffer::new();
    let mut buf = vec![0u8; 1024];
    let (mut reader, mut writer) = socket.into_split();
    println!("New connection established: socket_id = {}", socket_id);

    loop {
        match reader.read(&mut buf).await {
            Ok(0) => {
                println!("Socket {} closed by peer", socket_id);
                break;
            }
            Ok(n) => {
                println!("Socket {} received {} bytes", socket_id, n);

                // 处理接收到的数据
                let messages = chunk_buffer.receive(&buf[..n]);

                // 处理每个完整的消息
                for message_buffer in messages {
                    if let Err(e) = handle_message(&mut writer, socket_id, &message_buffer).await {
                        eprintln!("Error handling message for socket {}: {}", socket_id, e);
                    }
                }
            }
            Err(e) => {
                eprintln!("Error reading from socket {}: {}", socket_id, e);
                break;
            }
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
