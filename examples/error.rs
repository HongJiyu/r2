use futures::{AsyncReadExt, AsyncWriteExt, StreamExt};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::compat::{FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt}; // 引入兼容层
use yamux::{Config, Connection, Mode};

const SERVER_ADDR: &str = "127.0.0.1:9090";
const BIG_FILE_SIZE: usize = 100 * 1024 * 1024; // 100 MB
const SMALL_MSG_SIZE: usize = 1024; // 1 KB
const SMALL_MSG_COUNT: usize = 20;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 初始化日志
    tracing_subscriber::fmt::init();

    // 1. 启动服务器任务
    let server_handle = tokio::spawn(async move {
        run_server().await.unwrap();
    });

    // 等待服务器启动
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // 2. 启动客户端任务
    run_client().await?;

    // 等待服务器处理完毕（实际生产中应有优雅关闭机制）
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    Ok(())
}

/// 服务端逻辑：接收连接并处理流
async fn run_server() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(SERVER_ADDR).await?;
    tracing::info!("Server listening on {}", SERVER_ADDR);

    loop {
        let (socket, _) = listener.accept().await?;

        tokio::spawn(async move {
            // 关键步骤：将 Tokio socket 转换为 Futures socket
            let socket = socket.compat();

            let mut conn = Connection::new(socket, Config::default(), Mode::Server);

            // 持续接受来自客户端的新流
            while let Some(Ok(mut stream)) = conn.poll_next_inbound().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 64 * 1024]; // 64KB buffer
                    let mut total_read = 0;

                    // 读取数据直到流关闭
                    loop {
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        total_read += n;
                    }

                    // 简单的判断逻辑
                    if total_read >= BIG_FILE_SIZE {
                        tracing::info!(
                            "✅ [Server] 接收大文件完成: {:.2} MB",
                            total_read as f64 / 1024.0 / 1024.0
                        );
                    } else if total_read == SMALL_MSG_SIZE {
                        tracing::info!("📩 [Server] 接收小消息完成: {} bytes", total_read);
                    } else {
                        tracing::warn!("⚠️ [Server] 接收到未知大小数据: {} bytes", total_read);
                    }
                });
            }
        });
    }
}

/// 客户端逻辑：并发发送大文件和小消息
async fn run_client() -> Result<(), Box<dyn std::error::Error>> {
    let socket = TcpStream::connect(SERVER_ADDR).await?;
    // 关键步骤：兼容层转换
    let socket = socket.compat();

    let mut conn = Connection::new(socket, Config::default(), Mode::Client);

    // 获取控制句柄，用于打开新流。conn 本身需要在一个后台任务中运行以驱动 I/O
    let mut ctrl = conn.control();

    // 驱动 Yamux 连接的后台任务
    tokio::spawn(async move {
        while let Some(_) = conn.next_stream().await {
            // 客户端通常不被动接收流，这里忽略
        }
    });

    tracing::info!("Client connected, starting transmission tests...");

    // --- 任务 1: 发送 100MB 大文件 ---
    let mut ctrl_big = ctrl.clone();
    let big_file_task = tokio::spawn(async move {
        let mut stream = ctrl_big.open_stream().await.expect("Failed to open stream");
        tracing::info!("🚀 [Client] 开始发送 100MB 大文件...");

        // 模拟生成大文件数据块发送
        let chunk = vec![1u8; 1024 * 1024]; // 1MB chunk
        for _ in 0..100 {
            stream
                .write_all(&chunk)
                .await
                .expect("Failed to write big file chunk");
        }
        stream.close().await.expect("Failed to close stream");
        tracing::info!("🏁 [Client] 大文件发送完毕");
    });

    // --- 任务 2: 间歇性发送 20 条小消息 ---
    // 我们稍微延迟一下启动小消息，确保大文件已经在传输中，从而验证多路复用
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let mut ctrl_small = ctrl.clone();
    let small_msg_task = tokio::spawn(async move {
        for i in 1..=SMALL_MSG_COUNT {
            let mut stream = ctrl_small
                .open_stream()
                .await
                .expect("Failed to open stream");
            let msg = vec![2u8; SMALL_MSG_SIZE]; // 1KB message

            stream
                .write_all(&msg)
                .await
                .expect("Failed to write small msg");
            stream.close().await.expect("Failed to close stream");

            tracing::info!("📨 [Client] 发送小消息 #{}", i);

            // 模拟发送间隔
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    });

    // 等待所有任务完成
    let _ = tokio::join!(big_file_task, small_msg_task);
    tracing::info!("All client tasks finished.");

    Ok(())
}
