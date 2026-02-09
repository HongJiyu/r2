use anyhow::Result;
use serde_json::json;
use tokio::sync::mpsc;
use tokio::time::{Duration, sleep};
use yamux::Stream;

use crate::codec::{read_frame, write_frame};
use crate::driver::Command;

pub async fn run(cmd_tx: mpsc::Sender<Command>) -> Result<()> {
    let (reply_tx, mut reply_rx) = mpsc::channel(1);

    cmd_tx
        .send(Command::OpenStream { reply: reply_tx })
        .await
        .unwrap();

    let mut stream: Stream = reply_rx.recv().await.unwrap();

    let req = json!({
        "msg": "hello",
        "id": 42
    });

    // 写
    write_frame(&mut stream, &serde_json::to_vec(&req)?).await?;

    // 读
    let resp = read_frame(&mut stream).await?;
    let v: serde_json::Value = serde_json::from_slice(&resp)?;
    println!("client got response: {}", v);

    sleep(Duration::from_secs(10)).await;
    Ok(())
}
