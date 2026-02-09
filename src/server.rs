use anyhow::Result;
use serde_json::{Value, json};
use yamux::Stream;

use crate::codec::{read_frame, write_frame};

pub async fn handle_stream(mut stream: Stream) -> Result<()> {
    loop {
        let body = read_frame(&mut stream).await?;

        let mut v: Value = serde_json::from_slice(&body)?;
        if let Value::Object(map) = &mut v {
            map.insert("resp".into(), json!(true));
        }

        let out = serde_json::to_vec(&v)?;
        write_frame(&mut stream, &out).await?;
    }
}
