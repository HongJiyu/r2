async fn why<T>(mut conn: Connection<T>) -> Result<()>
where
    T: futures::AsyncRead + futures::AsyncWrite + Unpin,
{
    let mut stream_count = 0;

    loop {
        match poll_fn(|ctx| conn.poll_next_inbound(ctx)).await {
            Some(Ok(stream)) => {
                stream_count += 1;
                tokio::spawn(handle_stream(stream));
            }
            Some(Err(e)) => {
                println!("connection error: {}", e);
                return Err(e.into());
            }
            None => {
                return Ok(());
            }
        }
    }
}
