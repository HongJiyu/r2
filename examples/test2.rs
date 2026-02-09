use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
};

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:3999")
        .await
        .expect("Failed to bind");
    let (stream, remote_addr) = listener.accept().await.expect("Failed to accept");
    println!("Accepted connection from: {}", remote_addr);
    tokio::spawn(async move { deal_steam(stream) });
}

async fn deal_steam(mut stream: TcpStream) {
    // let (mut reader, mut writer) = stream.into_split();
    let mut buf = Vec::with_capacity(1024 * 5);
    loop {
        let n = match stream.read(&mut buf).await {
            Ok(n) if n == 0 => break,
            Ok(n) => n,
            Err(_) => break,
        };
    }
}
