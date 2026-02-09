mod client;
mod codec;
mod driver;
mod server;

use anyhow::Result;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_util::compat::TokioAsyncReadCompatExt;
use yamux::{Config, Connection, Mode};

use driver::YamuxDriver;

#[tokio::main]
async fn main() -> Result<()> {
    // let listener = TcpListener::bind("127.0.0.1:9001").await?;

    // // ===== server =====
    // tokio::spawn(async move {
    //     let (socket, _) = listener.accept().await.unwrap();
    //     let socket = socket.compat();
    //     let conn = Connection::new(socket, Config::default(), Mode::Server);

    //     let (_tx, rx) = mpsc::channel(8);
    //     YamuxDriver::new(conn, rx).run().await.unwrap();
    // });

    // ===== client =====
    let socket = TcpStream::connect("127.0.0.1:9011").await?;
    let socket = socket.compat();
    let conn = Connection::new(socket, Config::default(), Mode::Client);

    let (cmd_tx, cmd_rx) = mpsc::channel(8);
    tokio::spawn(YamuxDriver::new(conn, cmd_rx).run());

    client::run(cmd_tx).await?;
    Ok(())
}
