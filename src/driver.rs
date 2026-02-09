use anyhow::Result;
use futures::{AsyncRead, AsyncWrite, future::poll_fn};
use tokio::sync::mpsc;
use yamux::{Connection, Stream};

pub enum Command {
    OpenStream { reply: mpsc::Sender<Stream> },
}

pub struct YamuxDriver<T> {
    conn: Connection<T>,
    cmd_rx: mpsc::Receiver<Command>,
}

impl<T> YamuxDriver<T>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    pub fn new(conn: Connection<T>, cmd_rx: mpsc::Receiver<Command>) -> Self {
        Self { conn, cmd_rx }
    }

    pub async fn run(mut self) -> Result<()> {
        loop {
            tokio::select! {
                // outbound
                // 给client发送一个stream。
                Some(cmd) = self.cmd_rx.recv() => {
                    match cmd {
                        Command::OpenStream { reply } => {
                            let stream =
                                poll_fn(|cx| self.conn.poll_new_outbound(cx)).await?;
                            let _ = reply.send(stream).await;
                        }
                    }
                }

                // inbound
                // server处理stream
                inbound = poll_fn(|cx| self.conn.poll_next_inbound(cx)) => {
                    match inbound {
                        Some(Ok(stream)) => {
                            tokio::spawn(crate::server::handle_stream(stream));
                        }
                        Some(Err(e)) => return Err(e.into()),
                        None => return Ok(()),
                    }
                }
            }
        }
    }
}
