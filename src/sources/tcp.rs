use std::net::SocketAddr;

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::error::Result;
use crate::event::Event;
use crate::shutdown::ShutdownSignal;

use super::Source;

pub struct TcpSource {
    name: String,
    address: String,
}

impl TcpSource {
    pub fn new(name: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            address: address.into(),
        }
    }

    async fn handle_connection(
        name: String,
        stream: TcpStream,
        peer: SocketAddr,
        tx: mpsc::Sender<Event>,
        mut shutdown: ShutdownSignal,
    ) {
        let mut lines = BufReader::new(stream).lines();

        loop {
            tokio::select! {
                _ = shutdown.recv() => {
                    break;
                }
                line = lines.next_line() => {
                    match line {
                        Ok(Some(line)) => {
                            let mut event = Event::with_source(line, &name);
                            event.metadata.insert("client_ip".to_string(), peer.ip().to_string());
                            event.metadata.insert("client_addr".to_string(), peer.to_string());
                            if tx.send(event).await.is_err() {
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(err) => {
                            warn!(source = %name, peer = %peer, error = %err, "tcp connection read error");
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[async_trait]
impl Source for TcpSource {
    fn name(&self) -> &str {
        &self.name
    }

    async fn run(
        self: Box<Self>,
        tx: mpsc::Sender<Event>,
        mut shutdown: ShutdownSignal,
    ) -> Result<()> {
        let listener = TcpListener::bind(&self.address).await?;
        info!(source = %self.name, address = %self.address, "tcp source listening");

        let mut connections = JoinSet::new();

        loop {
            tokio::select! {
                _ = shutdown.recv() => {
                    debug!(source = %self.name, "tcp source received shutdown");
                    break;
                }
                accept = listener.accept() => {
                    match accept {
                        Ok((stream, peer)) => {
                            let source_name = self.name.clone();
                            let source_tx = tx.clone();
                            let source_shutdown = shutdown.clone();
                            connections.spawn(async move {
                                TcpSource::handle_connection(source_name, stream, peer, source_tx, source_shutdown).await;
                            });
                        }
                        Err(err) => {
                            warn!(source = %self.name, error = %err, "tcp accept failed");
                        }
                    }
                }
            }
        }

        while let Some(result) = connections.join_next().await {
            if let Err(err) = result {
                warn!(source = %self.name, error = %err, "tcp connection task panicked");
            }
        }

        Ok(())
    }
}
