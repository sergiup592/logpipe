use async_trait::async_trait;
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::error::Result;
use crate::event::Event;
use crate::shutdown::ShutdownSignal;

use super::Source;

pub struct StdinSource {
    name: String,
}

impl StdinSource {
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}

#[async_trait]
impl Source for StdinSource {
    fn name(&self) -> &str {
        &self.name
    }

    async fn run(
        self: Box<Self>,
        tx: mpsc::Sender<Event>,
        mut shutdown: ShutdownSignal,
    ) -> Result<()> {
        let mut lines = BufReader::new(io::stdin()).lines();
        debug!(source = %self.name, "stdin source started");

        loop {
            tokio::select! {
                _ = shutdown.recv() => {
                    debug!(source = %self.name, "stdin source received shutdown");
                    break;
                }
                line = lines.next_line() => {
                    match line {
                        Ok(Some(line)) => {
                            let event = Event::with_source(line, &self.name);
                            if tx.send(event).await.is_err() {
                                break;
                            }
                        }
                        Ok(None) => {
                            debug!(source = %self.name, "stdin EOF reached");
                            break;
                        }
                        Err(err) => {
                            warn!(source = %self.name, error = %err, "failed reading from stdin");
                        }
                    }
                }
            }
        }

        Ok(())
    }
}
