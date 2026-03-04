use async_trait::async_trait;
use tokio::io::{self, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::config::OutputFormat;
use crate::error::Result;
use crate::event::Event;

use super::Sink;

pub struct StdoutSink {
    name: String,
    format: OutputFormat,
}

impl StdoutSink {
    pub fn new(name: impl Into<String>, format: OutputFormat) -> Self {
        Self {
            name: name.into(),
            format,
        }
    }

    fn format_event(&self, event: &Event) -> Result<String> {
        match self.format {
            OutputFormat::Json => Ok(serde_json::to_string(event)?),
            OutputFormat::Plain => {
                if event.fields.is_empty() {
                    Ok(event.message.clone())
                } else {
                    Ok(format!(
                        "{} | {}",
                        event.message,
                        serde_json::to_string(&event.fields)?
                    ))
                }
            }
        }
    }
}

#[async_trait]
impl Sink for StdoutSink {
    fn name(&self) -> &str {
        &self.name
    }

    async fn run(self: Box<Self>, mut rx: mpsc::Receiver<Event>) -> Result<()> {
        let mut stdout = io::stdout();
        while let Some(event) = rx.recv().await {
            let line = self.format_event(&event)?;
            stdout.write_all(line.as_bytes()).await?;
            stdout.write_all(b"\n").await?;
        }
        stdout.flush().await?;
        Ok(())
    }
}
