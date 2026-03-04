use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::config::SinkConfig;
use crate::error::{LogpipeError, Result};
use crate::event::Event;

pub mod file;
pub mod http;
pub mod stdout;

#[async_trait]
pub trait Sink: Send + Sync {
    fn name(&self) -> &str;
    async fn run(self: Box<Self>, rx: mpsc::Receiver<Event>) -> Result<()>;
}

pub fn build_sink(name: &str, config: &SinkConfig) -> Result<Box<dyn Sink>> {
    match config {
        SinkConfig::Stdout { format } => Ok(Box::new(stdout::StdoutSink::new(name, *format))),
        SinkConfig::File {
            path,
            max_bytes,
            max_backups,
        } => Ok(Box::new(file::FileSink::new(
            name,
            path.clone(),
            *max_bytes,
            *max_backups,
        ))),
        SinkConfig::Http {
            endpoint,
            batch_size,
            batch_timeout_ms,
            request_timeout_ms,
        } => Ok(Box::new(http::HttpSink::new(
            name,
            endpoint,
            *batch_size,
            *batch_timeout_ms,
            *request_timeout_ms,
        )?)),
    }
}

pub fn ensure_sinks_present(sink_count: usize) -> Result<()> {
    if sink_count == 0 {
        return Err(LogpipeError::Config(
            "no sinks configured in pipeline".to_string(),
        ));
    }
    Ok(())
}
