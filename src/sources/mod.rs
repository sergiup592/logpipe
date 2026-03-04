use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::config::SourceConfig;
use crate::error::{LogpipeError, Result};
use crate::event::Event;
use crate::shutdown::ShutdownSignal;

pub mod file;
pub mod stdin;
pub mod tcp;

#[async_trait]
pub trait Source: Send + Sync {
    fn name(&self) -> &str;
    async fn run(self: Box<Self>, tx: mpsc::Sender<Event>, shutdown: ShutdownSignal) -> Result<()>;
}

pub fn build_source(
    name: &str,
    config: &SourceConfig,
    state_dir: &std::path::Path,
) -> Result<Box<dyn Source>> {
    match config {
        SourceConfig::Stdin {} => Ok(Box::new(stdin::StdinSource::new(name))),
        SourceConfig::Tcp { address } => Ok(Box::new(tcp::TcpSource::new(name, address))),
        SourceConfig::File {
            path,
            checkpoint_path,
            start_at_beginning,
            poll_interval_ms,
        } => {
            let checkpoint = checkpoint_path
                .clone()
                .unwrap_or_else(|| state_dir.join(format!("{name}.checkpoint.json")));
            Ok(Box::new(file::FileSource::new(
                name,
                path.clone(),
                checkpoint,
                *start_at_beginning,
                *poll_interval_ms,
            )))
        }
    }
}

pub fn ensure_sources_present(source_count: usize) -> Result<()> {
    if source_count == 0 {
        return Err(LogpipeError::Config(
            "no sources configured in pipeline".to_string(),
        ));
    }
    Ok(())
}
