use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::error::Result;
use crate::event::Event;
use crate::shutdown::ShutdownSignal;

use super::Source;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Checkpoint {
    offset: u64,
    inode: u64,
}

pub struct FileSource {
    name: String,
    path: PathBuf,
    checkpoint_path: PathBuf,
    start_at_beginning: bool,
    poll_interval: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReopenMode {
    NoReopen,
    ReopenDefault,
    ReopenFromBeginning,
}

impl FileSource {
    pub fn new(
        name: impl Into<String>,
        path: PathBuf,
        checkpoint_path: PathBuf,
        start_at_beginning: bool,
        poll_interval_ms: u64,
    ) -> Self {
        Self {
            name: name.into(),
            path,
            checkpoint_path,
            start_at_beginning,
            poll_interval: Duration::from_millis(poll_interval_ms),
        }
    }

    async fn load_checkpoint(&self) -> Option<Checkpoint> {
        let raw = fs::read(&self.checkpoint_path).await.ok()?;
        serde_json::from_slice(&raw).ok()
    }

    async fn persist_checkpoint(&self, checkpoint: &Checkpoint) {
        if let Some(parent) = self.checkpoint_path.parent()
            && let Err(err) = fs::create_dir_all(parent).await
        {
            warn!(
                source = %self.name,
                path = %self.checkpoint_path.display(),
                error = %err,
                "failed to create checkpoint directory"
            );
            return;
        }

        match serde_json::to_vec(checkpoint) {
            Ok(raw) => {
                if let Err(err) = fs::write(&self.checkpoint_path, raw).await {
                    warn!(
                        source = %self.name,
                        path = %self.checkpoint_path.display(),
                        error = %err,
                        "failed to persist checkpoint"
                    );
                }
            }
            Err(err) => {
                warn!(source = %self.name, error = %err, "failed to encode checkpoint");
            }
        }
    }

    async fn open_with_offset(
        &self,
        checkpoint: Option<&Checkpoint>,
        force_from_beginning: bool,
    ) -> Result<(File, u64, u64)> {
        let mut file = OpenOptions::new().read(true).open(&self.path).await?;
        let metadata = file.metadata().await?;
        let inode = file_identity(&metadata);
        let file_len = metadata.len();

        let offset = match checkpoint {
            _ if force_from_beginning => 0,
            Some(cp) if cp.inode == inode => cp.offset.min(file_len),
            _ if self.start_at_beginning => 0,
            _ => file_len,
        };

        file.seek(SeekFrom::Start(offset)).await?;
        Ok((file, inode, offset))
    }

    async fn emit_lines(
        &self,
        data: &[u8],
        carry: &mut String,
        tx: &mpsc::Sender<Event>,
    ) -> Result<()> {
        carry.push_str(&String::from_utf8_lossy(data));

        while let Some(pos) = carry.find('\n') {
            let mut line: String = carry.drain(..=pos).collect();
            if line.ends_with('\n') {
                line.pop();
            }
            if line.ends_with('\r') {
                line.pop();
            }

            let mut event = Event::with_source(line, &self.name);
            event
                .metadata
                .insert("file_path".to_string(), self.path.display().to_string());
            if tx.send(event).await.is_err() {
                break;
            }
        }

        Ok(())
    }

    async fn poll_once(
        &self,
        file: &mut File,
        inode: &mut u64,
        offset: &mut u64,
        carry: &mut String,
        tx: &mpsc::Sender<Event>,
    ) -> Result<ReopenMode> {
        let metadata = match fs::metadata(&self.path).await {
            Ok(meta) => meta,
            Err(err) => {
                warn!(
                    source = %self.name,
                    path = %self.path.display(),
                    error = %err,
                    "failed to stat tailed file"
                );
                return Ok(ReopenMode::ReopenDefault);
            }
        };

        let current_inode = file_identity(&metadata);
        if current_inode != *inode || metadata.len() < *offset {
            info!(
                source = %self.name,
                path = %self.path.display(),
                old_inode = *inode,
                new_inode = current_inode,
                "file rotation or truncation detected"
            );
            return Ok(ReopenMode::ReopenFromBeginning);
        }

        file.seek(SeekFrom::Start(*offset)).await?;
        let mut buf = Vec::new();
        let bytes = file.read_to_end(&mut buf).await?;

        if bytes == 0 {
            return Ok(ReopenMode::NoReopen);
        }

        *offset += bytes as u64;
        self.emit_lines(&buf, carry, tx).await?;
        self.persist_checkpoint(&Checkpoint {
            offset: *offset,
            inode: *inode,
        })
        .await;

        Ok(ReopenMode::NoReopen)
    }
}

#[async_trait]
impl Source for FileSource {
    fn name(&self) -> &str {
        &self.name
    }

    async fn run(
        self: Box<Self>,
        tx: mpsc::Sender<Event>,
        mut shutdown: ShutdownSignal,
    ) -> Result<()> {
        let mut carry = String::new();
        let mut checkpoint = self.load_checkpoint().await;
        let mut active_file: Option<File> = None;
        let mut inode: u64 = 0;
        let mut offset: u64 = 0;
        let mut force_reopen_from_beginning = false;

        debug!(
            source = %self.name,
            path = %self.path.display(),
            checkpoint_path = %self.checkpoint_path.display(),
            "file source started"
        );

        loop {
            if shutdown.is_triggered() {
                break;
            }

            if active_file.is_none() {
                match self
                    .open_with_offset(checkpoint.as_ref(), force_reopen_from_beginning)
                    .await
                {
                    Ok((file, new_inode, new_offset)) => {
                        inode = new_inode;
                        offset = new_offset;
                        active_file = Some(file);
                        self.persist_checkpoint(&Checkpoint { offset, inode }).await;
                        checkpoint = None;
                        force_reopen_from_beginning = false;
                        info!(
                            source = %self.name,
                            path = %self.path.display(),
                            offset,
                            inode,
                            "started tailing file"
                        );
                    }
                    Err(err) => {
                        warn!(
                            source = %self.name,
                            path = %self.path.display(),
                            error = %err,
                            "failed to open tailed file"
                        );
                    }
                }
            }

            let mut reopen_mode = ReopenMode::NoReopen;
            if let Some(file) = active_file.as_mut() {
                match self
                    .poll_once(file, &mut inode, &mut offset, &mut carry, &tx)
                    .await
                {
                    Ok(mode) => reopen_mode = mode,
                    Err(err) => {
                        warn!(
                            source = %self.name,
                            path = %self.path.display(),
                            error = %err,
                            "file polling error"
                        );
                        reopen_mode = ReopenMode::ReopenDefault;
                    }
                }
            }

            if reopen_mode != ReopenMode::NoReopen {
                active_file = None;
                carry.clear();
                checkpoint = None;
                force_reopen_from_beginning = reopen_mode == ReopenMode::ReopenFromBeginning;
            }

            tokio::select! {
                _ = shutdown.recv() => {
                    break;
                }
                _ = tokio::time::sleep(self.poll_interval) => {}
            }
        }

        self.persist_checkpoint(&Checkpoint { offset, inode }).await;
        debug!(source = %self.name, "file source stopped");
        Ok(())
    }
}

#[cfg(unix)]
fn file_identity(metadata: &std::fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.ino()
}

#[cfg(not(unix))]
fn file_identity(metadata: &std::fs::Metadata) -> u64 {
    metadata.len()
}

pub fn default_checkpoint_path(state_dir: &Path, source_name: &str) -> PathBuf {
    state_dir.join(format!("{source_name}.checkpoint.json"))
}
