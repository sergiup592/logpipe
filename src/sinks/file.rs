use std::path::{Path, PathBuf};

use async_trait::async_trait;
use tokio::fs::{self, File, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tracing::warn;

use crate::error::Result;
use crate::event::Event;

use super::Sink;

pub struct FileSink {
    name: String,
    path: PathBuf,
    max_bytes: u64,
    max_backups: usize,
}

impl FileSink {
    pub fn new(name: impl Into<String>, path: PathBuf, max_bytes: u64, max_backups: usize) -> Self {
        Self {
            name: name.into(),
            path,
            max_bytes,
            max_backups: max_backups.max(1),
        }
    }

    async fn open_file(&self) -> Result<(File, u64)> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).await?;
        }

        let file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)
            .await?;

        let size = file.metadata().await?.len();
        Ok((file, size))
    }

    async fn rotate_if_needed(
        &self,
        file: &mut File,
        current_size: &mut u64,
        incoming_len: u64,
    ) -> Result<()> {
        if *current_size + incoming_len <= self.max_bytes {
            return Ok(());
        }

        file.flush().await?;

        if fs::try_exists(&self.path).await.unwrap_or(false) {
            for idx in (1..=self.max_backups).rev() {
                let src = backup_path(&self.path, idx);
                let dst = backup_path(&self.path, idx + 1);

                if idx == self.max_backups && fs::try_exists(&src).await.unwrap_or(false) {
                    let _ = fs::remove_file(&src).await;
                }

                if fs::try_exists(&src).await.unwrap_or(false)
                    && let Err(err) = fs::rename(&src, &dst).await
                {
                    warn!(sink = %self.name, error = %err, "failed rotating backup file");
                }
            }

            let first_backup = backup_path(&self.path, 1);
            fs::rename(&self.path, first_backup).await?;
        }

        let (new_file, size) = self.open_file().await?;
        *file = new_file;
        *current_size = size;
        Ok(())
    }
}

#[async_trait]
impl Sink for FileSink {
    fn name(&self) -> &str {
        &self.name
    }

    async fn run(self: Box<Self>, mut rx: mpsc::Receiver<Event>) -> Result<()> {
        let (mut file, mut size) = self.open_file().await?;

        while let Some(event) = rx.recv().await {
            let mut line = serde_json::to_vec(&event)?;
            line.push(b'\n');

            self.rotate_if_needed(&mut file, &mut size, line.len() as u64)
                .await?;
            file.write_all(&line).await?;
            size += line.len() as u64;
        }

        file.flush().await?;
        Ok(())
    }
}

fn backup_path(base: &Path, idx: usize) -> PathBuf {
    PathBuf::from(format!("{}.{}", base.display(), idx))
}
