use std::time::Duration;

use async_trait::async_trait;
use reqwest::Client;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::error::{LogpipeError, Result};
use crate::event::Event;

use super::Sink;

const MAX_RETRIES: usize = 3;
const BASE_BACKOFF_MS: u64 = 250;

pub struct HttpSink {
    name: String,
    endpoint: String,
    batch_size: usize,
    batch_timeout: Duration,
    client: Client,
}

impl HttpSink {
    pub fn new(
        name: impl Into<String>,
        endpoint: impl Into<String>,
        batch_size: usize,
        batch_timeout_ms: u64,
        request_timeout_ms: u64,
    ) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_millis(request_timeout_ms))
            .build()?;

        Ok(Self {
            name: name.into(),
            endpoint: endpoint.into(),
            batch_size,
            batch_timeout: Duration::from_millis(batch_timeout_ms),
            client,
        })
    }

    async fn flush_batch(&self, batch: Vec<Event>) {
        if batch.is_empty() {
            return;
        }

        for attempt in 0..=MAX_RETRIES {
            match self.client.post(&self.endpoint).json(&batch).send().await {
                Ok(response) if response.status().is_success() => {
                    debug!(sink = %self.name, size = batch.len(), "http batch flushed");
                    return;
                }
                Ok(response) => {
                    warn!(
                        sink = %self.name,
                        status = %response.status(),
                        attempt,
                        "http sink received non-success response"
                    );
                }
                Err(err) => {
                    warn!(sink = %self.name, error = %err, attempt, "http sink request failed");
                }
            }

            if attempt < MAX_RETRIES {
                let backoff = Duration::from_millis(BASE_BACKOFF_MS * 2_u64.pow(attempt as u32));
                tokio::time::sleep(backoff).await;
            }
        }

        warn!(sink = %self.name, dropped = batch.len(), "dropping batch after max retries");
    }
}

#[async_trait]
impl Sink for HttpSink {
    fn name(&self) -> &str {
        &self.name
    }

    async fn run(self: Box<Self>, mut rx: mpsc::Receiver<Event>) -> Result<()> {
        if self.batch_size == 0 {
            return Err(LogpipeError::Config(
                "http sink batch_size cannot be zero".to_string(),
            ));
        }

        let mut batch = Vec::with_capacity(self.batch_size);
        let timer = tokio::time::sleep(self.batch_timeout);
        tokio::pin!(timer);

        loop {
            tokio::select! {
                maybe_event = rx.recv() => {
                    match maybe_event {
                        Some(event) => {
                            batch.push(event);
                            if batch.len() >= self.batch_size {
                                let flush = std::mem::take(&mut batch);
                                self.flush_batch(flush).await;
                                timer.as_mut().reset(Instant::now() + self.batch_timeout);
                            }
                        }
                        None => {
                            if !batch.is_empty() {
                                let flush = std::mem::take(&mut batch);
                                self.flush_batch(flush).await;
                            }
                            break;
                        }
                    }
                }
                _ = &mut timer => {
                    if !batch.is_empty() {
                        let flush = std::mem::take(&mut batch);
                        self.flush_batch(flush).await;
                    }
                    timer.as_mut().reset(Instant::now() + self.batch_timeout);
                }
            }
        }

        Ok(())
    }
}
