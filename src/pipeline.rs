use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::buffer::bounded_channel;
use crate::config::PipelineConfig;
use crate::error::{LogpipeError, Result};
use crate::event::Event;
use crate::shutdown::{Shutdown, wait_for_termination_signal};
use crate::sinks;
use crate::sources;
use crate::transforms::{self, Transform};

type SinkSender = (String, mpsc::Sender<Event>);
type PipelineTask = JoinHandle<Result<()>>;

pub struct Pipeline {
    config: PipelineConfig,
}

impl Pipeline {
    pub fn new(config: PipelineConfig) -> Self {
        Self { config }
    }

    pub async fn run(self) -> Result<()> {
        self.run_inner(Shutdown::new(), true).await
    }

    pub async fn run_with_shutdown(self, shutdown: Shutdown) -> Result<()> {
        self.run_inner(shutdown, false).await
    }

    async fn run_inner(self, shutdown: Shutdown, install_signal_handler: bool) -> Result<()> {
        sources::ensure_sources_present(self.config.sources.len())?;
        sinks::ensure_sinks_present(self.config.sinks.len())?;

        tokio::fs::create_dir_all(&self.config.state_dir).await?;

        let signal_task = if install_signal_handler {
            let signal_shutdown = shutdown.clone();
            Some(tokio::spawn(async move {
                wait_for_termination_signal().await;
                signal_shutdown.trigger();
                info!("termination signal received, initiating shutdown");
            }))
        } else {
            None
        };

        let (source_tx, source_rx) = bounded_channel(self.config.buffer_capacity);

        let transforms = self.build_transforms()?;
        let (sink_senders, sink_tasks) = self.spawn_sinks()?;

        let transform_task = tokio::spawn(run_transform_stage(source_rx, transforms, sink_senders));

        let source_tasks = self.spawn_sources(source_tx, &shutdown)?;

        let mut first_error: Option<LogpipeError> = None;

        for handle in source_tasks {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    error!(error = %err, "source task failed");
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
                Err(err) => {
                    error!(error = %err, "source task panicked");
                    if first_error.is_none() {
                        first_error = Some(LogpipeError::Join(err));
                    }
                }
            }
        }

        match transform_task.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                error!(error = %err, "transform stage failed");
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
            Err(err) => {
                error!(error = %err, "transform stage panicked");
                if first_error.is_none() {
                    first_error = Some(LogpipeError::Join(err));
                }
            }
        }

        for handle in sink_tasks {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    error!(error = %err, "sink task failed");
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
                Err(err) => {
                    error!(error = %err, "sink task panicked");
                    if first_error.is_none() {
                        first_error = Some(LogpipeError::Join(err));
                    }
                }
            }
        }

        if let Some(signal_task) = signal_task {
            signal_task.abort();
            let _ = signal_task.await;
        }

        if let Some(err) = first_error {
            Err(err)
        } else {
            info!("pipeline exited cleanly");
            Ok(())
        }
    }

    fn build_transforms(&self) -> Result<Vec<Box<dyn Transform>>> {
        self.config
            .transforms
            .iter()
            .map(transforms::build_transform)
            .collect()
    }

    fn spawn_sources(
        &self,
        source_tx: mpsc::Sender<Event>,
        shutdown: &Shutdown,
    ) -> Result<Vec<PipelineTask>> {
        let mut tasks = Vec::with_capacity(self.config.sources.len());

        for (name, source_config) in &self.config.sources {
            let source = sources::build_source(name, source_config, &self.config.state_dir)?;
            let tx = source_tx.clone();
            let signal = shutdown.subscribe();
            let source_name = name.clone();

            let handle = tokio::spawn(async move {
                debug!(source = %source_name, "source task started");
                source.run(tx, signal).await
            });

            tasks.push(handle);
        }

        drop(source_tx);
        Ok(tasks)
    }

    fn spawn_sinks(&self) -> Result<(Vec<SinkSender>, Vec<PipelineTask>)> {
        let mut senders = Vec::with_capacity(self.config.sinks.len());
        let mut tasks = Vec::with_capacity(self.config.sinks.len());

        for (name, sink_config) in &self.config.sinks {
            let sink = sinks::build_sink(name, sink_config)?;
            let (tx, rx) = bounded_channel(self.config.buffer_capacity);
            let sink_name = name.clone();
            let handle = tokio::spawn(async move {
                debug!(sink = %sink_name, "sink task started");
                sink.run(rx).await
            });
            senders.push((name.clone(), tx));
            tasks.push(handle);
        }

        Ok((senders, tasks))
    }
}

async fn run_transform_stage(
    mut source_rx: mpsc::Receiver<Event>,
    transforms: Vec<Box<dyn Transform>>,
    mut sink_senders: Vec<(String, mpsc::Sender<Event>)>,
) -> Result<()> {
    info!("transform stage started");

    while let Some(event) = source_rx.recv().await {
        let mut current = Some(event);
        for transform in &transforms {
            current = current.and_then(|evt| transform.process(evt));
            if current.is_none() {
                break;
            }
        }

        let Some(event) = current else {
            continue;
        };

        if sink_senders.is_empty() {
            warn!("all sink channels have closed; dropping remaining events");
            break;
        }

        let mut closed_sinks = Vec::new();

        for (sink_name, sender) in &sink_senders {
            if sender.send(event.clone()).await.is_err() {
                warn!(sink = %sink_name, "sink channel closed");
                closed_sinks.push(sink_name.clone());
            }
        }

        if !closed_sinks.is_empty() {
            sink_senders.retain(|(name, _)| !closed_sinks.contains(name));
        }
    }

    debug!("transform stage drained source channel");
    Ok(())
}
