use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::Value;

use crate::error::{LogpipeError, Result};

fn default_buffer_capacity() -> usize {
    1024
}

fn default_state_dir() -> PathBuf {
    PathBuf::from(".logpipe_state")
}

fn default_poll_interval_ms() -> u64 {
    500
}

fn default_start_at_beginning() -> bool {
    false
}

fn default_stdout_format() -> OutputFormat {
    OutputFormat::Json
}

fn default_file_max_bytes() -> u64 {
    50 * 1024 * 1024
}

fn default_file_max_backups() -> usize {
    5
}

fn default_http_batch_size() -> usize {
    100
}

fn default_http_batch_timeout_ms() -> u64 {
    5_000
}

fn default_http_request_timeout_ms() -> u64 {
    10_000
}

fn default_sampler_rate() -> u64 {
    1
}

#[derive(Debug, Clone, Deserialize)]
pub struct PipelineConfig {
    #[serde(default)]
    pub sources: HashMap<String, SourceConfig>,
    #[serde(default)]
    pub transforms: Vec<TransformConfig>,
    #[serde(default)]
    pub sinks: HashMap<String, SinkConfig>,
    #[serde(default = "default_buffer_capacity")]
    pub buffer_capacity: usize,
    #[serde(default = "default_state_dir")]
    pub state_dir: PathBuf,
}

impl PipelineConfig {
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        Self::from_toml_str(&contents)
    }

    pub fn from_toml_str(input: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(input)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.sources.is_empty() {
            return Err(LogpipeError::Config(
                "configuration must include at least one source".to_string(),
            ));
        }

        if self.sinks.is_empty() {
            return Err(LogpipeError::Config(
                "configuration must include at least one sink".to_string(),
            ));
        }

        if self.buffer_capacity == 0 {
            return Err(LogpipeError::Config(
                "buffer_capacity must be greater than zero".to_string(),
            ));
        }

        let mut names = HashSet::new();
        for transform in &self.transforms {
            if !names.insert(transform.name.clone()) {
                return Err(LogpipeError::Config(format!(
                    "duplicate transform name '{}'",
                    transform.name
                )));
            }

            match &transform.kind {
                TransformKindConfig::Parser {
                    format: ParserFormat::Regex,
                    pattern,
                } if pattern.as_ref().is_none_or(|p| p.trim().is_empty()) => {
                    return Err(LogpipeError::Config(format!(
                        "transform '{}' uses regex parser but no pattern is set",
                        transform.name
                    )));
                }
                TransformKindConfig::Sampler { sample_rate } if *sample_rate == 0 => {
                    return Err(LogpipeError::Config(format!(
                        "transform '{}' has invalid sample_rate=0",
                        transform.name
                    )));
                }
                _ => {}
            }
        }

        for (name, source) in &self.sources {
            match source {
                SourceConfig::File {
                    path,
                    poll_interval_ms,
                    ..
                } => {
                    if path.as_os_str().is_empty() {
                        return Err(LogpipeError::Config(format!(
                            "source '{}' has an empty file path",
                            name
                        )));
                    }
                    if *poll_interval_ms == 0 {
                        return Err(LogpipeError::Config(format!(
                            "source '{}' has poll_interval_ms=0",
                            name
                        )));
                    }
                }
                SourceConfig::Tcp { address } => {
                    if address.trim().is_empty() {
                        return Err(LogpipeError::Config(format!(
                            "source '{}' has an empty address",
                            name
                        )));
                    }
                }
                SourceConfig::Stdin {} => {}
            }
        }

        for (name, sink) in &self.sinks {
            match sink {
                SinkConfig::File {
                    path,
                    max_bytes,
                    max_backups,
                } => {
                    if path.as_os_str().is_empty() {
                        return Err(LogpipeError::Config(format!(
                            "sink '{}' has an empty file path",
                            name
                        )));
                    }
                    if *max_bytes == 0 {
                        return Err(LogpipeError::Config(format!(
                            "sink '{}' has max_bytes=0",
                            name
                        )));
                    }
                    if *max_backups == 0 {
                        return Err(LogpipeError::Config(format!(
                            "sink '{}' has max_backups=0",
                            name
                        )));
                    }
                }
                SinkConfig::Http {
                    endpoint,
                    batch_size,
                    batch_timeout_ms,
                    request_timeout_ms,
                } => {
                    if endpoint.trim().is_empty() {
                        return Err(LogpipeError::Config(format!(
                            "sink '{}' has an empty endpoint",
                            name
                        )));
                    }
                    if *batch_size == 0 {
                        return Err(LogpipeError::Config(format!(
                            "sink '{}' has batch_size=0",
                            name
                        )));
                    }
                    if *batch_timeout_ms == 0 {
                        return Err(LogpipeError::Config(format!(
                            "sink '{}' has batch_timeout_ms=0",
                            name
                        )));
                    }
                    if *request_timeout_ms == 0 {
                        return Err(LogpipeError::Config(format!(
                            "sink '{}' has request_timeout_ms=0",
                            name
                        )));
                    }
                }
                SinkConfig::Stdout { .. } => {}
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum SourceConfig {
    Stdin {},
    File {
        path: PathBuf,
        #[serde(default)]
        checkpoint_path: Option<PathBuf>,
        #[serde(default = "default_start_at_beginning")]
        start_at_beginning: bool,
        #[serde(default = "default_poll_interval_ms")]
        poll_interval_ms: u64,
    },
    Tcp {
        address: String,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct TransformConfig {
    pub name: String,
    #[serde(flatten)]
    pub kind: TransformKindConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum TransformKindConfig {
    Filter {
        condition: String,
    },
    Parser {
        format: ParserFormat,
        #[serde(default)]
        pattern: Option<String>,
    },
    Enricher {
        #[serde(default)]
        fields: HashMap<String, Value>,
    },
    Sampler {
        #[serde(default = "default_sampler_rate")]
        sample_rate: u64,
    },
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ParserFormat {
    Json,
    Regex,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum SinkConfig {
    Stdout {
        #[serde(default = "default_stdout_format")]
        format: OutputFormat,
    },
    File {
        path: PathBuf,
        #[serde(default = "default_file_max_bytes")]
        max_bytes: u64,
        #[serde(default = "default_file_max_backups")]
        max_backups: usize,
    },
    Http {
        endpoint: String,
        #[serde(default = "default_http_batch_size")]
        batch_size: usize,
        #[serde(default = "default_http_batch_timeout_ms")]
        batch_timeout_ms: u64,
        #[serde(default = "default_http_request_timeout_ms")]
        request_timeout_ms: u64,
    },
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    Json,
    Plain,
}
