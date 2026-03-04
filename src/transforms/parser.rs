use regex::Regex;
use serde_json::Value;
use tracing::warn;

use crate::config::ParserFormat;
use crate::error::{LogpipeError, Result};
use crate::event::Event;

use super::Transform;

enum ParserKind {
    Json,
    Regex(Regex),
}

pub struct ParserTransform {
    name: String,
    kind: ParserKind,
}

impl ParserTransform {
    pub fn new(
        name: impl Into<String>,
        format: ParserFormat,
        pattern: Option<String>,
    ) -> Result<Self> {
        let kind = match format {
            ParserFormat::Json => ParserKind::Json,
            ParserFormat::Regex => {
                let pattern = pattern.ok_or_else(|| {
                    LogpipeError::Config("regex parser requires a pattern".to_string())
                })?;
                ParserKind::Regex(Regex::new(&pattern)?)
            }
        };

        Ok(Self {
            name: name.into(),
            kind,
        })
    }
}

impl Transform for ParserTransform {
    fn name(&self) -> &str {
        &self.name
    }

    fn process(&self, mut event: Event) -> Option<Event> {
        match &self.kind {
            ParserKind::Json => match serde_json::from_str::<Value>(&event.message) {
                Ok(Value::Object(map)) => {
                    for (key, value) in map {
                        event.fields.insert(key, value);
                    }
                }
                Ok(other) => {
                    event.fields.insert("parsed".to_string(), other);
                }
                Err(err) => {
                    warn!(transform = %self.name, error = %err, "json parse failed; passing event through");
                }
            },
            ParserKind::Regex(regex) => {
                if let Some(captures) = regex.captures(&event.message) {
                    for name in regex.capture_names().flatten() {
                        if let Some(value) = captures.name(name) {
                            event.fields.insert(
                                name.to_string(),
                                Value::String(value.as_str().to_string()),
                            );
                        }
                    }
                }
            }
        }

        Some(event)
    }
}
