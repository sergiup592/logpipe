use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Event {
    pub timestamp: DateTime<Utc>,
    pub message: String,
    #[serde(default)]
    pub fields: HashMap<String, Value>,
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

impl Event {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            timestamp: Utc::now(),
            message: message.into(),
            fields: HashMap::new(),
            metadata: HashMap::new(),
        }
    }

    pub fn with_source(message: impl Into<String>, source: &str) -> Self {
        let mut event = Self::new(message);
        event
            .metadata
            .insert("source".to_string(), source.to_string());
        event
    }
}
