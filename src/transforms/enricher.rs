use std::collections::HashMap;

use serde_json::Value;

use crate::event::Event;

use super::Transform;

pub struct EnricherTransform {
    name: String,
    static_fields: HashMap<String, Value>,
    hostname: String,
}

impl EnricherTransform {
    pub fn new(name: impl Into<String>, static_fields: HashMap<String, Value>) -> Self {
        let hostname = hostname::get()
            .ok()
            .and_then(|value| value.into_string().ok())
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "unknown-host".to_string());

        Self {
            name: name.into(),
            static_fields,
            hostname,
        }
    }
}

impl Transform for EnricherTransform {
    fn name(&self) -> &str {
        &self.name
    }

    fn process(&self, mut event: Event) -> Option<Event> {
        for (key, value) in &self.static_fields {
            event.fields.insert(key.clone(), value.clone());
        }

        if !event.fields.contains_key("hostname") {
            event
                .fields
                .insert("hostname".to_string(), Value::String(self.hostname.clone()));
        }

        if !event.fields.contains_key("timestamp") {
            event.fields.insert(
                "timestamp".to_string(),
                Value::String(event.timestamp.to_rfc3339()),
            );
        }

        Some(event)
    }
}
