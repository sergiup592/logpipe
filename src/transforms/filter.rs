use serde_json::Value;

use crate::error::{LogpipeError, Result};
use crate::event::Event;

use super::Transform;

#[derive(Debug, Clone)]
enum Condition {
    Exists { field: String },
    Eq { field: String, value: String },
    Ne { field: String, value: String },
    Contains { field: String, value: String },
}

pub struct FilterTransform {
    name: String,
    condition: Condition,
}

impl FilterTransform {
    pub fn new(name: impl Into<String>, condition: impl AsRef<str>) -> Result<Self> {
        let parsed = parse_condition(condition.as_ref())?;
        Ok(Self {
            name: name.into(),
            condition: parsed,
        })
    }

    fn evaluate(&self, event: &Event) -> bool {
        match &self.condition {
            Condition::Exists { field } => event.fields.contains_key(field),
            Condition::Eq { field, value } => event
                .fields
                .get(field)
                .is_some_and(|actual| value_of(actual) == *value),
            Condition::Ne { field, value } => event
                .fields
                .get(field)
                .is_some_and(|actual| value_of(actual) != *value),
            Condition::Contains { field, value } => event
                .fields
                .get(field)
                .is_some_and(|actual| value_of(actual).contains(value)),
        }
    }
}

impl Transform for FilterTransform {
    fn name(&self) -> &str {
        &self.name
    }

    fn process(&self, event: Event) -> Option<Event> {
        if self.evaluate(&event) {
            Some(event)
        } else {
            None
        }
    }
}

fn parse_condition(input: &str) -> Result<Condition> {
    let condition = input.trim();
    if condition.is_empty() {
        return Err(LogpipeError::Config("empty filter condition".to_string()));
    }

    if let Some(field) = condition.strip_suffix(" exists") {
        let field = field.trim();
        if field.is_empty() {
            return Err(LogpipeError::Config(format!(
                "invalid exists condition '{}'",
                input
            )));
        }
        return Ok(Condition::Exists {
            field: field.to_string(),
        });
    }

    if let Some((field, value)) = split_once(condition, " contains ") {
        return Ok(Condition::Contains {
            field: field.to_string(),
            value: strip_quotes(value).to_string(),
        });
    }

    if let Some((field, value)) = split_once(condition, "!=") {
        return Ok(Condition::Ne {
            field: field.to_string(),
            value: strip_quotes(value).to_string(),
        });
    }

    if let Some((field, value)) = split_once(condition, "==") {
        return Ok(Condition::Eq {
            field: field.to_string(),
            value: strip_quotes(value).to_string(),
        });
    }

    Err(LogpipeError::Config(format!(
        "unsupported filter condition '{}'",
        input
    )))
}

fn split_once<'a>(input: &'a str, needle: &str) -> Option<(&'a str, &'a str)> {
    let (lhs, rhs) = input.split_once(needle)?;
    let lhs = lhs.trim();
    let rhs = rhs.trim();
    if lhs.is_empty() || rhs.is_empty() {
        return None;
    }
    Some((lhs, rhs))
}

fn strip_quotes(input: &str) -> &str {
    if input.len() >= 2 {
        let first = input.as_bytes()[0] as char;
        let last = input.as_bytes()[input.len() - 1] as char;
        if (first == '"' && last == '"') || (first == '\'' && last == '\'') {
            return &input[1..input.len() - 1];
        }
    }
    input
}

fn value_of(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        _ => value.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_eq_condition() {
        let condition = parse_condition("level == info").expect("condition should parse");
        match condition {
            Condition::Eq { field, value } => {
                assert_eq!(field, "level");
                assert_eq!(value, "info");
            }
            _ => panic!("expected Eq condition"),
        }
    }

    #[test]
    fn evaluate_contains_condition() {
        let transform = FilterTransform::new("f", "message contains err").expect("must build");
        let mut event = Event::new("ignored");
        event
            .fields
            .insert("message".to_string(), json!("critical error happened"));

        assert!(transform.evaluate(&event));
    }
}
