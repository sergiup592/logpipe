use std::collections::HashMap;

use logpipe::config::ParserFormat;
use logpipe::event::Event;
use logpipe::transforms::Transform;
use logpipe::transforms::enricher::EnricherTransform;
use logpipe::transforms::filter::FilterTransform;
use logpipe::transforms::parser::ParserTransform;
use logpipe::transforms::sampler::SamplerTransform;
use serde_json::json;

#[test]
fn filter_eq_and_exists() {
    let filter_eq = FilterTransform::new("eq", "level == info").expect("filter should build");
    let filter_exists =
        FilterTransform::new("exists", "level exists").expect("filter should build");

    let mut event = Event::new("hello");
    event.fields.insert("level".to_string(), json!("info"));

    assert!(filter_eq.process(event.clone()).is_some());
    assert!(filter_exists.process(event).is_some());
}

#[test]
fn filter_contains_and_ne() {
    let contains =
        FilterTransform::new("contains", "message contains error").expect("filter should build");
    let ne = FilterTransform::new("ne", "level != debug").expect("filter should build");

    let mut event = Event::new("ignored");
    event
        .fields
        .insert("message".to_string(), json!("critical error observed"));
    event.fields.insert("level".to_string(), json!("info"));

    assert!(contains.process(event.clone()).is_some());
    assert!(ne.process(event).is_some());
}

#[test]
fn parser_json_extracts_fields() {
    let parser = ParserTransform::new("p", ParserFormat::Json, None).expect("parser should build");
    let event = Event::new(r#"{"level":"warn","code":42}"#);

    let out = parser.process(event).expect("event should be kept");
    assert_eq!(out.fields.get("level"), Some(&json!("warn")));
    assert_eq!(out.fields.get("code"), Some(&json!(42)));
}

#[test]
fn parser_regex_extracts_named_groups() {
    let parser = ParserTransform::new(
        "p",
        ParserFormat::Regex,
        Some(r"level=(?P<level>\w+) msg=(?P<msg>.+)".to_string()),
    )
    .expect("parser should build");

    let event = Event::new("level=info msg=service started");
    let out = parser.process(event).expect("event should be kept");

    assert_eq!(out.fields.get("level"), Some(&json!("info")));
    assert_eq!(out.fields.get("msg"), Some(&json!("service started")));
}

#[test]
fn enricher_adds_fields_hostname_and_timestamp() {
    let mut static_fields = HashMap::new();
    static_fields.insert("environment".to_string(), json!("test"));
    let enricher = EnricherTransform::new("enrich", static_fields);

    let event = Event::new("hello");
    let out = enricher.process(event).expect("event should be kept");

    assert_eq!(out.fields.get("environment"), Some(&json!("test")));
    assert!(out.fields.contains_key("hostname"));
    assert!(out.fields.contains_key("timestamp"));
}

#[test]
fn sampler_rate_one_keeps_all() {
    let sampler = SamplerTransform::new("sample", 1);

    for _ in 0..100 {
        let event = Event::new("hello");
        assert!(sampler.process(event).is_some());
    }
}

#[test]
fn sampler_probability_is_reasonable() {
    let sampler = SamplerTransform::new("sample", 10);
    let mut kept = 0usize;
    let total = 10_000usize;

    for _ in 0..total {
        let event = Event::new("hello");
        if sampler.process(event).is_some() {
            kept += 1;
        }
    }

    // Wide enough band to avoid flaky tests while still validating behavior.
    assert!(kept > 500, "kept too few events: {kept}");
    assert!(kept < 1_500, "kept too many events: {kept}");
}
