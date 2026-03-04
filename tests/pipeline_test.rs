use std::time::Duration;

use logpipe::config::PipelineConfig;
use logpipe::pipeline::Pipeline;
use logpipe::shutdown::Shutdown;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_pipeline_file_to_file_enriches_and_parses() {
    let temp = tempfile::tempdir().expect("create temp dir");
    let input_path = temp.path().join("input.log");
    let output_path = temp.path().join("output.log");
    let state_dir = temp.path().join("state");

    std::fs::write(&input_path, "{\"level\":\"info\",\"msg\":\"hello\"}\n")
        .expect("write input log");

    let toml = format!(
        r#"
buffer_capacity = 64
state_dir = "{}"

[sources.file_input]
type = "file"
path = "{}"
start_at_beginning = true
poll_interval_ms = 25

[[transforms]]
name = "parse_json"
type = "parser"
format = "json"

[[transforms]]
name = "enrich"
type = "enricher"
fields = {{ environment = "test", service = "pipeline-test" }}

[sinks.file_out]
type = "file"
path = "{}"
max_bytes = 1048576
max_backups = 2
"#,
        state_dir.display(),
        input_path.display(),
        output_path.display(),
    );

    let config = PipelineConfig::from_toml_str(&toml).expect("config should parse");
    let shutdown = Shutdown::new();

    let pipeline_task = tokio::spawn({
        let shutdown_handle = shutdown.clone();
        async move {
            Pipeline::new(config)
                .run_with_shutdown(shutdown_handle)
                .await
        }
    });

    let mut output = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);

    while tokio::time::Instant::now() < deadline {
        if let Ok(contents) = tokio::fs::read_to_string(&output_path).await
            && let Some(line) = contents.lines().next()
        {
            output = Some(line.to_string());
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let output_line = output.expect("pipeline did not write output event in time");
    let value: serde_json::Value =
        serde_json::from_str(&output_line).expect("sink output is valid JSON");

    assert_eq!(value["fields"]["level"], "info");
    assert_eq!(value["fields"]["msg"], "hello");
    assert_eq!(value["fields"]["environment"], "test");
    assert_eq!(value["fields"]["service"], "pipeline-test");
    assert!(value["fields"].get("hostname").is_some());

    shutdown.trigger();

    tokio::time::timeout(Duration::from_secs(3), pipeline_task)
        .await
        .expect("pipeline shutdown timed out")
        .expect("pipeline task panicked")
        .expect("pipeline returned error");
}
