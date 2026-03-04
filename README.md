# logpipe

`logpipe` is a production-quality lightweight observability data pipeline in Rust.
It ingests logs/metrics events from multiple sources, applies configurable transform chains,
and routes output to one or more sinks with bounded buffering and backpressure.

## Architecture

```text
┌─────────────┐      mpsc (bounded)      ┌───────────────────────┐      mpsc (bounded)      ┌──────────────┐
│  Sources    │ ───────────────────────► │ Transform Chain       │ ───────────────────────► │    Sinks     │
│ stdin/file/ │                          │ filter/parser/        │                          │ stdout/file/ │
│ tcp         │                          │ enricher/sampler      │                          │ http         │
└─────────────┘                          └───────────────────────┘                          └──────────────┘
        ▲                                                                                           │
        │                                                                                           ▼
  SIGINT/SIGTERM ------------------------------------------------------------------------ graceful flush + exit
```

## What This Demonstrates

- Async Rust with `tokio`
- Stream/event processing with channels (`tokio::sync::mpsc`)
- Trait-based plugin architecture (`Source`, `Transform`, `Sink`)
- Backpressure via bounded buffers
- Graceful shutdown and in-flight draining
- Structured internal observability with `tracing`

## Features

### Sources

- `stdin`: newline-delimited input from standard input
- `file`: file tailing with polling, truncation/rotation detection, and persisted read checkpoint
- `tcp`: newline-delimited TCP ingestion with client metadata

### Transforms

- `filter`: operators `==`, `!=`, `contains`, `exists`
- `parser`: `json` and regex with named capture groups
- `enricher`: static field injection + hostname/timestamp defaults
- `sampler`: probabilistic keep rate (1 in `N`)

### Sinks

- `stdout`: JSON or plain output
- `file`: JSON-lines with size-based rotation (`.1`, `.2`, ...)
- `http`: JSON batch POST with timeout or size trigger, retries with exponential backoff

## Configuration Reference

Top-level keys:

- `buffer_capacity` (optional, default `1024`)
- `state_dir` (optional, default `.logpipe_state`)
- `[sources.<name>]` source definitions
- `[[transforms]]` ordered transform chain
- `[sinks.<name>]` sink definitions

### Example

```toml
buffer_capacity = 1024
state_dir = ".logpipe_state"

[sources.my_source_name]
type = "file"
path = "./app.log"

[[transforms]]
name = "parse_json"
type = "parser"
format = "json"

[[transforms]]
name = "add_meta"
type = "enricher"
fields = { environment = "production", service = "api" }

[[transforms]]
name = "drop_debug"
type = "filter"
condition = "level != debug"

[sinks.my_sink_name]
type = "http"
endpoint = "http://localhost:8080/ingest"
batch_size = 100
batch_timeout_ms = 5000
```

## Build and Run

```bash
cargo build
cargo test
cargo run -- --config pipeline.toml
```

Validate config only:

```bash
cargo run -- --config pipeline.toml --check
```

## Example Pipelines

- [`examples/simple.toml`](examples/simple.toml): stdin -> enricher -> stdout
- [`examples/file_to_http.toml`](examples/file_to_http.toml): file -> parser/enricher -> http
- [`examples/tcp_to_file.toml`](examples/tcp_to_file.toml): tcp -> filter -> file

## Internal Data Model

Each event has:

- `timestamp: DateTime<Utc>` (set on ingestion)
- `message: String`
- `fields: HashMap<String, serde_json::Value>`
- `metadata: HashMap<String, String>`

Events serialize/deserialize with `serde` for inter-stage transport and sink emission.
