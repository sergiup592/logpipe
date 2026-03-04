use std::path::PathBuf;

use clap::Parser;
use logpipe::config::PipelineConfig;
use logpipe::error::Result;
use logpipe::pipeline::Pipeline;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "logpipe",
    version,
    about = "Lightweight observability data pipeline"
)]
struct Cli {
    #[arg(short, long, default_value = "pipeline.toml")]
    config: PathBuf,

    #[arg(long, help = "Validate config and exit")]
    check: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();

    let cli = Cli::parse();
    let config = PipelineConfig::from_path(&cli.config)?;

    if cli.check {
        println!("configuration is valid: {}", cli.config.display());
        return Ok(());
    }

    let pipeline = Pipeline::new(config);
    pipeline.run().await
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();
}
