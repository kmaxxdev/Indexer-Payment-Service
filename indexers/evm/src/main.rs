use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // before anything else runs: it sets process variables
    evm_indexer::config::load_env();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,evm_indexer=debug".into()))
        .init();

    evm_indexer::run().await
}
