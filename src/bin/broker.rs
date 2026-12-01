use clap::Parser;
use kafka_mvp::{config::Config, server};
use std::path::PathBuf;
#[derive(Parser)]
#[command(about = "A durable fixed-membership three-node Raft broker")]
struct Args {
    #[arg(long)]
    node_id: String,
    #[arg(long)]
    cluster_config: PathBuf,
    #[arg(long)]
    data_dir: PathBuf,
}
#[tokio::main]
async fn main() {
    let args = Args::parse();
    let result = async {
        server::serve(
            Config::load(&args.cluster_config)?,
            args.node_id,
            args.data_dir,
        )
        .await
    }
    .await;
    if let Err(e) = result {
        eprintln!("{e:#}");
        std::process::exit(1);
    }
}
