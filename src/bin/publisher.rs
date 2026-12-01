use base64::{Engine, engine::general_purpose::STANDARD};
use clap::{Parser, Subcommand};
use kafka_mvp::{Result, ensure};
use kafka_mvp::{
    client::{Client, DEFAULT_BROKERS},
    model::{MAX_EVENT, valid_topic},
};
use reqwest::Method;
use serde_json::json;
use std::{
    io::{Read, Write},
    path::PathBuf,
};
#[derive(Parser)]
#[command(about = "Create topics and publish events through the cluster leader")]
struct Args {
    #[arg(long, default_value = DEFAULT_BROKERS, global = true)]
    brokers: String,
    #[command(subcommand)]
    command: Action,
}
#[derive(Subcommand)]
enum Action {
    CreateTopic {
        topic: String,
    },
    Publish {
        topic: String,
        #[arg(long, required_unless_present = "file", conflicts_with = "file")]
        text: Option<String>,
        #[arg(long, required_unless_present = "text", conflicts_with = "text")]
        file: Option<PathBuf>,
    },
}
async fn run(args: Args) -> Result<()> {
    let mut client = Client::new(&args.brokers)?;
    let value = match args.command {
        Action::CreateTopic { topic } => {
            ensure!(valid_topic(&topic), "invalid topic name");
            client
                .request(Method::POST, "/topics", Some(json!({"name": topic})))
                .await?
        }
        Action::Publish { topic, text, file } => {
            ensure!(valid_topic(&topic), "invalid topic name");
            let bytes = if let Some(text) = text {
                text.into_bytes()
            } else {
                let mut bytes = Vec::new();
                std::fs::File::open(file.unwrap())?
                    .take((MAX_EVENT + 1) as u64)
                    .read_to_end(&mut bytes)?;
                bytes
            };
            ensure!(bytes.len() <= MAX_EVENT, "event exceeds 1 MiB");
            client
                .request(
                    Method::POST,
                    &format!("/topics/{topic}/events"),
                    Some(json!({"payload": STANDARD.encode(bytes)})),
                )
                .await?
        }
    };
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{value}")?;
    stdout.flush()?;
    Ok(())
}
#[tokio::main]
async fn main() {
    if let Err(e) = run(Args::parse()).await {
        eprintln!("{e:#}");
        std::process::exit(1);
    }
}
