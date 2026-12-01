use clap::Parser;
use kafka_mvp::{Context, Result, ensure};
use kafka_mvp::{
    client::{Client, DEFAULT_BROKERS},
    model::valid_topic,
};
use reqwest::Method;
use serde_json::json;
use std::{io::Write, time::Duration};
#[derive(Parser)]
#[command(about = "Print and flush committed events, then save shared topic progress")]
struct Args {
    #[arg(long, default_value = DEFAULT_BROKERS)]
    brokers: String,
    topic: String,
}
async fn run(args: Args) -> Result<()> {
    ensure!(valid_topic(&args.topic), "invalid topic name");
    let mut client = Client::new(&args.brokers)?;
    let mut offset = client.position(&args.topic).await?;
    loop {
        let batch = client
            .request(
                Method::GET,
                &format!("/topics/{}/events?offset={offset}&limit=100", args.topic),
                None,
            )
            .await?;
        let events = batch["events"].as_array().context("invalid event batch")?;
        let next = batch["next_offset"]
            .as_u64()
            .context("invalid next offset")?;
        if events.is_empty() {
            tokio::time::sleep(Duration::from_millis(250)).await;
            continue;
        }
        {
            let mut stdout = std::io::stdout().lock();
            for event in events {
                writeln!(stdout, "{event}")?;
            }
            stdout.flush()?;
        }
        client
            .request(
                Method::PUT,
                &format!("/topics/{}/committed-offset", args.topic),
                Some(json!({"next_offset": next})),
            )
            .await?;
        offset = next;
    }
}
#[tokio::main]
async fn main() {
    tokio::select! {
        result = run(Args::parse()) => if let Err(e) = result { eprintln!("{e:#}"); std::process::exit(1); },
        _ = kafka_mvp::shutdown::ctrl_c() => {},
    }
}
