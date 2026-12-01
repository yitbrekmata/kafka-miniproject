use crate::{Context, Result, bail, ensure};
use reqwest::Method;
use serde_json::Value;
use std::time::{Duration, Instant};

pub const DEFAULT_BROKERS: &str =
    "http://127.0.0.1:8080,http://127.0.0.1:8081,http://127.0.0.1:8082";
pub struct Client {
    http: reqwest::Client,
    brokers: Vec<String>,
    leader: Option<String>,
    cursor: usize,
    budget: Duration,
}
impl Client {
    pub fn new(brokers: &str) -> Result<Self> {
        Self::with_deadline(brokers, Duration::from_secs(30))
    }
    pub fn with_deadline(brokers: &str, budget: Duration) -> Result<Self> {
        let brokers: Vec<_> = brokers
            .split(',')
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .collect();
        ensure!(
            !brokers.is_empty()
                && brokers
                    .iter()
                    .all(
                        |s| reqwest::Url::parse(s).is_ok_and(|u| u.scheme() == "http"
                            && u.host().is_some()
                            && u.path() == "/"
                            && u.query().is_none())
                    ),
            "--brokers must contain comma-separated HTTP base URLs"
        );
        Ok(Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            brokers,
            leader: None,
            cursor: 0,
            budget,
        })
    }
    async fn discover(&mut self, deadline: Instant) -> Result<String> {
        loop {
            for _ in 0..self.brokers.len() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                ensure!(
                    !remaining.is_zero(),
                    "leader discovery deadline exceeded; no write submitted"
                );
                let url = self.brokers[self.cursor % self.brokers.len()].clone();
                self.cursor += 1;
                if let Ok(response) = self
                    .http
                    .get(format!("{url}/status"))
                    .timeout(remaining.min(Duration::from_millis(500)))
                    .send()
                    .await
                    && let Ok(value) = response.json::<Value>().await
                {
                    if value["role"] == "leader" {
                        return Ok(url);
                    }
                    if let Some(hint) = value["leader_url"].as_str() {
                        return Ok(hint.into());
                    }
                }
            }
            tokio::time::sleep(
                Duration::from_millis(50).min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
    }
    pub async fn request(
        &mut self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        let deadline = Instant::now() + self.budget;
        let read = method == Method::GET;
        loop {
            ensure!(Instant::now() < deadline, "operation deadline exceeded");
            let url = match self.leader.clone() {
                Some(url) => url,
                None => self.discover(deadline).await?,
            };
            self.leader = Some(url.clone());
            let remaining = deadline.saturating_duration_since(Instant::now());
            let mut request = self
                .http
                .request(method.clone(), format!("{url}{path}"))
                .timeout(if read {
                    remaining.min(Duration::from_secs(2))
                } else {
                    remaining
                });
            if let Some(body) = &body {
                request = request.json(body);
            }
            let response = match request.send().await {
                Ok(r) => r,
                Err(_) if read => {
                    self.leader = None;
                    continue;
                }
                Err(e) => bail!("uncertain write outcome; do not retry automatically: {e}"),
            };
            let status = response.status();
            let value: Value = match response.json().await {
                Ok(v) => v,
                Err(_) if read => {
                    self.leader = None;
                    continue;
                }
                Err(e) => bail!("uncertain write outcome: invalid response: {e}"),
            };
            if status.is_success() {
                return Ok(value);
            }
            let code = value["error"]["code"].as_str().unwrap_or("");
            if (status.as_u16() == 409 && code == "not_leader")
                || (status.as_u16() == 503 && code == "unavailable")
            {
                self.leader = value["error"]["leader_url"].as_str().map(str::to_owned);
                tokio::time::sleep(
                    Duration::from_millis(50)
                        .min(deadline.saturating_duration_since(Instant::now())),
                )
                .await;
                continue;
            }
            if read && (status.is_server_error() || code == "uncertain") {
                self.leader = None;
                continue;
            }
            if code == "uncertain" {
                bail!("uncertain write outcome: {}", value["error"]["message"]);
            }
            bail!("HTTP {}: {}", status.as_u16(), value);
        }
    }
    pub async fn position(&mut self, topic: &str) -> Result<u64> {
        self.request(
            Method::GET,
            &format!("/topics/{topic}/committed-offset"),
            None,
        )
        .await?["next_offset"]
            .as_u64()
            .context("invalid committed-offset response")
    }
}
