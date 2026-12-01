use crate::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, net::SocketAddr, path::Path};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Node {
    pub id: String,
    pub url: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub cluster_id: String,
    pub nodes: Vec<Node>,
    #[serde(default = "heartbeat")]
    pub heartbeat_ms: u64,
    #[serde(default = "election_min")]
    pub election_min_ms: u64,
    #[serde(default = "election_max")]
    pub election_max_ms: u64,
}
fn heartbeat() -> u64 {
    150
}
fn election_min() -> u64 {
    600
}
fn election_max() -> u64 {
    1200
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let document = std::fs::read_to_string(path)?.parse::<toml_edit::DocumentMut>()?;
        let text = |key: &str| -> Result<String> {
            Ok(document
                .get(key)
                .and_then(|v| v.as_str())
                .context(format!("missing string {key}"))?
                .into())
        };
        let timing = |key: &str, default| -> Result<u64> {
            match document.get(key) {
                None => Ok(default),
                Some(v) => Ok(u64::try_from(
                    v.as_integer().context(format!("invalid integer {key}"))?,
                )?),
            }
        };
        let mut nodes = Vec::new();
        for node in document
            .get("nodes")
            .and_then(|v| v.as_array_of_tables())
            .context("missing [[nodes]]")?
        {
            nodes.push(Node {
                id: node
                    .get("id")
                    .and_then(|v| v.as_str())
                    .context("missing node id")?
                    .into(),
                url: node
                    .get("url")
                    .and_then(|v| v.as_str())
                    .context("missing node url")?
                    .into(),
            });
        }
        let config = Self {
            cluster_id: text("cluster_id")?,
            nodes,
            heartbeat_ms: timing("heartbeat_ms", heartbeat())?,
            election_min_ms: timing("election_min_ms", election_min())?,
            election_max_ms: timing("election_max_ms", election_max())?,
        };
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(!self.cluster_id.is_empty(), "cluster_id is empty");
        ensure!(self.nodes.len() == 3, "exactly three nodes are required");
        ensure!(
            self.heartbeat_ms > 0
                && self.heartbeat_ms < self.election_min_ms
                && self.election_min_ms < self.election_max_ms,
            "invalid Raft timings"
        );
        let mut ids = HashSet::new();
        let mut addresses = HashSet::new();
        for node in &self.nodes {
            ensure!(
                !node.id.is_empty() && ids.insert(&node.id),
                "duplicate or empty node ID"
            );
            ensure!(addresses.insert(node.address()?), "duplicate node address");
        }
        Ok(())
    }
    pub fn node(&self, id: &str) -> Result<&Node> {
        self.nodes
            .iter()
            .find(|n| n.id == id)
            .context("node ID missing from cluster config")
    }
}
impl Node {
    pub fn address(&self) -> Result<SocketAddr> {
        let address = self
            .url
            .strip_prefix("http://")
            .context("node URL must start with http://")?;
        address
            .parse()
            .context("node URL must use an IP address and port, with no path")
    }
}
