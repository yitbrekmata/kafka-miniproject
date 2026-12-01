use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};

pub const MAX_EVENT: usize = 1024 * 1024;
pub const MAX_BODY: usize = 2 * 1024 * 1024;
pub const MAX_BATCH: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leader_url: Option<String>,
}
impl ApiError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            leader_url: None,
        }
    }
    pub fn status(&self) -> u16 {
        match self.code.as_str() {
            "not_found" => 404,
            "already_exists" | "not_leader" => 409,
            "too_large" => 413,
            "unsupported_media_type" => 415,
            "unavailable" | "uncertain" => 503,
            _ => 400,
        }
    }
}
pub type Outcome = Result<serde_json::Value, ApiError>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    Noop,
    Create {
        topic: String,
    },
    Publish {
        topic: String,
        payload: String,
    },
    Fetch {
        topic: String,
        offset: u64,
        limit: usize,
    },
    Position {
        topic: String,
    },
    Commit {
        topic: String,
        next_offset: u64,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub command: Command,
}

pub fn valid_topic(topic: &str) -> bool {
    (1..=64).contains(&topic.len())
        && topic
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}
pub fn decode(payload: &str) -> Result<Vec<u8>, ApiError> {
    if payload.len() > MAX_EVENT.div_ceil(3) * 4 {
        return Err(ApiError::new("too_large", "decoded payload exceeds 1 MiB"));
    }
    let bytes = STANDARD
        .decode(payload)
        .map_err(|_| ApiError::new("invalid_input", "payload must be base64"))?;
    if bytes.len() > MAX_EVENT {
        return Err(ApiError::new("too_large", "decoded payload exceeds 1 MiB"));
    }
    Ok(bytes)
}
pub fn validate(command: &Command) -> Result<(), ApiError> {
    let topic = match command {
        Command::Noop => return Ok(()),
        Command::Create { topic }
        | Command::Publish { topic, .. }
        | Command::Fetch { topic, .. }
        | Command::Position { topic }
        | Command::Commit { topic, .. } => topic,
    };
    if !valid_topic(topic) {
        return Err(ApiError::new(
            "invalid_input",
            "topic must contain 1–64 lowercase letters, digits, underscores or hyphens",
        ));
    }
    if let Command::Publish { payload, .. } = command {
        decode(payload)?;
    }
    if let Command::Fetch { limit, .. } = command
        && !(1..=100).contains(limit)
    {
        return Err(ApiError::new("invalid_input", "limit must be 1–100"));
    }
    Ok(())
}
