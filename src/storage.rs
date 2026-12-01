//! One owner thread serializes journal writes, fsync, recovery and payload reads.
use crate::{Context, Result, bail, ensure};
use crate::{
    config::{Config, Node},
    model::{ApiError, Command, Entry, MAX_BATCH, Outcome, decode, validate},
    raft::Record,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
use tokio::sync::oneshot;

const MAX_RECORD: usize = 3 * 1024 * 1024;
#[derive(Serialize, Deserialize)]
enum Journal {
    Identity {
        node: String,
        cluster: String,
        members: Vec<Node>,
    },
    Raft(Record),
}
#[derive(Default)]
struct Topic {
    events: Vec<u64>,
    next: u64,
}
#[derive(Debug, Clone)]
pub struct Recovered {
    pub term: u64,
    pub vote: Option<String>,
    pub terms: Vec<u64>,
    pub commit: u64,
}
pub struct Store {
    _lock: File,
    file: File,
    pub recovered: Recovered,
    locations: Vec<u64>,
    topics: BTreeMap<String, Topic>,
    applied: u64,
}
impl Store {
    pub fn open(path: &Path, id: &str, config: &Config) -> Result<Self> {
        std::fs::create_dir_all(path)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.join("LOCK"))?;
        lock.try_lock()
            .context("data directory is already locked")?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.join("journal"))?;
        let mut store = Self {
            _lock: lock,
            file,
            recovered: Recovered {
                term: 0,
                vote: None,
                terms: Vec::new(),
                commit: 0,
            },
            locations: Vec::new(),
            topics: BTreeMap::new(),
            applied: 0,
        };
        let mut members = config.nodes.clone();
        members.sort_by(|a, b| a.id.cmp(&b.id));
        let length = store.file.metadata()?.len();
        let mut pos = 0;
        let mut identity = false;
        while pos < length {
            if length - pos < 12 {
                store.file.set_len(pos)?;
                break;
            }
            store.file.seek(SeekFrom::Start(pos))?;
            let mut header = [0; 12];
            store.file.read_exact(&mut header)?;
            ensure!(
                crate::checksum::hash(&header[..8]) == u32::from_le_bytes(header[8..].try_into()?),
                "journal header checksum failure at {pos}"
            );
            let size = u32::from_le_bytes(header[..4].try_into()?) as usize;
            ensure!(
                size > 0 && size <= MAX_RECORD,
                "invalid journal record length at {pos}"
            );
            if length - pos - 12 < size as u64 {
                store.file.set_len(pos)?;
                break;
            }
            let mut data = vec![0; size];
            store.file.read_exact(&mut data)?;
            ensure!(
                crate::checksum::hash(&data) == u32::from_le_bytes(header[4..8].try_into()?),
                "journal checksum failure at {pos}"
            );
            match serde_json::from_slice(&data).context("invalid journal JSON")? {
                Journal::Identity {
                    node,
                    cluster,
                    members: saved,
                } => {
                    ensure!(pos == 0 && !identity, "misplaced journal identity");
                    ensure!(
                        node == id && cluster == config.cluster_id && saved == members,
                        "data directory node or cluster identity mismatch"
                    );
                    identity = true;
                }
                Journal::Raft(record) => {
                    ensure!(identity, "missing journal identity");
                    store.restore(&record, pos)?;
                }
            }
            pos += 12 + size as u64;
        }
        if !identity {
            ensure!(pos == 0, "missing identity");
            store.write(&Journal::Identity {
                node: id.into(),
                cluster: config.cluster_id.clone(),
                members,
            })?;
        }
        store.file.sync_all()?;
        // Persist directory entries on platforms supporting directory fsync.
        #[cfg(unix)]
        File::open(path)?.sync_all()?;
        store.apply(store.recovered.commit, false)?;
        Ok(store)
    }
    fn restore(&mut self, record: &Record, pos: u64) -> Result<()> {
        let s = &mut self.recovered;
        match record {
            Record::Hard { term, vote } => {
                ensure!(*term >= s.term, "term regressed");
                ensure!(
                    *term > s.term || s.vote.is_none() || s.vote == *vote,
                    "persistent vote changed in same term"
                );
                s.term = *term;
                s.vote = vote.clone();
            }
            Record::Append(entry) => {
                ensure!(
                    entry.term > 0
                        && entry.term <= s.term
                        && s.terms.last().is_none_or(|t| *t <= entry.term),
                    "invalid log term"
                );
                validate(&entry.command)
                    .map_err(|e| crate::err!("invalid persisted command: {}", e.message))?;
                s.terms.push(entry.term);
                self.locations.push(pos);
            }
            Record::Truncate { from } => {
                ensure!(
                    *from > s.commit && *from > 0 && *from <= s.terms.len() as u64,
                    "invalid truncation of committed or absent entry"
                );
                s.terms.truncate((*from - 1) as usize);
                self.locations.truncate((*from - 1) as usize);
            }
            Record::Commit { index } => {
                ensure!(
                    *index >= s.commit && *index <= s.terms.len() as u64,
                    "invalid persisted commit index"
                );
                s.commit = *index;
            }
        }
        Ok(())
    }
    fn write(&mut self, record: &Journal) -> Result<u64> {
        let data = serde_json::to_vec(record)?;
        ensure!(data.len() <= MAX_RECORD, "journal record too large");
        let pos = self.file.seek(SeekFrom::End(0))?;
        let mut header = Vec::with_capacity(12);
        header.extend((data.len() as u32).to_le_bytes());
        header.extend(crate::checksum::hash(&data).to_le_bytes());
        header.extend(crate::checksum::hash(&header).to_le_bytes());
        self.file.write_all(&header)?;
        self.file.write_all(&data)?;
        Ok(pos)
    }
    pub fn persist(&mut self, records: Vec<Record>) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        for record in records {
            let pos = self.write(&Journal::Raft(record.clone()))?;
            self.restore(&record, pos)?;
        }
        self.file.sync_all()?;
        Ok(())
    }
    pub fn entry(&mut self, index: u64) -> Result<Entry> {
        let pos = *self
            .locations
            .get(index.wrapping_sub(1) as usize)
            .context("log index out of range")?;
        self.file.seek(SeekFrom::Start(pos))?;
        let mut header = [0; 12];
        self.file.read_exact(&mut header)?;
        ensure!(
            crate::checksum::hash(&header[..8]) == u32::from_le_bytes(header[8..].try_into()?),
            "header checksum failure reading entry"
        );
        let size = u32::from_le_bytes(header[..4].try_into()?) as usize;
        ensure!(size <= MAX_RECORD, "invalid record size");
        let mut data = vec![0; size];
        self.file.read_exact(&mut data)?;
        ensure!(
            crate::checksum::hash(&data) == u32::from_le_bytes(header[4..8].try_into()?),
            "checksum failure reading entry"
        );
        match serde_json::from_slice(&data)? {
            Journal::Raft(Record::Append(entry)) => Ok(entry),
            _ => bail!("log location does not reference an entry"),
        }
    }
    pub fn apply(&mut self, commit: u64, capture: bool) -> Result<Vec<(u64, Outcome)>> {
        ensure!(
            commit <= self.recovered.commit,
            "application before durable commitment"
        );
        let mut results = Vec::new();
        while self.applied < commit {
            let index = self.applied + 1;
            let command = self.entry(index)?.command;
            // Historical reads do not change state; avoid reading old batches on restart.
            let result = if !capture
                && matches!(command, Command::Fetch { .. } | Command::Position { .. })
            {
                Ok(json!(null))
            } else {
                self.apply_command(index, command)?
            };
            if capture {
                results.push((index, result));
            }
            self.applied = index;
        }
        Ok(results)
    }
    fn apply_command(&mut self, index: u64, command: Command) -> Result<Outcome> {
        if let Err(e) = validate(&command) {
            return Ok(Err(e));
        }
        let topic_name = match &command {
            Command::Noop => return Ok(Ok(json!(null))),
            Command::Create { topic } => {
                if self.topics.contains_key(topic) {
                    return Ok(Err(ApiError::new("already_exists", "topic already exists")));
                }
                self.topics.insert(topic.clone(), Topic::default());
                return Ok(Ok(json!({"name": topic})));
            }
            Command::Publish { topic, .. }
            | Command::Fetch { topic, .. }
            | Command::Position { topic }
            | Command::Commit { topic, .. } => topic,
        };
        let Some(topic) = self.topics.get_mut(topic_name) else {
            return Ok(Err(ApiError::new("not_found", "unknown topic")));
        };
        let result = match command {
            Command::Publish { .. } => {
                let offset = topic.events.len();
                topic.events.push(index);
                json!({"offset": offset})
            }
            Command::Position { .. } => json!({"next_offset": topic.next}),
            Command::Commit { next_offset, .. } => {
                if next_offset < topic.next || next_offset > topic.events.len() as u64 {
                    return Ok(Err(ApiError::new(
                        "invalid_input",
                        "commit must be monotonic and no greater than topic end",
                    )));
                }
                topic.next = next_offset;
                json!({"next_offset": next_offset})
            }
            Command::Fetch { offset, limit, .. } => {
                if offset > topic.events.len() as u64 {
                    return Ok(Err(ApiError::new(
                        "invalid_input",
                        "offset is beyond topic end",
                    )));
                }
                let indexes: Vec<_> = topic
                    .events
                    .iter()
                    .skip(offset as usize)
                    .take(limit)
                    .copied()
                    .collect();
                let mut events = Vec::new();
                let mut size = 0;
                for log_index in indexes {
                    let Command::Publish { payload, .. } = self.entry(log_index)?.command else {
                        bail!("event index references non-publish entry");
                    };
                    let bytes = decode(&payload)
                        .map_err(|e| crate::err!("{}", e.message))?
                        .len();
                    if size + bytes > MAX_BATCH {
                        break;
                    }
                    size += bytes;
                    events
                        .push(json!({"offset": offset + events.len() as u64, "payload": payload}));
                }
                json!({"next_offset": offset + events.len() as u64, "events": events})
            }
            _ => unreachable!(),
        };
        Ok(Ok(result))
    }
}

type Job = Box<dyn FnOnce(&mut Store) -> bool + Send>;
#[derive(Clone)]
pub struct Storage {
    tx: std::sync::mpsc::Sender<Job>,
}
impl Storage {
    pub fn start(mut store: Store) -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<Job>();
        std::thread::Builder::new()
            .name("journal".into())
            .spawn(move || {
                while let Ok(job) = rx.recv() {
                    if !job(&mut store) {
                        break;
                    }
                }
            })
            .expect("start disk worker");
        Self { tx }
    }
    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Box::new(move |store| {
                let result = f(store);
                let healthy = result.is_ok();
                let _ = tx.send(result);
                healthy
            }))
            .map_err(|_| crate::err!("storage worker stopped"))?;
        rx.await.context("storage worker stopped")?
    }
}
