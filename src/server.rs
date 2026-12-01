use crate::{Context, Result};
use crate::{
    config::Config,
    model::{ApiError, Command, MAX_BODY, Outcome, validate},
    raft::{AppendReply, AppendRequest, Raft, Role, VoteReply, VoteRequest},
    storage::{Storage, Store},
};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path, Query, State, rejection::JsonRejection},
    http::{Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};

const OPERATION: Duration = Duration::from_secs(30);
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope<T> {
    pub cluster_id: String,
    pub sender: String,
    pub body: T,
}
enum Message {
    Submit(Command, Instant, oneshot::Sender<Outcome>),
    Vote(Envelope<VoteRequest>, oneshot::Sender<VoteReply>),
    Append(Envelope<AppendRequest>, oneshot::Sender<AppendReply>),
    VoteResult(String, u64, VoteReply),
    AppendResult(String, u64, AppendRequest, Option<AppendReply>),
    Status(oneshot::Sender<Value>),
}
#[derive(Clone)]
pub struct Handle {
    tx: mpsc::Sender<Message>,
    config: Config,
}
impl Handle {
    pub async fn submit(&self, command: Command) -> Outcome {
        validate(&command)?;
        let (tx, rx) = oneshot::channel();
        let deadline = Instant::now() + OPERATION;
        let result = tokio::time::timeout(OPERATION, async {
            self.tx
                .send(Message::Submit(command, deadline, tx))
                .await
                .map_err(|_| ApiError::new("uncertain", "broker stopped; outcome unknown"))?;
            rx.await
                .map_err(|_| ApiError::new("uncertain", "broker stopped; outcome unknown"))?
        })
        .await;
        result.unwrap_or_else(|_| {
            Err(ApiError::new(
                "uncertain",
                "operation deadline exceeded; outcome unknown",
            ))
        })
    }
    fn check_peer<T>(&self, env: &Envelope<T>) -> Result<(), ApiError> {
        if env.cluster_id != self.config.cluster_id
            || !self.config.nodes.iter().any(|n| n.id == env.sender)
        {
            return Err(ApiError::new(
                "invalid_input",
                "unknown peer or cluster identity mismatch",
            ));
        }
        Ok(())
    }
}
struct Pending {
    term: u64,
    deadline: Instant,
    reply: oneshot::Sender<Outcome>,
}
struct Actor {
    raft: Raft,
    store: Storage,
    config: Config,
    tx: mpsc::Sender<Message>,
    pending: BTreeMap<u64, Pending>,
    inflight: BTreeMap<String, u64>,
    last_sent: BTreeMap<String, u64>,
    serial: u64,
    epoch: Instant,
    client: reqwest::Client,
    retry_after: BTreeMap<String, u64>,
}
impl Actor {
    fn now(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }
    fn election_timeout(&self) -> u64 {
        rand::thread_rng().gen_range(self.config.election_min_ms..=self.config.election_max_ms)
    }
    async fn settle(&mut self) -> Result<()> {
        let records = self.raft.take_records();
        self.store.call(move |s| s.persist(records)).await?;
        let commit = self.raft.commit;
        // Only a leader with waiting callers needs read results. Followers still
        // apply every mutation, without loading historical fetch payloads.
        let capture = self.raft.role == Role::Leader && !self.pending.is_empty();
        let outcomes = self.store.call(move |s| s.apply(commit, capture)).await?;
        for (index, outcome) in outcomes {
            if let Some(pending) = self.pending.remove(&index) {
                // A result may only belong to the proposal from this term.
                if pending.term == self.raft.term && self.raft.role == Role::Leader {
                    let _ = pending.reply.send(outcome);
                } else {
                    let _ = pending.reply.send(Err(ApiError::new(
                        "uncertain",
                        "leadership changed after submission",
                    )));
                }
            }
        }
        let expired: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, p)| {
                p.term != self.raft.term
                    || self.raft.role != Role::Leader
                    || p.deadline <= Instant::now()
                    || p.reply.is_closed()
            })
            .map(|(i, _)| *i)
            .collect();
        for index in expired {
            if let Some(p) = self.pending.remove(&index) {
                let _ = p.reply.send(Err(ApiError::new(
                    "uncertain",
                    "leadership lost or deadline exceeded after submission",
                )));
            }
        }
        Ok(())
    }
    fn send_votes(&self, req: VoteRequest) {
        for peer in self.config.nodes.iter().filter(|p| p.id != self.raft.id) {
            let client = self.client.clone();
            let tx = self.tx.clone();
            let peer = peer.clone();
            let env = Envelope {
                cluster_id: self.config.cluster_id.clone(),
                sender: self.raft.id.clone(),
                body: req.clone(),
            };
            tokio::spawn(async move {
                if let Ok(response) = client
                    .post(format!("{}/internal/vote", peer.url))
                    .json(&env)
                    .send()
                    .await
                    && let Ok(reply) = response.error_for_status()
                    && let Ok(reply) = reply.json::<VoteReply>().await
                {
                    let _ = tx
                        .send(Message::VoteResult(peer.id, env.body.term, reply))
                        .await;
                }
            });
        }
    }
    async fn replicate(&mut self) -> Result<()> {
        if self.raft.role != Role::Leader {
            return Ok(());
        }
        let id = self.raft.id.clone();
        for peer in self.config.nodes.clone().into_iter().filter(|p| p.id != id) {
            if self.inflight.contains_key(&peer.id) {
                continue;
            }
            if self.now() < self.retry_after.get(&peer.id).copied().unwrap_or(0) {
                continue;
            }
            let next = self.raft.progress[&peer.id].next;
            if next > self.raft.last()
                && self.now()
                    < self.last_sent.get(&peer.id).copied().unwrap_or(0) + self.config.heartbeat_ms
            {
                continue;
            }
            let entry = if next <= self.raft.last() {
                Some(self.store.call(move |s| s.entry(next)).await?)
            } else {
                None
            };
            let req = AppendRequest {
                term: self.raft.term,
                leader: self.raft.id.clone(),
                prev_index: next - 1,
                prev_term: self.raft.term_at(next - 1),
                entry,
                leader_commit: self.raft.commit,
            };
            self.serial += 1;
            let serial = self.serial;
            self.inflight.insert(peer.id.clone(), serial);
            self.last_sent.insert(peer.id.clone(), self.now());
            let tx = self.tx.clone();
            let client = self.client.clone();
            let env = Envelope {
                cluster_id: self.config.cluster_id.clone(),
                sender: self.raft.id.clone(),
                body: req.clone(),
            };
            tokio::spawn(async move {
                let reply = match client
                    .post(format!("{}/internal/append", peer.url))
                    .json(&env)
                    .send()
                    .await
                {
                    Ok(r) if r.status().is_success() => r.json::<AppendReply>().await.ok(),
                    _ => None,
                };
                let _ = tx
                    .send(Message::AppendResult(peer.id, serial, req, reply))
                    .await;
            });
        }
        Ok(())
    }
    async fn run(mut self, mut rx: mpsc::Receiver<Message>) -> Result<()> {
        self.raft.reset_timer(self.now(), self.election_timeout());
        let mut tick = tokio::time::interval(Duration::from_millis(
            (self.config.heartbeat_ms / 3).clamp(1, 25),
        ));
        loop {
            let before = (self.raft.term, self.raft.role);
            tokio::select! {
                _ = tick.tick() => {
                    if let Some(req) = self.raft.election(self.now(), self.election_timeout()) {
                        self.settle().await?; self.send_votes(req);
                    }
                }
                msg = rx.recv() => match msg.context("broker channel closed")? {
                    Message::Submit(command, deadline, reply) => {
                        if reply.is_closed() { continue; }
                        if self.raft.role != Role::Leader {
                            let hint = self.raft.leader.as_ref().and_then(|id| self.config.node(id).ok()).map(|n| n.url.clone());
                            let mut err = ApiError::new(if hint.is_some() { "not_leader" } else { "unavailable" }, "request rejected before submission");
                            err.leader_url = hint; let _ = reply.send(Err(err));
                        } else if deadline <= Instant::now() || self.pending.len() >= 1024 {
                            let _ = reply.send(Err(ApiError::new("unavailable", "request rejected before submission: expired or overloaded")));
                        } else {
                            let index = self.raft.propose(command);
                            self.pending.insert(index, Pending { term: self.raft.term, deadline, reply });
                        }
                    }
                    Message::Vote(env, reply) => {
                        let response = self.raft.request_vote(&env.body, self.now(), self.election_timeout());
                        self.settle().await?; let _ = reply.send(response);
                    }
                    Message::Append(env, reply) => {
                        let response = self.raft.append(&env.body, self.now(), self.election_timeout());
                        self.settle().await?; let _ = reply.send(response);
                    }
                    Message::VoteResult(peer, term, reply) => self.raft.vote_reply(&peer, term, &reply),
                    Message::AppendResult(peer, serial, req, reply) => {
                        if let Some(reply) = &reply { self.raft.observe_term(reply.term); }
                        if self.inflight.get(&peer) == Some(&serial) {
                            self.inflight.remove(&peer);
                            if reply.is_none() { self.retry_after.insert(peer.clone(), self.now() + self.config.heartbeat_ms); }
                            if let Some(reply) = reply { self.raft.append_reply(&peer, req.term, req.prev_index, req.entry.is_some(), &reply); }
                        }
                    }
                    Message::Status(reply) => { let _ = reply.send(json!({"node_id": self.raft.id, "term": self.raft.term, "role": format!("{:?}", self.raft.role).to_lowercase(), "leader": self.raft.leader, "leader_url": self.raft.leader.as_ref().and_then(|id| self.config.node(id).ok()).map(|n| &n.url), "commit_index": self.raft.commit, "last_index": self.raft.last()})); }
                }
            }
            self.settle().await?;
            if before != (self.raft.term, self.raft.role) {
                self.inflight.clear();
                self.last_sent.clear();
                self.retry_after.clear();
                eprintln!(
                    "node={} term={} role={:?}",
                    self.raft.id, self.raft.term, self.raft.role
                );
            }
            self.replicate().await?;
        }
    }
}

pub async fn serve(config: Config, id: String, directory: PathBuf) -> Result<()> {
    config.validate()?;
    let address = config.node(&id)?.address()?;
    let c = config.clone();
    let i = id.clone();
    let store = tokio::task::spawn_blocking(move || Store::open(&directory, &i, &c)).await??;
    let recovered = store.recovered.clone();
    let storage = Storage::start(store);
    let raft = Raft::new(
        id,
        config.nodes.iter().map(|n| n.id.clone()).collect(),
        recovered.term,
        recovered.vote,
        recovered.terms,
        recovered.commit,
    );
    let (tx, rx) = mpsc::channel(256);
    let handle = Handle {
        tx: tx.clone(),
        config: config.clone(),
    };
    let actor = Actor {
        raft,
        store: storage,
        config: config.clone(),
        tx,
        pending: BTreeMap::new(),
        inflight: BTreeMap::new(),
        last_sent: BTreeMap::new(),
        retry_after: BTreeMap::new(),
        serial: 0,
        epoch: Instant::now(),
        client: reqwest::Client::builder()
            .timeout(Duration::from_millis(config.election_min_ms))
            .build()?,
    };
    let listener = tokio::net::TcpListener::bind(address).await?;
    eprintln!("listening at http://{address}");
    let http = axum::serve(listener, router(handle));
    tokio::select! {
        result = actor.run(rx) => result.context("broker stopped after consensus/storage failure"),
        result = http => result.context("HTTP server stopped"),
        _ = crate::shutdown::ctrl_c() => Ok(()),
    }
}
fn error(error: ApiError) -> Response {
    (
        StatusCode::from_u16(error.status()).unwrap(),
        Json(json!({"error": error})),
    )
        .into_response()
}
fn outcome(result: Outcome, created: bool) -> Response {
    match result {
        Ok(value) => (
            if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            },
            Json(value),
        )
            .into_response(),
        Err(e) => error(e),
    }
}
fn parse<T>(input: Result<Json<T>, JsonRejection>) -> Result<T, ApiError> {
    input.map(|Json(value)| value).map_err(|e| {
        ApiError::new(
            match e.status().as_u16() {
                413 => "too_large",
                415 => "unsupported_media_type",
                _ => "invalid_input",
            },
            e.body_text(),
        )
    })
}
#[derive(Deserialize)]
struct Create {
    name: String,
}
#[derive(Deserialize)]
struct Publish {
    payload: String,
}
#[derive(Deserialize)]
struct Commit {
    next_offset: u64,
}
#[derive(Deserialize)]
struct Fetch {
    #[serde(default)]
    offset: u64,
    #[serde(default = "default_limit")]
    limit: usize,
}
fn default_limit() -> usize {
    100
}
async fn create(State(h): State<Handle>, input: Result<Json<Create>, JsonRejection>) -> Response {
    match parse(input) {
        Ok(v) => outcome(h.submit(Command::Create { topic: v.name }).await, true),
        Err(e) => error(e),
    }
}
async fn publish(
    State(h): State<Handle>,
    Path(topic): Path<String>,
    input: Result<Json<Publish>, JsonRejection>,
) -> Response {
    match parse(input) {
        Ok(v) => outcome(
            h.submit(Command::Publish {
                topic,
                payload: v.payload,
            })
            .await,
            true,
        ),
        Err(e) => error(e),
    }
}
async fn fetch(
    State(h): State<Handle>,
    Path(topic): Path<String>,
    query: Result<Query<Fetch>, axum::extract::rejection::QueryRejection>,
) -> Response {
    match query {
        Ok(Query(v)) => outcome(
            h.submit(Command::Fetch {
                topic,
                offset: v.offset,
                limit: v.limit,
            })
            .await,
            false,
        ),
        Err(e) => error(ApiError::new("invalid_input", e.body_text())),
    }
}
async fn position(State(h): State<Handle>, Path(topic): Path<String>) -> Response {
    outcome(h.submit(Command::Position { topic }).await, false)
}
async fn commit(
    State(h): State<Handle>,
    Path(topic): Path<String>,
    input: Result<Json<Commit>, JsonRejection>,
) -> Response {
    match parse(input) {
        Ok(v) => outcome(
            h.submit(Command::Commit {
                topic,
                next_offset: v.next_offset,
            })
            .await,
            false,
        ),
        Err(e) => error(e),
    }
}
async fn vote(
    State(h): State<Handle>,
    input: Result<Json<Envelope<VoteRequest>>, JsonRejection>,
) -> Response {
    let env = match parse(input) {
        Ok(v) => v,
        Err(e) => return error(e),
    };
    if let Err(e) = h.check_peer(&env) {
        return error(e);
    }
    if env.sender != env.body.candidate {
        return error(ApiError::new("invalid_input", "sender must be candidate"));
    }
    let (tx, rx) = oneshot::channel();
    let result = tokio::time::timeout(OPERATION, async {
        h.tx.send(Message::Vote(env, tx)).await.ok()?;
        rx.await.ok()
    })
    .await;
    match result {
        Ok(Some(v)) => Json(v).into_response(),
        _ => error(ApiError::new("unavailable", "RPC unavailable")),
    }
}
async fn append(
    State(h): State<Handle>,
    input: Result<Json<Envelope<AppendRequest>>, JsonRejection>,
) -> Response {
    let env = match parse(input) {
        Ok(v) => v,
        Err(e) => return error(e),
    };
    if let Err(e) = h.check_peer(&env) {
        return error(e);
    }
    if env.sender != env.body.leader
        || env.body.entry.as_ref().is_some_and(|e| {
            e.term == 0
                || e.term > env.body.term
                || e.term < env.body.prev_term
                || validate(&e.command).is_err()
        })
    {
        return error(ApiError::new(
            "invalid_input",
            "invalid AppendEntries sender or entry",
        ));
    }
    let (tx, rx) = oneshot::channel();
    let result = tokio::time::timeout(OPERATION, async {
        h.tx.send(Message::Append(env, tx)).await.ok()?;
        rx.await.ok()
    })
    .await;
    match result {
        Ok(Some(v)) => Json(v).into_response(),
        _ => error(ApiError::new("unavailable", "RPC unavailable")),
    }
}
async fn status(State(h): State<Handle>) -> Response {
    let (tx, rx) = oneshot::channel();
    match tokio::time::timeout(Duration::from_secs(2), async {
        h.tx.send(Message::Status(tx)).await.ok()?;
        rx.await.ok()
    })
    .await
    {
        Ok(Some(v)) => Json(v).into_response(),
        _ => error(ApiError::new("unavailable", "broker unavailable")),
    }
}
async fn normalize(request: Request<Body>, next: Next) -> Response {
    // Include body extraction in the operation deadline. Once dispatched, a
    // timeout cannot prove that a mutation did not reach the consensus actor.
    let response = match tokio::time::timeout(OPERATION, next.run(request)).await {
        Ok(response) => response,
        Err(_) => {
            return error(ApiError::new(
                "uncertain",
                "request deadline exceeded; outcome unknown",
            ));
        }
    };
    let status = response.status();
    let json = response
        .headers()
        .get("content-type")
        .is_some_and(|v| v.as_bytes().starts_with(b"application/json"));
    if (status.is_client_error() || status.is_server_error()) && !json {
        let code = match status.as_u16() {
            404 => "not_found",
            405 => "method_not_allowed",
            413 => "too_large",
            415 => "unsupported_media_type",
            500..=599 => "unavailable",
            _ => "invalid_input",
        };
        return (status, Json(json!({"error": ApiError::new(code, status.canonical_reason().unwrap_or("request failed"))}))).into_response();
    }
    response
}
pub fn router(handle: Handle) -> Router {
    Router::new()
        .route("/topics", post(create))
        .route("/topics/{topic}/events", post(publish).get(fetch))
        .route(
            "/topics/{topic}/committed-offset",
            get(position).put(commit),
        )
        .route("/internal/vote", post(vote))
        .route("/internal/append", post(append))
        .route("/status", get(status))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn(normalize))
        .with_state(handle)
}
