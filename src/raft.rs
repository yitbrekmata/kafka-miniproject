//! Deterministic consensus. The host must durably flush `take_records()` before
//! exposing replies, sending RPCs, or applying the new committed prefix.
use crate::model::{Command, Entry};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Record {
    Hard { term: u64, vote: Option<String> },
    Append(Entry),
    Truncate { from: u64 },
    Commit { index: u64 },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteRequest {
    pub term: u64,
    pub candidate: String,
    pub last_index: u64,
    pub last_term: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteReply {
    pub term: u64,
    pub granted: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendRequest {
    pub term: u64,
    pub leader: String,
    pub prev_index: u64,
    pub prev_term: u64,
    pub entry: Option<Entry>,
    pub leader_commit: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendReply {
    pub term: u64,
    pub success: bool,
    pub next_index: u64,
}
#[derive(Debug, Clone)]
pub struct Progress {
    pub next: u64,
    pub matched: u64,
}
pub struct Raft {
    pub id: String,
    pub members: Vec<String>,
    pub term: u64,
    pub vote: Option<String>,
    pub terms: Vec<u64>,
    pub commit: u64,
    pub role: Role,
    pub leader: Option<String>,
    pub deadline: u64,
    pub progress: BTreeMap<String, Progress>,
    votes: BTreeSet<String>,
    records: Vec<Record>,
}
impl Raft {
    pub fn new(
        id: String,
        members: Vec<String>,
        term: u64,
        vote: Option<String>,
        terms: Vec<u64>,
        commit: u64,
    ) -> Self {
        Self {
            id,
            members,
            term,
            vote,
            terms,
            commit,
            role: Role::Follower,
            leader: None,
            deadline: 0,
            progress: BTreeMap::new(),
            votes: BTreeSet::new(),
            records: Vec::new(),
        }
    }
    pub fn last(&self) -> u64 {
        self.terms.len() as u64
    }
    pub fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            0
        } else {
            self.terms[(index - 1) as usize]
        }
    }
    pub fn take_records(&mut self) -> Vec<Record> {
        std::mem::take(&mut self.records)
    }
    pub fn reset_timer(&mut self, now: u64, timeout: u64) {
        self.deadline = now.saturating_add(timeout);
    }
    pub fn observe_term(&mut self, term: u64) {
        if term > self.term {
            self.term = term;
            self.vote = None;
            self.role = Role::Follower;
            self.leader = None;
            self.records.push(Record::Hard { term, vote: None });
        }
    }
    pub fn election(&mut self, now: u64, timeout: u64) -> Option<VoteRequest> {
        if self.role == Role::Leader || now < self.deadline {
            return None;
        }
        self.term += 1;
        self.vote = Some(self.id.clone());
        self.role = Role::Candidate;
        self.leader = None;
        self.votes = BTreeSet::from([self.id.clone()]);
        self.reset_timer(now, timeout);
        self.records.push(Record::Hard {
            term: self.term,
            vote: self.vote.clone(),
        });
        Some(VoteRequest {
            term: self.term,
            candidate: self.id.clone(),
            last_index: self.last(),
            last_term: self.term_at(self.last()),
        })
    }
    pub fn request_vote(&mut self, req: &VoteRequest, now: u64, timeout: u64) -> VoteReply {
        self.observe_term(req.term);
        let fresh = (req.last_term, req.last_index) >= (self.term_at(self.last()), self.last());
        let granted = req.term == self.term
            && fresh
            && self.vote.as_ref().is_none_or(|id| id == &req.candidate);
        if granted {
            self.vote = Some(req.candidate.clone());
            self.reset_timer(now, timeout);
            self.records.push(Record::Hard {
                term: self.term,
                vote: self.vote.clone(),
            });
        }
        VoteReply {
            term: self.term,
            granted,
        }
    }
    pub fn vote_reply(&mut self, peer: &str, request_term: u64, reply: &VoteReply) {
        self.observe_term(reply.term);
        if self.role != Role::Candidate
            || request_term != self.term
            || reply.term != self.term
            || !reply.granted
        {
            return;
        }
        if !self.members.iter().any(|id| id == peer) {
            return;
        }
        self.votes.insert(peer.into());
        if self.votes.len() >= 2 {
            self.role = Role::Leader;
            self.leader = Some(self.id.clone());
            self.progress = self
                .members
                .iter()
                .filter(|id| *id != &self.id)
                .map(|id| {
                    (
                        id.clone(),
                        Progress {
                            next: self.last() + 1,
                            matched: 0,
                        },
                    )
                })
                .collect();
            self.propose(Command::Noop);
        }
    }
    pub fn propose(&mut self, command: Command) -> u64 {
        assert_eq!(self.role, Role::Leader);
        self.terms.push(self.term);
        self.records.push(Record::Append(Entry {
            term: self.term,
            command,
        }));
        self.last()
    }
    pub fn append(&mut self, req: &AppendRequest, now: u64, timeout: u64) -> AppendReply {
        self.observe_term(req.term);
        let reject = |s: &Self, next| AppendReply {
            term: s.term,
            success: false,
            next_index: next,
        };
        if req.term < self.term {
            return reject(self, self.last() + 1);
        }
        self.role = Role::Follower;
        self.leader = Some(req.leader.clone());
        self.reset_timer(now, timeout);
        if req.prev_index > self.last() {
            return reject(self, self.last() + 1);
        }
        if self.term_at(req.prev_index) != req.prev_term {
            let mut first = req.prev_index;
            while first > 1 && self.term_at(first - 1) == self.term_at(req.prev_index) {
                first -= 1;
            }
            return reject(self, first);
        }
        if let Some(entry) = &req.entry {
            let index = req.prev_index + 1;
            if index <= self.last() && self.term_at(index) != entry.term {
                if index <= self.commit {
                    return reject(self, self.commit + 1);
                }
                self.terms.truncate((index - 1) as usize);
                self.records.push(Record::Truncate { from: index });
            }
            if index > self.last() {
                self.terms.push(entry.term);
                self.records.push(Record::Append(entry.clone()));
            }
        }
        // A heartbeat only proves the prefix through prev_index, not an unrelated suffix.
        let matched = req.prev_index + u64::from(req.entry.is_some());
        self.advance_commit(req.leader_commit.min(matched));
        AppendReply {
            term: self.term,
            success: true,
            next_index: matched + 1,
        }
    }
    pub fn append_reply(
        &mut self,
        peer: &str,
        request_term: u64,
        prev: u64,
        had_entry: bool,
        reply: &AppendReply,
    ) {
        self.observe_term(reply.term);
        if self.role != Role::Leader || request_term != self.term || reply.term != self.term {
            return;
        }
        let Some(progress) = self.progress.get_mut(peer) else {
            return;
        };
        let matched = prev + u64::from(had_entry);
        if reply.success {
            progress.matched = progress.matched.max(matched);
            progress.next = progress.next.max(matched + 1);
        } else if prev + 1 == progress.next {
            progress.next = reply
                .next_index
                .min(progress.next.saturating_sub(1))
                .max(progress.matched + 1)
                .max(1);
        }
        let mut replicated = vec![self.last()];
        replicated.extend(self.progress.values().map(|p| p.matched));
        replicated.sort_unstable();
        let majority = replicated[1];
        if majority > self.commit && self.term_at(majority) == self.term {
            self.advance_commit(majority);
        }
    }
    fn advance_commit(&mut self, index: u64) {
        if index > self.commit {
            self.commit = index;
            self.records.push(Record::Commit { index });
        }
    }
}
