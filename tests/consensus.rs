use kafka_mvp::{
    model::{Command, Entry},
    raft::{AppendReply, AppendRequest, Raft, Record, Role, VoteReply, VoteRequest},
};

fn node(id: &str) -> Raft {
    Raft::new(
        id.into(),
        vec!["a".into(), "b".into(), "c".into()],
        0,
        None,
        vec![],
        0,
    )
}
fn elect(r: &mut Raft) {
    r.election(r.deadline, 800).unwrap();
    let peer = if r.id == "a" { "b" } else { "a" };
    r.vote_reply(
        peer,
        r.term,
        &VoteReply {
            term: r.term,
            granted: true,
        },
    );
    assert_eq!(r.role, Role::Leader);
}
#[test]
fn split_votes_stale_candidate_and_higher_term() {
    let mut a = node("a");
    let mut b = node("b");
    let req_a = a.election(0, 700).unwrap();
    let req_b = b.election(0, 900).unwrap();
    assert!(!a.request_vote(&req_b, 1, 700).granted);
    assert!(!b.request_vote(&req_a, 1, 900).granted);
    assert_eq!(a.role, Role::Candidate);
    let req = a.election(700, 700).unwrap();
    let reply = b.request_vote(&req, 701, 900);
    a.vote_reply("b", req.term, &reply);
    assert_eq!(a.role, Role::Leader);
    assert_eq!(b.role, Role::Follower);
    assert!(
        !a.request_vote(
            &VoteRequest {
                term: 3,
                candidate: "c".into(),
                last_index: 99,
                last_term: 0
            },
            900,
            800
        )
        .granted
    );
    assert_eq!(a.role, Role::Follower);
    assert_eq!(a.term, 3);
    assert!(a.vote.is_none());
}
#[test]
fn old_duplicate_and_reordered_replies_do_not_regress_progress() {
    let mut r = node("a");
    elect(&mut r);
    r.propose(Command::Noop);
    let term = r.term;
    r.append_reply(
        "b",
        term,
        1,
        true,
        &AppendReply {
            term,
            success: true,
            next_index: 3,
        },
    );
    assert_eq!(r.commit, 2);
    r.append_reply(
        "b",
        term,
        0,
        true,
        &AppendReply {
            term,
            success: true,
            next_index: 2,
        },
    );
    r.append_reply(
        "b",
        term,
        0,
        true,
        &AppendReply {
            term,
            success: false,
            next_index: 1,
        },
    );
    assert_eq!(r.progress["b"].next, 3);
    r.append_reply(
        "c",
        term - 1,
        99,
        true,
        &AppendReply {
            term: term - 1,
            success: true,
            next_index: 101,
        },
    );
    assert_eq!(r.progress["c"].matched, 0);
    r.append_reply(
        "c",
        term,
        0,
        false,
        &AppendReply {
            term: term + 1,
            success: false,
            next_index: 1,
        },
    );
    assert_eq!(r.role, Role::Follower);
}
#[test]
fn old_term_majority_needs_current_term_entry() {
    let mut r = Raft::new(
        "a".into(),
        vec!["a".into(), "b".into(), "c".into()],
        1,
        None,
        vec![1],
        0,
    );
    elect(&mut r);
    assert_eq!(r.term, 2);
    r.append_reply(
        "b",
        2,
        0,
        true,
        &AppendReply {
            term: 2,
            success: true,
            next_index: 2,
        },
    );
    assert_eq!(r.commit, 0);
    r.append_reply(
        "b",
        2,
        1,
        true,
        &AppendReply {
            term: 2,
            success: true,
            next_index: 3,
        },
    );
    assert_eq!(r.commit, 2);
}
#[test]
fn conflicting_suffix_repair_and_committed_prefix_guard() {
    let mut r = Raft::new("b".into(), vec![], 3, None, vec![1, 2, 2], 1);
    let request = AppendRequest {
        term: 3,
        leader: "a".into(),
        prev_index: 1,
        prev_term: 1,
        entry: Some(Entry {
            term: 3,
            command: Command::Noop,
        }),
        leader_commit: 3,
    };
    assert!(r.append(&request, 0, 800).success);
    assert_eq!(r.terms, vec![1, 3]);
    assert_eq!(r.commit, 2);
    assert!(
        r.take_records()
            .iter()
            .any(|r| matches!(r, Record::Truncate { from: 2 }))
    );
    let mut bad = request.clone();
    bad.prev_index = 0;
    bad.prev_term = 0;
    assert!(!r.append(&bad, 0, 800).success);
    assert_eq!(r.terms, vec![1, 3]);
    let heartbeat = AppendRequest {
        term: 4,
        leader: "a".into(),
        prev_index: 1,
        prev_term: 1,
        entry: None,
        leader_commit: 10,
    };
    assert!(r.append(&heartbeat, 0, 800).success);
    assert_eq!(r.commit, 2);
}

struct Sim {
    nodes: Vec<Raft>,
    logs: Vec<Vec<Entry>>,
    connected: [[bool; 3]; 3],
    committed: Vec<Entry>,
}
impl Sim {
    fn new() -> Self {
        Self {
            nodes: vec![node("a"), node("b"), node("c")],
            logs: vec![vec![], vec![], vec![]],
            connected: [[true; 3]; 3],
            committed: vec![],
        }
    }
    fn flush(&mut self, i: usize) {
        for r in self.nodes[i].take_records() {
            match r {
                Record::Append(e) => self.logs[i].push(e),
                Record::Truncate { from } => self.logs[i].truncate((from - 1) as usize),
                Record::Commit { index } => {
                    for n in 0..index as usize {
                        if n < self.committed.len() {
                            assert_eq!(self.committed[n], self.logs[i][n]);
                        } else {
                            self.committed.push(self.logs[i][n].clone());
                        }
                    }
                }
                _ => {}
            }
        }
    }
    fn elect(&mut self, i: usize, now: u64) {
        let req = self.nodes[i].election(now, 800).unwrap();
        self.flush(i);
        for j in 0..3 {
            if i == j || !self.connected[i][j] {
                continue;
            }
            let reply = self.nodes[j].request_vote(&req, now, 800);
            self.flush(j);
            let id = self.nodes[j].id.clone();
            self.nodes[i].vote_reply(&id, req.term, &reply);
            self.flush(i);
        }
    }
    fn rounds(&mut self, count: usize) {
        for _ in 0..count {
            for i in 0..3 {
                if self.nodes[i].role != Role::Leader {
                    continue;
                }
                for j in 0..3 {
                    if i == j || !self.connected[i][j] || self.nodes[i].role != Role::Leader {
                        continue;
                    }
                    let peer = self.nodes[j].id.clone();
                    let r = &self.nodes[i];
                    let next = r.progress[&peer].next;
                    let req = AppendRequest {
                        term: r.term,
                        leader: r.id.clone(),
                        prev_index: next - 1,
                        prev_term: r.term_at(next - 1),
                        entry: self.logs[i].get((next - 1) as usize).cloned(),
                        leader_commit: r.commit,
                    };
                    let reply = self.nodes[j].append(&req, 100, 800);
                    self.flush(j);
                    self.nodes[i].append_reply(
                        &peer,
                        req.term,
                        req.prev_index,
                        req.entry.is_some(),
                        &reply,
                    );
                    self.flush(i);
                }
            }
        }
    }
    fn isolate(&mut self, i: usize, yes: bool) {
        for j in 0..3 {
            self.connected[i][j] = !yes;
            self.connected[j][i] = !yes;
        }
    }
}
#[test]
fn majority_progress_isolated_leader_cannot_read_or_write_and_rejoins() {
    let mut sim = Sim::new();
    sim.elect(0, 0);
    sim.rounds(5);
    sim.nodes[0].propose(Command::Create {
        topic: "orders".into(),
    });
    sim.flush(0);
    sim.rounds(5);
    let acknowledged = sim.nodes[0].commit;
    sim.isolate(0, true);
    sim.nodes[0].propose(Command::Publish {
        topic: "orders".into(),
        payload: "bG9zdA==".into(),
    });
    sim.nodes[0].propose(Command::Position {
        topic: "orders".into(),
    });
    sim.flush(0);
    sim.elect(1, 2000);
    sim.rounds(10);
    assert_eq!(sim.nodes[0].commit, acknowledged);
    sim.nodes[1].propose(Command::Commit {
        topic: "orders".into(),
        next_offset: 0,
    });
    sim.flush(1);
    sim.rounds(10);
    assert!(sim.nodes[1].commit > acknowledged);
    sim.isolate(0, false);
    sim.rounds(20);
    assert_eq!(sim.nodes[0].role, Role::Follower);
    assert_eq!(sim.logs[0], sim.logs[1]);
    assert_eq!(sim.logs[1], sim.logs[2]);
    assert_eq!(sim.nodes[0].commit, sim.nodes[1].commit);
}
