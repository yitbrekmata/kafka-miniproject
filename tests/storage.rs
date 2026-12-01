mod common;
use common::TempDir;
use kafka_mvp::{
    config::Config,
    model::{Command, Entry},
    raft::Record,
    storage::{Storage, Store},
};
use std::io::{Read, Seek, SeekFrom, Write};
fn config() -> Config {
    Config::load(std::path::Path::new("cluster.toml")).unwrap()
}
fn append(s: &mut Store, command: Command) -> u64 {
    s.persist(vec![Record::Append(Entry { term: 1, command })])
        .unwrap();
    s.recovered.terms.len() as u64
}
fn commit(s: &mut Store) -> Vec<(u64, kafka_mvp::model::Outcome)> {
    let index = s.recovered.terms.len() as u64;
    s.persist(vec![Record::Commit { index }]).unwrap();
    s.apply(index, true).unwrap()
}
fn open(dir: &TempDir) -> Store {
    Store::open(dir.path(), "one", &config()).unwrap()
}
#[test]
fn durable_votes_lock_and_identity() {
    let d = TempDir::new();
    let mut s = open(&d);
    assert!(Store::open(d.path(), "one", &config()).is_err());
    s.persist(vec![Record::Hard {
        term: 1,
        vote: Some("two".into()),
    }])
    .unwrap();
    drop(s);
    let s = open(&d);
    assert_eq!(s.recovered.vote.as_deref(), Some("two"));
    let recovered = &s.recovered;
    let mut raft = kafka_mvp::raft::Raft::new(
        "one".into(),
        vec!["one".into(), "two".into(), "three".into()],
        recovered.term,
        recovered.vote.clone(),
        recovered.terms.clone(),
        recovered.commit,
    );
    assert!(
        !raft
            .request_vote(
                &kafka_mvp::raft::VoteRequest {
                    term: 1,
                    candidate: "three".into(),
                    last_index: 0,
                    last_term: 0
                },
                0,
                800
            )
            .granted
    );
    drop(s);
    assert!(Store::open(d.path(), "two", &config()).is_err());
    let mut cfg = config();
    cfg.cluster_id = "different".into();
    assert!(Store::open(d.path(), "one", &cfg).is_err());
}
#[test]
fn committed_state_replays_binary_offsets_and_invalid_commands() {
    let d = TempDir::new();
    let mut s = open(&d);
    s.persist(vec![Record::Hard {
        term: 1,
        vote: None,
    }])
    .unwrap();
    append(
        &mut s,
        Command::Create {
            topic: "orders".into(),
        },
    );
    append(
        &mut s,
        Command::Publish {
            topic: "orders".into(),
            payload: "AP+A".into(),
        },
    );
    append(
        &mut s,
        Command::Commit {
            topic: "orders".into(),
            next_offset: 1,
        },
    );
    commit(&mut s);
    // An uncommitted tail survives recovery but does not affect the topic end.
    append(
        &mut s,
        Command::Publish {
            topic: "absent".into(),
            payload: "".into(),
        },
    );
    drop(s);
    let mut s = open(&d);
    assert_eq!(s.recovered.commit, 3);
    assert_eq!(s.recovered.terms.len(), 4);
    append(
        &mut s,
        Command::Position {
            topic: "orders".into(),
        },
    );
    append(
        &mut s,
        Command::Fetch {
            topic: "orders".into(),
            offset: 0,
            limit: 100,
        },
    );
    append(
        &mut s,
        Command::Commit {
            topic: "orders".into(),
            next_offset: 0,
        },
    );
    append(
        &mut s,
        Command::Create {
            topic: "orders".into(),
        },
    );
    let r = commit(&mut s);
    assert_eq!(r[0].1.as_ref().unwrap_err().code, "not_found");
    assert_eq!(r[1].1.as_ref().unwrap()["next_offset"], 1);
    assert_eq!(r[2].1.as_ref().unwrap()["events"][0]["payload"], "AP+A");
    assert_eq!(r[3].1.as_ref().unwrap_err().code, "invalid_input");
    assert_eq!(r[4].1.as_ref().unwrap_err().code, "already_exists");
}
#[test]
fn trailing_records_recover_but_checksums_and_inconsistent_state_fail() {
    let d = TempDir::new();
    let mut s = open(&d);
    s.persist(vec![Record::Hard {
        term: 1,
        vote: Some("one".into()),
    }])
    .unwrap();
    drop(s);
    let path = d.path().join("journal");
    let good = std::fs::read(&path).unwrap();
    let record = serde_json::to_vec(&serde_json::json!({"Raft":{"Commit":{"index":0}}})).unwrap();
    let mut tail = Vec::new();
    tail.extend((record.len() as u32).to_le_bytes());
    tail.extend(kafka_mvp::checksum::hash(&record).to_le_bytes());
    tail.extend(kafka_mvp::checksum::hash(&tail).to_le_bytes());
    tail.extend(record);
    for cut in 1..tail.len() {
        let mut bytes = good.clone();
        bytes.extend(&tail[..cut]);
        std::fs::write(&path, bytes).unwrap();
        drop(open(&d));
        assert_eq!(std::fs::read(&path).unwrap(), good);
    }
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.seek(SeekFrom::End(-1)).unwrap();
    let mut b = [0];
    file.read_exact(&mut b).unwrap();
    b[0] ^= 1;
    file.seek(SeekFrom::End(-1)).unwrap();
    file.write_all(&b).unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert!(Store::open(d.path(), "one", &config()).is_err());
    // Corruption of a complete length header must not masquerade as a torn tail.
    let mut corrupt_length = good.clone();
    corrupt_length[0] ^= 1;
    std::fs::write(&path, corrupt_length).unwrap();
    assert!(Store::open(d.path(), "one", &config()).is_err());
    std::fs::write(&path, good).unwrap();
    let mut s = open(&d);
    assert!(s.persist(vec![Record::Commit { index: 99 }]).is_err());
    drop(s);
    assert!(Store::open(d.path(), "one", &config()).is_err());
}
#[tokio::test]
async fn storage_failure_stops_worker() {
    let d = TempDir::new();
    let worker = Storage::start(open(&d));
    assert!(
        worker
            .call::<()>(|_| Err(std::io::Error::other("injected disk failure").into()))
            .await
            .is_err()
    );
    assert!(worker.call(|s| Ok(s.recovered.term)).await.is_err());
}
