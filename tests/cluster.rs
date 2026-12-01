mod common;
use base64::{Engine, engine::general_purpose::STANDARD};
use common::TempDir;
use kafka_mvp::{
    client::Client,
    model::{MAX_BODY, MAX_EVENT},
};
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{BufRead, BufReader},
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Cluster {
    dir: TempDir,
    urls: Vec<String>,
    nodes: Vec<Option<Child>>,
}
impl Cluster {
    fn new() -> Self {
        Self::with_timings(600, 1200)
    }
    fn with_timings(min: u64, max: u64) -> Self {
        let dir = TempDir::new();
        let listeners: Vec<_> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let urls: Vec<_> = listeners
            .iter()
            .map(|l| format!("http://{}", l.local_addr().unwrap()))
            .collect();
        let mut config = format!(
            "cluster_id = \"integration\"\nheartbeat_ms = 150\nelection_min_ms = {min}\nelection_max_ms = {max}\n"
        );
        for (i, url) in urls.iter().enumerate() {
            config.push_str(&format!("\n[[nodes]]\nid = \"n{i}\"\nurl = \"{url}\"\n"));
        }
        std::fs::write(dir.path().join("cluster.toml"), config).unwrap();
        drop(listeners);
        let mut cluster = Self {
            dir,
            urls,
            nodes: (0..3).map(|_| None).collect(),
        };
        for i in 0..3 {
            cluster.start(i);
        }
        cluster
    }
    fn start(&mut self, i: usize) {
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.dir.path().join(format!("n{i}.log")))
            .unwrap();
        self.nodes[i] = Some(
            Command::new(env!("CARGO_BIN_EXE_broker"))
                .args(["--node-id", &format!("n{i}"), "--cluster-config"])
                .arg(self.dir.path().join("cluster.toml"))
                .arg("--data-dir")
                .arg(self.dir.path().join(format!("n{i}")))
                .stdout(Stdio::null())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
    }
    fn stop(&mut self, i: usize) {
        if let Some(mut p) = self.nodes[i].take() {
            let _ = p.kill();
            let _ = p.wait();
        }
    }
    fn client(&self) -> Client {
        Client::new(&self.urls.join(",")).unwrap()
    }
    async fn leader(&self, exclude: Option<usize>) -> usize {
        let deadline = Instant::now() + Duration::from_secs(10);
        let http = reqwest::Client::new();
        while Instant::now() < deadline {
            for i in 0..3 {
                if self.nodes[i].is_none() || exclude == Some(i) {
                    continue;
                }
                if let Ok(response) = http
                    .get(format!("{}/status", self.urls[i]))
                    .timeout(Duration::from_millis(200))
                    .send()
                    .await
                    && let Ok(v) = response.json::<Value>().await
                    && v["role"] == "leader"
                {
                    return i;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for i in 0..3 {
            eprintln!(
                "{}",
                std::fs::read_to_string(self.dir.path().join(format!("n{i}.log"))).unwrap()
            );
        }
        panic!("no leader before deadline");
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        for i in 0..3 {
            self.stop(i);
        }
        if std::thread::panicking() {
            for i in 0..3 {
                eprintln!(
                    "n{i}: {}",
                    std::fs::read_to_string(self.dir.path().join(format!("n{i}.log")))
                        .unwrap_or_default()
                );
            }
        }
    }
}
async fn request(c: &mut Client, method: Method, path: &str, body: Option<Value>) -> Value {
    c.request(method, path, body).await.unwrap()
}

#[tokio::test]
async fn three_process_binary_publish_consume_failover_and_full_restart() {
    let mut cluster = Cluster::new();
    let original = cluster.leader(None).await;
    let mut client = cluster.client();
    request(
        &mut client,
        Method::POST,
        "/topics",
        Some(json!({"name":"orders"})),
    )
    .await;
    let payload = STANDARD.encode([0, 255, 128, 10, 13]);
    let result = request(
        &mut client,
        Method::POST,
        "/topics/orders/events",
        Some(json!({"payload":payload})),
    )
    .await;
    assert_eq!(result["offset"], 0);
    // Kill immediately following an acknowledged publish, before follower heartbeats.
    cluster.stop(original);
    let replacement = cluster.leader(Some(original)).await;
    assert_ne!(original, replacement);
    let batch = request(
        &mut client,
        Method::GET,
        "/topics/orders/events?offset=0",
        None,
    )
    .await;
    assert_eq!(batch["events"][0]["payload"], payload);
    request(
        &mut client,
        Method::PUT,
        "/topics/orders/committed-offset",
        Some(json!({"next_offset":1})),
    )
    .await;
    cluster.start(original);
    request(
        &mut client,
        Method::POST,
        "/topics/orders/events",
        Some(json!({"payload":"aGVsbG8="})),
    )
    .await;
    // Exercise the actual publisher executable and resume a consumer at offset 1.
    let output = Command::new(env!("CARGO_BIN_EXE_publisher"))
        .args([
            "--brokers",
            &cluster.urls.join(","),
            "publish",
            "orders",
            "--text",
            "cli",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["offset"],
        2
    );
    let read_only_path = cluster.dir.path().join("read-only-output");
    std::fs::write(&read_only_path, b"").unwrap();
    let failed = Command::new(env!("CARGO_BIN_EXE_consumer"))
        .args(["--brokers", &cluster.urls.join(","), "orders"])
        .stdout(File::open(&read_only_path).unwrap())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        !failed.status.success(),
        "consumer must fail when stdout cannot be written"
    );
    assert_eq!(client.position("orders").await.unwrap(), 1);
    let mut consumer = Command::new(env!("CARGO_BIN_EXE_consumer"))
        .args(["--brokers", &cluster.urls.join(","), "orders"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = consumer.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut lines = BufReader::new(stdout).lines();
        (
            lines.next().unwrap().unwrap(),
            lines.next().unwrap().unwrap(),
        )
    });
    let deadline = Instant::now() + Duration::from_secs(8);
    while client.position("orders").await.unwrap() != 3 {
        assert!(
            Instant::now() < deadline,
            "consumer failed to commit flushed output"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    consumer.kill().unwrap();
    consumer.wait().unwrap();
    let (first, second) = reader.join().unwrap();
    assert_eq!(serde_json::from_str::<Value>(&first).unwrap()["offset"], 1);
    assert_eq!(serde_json::from_str::<Value>(&second).unwrap()["offset"], 2);
    for i in 0..3 {
        cluster.stop(i);
    }
    for i in 0..3 {
        cluster.start(i);
    }
    cluster.leader(None).await;
    let mut client = cluster.client();
    assert_eq!(client.position("orders").await.unwrap(), 3);
    let batch = request(
        &mut client,
        Method::GET,
        "/topics/orders/events?offset=0",
        None,
    )
    .await;
    assert_eq!(batch["events"].as_array().unwrap().len(), 3);
    assert_eq!(batch["events"][0]["payload"], payload);
}

#[tokio::test]
async fn kill_before_commit_cannot_acknowledge_fresh_reads_or_writes() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader(None).await;
    let mut c = cluster.client();
    request(
        &mut c,
        Method::POST,
        "/topics",
        Some(json!({"name":"orders"})),
    )
    .await;
    request(
        &mut c,
        Method::POST,
        "/topics/orders/events",
        Some(json!({"payload":"c2FmZQ=="})),
    )
    .await;
    request(
        &mut c,
        Method::PUT,
        "/topics/orders/committed-offset",
        Some(json!({"next_offset":1})),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    for i in 0..3 {
        if i != leader {
            cluster.stop(i);
        }
    }
    let http = reqwest::Client::new();
    let before = http
        .get(format!("{}/status", cluster.urls[leader]))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let url = cluster.urls[leader].clone();
    let h = http.clone();
    let write = tokio::spawn(async move {
        h.post(format!("{url}/topics/orders/events"))
            .json(&json!({"payload":"dW5jZXJ0YWlu"}))
            .timeout(Duration::from_secs(5))
            .send()
            .await
    });
    let url = cluster.urls[leader].clone();
    let h = http.clone();
    let read = tokio::spawn(async move {
        h.get(format!("{url}/topics/orders/events"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let v = http
            .get(format!("{}/status", cluster.urls[leader]))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        if v["last_index"].as_u64().unwrap() >= before["last_index"].as_u64().unwrap() + 2 {
            assert_eq!(v["commit_index"], before["commit_index"]);
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!read.is_finished());
    assert!(!write.is_finished());
    cluster.stop(leader);
    assert!(read.await.unwrap().is_err());
    assert!(write.await.unwrap().is_err());
    // The two shorter logs form a majority and discard the uncertain suffix.
    for i in 0..3 {
        if i != leader {
            cluster.start(i);
        }
    }
    cluster.leader(Some(leader)).await;
    cluster.start(leader);
    let mut c = cluster.client();
    assert_eq!(c.position("orders").await.unwrap(), 1);
    let batch = request(&mut c, Method::GET, "/topics/orders/events", None).await;
    assert_eq!(batch["events"].as_array().unwrap().len(), 1);
    assert_eq!(batch["events"][0]["payload"], "c2FmZQ==");
}

#[tokio::test]
async fn http_validation_routing_and_batch_limits() {
    // Debug-mode 1 MiB JSON and fsync under concurrent process tests may exceed
    // normal heartbeat budgets. Consensus timing behavior is tested separately.
    let cluster = Cluster::with_timings(2000, 4000);
    let leader = cluster.leader(None).await;
    let http = reqwest::Client::new();
    let url = &cluster.urls[leader];
    let mut client = cluster.client();
    request(
        &mut client,
        Method::POST,
        "/topics",
        Some(json!({"name":"limits"})),
    )
    .await;
    // Wait for a heartbeat to install the leader hint on both followers.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let follower = (leader + 1) % 3;
    let r = http
        .post(format!("{}/topics", cluster.urls[follower]))
        .json(&json!({"name":"rejected"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 409);
    let v = r.json::<Value>().await.unwrap();
    assert_eq!(v["error"]["code"], "not_leader");
    assert_eq!(v["error"]["leader_url"], *url);
    for (body, status) in [
        (json!({"name":"INVALID"}), 400),
        (json!({"name":"limits"}), 409),
    ] {
        let r = http
            .post(format!("{url}/topics"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), status);
        assert!(r.json::<Value>().await.unwrap()["error"].is_object());
    }
    let r = http
        .post(format!("{url}/topics"))
        .header("content-type", "text/plain")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 415);
    let r = http
        .post(format!("{url}/topics"))
        .header("content-type", "application/json")
        .body("x".repeat(MAX_BODY + 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 413);
    let r = http
        .post(format!("{url}/topics/limits/events"))
        .json(&json!({"payload":STANDARD.encode(vec![0; MAX_EVENT + 1])}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 413);
    for path in [
        "/topics/limits/events?limit=0",
        "/topics/limits/events?offset=-1",
        "/topics/limits/events?offset=1",
        "/topics/limits/events?limit=101",
    ] {
        let r = http.get(format!("{url}{path}")).send().await.unwrap();
        assert_eq!(r.status(), 400);
    }
    let r = http
        .get(format!("{url}/topics/missing/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    let r = http.post(format!("{url}/internal/vote")).json(&json!({"cluster_id":"wrong","sender":"n0","body":{"term":999,"candidate":"n0","last_index":0,"last_term":0}})).send().await.unwrap();
    assert_eq!(r.status(), 400);
    for _ in 0..5 {
        request(
            &mut client,
            Method::POST,
            "/topics/limits/events",
            Some(json!({"payload":STANDARD.encode(vec![17; MAX_EVENT])})),
        )
        .await;
    }
    let batch = request(&mut client, Method::GET, "/topics/limits/events", None).await;
    assert_eq!(batch["events"].as_array().unwrap().len(), 4);
    assert_eq!(batch["next_offset"], 4);
    assert_eq!(client.position("limits").await.unwrap(), 0);
    request(
        &mut client,
        Method::PUT,
        "/topics/limits/committed-offset",
        Some(json!({"next_offset":5})),
    )
    .await;
    request(
        &mut client,
        Method::PUT,
        "/topics/limits/committed-offset",
        Some(json!({"next_offset":5})),
    )
    .await;
    let batch = request(
        &mut client,
        Method::GET,
        "/topics/limits/events?offset=5",
        None,
    )
    .await;
    assert_eq!(batch["events"], json!([]));
}

#[test]
fn cli_help_and_exclusive_inputs() {
    for exe in [
        env!("CARGO_BIN_EXE_broker"),
        env!("CARGO_BIN_EXE_publisher"),
        env!("CARGO_BIN_EXE_consumer"),
    ] {
        assert!(
            Command::new(exe)
                .arg("--help")
                .output()
                .unwrap()
                .status
                .success()
        );
    }
    for args in [
        vec!["publish", "orders"],
        vec!["publish", "orders", "--text", "x", "--file", "x"],
    ] {
        let r = Command::new(env!("CARGO_BIN_EXE_publisher"))
            .args(args)
            .output()
            .unwrap();
        assert!(!r.status.success());
        assert!(r.stdout.is_empty());
    }
}
