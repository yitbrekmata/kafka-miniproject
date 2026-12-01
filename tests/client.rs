use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use kafka_mvp::client::Client;
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
struct Mock {
    url: String,
    task: tokio::task::JoinHandle<()>,
    calls: Arc<AtomicUsize>,
}
impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn mock(mode: &'static str, hint: Option<String>) -> Mock {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let own = url.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/status",
            get(move || {
                let url = own.clone();
                async move { Json(json!({"role":"leader","leader_url":url})) }
            }),
        )
        .route(
            "/operation",
            post(move |State(calls): State<Arc<AtomicUsize>>| {
                let hint = hint.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    match mode {
                        "reject" => (
                            StatusCode::CONFLICT,
                            Json(json!({"error":{"code":"not_leader","leader_url":hint}})),
                        )
                            .into_response(),
                        "uncertain" => (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({"error":{"code":"uncertain","message":"lost leadership"}})),
                        )
                            .into_response(),
                        "hang" => {
                            std::future::pending::<()>().await;
                            unreachable!()
                        }
                        _ => Json(json!({"ok":true})).into_response(),
                    }
                }
            })
            .get(|State(calls): State<Arc<AtomicUsize>>| async move {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({"error":{"code":"uncertain"}})),
                    )
                        .into_response()
                } else {
                    Json(json!({"ok":true})).into_response()
                }
            }),
        )
        .with_state(calls.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    Mock { url, task, calls }
}
#[tokio::test]
async fn retries_explicit_rejection_and_reads() {
    let leader = mock("success", None).await;
    let stale = mock("reject", Some(leader.url.clone())).await;
    let mut c = Client::with_deadline(&stale.url, Duration::from_secs(2)).unwrap();
    assert_eq!(
        c.request(Method::POST, "/operation", Some(json!({})))
            .await
            .unwrap()["ok"],
        true
    );
    assert_eq!(stale.calls.load(Ordering::SeqCst), 1);
    assert_eq!(leader.calls.load(Ordering::SeqCst), 1);
    let read = mock("success", None).await;
    let mut c = Client::with_deadline(&read.url, Duration::from_secs(2)).unwrap();
    assert_eq!(
        c.request(Method::GET, "/operation", None).await.unwrap()["ok"],
        true
    );
    assert_eq!(read.calls.load(Ordering::SeqCst), 2);
}
#[tokio::test]
async fn no_write_retry_after_submission_and_bounded_discovery() {
    for mode in ["hang", "uncertain"] {
        let server = mock(mode, None).await;
        let mut c = Client::with_deadline(&server.url, Duration::from_millis(200)).unwrap();
        let error = c
            .request(Method::POST, "/operation", Some(json!({})))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("uncertain"), "{error}");
        assert_eq!(server.calls.load(Ordering::SeqCst), 1);
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let mut c = Client::with_deadline(&url, Duration::from_millis(150)).unwrap();
    let now = Instant::now();
    assert!(c.request(Method::POST, "/operation", None).await.is_err());
    assert!(now.elapsed() < Duration::from_secs(1));
}
#[tokio::test]
async fn ambiguous_connection_failure_is_not_retried_at_bootstrap() {
    let live = mock("success", None).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let stale = mock("reject", Some(dead)).await;
    let mut c = Client::with_deadline(
        &format!("{},{}", stale.url, live.url),
        Duration::from_secs(1),
    )
    .unwrap();
    assert!(
        c.request(Method::POST, "/operation", Some(Value::Null))
            .await
            .unwrap_err()
            .to_string()
            .contains("uncertain")
    );
    assert_eq!(live.calls.load(Ordering::SeqCst), 0);
}
