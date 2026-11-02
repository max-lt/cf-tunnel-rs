//! Measures the cost of the channel on the fake edge.
//!
//! cargo test --release --all-features -- --ignored --nocapture bench
//!
//! The load generator, the fake edge and the client share one process and one
//! machine. Compare the rows with each other. The numbers are not absolute.
//!
//! - `direct`: the app is called in the process, with no channel.
//! - `raw`: the app is replaced by an `accept` loop that writes a fixed body.
//! - `serve`: `Tunnel::serve` runs the app.

use std::{
    future::{Future, poll_fn},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{Router, body::Body, routing::get};
use bytes::Bytes;
use http::Request;
use http_body_util::BodyExt;
use quinn::Connection;
use tokio::task::JoinHandle;
use tower_service::Service;

use super::{FakeEdge, connected, read_head};
use crate::{IncomingStream, StreamKind, Tunnel, stream::request_bytes};

/// How long each row runs.
const RUN: Duration = Duration::from_secs(2);

/// Body label, body size, and the numbers of requests in flight to try.
const SCENARIOS: [(&str, usize, &[usize]); 3] = [
    ("0 B", 0, &[1, 16, 128]),
    ("64 KiB", 64 * 1024, &[1, 16, 128]),
    ("32 MiB", 32 * 1024 * 1024, &[1, 4]),
];

/// The requests of one row, with their latencies.
#[derive(Default)]
struct Run {
    bytes: usize,
    elapsed: Duration,
    latencies: Vec<Duration>,
}

#[derive(Clone, Copy)]
enum Mode {
    Raw,
    Serve,
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark: run it with --release --ignored"]
async fn bench() {
    // Debug builds measure the checks, not the channel.
    if cfg!(debug_assertions) {
        panic!("run the benchmark with --release");
    }

    println!(
        "{:<7} {:>7} {:>5} {:>10} {:>9} {:>10} {:>10} {:>10}",
        "mode", "body", "flight", "req/s", "MB/s", "p50", "p99", "max"
    );

    for (label, size, levels) in SCENARIOS {
        let body = Bytes::from(vec![b'x'; size]);
        let app = app(body.clone());

        // The app clones a shared body, so only the empty body measures its cost.
        for &flight in levels.iter().filter(|_| size == 0) {
            let app = app.clone();
            let run = closed_loop(flight, move || call_direct(app.clone())).await;

            report("direct", label, flight, run);
        }

        for (name, mode) in [("raw", Mode::Raw), ("serve", Mode::Serve)] {
            let edge = FakeEdge::start();
            let (tunnel, conn, _) = connected(&edge).await;
            let server = spawn_server(mode, Arc::new(tunnel), app.clone(), body.clone());

            for &flight in levels {
                let conn = conn.conn.clone();
                let run = closed_loop(flight, move || fetch(conn.clone())).await;

                report(name, label, flight, run);
            }

            server.abort();
        }
    }
}

/// An app that answers every request with `body`.
fn app(body: Bytes) -> Router {
    Router::new().route("/", get(move || async move { body }))
}

/// Answers the requests of `tunnel` in the background.
fn spawn_server(mode: Mode, tunnel: Arc<Tunnel>, app: Router, body: Bytes) -> JoinHandle<()> {
    tokio::spawn(async move {
        match mode {
            Mode::Serve => {
                let _ = tunnel.serve(app).await;
            }
            Mode::Raw => {
                while let Ok(stream) = tunnel.accept().await {
                    tokio::spawn(answer(stream, body.clone()));
                }
            }
        }
    })
}

/// Writes a 200 and `body`, with no service in between.
async fn answer(stream: IncomingStream, body: Bytes) {
    let (_, _, responder) = stream.split();

    let Ok(mut out) = responder.respond_http(200, []).await else {
        return;
    };

    let _ = out.write_all(&body).await;
    let _ = out.finish();
}

/// Runs `operation` in `flight` loops until `RUN` ends. It returns the body size.
async fn closed_loop<F, Fut>(flight: usize, operation: F) -> Run
where
    F: Fn() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = usize> + Send,
{
    let start = Instant::now();
    let deadline = start + RUN;

    let workers: Vec<_> = (0..flight)
        .map(|_| {
            let operation = operation.clone();

            tokio::spawn(async move {
                let mut run = Run::default();

                // Each loop sends its next request when the last one is done.
                loop {
                    let started = Instant::now();
                    run.bytes += operation().await;
                    run.latencies.push(started.elapsed());

                    if Instant::now() >= deadline {
                        return run;
                    }
                }
            })
        })
        .collect();

    let mut total = Run::default();

    for worker in workers {
        let run = worker.await.expect("worker");
        total.bytes += run.bytes;
        total.latencies.extend(run.latencies);
    }

    total.elapsed = start.elapsed();

    total
}

/// One request through the app alone.
async fn call_direct(mut app: Router) -> usize {
    let request = Request::builder().uri("/").body(Body::empty()).unwrap();

    poll_fn(|cx| Service::<Request<Body>>::poll_ready(&mut app, cx))
        .await
        .unwrap();

    let response = app.call(request).await.unwrap();

    response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .len()
}

/// One request as the edge sends it. The body is counted and dropped.
async fn fetch(conn: Connection) -> usize {
    let metadata = [("HttpMethod", "GET"), ("HttpHost", "h")];

    let (mut send, mut recv) = conn.open_bi().await.expect("request stream");
    send.write_all(&request_bytes(StreamKind::Http, "https://h/", &metadata))
        .await
        .expect("request");
    send.finish().unwrap();

    read_head(&mut recv).await;

    let mut size = 0;

    while let Some(chunk) = recv.read_chunk(usize::MAX, true).await.expect("body") {
        size += chunk.bytes.len();
    }

    size
}

fn report(mode: &str, label: &str, flight: usize, mut run: Run) {
    run.latencies.sort();

    let secs = run.elapsed.as_secs_f64();
    let at = |fraction: f64| run.latencies[((run.latencies.len() - 1) as f64 * fraction) as usize];

    println!(
        "{mode:<7} {label:>7} {flight:>5} {:>10.0} {:>9.1} {:>10.2?} {:>10.2?} {:>10.2?}",
        run.latencies.len() as f64 / secs,
        run.bytes as f64 / secs / 1e6,
        at(0.5),
        at(0.99),
        run.latencies.last().unwrap(),
    );
}
