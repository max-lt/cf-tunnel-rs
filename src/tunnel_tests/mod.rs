//! Runs a [`Tunnel`] against a fake edge: a local QUIC server that plays the
//! edge side of the protocol, one step at a time.

#[cfg(feature = "http")]
mod bench;

use std::{
    future::Future,
    time::{Duration, Instant},
};

use tokio::sync::watch;

pub(crate) use crate::testing::FakeEdge;
#[cfg(feature = "http")]
pub(crate) use crate::testing::read_head;
use crate::{
    ConnectRequest, ConnectionStatus, Error, Tunnel,
    testing::{EdgeConnection, LOCATION, Outcome, Registration},
};
#[cfg(feature = "websocket")]
use crate::{StreamKind, testing::Response};

const DEADLINE: Duration = Duration::from_secs(10);

/// Fails the test instead of hanging it.
async fn within<T>(what: &str, work: impl Future<Output = T>) -> T {
    match tokio::time::timeout(DEADLINE, work).await {
        Ok(done) => done,
        Err(_) => panic!("timed out: {what}"),
    }
}

/// Starts a tunnel and registers its connection on the edge.
async fn connected(edge: &FakeEdge) -> (Tunnel, EdgeConnection, Registration) {
    let (tunnel, (conn, registration)) = within("start", async {
        tokio::join!(Tunnel::start(edge.config()), async {
            let mut conn = edge.accept().await;
            let registration = conn.register(Outcome::Registered).await;

            (conn, registration)
        })
    })
    .await;

    (tunnel.expect("tunnel starts"), conn, registration)
}

/// Answers the next request of `tunnel` with a 200 and `body`.
async fn answer(tunnel: &Tunnel, body: &[u8]) -> ConnectRequest {
    let (request, _body, responder) = tunnel.accept().await.expect("request").split();
    let mut out = responder
        .respond_http(200, [("Content-Type", "text/plain")])
        .await
        .expect("response head");

    out.write_all(body).await.expect("response body");
    out.finish().unwrap();

    request
}

async fn wait_for_status(
    status: &mut watch::Receiver<Vec<ConnectionStatus>>,
    what: &str,
    expected: impl Fn(&ConnectionStatus) -> bool,
) {
    within(what, status.wait_for(|all| expected(&all[0])))
        .await
        .expect("status channel open");
}

#[tokio::test]
async fn serves_a_request_from_the_edge() {
    let edge = FakeEdge::start();
    let (tunnel, conn, registration) = connected(&edge).await;

    assert_eq!(registration.conn_index, 0);

    let (response, request) = within("request", async {
        tokio::join!(
            conn.request("https://h/hello?x=1", &[("HttpMethod", "GET")]),
            answer(&tunnel, b"hello"),
        )
    })
    .await;

    assert_eq!(request.dest, "https://h/hello?x=1");
    assert_eq!(request.http_method(), Some("GET"));
    assert_eq!(response.find("HttpStatus"), Some("200"));
    assert_eq!(response.body, b"hello");

    let current = tunnel.status().borrow()[0].clone();

    assert!(matches!(current, ConnectionStatus::Connected(d) if d.location == LOCATION));
}

#[tokio::test]
async fn reconnects_when_the_edge_drops_the_connection() {
    let edge = FakeEdge::start();
    let (tunnel, first, registration) = connected(&edge).await;
    let mut status = tunnel.status();

    // The edge closes the connection, as it does when it restarts.
    first.conn.close(0u32.into(), b"edge restart");
    wait_for_status(&mut status, "retrying", |s| {
        matches!(s, ConnectionStatus::Retrying { .. })
    })
    .await;

    // The client dials again and registers as the same client and index.
    let mut second = within("redial", edge.accept()).await;
    let again = within("register", second.register(Outcome::Registered)).await;

    assert_eq!(again.client_id, registration.client_id);
    assert_eq!(again.conn_index, registration.conn_index);

    wait_for_status(&mut status, "connected", |s| {
        matches!(s, ConnectionStatus::Connected(_))
    })
    .await;

    // The new connection carries requests.
    let (response, _) = within("request", async {
        tokio::join!(
            second.request("https://h/", &[("HttpMethod", "GET")]),
            answer(&tunnel, b"back"),
        )
    })
    .await;

    assert_eq!(response.body, b"back");
}

#[tokio::test]
async fn retries_when_the_edge_reports_a_duplicate_connection() {
    let edge = FakeEdge::start();

    let (tunnel, _conn) = within("start", async {
        tokio::join!(Tunnel::start(edge.config()), async {
            // The first attempt is refused, the second one is accepted.
            let mut refused = edge.accept().await;
            refused.register(Outcome::Refused("EDUPCONN")).await;

            let mut accepted = edge.accept().await;
            accepted.register(Outcome::Registered).await;

            accepted
        })
    })
    .await;

    assert!(tunnel.is_ok());
}

#[tokio::test]
async fn a_permanent_refusal_ends_start() {
    let edge = FakeEdge::start();

    let (result, _conn) = within("start", async {
        tokio::join!(Tunnel::start(edge.config()), async {
            let mut conn = edge.accept().await;
            conn.register(Outcome::Refused("bad token")).await;

            conn
        })
    })
    .await;

    let error = result.err().expect("start fails");

    assert!(matches!(
        error,
        Error::Refused { cause, should_retry: false, .. } if cause == "bad token"
    ));
}

#[tokio::test]
async fn shutdown_unregisters_and_stops() {
    let edge = FakeEdge::start();
    let (tunnel, mut conn, _) = connected(&edge).await;
    let status = tunnel.status();
    let started = Instant::now();

    within("shutdown", async {
        tokio::join!(
            tunnel.shutdown(Duration::from_secs(3)),
            conn.serve_unregister()
        )
    })
    .await;

    // The edge closed the connection, so the grace period did not run out.
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(status.borrow()[0], ConnectionStatus::Stopped));
}

/// Headers the edge forwards for a browser that opens a WebSocket.
#[cfg(feature = "websocket")]
const WEBSOCKET_HEADERS: &[(&str, &str)] = &[
    ("HttpMethod", "GET"),
    ("HttpHeader:Sec-Websocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
    ("HttpHeader:Sec-Websocket-Version", "13"),
];

/// An app that sends every WebSocket message back.
#[cfg(feature = "websocket")]
fn echo_app() -> axum::Router {
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };

    let echo = |upgrade: WebSocketUpgrade| async {
        upgrade.on_upgrade(|mut socket| async move {
            while let Some(Ok(message)) = socket.recv().await {
                // After a close frame, `recv` sends the reply and then returns `None`.
                if matches!(message, Message::Close(_)) {
                    continue;
                }

                if socket.send(message).await.is_err() {
                    break;
                }
            }
        })
    };

    axum::Router::new().route("/ws", get(echo))
}

/// A frame as a browser sends it: masked, with a payload under 126 bytes.
#[cfg(feature = "websocket")]
fn browser_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    const MASK: [u8; 4] = [1, 2, 3, 4];

    let mut frame = vec![0x80 | opcode, 0x80 | payload.len() as u8];
    frame.extend_from_slice(&MASK);
    frame.extend(
        payload
            .iter()
            .zip(MASK.iter().cycle())
            .map(|(byte, key)| byte ^ key),
    );

    frame
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn upgrades_a_websocket_through_the_service() {
    const TEXT: u8 = 0x1;
    const CLOSE: u8 = 0x8;

    let edge = FakeEdge::start();
    let (tunnel, conn, _) = connected(&edge).await;

    let browser = async {
        let (mut send, mut recv) = conn
            .start(StreamKind::WebSocket, "https://h/ws", WEBSOCKET_HEADERS)
            .await;
        let head = Response {
            metadata: read_head(&mut recv).await,
            body: Vec::new(),
        };

        assert_eq!(head.find("HttpStatus"), Some("101"));

        // The example key of RFC 6455 gives this accept value.
        assert_eq!(
            head.find("HttpHeader:sec-websocket-accept"),
            Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
        );

        // A text frame comes back unchanged and without a mask.
        send.write_all(&browser_frame(TEXT, b"ping")).await.unwrap();

        let mut echo = [0u8; 6];
        recv.read_exact(&mut echo).await.unwrap();

        assert_eq!(echo, [0x80 | TEXT, 4, b'p', b'i', b'n', b'g']);

        // A close frame gets a close frame back, and then the stream ends.
        send.write_all(&browser_frame(CLOSE, &[])).await.unwrap();

        let mut close = [0u8; 2];
        recv.read_exact(&mut close).await.unwrap();

        assert_eq!(close, [0x80 | CLOSE, 0]);

        send.finish().unwrap();

        assert!(recv.read_to_end(16).await.unwrap().is_empty());
    };

    within("websocket", async {
        tokio::select! {
            served = tunnel.serve(echo_app()) => panic!("serve ended: {served:?}"),
            () = browser => {}
        }
    })
    .await;
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn a_refused_upgrade_returns_the_status_of_the_service() {
    let edge = FakeEdge::start();
    let (tunnel, conn, _) = connected(&edge).await;

    let browser = async {
        let (_send, mut recv) = conn
            .start(
                StreamKind::WebSocket,
                "https://h/missing",
                WEBSOCKET_HEADERS,
            )
            .await;
        let head = Response {
            metadata: read_head(&mut recv).await,
            body: recv.read_to_end(1 << 16).await.unwrap(),
        };

        assert_eq!(head.find("HttpStatus"), Some("404"));
        assert!(head.body.is_empty());
    };

    within("refusal", async {
        tokio::select! {
            served = tunnel.serve(echo_app()) => panic!("serve ended: {served:?}"),
            () = browser => {}
        }
    })
    .await;
}
