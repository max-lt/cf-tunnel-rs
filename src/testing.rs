//! A fake edge: a local QUIC server that plays the edge side of the protocol,
//! one step at a time. The crate tests and the JS binding tests use it.

use std::{net::SocketAddr, sync::Arc};

use quinn::{Connection, RecvStream, SendStream};
use rustls::RootCertStore;
use uuid::Uuid;

use crate::{
    EdgeSource, StreamKind, Token, TunnelConfig, proto::fake_edge, stream::request_bytes, wire,
};

const PREAMBLE_LEN: usize = 8;
pub const LOCATION: &str = "mrs04";

/// Tags of the RPC `Message` union.
const CALL: u16 = 2;
const UNREGISTER_CONNECTION: u16 = 1;

/// A QUIC server with a self-signed certificate for the name the client dials.
pub struct FakeEdge {
    pub endpoint: quinn::Endpoint,
    pub addr: SocketAddr,
    pub roots: RootCertStore,
}

impl FakeEdge {
    pub fn start() -> Self {
        let key = rcgen::KeyPair::generate().expect("key pair");
        let cert = rcgen::CertificateParams::new(vec!["quic.cftunnel.com".to_owned()])
            .expect("certificate params")
            .self_signed(&key)
            .expect("self-signed certificate");
        let der = cert.der().clone();

        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut tls = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("TLS 1.3")
            .with_no_client_auth()
            .with_single_cert(
                vec![der.clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .expect("server certificate");
        tls.alpn_protocols = vec![b"argotunnel".to_vec()];

        let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).expect("QUIC TLS");
        let config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
        let endpoint = quinn::Endpoint::server(config, ([127, 0, 0, 1], 0).into()).expect("bind");

        let mut roots = RootCertStore::empty();
        roots.add(der).expect("trust the fake edge");

        Self {
            addr: endpoint.local_addr().expect("local address"),
            endpoint,
            roots,
        }
    }

    /// Waits for a client to dial and open its control stream.
    pub async fn accept(&self) -> EdgeConnection {
        let incoming = self.endpoint.accept().await.expect("incoming connection");
        let conn = incoming.await.expect("handshake");
        let (send, recv) = conn.accept_bi().await.expect("control stream");

        EdgeConnection { conn, send, recv }
    }

    pub fn config(&self) -> TunnelConfig {
        let mut config = TunnelConfig::new(Token::sample());
        config.connections = 1;
        config.edge = EdgeSource::Fixed(vec![self.addr]);
        config.roots = Some(self.roots.clone());

        config
    }
}

/// How the edge answers `registerConnection`.
pub enum Outcome {
    Registered,
    Refused(&'static str),
}

/// What the client sent in `registerConnection`.
pub struct Registration {
    pub conn_index: u8,
    pub client_id: Uuid,
}

/// The edge's end of one client connection.
pub struct EdgeConnection {
    pub conn: Connection,
    pub send: SendStream,
    pub recv: RecvStream,
}

impl EdgeConnection {
    pub(crate) async fn read(&mut self) -> wire::Message {
        wire::read_message(&mut self.recv)
            .await
            .expect("RPC message")
    }

    /// Reads RPC messages until a call arrives. The client also sends `Finish`.
    pub(crate) async fn read_call(&mut self) -> wire::Message {
        loop {
            let message = self.read().await;

            if message.root().expect("root").u16(0) == CALL {
                return message;
            }
        }
    }

    pub(crate) async fn write(&mut self, message: Vec<u8>) {
        self.send.write_all(&message).await.expect("RPC write");
    }

    /// Serves the bootstrap exchange and `registerConnection`.
    pub async fn register(&mut self, outcome: Outcome) -> Registration {
        self.read().await;
        self.write(fake_edge::bootstrap_answer(0, 7)).await;

        let call = self.read_call().await;
        let body = call.root().unwrap().structure(0).unwrap().unwrap();
        let params = body
            .structure(1)
            .unwrap()
            .unwrap()
            .structure(0)
            .unwrap()
            .unwrap();
        let client = params
            .structure(2)
            .unwrap()
            .unwrap()
            .structure(0)
            .unwrap()
            .unwrap();
        let registration = Registration {
            conn_index: params.u8(0),
            client_id: Uuid::from_slice(client.data_bytes(0).unwrap()).unwrap(),
        };

        let answer = match outcome {
            Outcome::Registered => fake_edge::registered(1, LOCATION, Uuid::new_v4()),
            Outcome::Refused(cause) => fake_edge::refused(1, cause, false),
        };
        self.write(answer).await;

        registration
    }

    /// Serves `unregisterConnection`, then closes the connection as the edge does.
    pub async fn serve_unregister(&mut self) {
        let call = self.read_call().await;
        let body = call.root().unwrap().structure(0).unwrap().unwrap();
        assert_eq!(body.u16(4), UNREGISTER_CONNECTION, "method");

        self.write(fake_edge::empty_answer(2)).await;

        // Let the answer arrive before the close discards it.
        self.send.finish().unwrap();
        self.send.stopped().await.ok();
        self.conn.close(0u32.into(), b"unregistered");
    }

    /// Opens a request stream as the edge does and writes the request.
    pub async fn start(
        &self,
        kind: StreamKind,
        dest: &str,
        metadata: &[(&str, &str)],
    ) -> (SendStream, RecvStream) {
        let (mut send, recv) = self.conn.open_bi().await.expect("request stream");
        send.write_all(&request_bytes(kind, dest, metadata))
            .await
            .unwrap();

        (send, recv)
    }

    /// Opens an http request stream and reads the whole response.
    pub async fn request(&self, dest: &str, metadata: &[(&str, &str)]) -> Response {
        self.request_with_body(dest, metadata, &[]).await
    }

    /// Opens an http request stream, sends `body`, and reads the whole response.
    pub async fn request_with_body(
        &self,
        dest: &str,
        metadata: &[(&str, &str)],
        body: &[u8],
    ) -> Response {
        let (mut send, mut recv) = self.start(StreamKind::Http, dest, metadata).await;
        send.write_all(body).await.expect("request body");
        send.finish().unwrap();

        Response {
            metadata: read_head(&mut recv).await,
            body: recv.read_to_end(1 << 20).await.expect("response body"),
        }
    }
}

/// Reads the preamble and the metadata of a response.
pub async fn read_head(recv: &mut RecvStream) -> Vec<(String, String)> {
    let mut preamble = [0u8; PREAMBLE_LEN];
    recv.read_exact(&mut preamble)
        .await
        .expect("response preamble");

    let head = wire::read_message(recv).await.expect("response head");

    head.root()
        .unwrap()
        .struct_list(1)
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry.text(0).unwrap().to_owned(),
                entry.text(1).unwrap().to_owned(),
            )
        })
        .collect()
}

pub struct Response {
    pub metadata: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn find(&self, key: &str) -> Option<&str> {
        self.metadata
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}
