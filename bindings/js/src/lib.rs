//! Node-API binding of `cf-tunnel-rs`. It exposes the request streams of a
//! tunnel. The TypeScript layer in `index.ts` turns them into Web streams.

#[cfg(feature = "testing")]
pub mod testing;

use std::{net::SocketAddr, time::Duration};

use cf_tunnel_rs::{ConnectRequest, Responder, StreamKind, Token, TunnelConfig};
use napi::{Error, Result, bindgen_prelude::Buffer};
use napi_derive::napi;
use quinn::{RecvStream, SendStream, VarInt};
use tokio::sync::{Mutex, RwLock, watch};

/// Largest body chunk that one `read` returns.
const READ_CHUNK: usize = 64 * 1024;

fn js_error(error: impl std::fmt::Display) -> Error {
    Error::from_reason(error.to_string())
}

#[napi(object)]
pub struct TunnelOptions {
    pub token: String,
    /// Number of connections to keep open. The default is 4.
    pub connections: Option<u32>,
    /// Edge addresses as `ip:port`. Skips the discovery through DNS.
    pub edge: Option<Vec<String>>,
    /// Reported to the edge as the client version.
    pub version: Option<String>,
}

impl TunnelOptions {
    fn into_config(self) -> Result<TunnelConfig> {
        let token: Token = self.token.parse().map_err(js_error)?;
        let mut config = TunnelConfig::new(token);

        if let Some(connections) = self.connections {
            config.connections = u8::try_from(connections)
                .map_err(|_| js_error("connections must be 255 or less"))?;
        }

        if let Some(edge) = self.edge {
            let addrs = edge
                .iter()
                .map(|addr| addr.parse::<SocketAddr>().map_err(js_error))
                .collect::<Result<_>>()?;
            config.edge = cf_tunnel_rs::EdgeSource::Fixed(addrs);
        }

        if let Some(version) = self.version {
            config.version = version;
        }

        Ok(config)
    }
}

/// State of one connection. `state` is `connecting`, `connected`, `retrying`,
/// `failed` or `stopped`.
#[napi(object)]
pub struct ConnectionStatus {
    pub state: String,
    /// Colo code of a connected connection, for example `mrs04`.
    pub location: Option<String>,
    pub connection_id: Option<String>,
    pub error: Option<String>,
    pub retry_after_ms: Option<f64>,
}

impl From<&cf_tunnel_rs::ConnectionStatus> for ConnectionStatus {
    fn from(status: &cf_tunnel_rs::ConnectionStatus) -> Self {
        use cf_tunnel_rs::ConnectionStatus as S;

        let mut out = Self {
            state: String::new(),
            location: None,
            connection_id: None,
            error: None,
            retry_after_ms: None,
        };

        out.state = match status {
            S::Connecting => "connecting",
            S::Connected(details) => {
                out.location = Some(details.location.clone());
                out.connection_id = Some(details.uuid.to_string());
                "connected"
            }
            S::Retrying { error, after } => {
                out.error = Some(error.clone());
                out.retry_after_ms = Some(after.as_millis() as f64);
                "retrying"
            }
            S::Failed(error) => {
                out.error = Some(error.clone());
                "failed"
            }
            S::Stopped => "stopped",
            _ => "unknown",
        }
        .to_owned();

        out
    }
}

/// Starts the connections and resolves when one is registered.
#[napi]
pub async fn start_tunnel(options: TunnelOptions) -> Result<NativeTunnel> {
    let tunnel = cf_tunnel_rs::Tunnel::start(options.into_config()?)
        .await
        .map_err(js_error)?;

    Ok(NativeTunnel::new(tunnel))
}

/// A set of connections to the edge.
#[napi]
pub struct NativeTunnel {
    /// `shutdown` takes the tunnel out, so `accept` sees `None` after it.
    inner: RwLock<Option<cf_tunnel_rs::Tunnel>>,
    status: watch::Receiver<Vec<cf_tunnel_rs::ConnectionStatus>>,
    /// Set by `shutdown`, so a pending `accept` releases the tunnel.
    stopping: watch::Sender<bool>,
}

impl NativeTunnel {
    fn new(tunnel: cf_tunnel_rs::Tunnel) -> Self {
        Self {
            status: tunnel.status(),
            inner: RwLock::new(Some(tunnel)),
            stopping: watch::channel(false).0,
        }
    }
}

#[napi]
impl NativeTunnel {
    /// Waits for the next request stream. Resolves to `null` once the tunnel
    /// stops or `shutdown` starts.
    #[napi]
    pub async fn accept(&self) -> Result<Option<NativeStream>> {
        let mut stopping = self.stopping.subscribe();
        let guard = self.inner.read().await;
        let Some(tunnel) = guard.as_ref() else {
            return Ok(None);
        };

        tokio::select! {
            accepted = tunnel.accept() => match accepted {
                Ok(stream) => Ok(Some(NativeStream::new(stream))),
                Err(cf_tunnel_rs::Error::Stopped) => Ok(None),
                Err(error) => Err(js_error(error)),
            },
            _ = stopping.wait_for(|stopping| *stopping) => Ok(None),
        }
    }

    /// The state of each connection, in connection index order.
    #[napi]
    pub fn status(&self) -> Vec<ConnectionStatus> {
        self.status.borrow().iter().map(Into::into).collect()
    }

    /// Unregisters every connection, then waits up to `grace_ms` for the
    /// requests in flight. A second call does nothing.
    #[napi]
    pub async fn shutdown(&self, grace_ms: u32) {
        self.stopping.send_replace(true);

        let tunnel = self.inner.write().await.take();
        if let Some(tunnel) = tunnel {
            tunnel
                .shutdown(Duration::from_millis(grace_ms.into()))
                .await;
        }
    }
}

/// One request stream opened by the edge.
#[napi]
pub struct NativeStream {
    request: ConnectRequest,
    body: Mutex<RecvStream>,
    /// `respond`, `accept` and `reject` take it, so only the first one runs.
    responder: std::sync::Mutex<Option<Responder>>,
}

impl NativeStream {
    fn new(stream: cf_tunnel_rs::IncomingStream) -> Self {
        let (request, body, responder) = stream.split();

        Self {
            request,
            body: Mutex::new(body),
            responder: std::sync::Mutex::new(Some(responder)),
        }
    }

    fn take_responder(&self) -> Result<Responder> {
        self.responder
            .lock()
            .expect("responder lock")
            .take()
            .ok_or_else(|| js_error("the response head is already sent"))
    }
}

#[napi]
impl NativeStream {
    /// `http`, `websocket` or `tcp`.
    #[napi(getter)]
    pub fn kind(&self) -> &'static str {
        match self.request.kind {
            StreamKind::Http => "http",
            StreamKind::WebSocket => "websocket",
            StreamKind::Tcp => "tcp",
            _ => "unknown",
        }
    }

    /// Request URL for http and websocket, `host:port` for tcp.
    #[napi(getter)]
    pub fn dest(&self) -> String {
        self.request.dest.clone()
    }

    #[napi(getter)]
    pub fn method(&self) -> Option<String> {
        self.request.http_method().map(str::to_owned)
    }

    /// Path and query of `dest`.
    #[napi(getter)]
    pub fn path(&self) -> String {
        self.request.http_path().into_owned()
    }

    /// Request headers in the order the edge sent them.
    #[napi(getter)]
    pub fn headers(&self) -> Vec<(String, String)> {
        self.request
            .http_headers()
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect()
    }

    /// Every metadata entry the edge sent, headers included.
    #[napi(getter)]
    pub fn metadata(&self) -> Vec<(String, String)> {
        self.request.metadata.clone()
    }

    /// Reads the next chunk of the request body. Resolves to `null` at the end.
    #[napi]
    pub async fn read(&self) -> Result<Option<Buffer>> {
        let chunk = self
            .body
            .lock()
            .await
            .read_chunk(READ_CHUNK, true)
            .await
            .map_err(js_error)?;

        Ok(chunk.map(|chunk| chunk.bytes.to_vec().into()))
    }

    /// Tells the edge that the rest of the request body is not wanted.
    #[napi]
    pub async fn stop_reading(&self) {
        self.body.lock().await.stop(VarInt::from_u32(0)).ok();
    }

    /// Sends an http response head. The returned body must be finished or reset.
    #[napi]
    pub async fn respond(&self, status: u16, headers: Vec<(String, String)>) -> Result<NativeBody> {
        let send = self
            .take_responder()?
            .respond_http(
                status,
                headers.iter().map(|(n, v)| (n.as_str(), v.as_str())),
            )
            .await
            .map_err(js_error)?;

        Ok(NativeBody::new(send))
    }

    /// Sends a success response with raw metadata entries.
    #[napi]
    pub async fn accept(&self, metadata: Vec<(String, String)>) -> Result<NativeBody> {
        let entries: Vec<(&str, &str)> = metadata
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let send = self
            .take_responder()?
            .accept(&entries)
            .await
            .map_err(js_error)?;

        Ok(NativeBody::new(send))
    }

    /// Sends an error response and closes the stream. The edge answers 502.
    #[napi]
    pub async fn reject(&self, error: String) -> Result<()> {
        self.take_responder()?
            .reject(&error)
            .await
            .map_err(js_error)
    }
}

/// The body half of a response.
#[napi]
pub struct NativeBody {
    send: Mutex<SendStream>,
}

impl NativeBody {
    fn new(send: SendStream) -> Self {
        Self {
            send: Mutex::new(send),
        }
    }
}

#[napi]
impl NativeBody {
    /// Resolves when the edge has room for `chunk`.
    #[napi]
    pub async fn write(&self, chunk: Buffer) -> Result<()> {
        self.send
            .lock()
            .await
            .write_all(&chunk)
            .await
            .map_err(js_error)
    }

    /// Ends the body cleanly.
    #[napi]
    pub async fn finish(&self) -> Result<()> {
        self.send.lock().await.finish().map_err(js_error)
    }

    /// Aborts the body, so the edge sees a failed response.
    #[napi]
    pub async fn reset(&self) {
        self.send.lock().await.reset(VarInt::from_u32(0)).ok();
    }
}
