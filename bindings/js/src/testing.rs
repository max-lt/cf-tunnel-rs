//! The fake edge of `cf-tunnel-rs`, for the JS tests. Built only with the
//! `testing` feature.

use std::{future::Future, sync::Arc};

use cf_tunnel_rs::testing::{EdgeConnection, FakeEdge, Outcome};
use napi::{Result, bindgen_prelude::Buffer};
use napi_derive::napi;
use tokio::sync::RwLock;

use crate::{NativeTunnel, js_error};

/// Runs `work` in its own task, so a failed assertion of the fake edge rejects
/// the promise instead of aborting the process.
async fn guarded<T: Send + 'static>(work: impl Future<Output = T> + Send + 'static) -> Result<T> {
    tokio::spawn(work)
        .await
        .map_err(|error| js_error(format!("fake edge: {error}")))
}

#[napi(object)]
pub struct EdgeResponse {
    pub metadata: Vec<(String, String)>,
    pub body: Buffer,
}

#[napi]
pub struct NativeFakeEdge {
    edge: Arc<FakeEdge>,
    conn: Arc<RwLock<Option<EdgeConnection>>>,
}

/// Starts a fake edge on a local UDP port.
#[napi]
pub async fn start_fake_edge() -> NativeFakeEdge {
    NativeFakeEdge {
        edge: Arc::new(FakeEdge::start()),
        conn: Arc::default(),
    }
}

#[napi]
impl NativeFakeEdge {
    /// Starts a tunnel with one connection to this edge, and registers it.
    #[napi]
    pub async fn start_tunnel(&self) -> Result<NativeTunnel> {
        let edge = self.edge.clone();
        let (tunnel, conn) = guarded(async move {
            tokio::join!(cf_tunnel_rs::Tunnel::start(edge.config()), async {
                let mut conn = edge.accept().await;
                conn.register(Outcome::Registered).await;

                conn
            })
        })
        .await?;

        *self.conn.write().await = Some(conn);

        Ok(NativeTunnel::new(tunnel.map_err(js_error)?))
    }

    /// Starts a tunnel that the edge refuses with `bad token`. Rejects with
    /// the error of the tunnel.
    #[napi]
    pub async fn start_refused_tunnel(&self) -> Result<NativeTunnel> {
        let edge = self.edge.clone();
        let (tunnel, _conn) = guarded(async move {
            tokio::join!(cf_tunnel_rs::Tunnel::start(edge.config()), async {
                let mut conn = edge.accept().await;
                conn.register(Outcome::Refused("bad token")).await;

                conn
            })
        })
        .await?;

        Ok(NativeTunnel::new(tunnel.map_err(js_error)?))
    }

    /// Sends an http request through the registered connection and reads the
    /// whole response.
    #[napi]
    pub async fn request(
        &self,
        dest: String,
        metadata: Vec<(String, String)>,
        body: Option<Buffer>,
    ) -> Result<EdgeResponse> {
        let conn = self.conn.clone();
        let body = body.map(|b| b.to_vec()).unwrap_or_default();
        let response = guarded(async move {
            let entries: Vec<(&str, &str)> = metadata
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let guard = conn.read().await;
            let conn = guard.as_ref().expect("a registered connection");

            conn.request_with_body(&dest, &entries, &body).await
        })
        .await?;

        Ok(EdgeResponse {
            metadata: response.metadata,
            body: response.body.into(),
        })
    }

    /// Answers `unregisterConnection`, then closes the connection.
    #[napi]
    pub async fn serve_unregister(&self) -> Result<()> {
        let conn = self.conn.clone();

        guarded(async move {
            let mut guard = conn.write().await;
            guard
                .as_mut()
                .expect("a registered connection")
                .serve_unregister()
                .await;
        })
        .await
    }
}
