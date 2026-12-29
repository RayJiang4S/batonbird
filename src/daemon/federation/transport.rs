//! Unified Layer-1 RPC transport dispatching transparently over an active
//! `ReverseTunnel` session when connected, falling back to `DirectHttp` when
//! `base_url` is configured.
use super::{FederationManager, direct_http};
use crate::daemon_config::FederationNodeConfig;
use serde_json::Value;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TransportKind {
    ReverseTunnel,
    DirectHttp,
}

impl TransportKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ReverseTunnel => "reverse_tunnel",
            Self::DirectHttp => "direct_http",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TransportResponse {
    pub(crate) status: u16,
    pub(crate) body: Value,
    pub(crate) transport: TransportKind,
}

pub(crate) fn send_rpc(
    fed: &FederationManager,
    node: &FederationNodeConfig,
    method: &str,
    path: &str,
    body: &Value,
    timeout: Duration,
) -> std::result::Result<TransportResponse, &'static str> {
    if fed.tunnels.has_session(&node.node_id) {
        let (status, resp_body) =
            fed.tunnels
                .send_request(&node.node_id, method, path, body.clone(), timeout)?;
        return Ok(TransportResponse {
            status,
            body: resp_body,
            transport: TransportKind::ReverseTunnel,
        });
    }
    if !node.base_url.trim().is_empty() {
        let body_bytes = if method == "GET" {
            Vec::new()
        } else {
            serde_json::to_vec(body).map_err(|_| "federation_encode")?
        };
        let (status, resp_body) =
            direct_http::send_signed_json_http(fed, node, method, path, body_bytes, timeout)?;
        return Ok(TransportResponse {
            status,
            body: resp_body,
            transport: TransportKind::DirectHttp,
        });
    }
    Err("tunnel_disconnected")
}
