//! Stateless 1-RTT WHEP HTTP bridge over [`WebRtcEdgeHub`].
//!
//! Handles `OPTIONS /rtc/{stream}`, `POST /rtc/{stream}`, and `DELETE /rtc/{stream}/{peer_id}`
//! returning [`web_service::HandlerResponse`] directly for Wavey edge routers.

use crate::hub::{
    BroadcastStats, EdgeHubConfig, EdgeHubError, EdgePeerId, WebRtcEdgeHub,
};
use bytes::Bytes;
use http::{Method, Request, StatusCode};
use std::borrow::Cow;
use std::sync::Arc;
use web_service::HandlerResponse;

/// Authorization hook for incoming WHEP session requests (`POST /rtc/{stream}`).
pub trait WhepAuth: Send + Sync + 'static {
    fn authorize(&self, stream_id: &str, req: &Request<()>) -> bool;
}

/// Default WHEP authorizer allowing all requests.
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowAllWhep;

impl WhepAuth for AllowAllWhep {
    fn authorize(&self, _stream_id: &str, _req: &Request<()>) -> bool {
        true
    }
}

/// Edge WHEP bridge wrapping [`WebRtcEdgeHub`] with HTTP `POST`/`DELETE`/`OPTIONS` handling
/// and zero-copy `Bytes` datagram fanout (`AEP1`/`VEP1`).
#[derive(Clone)]
pub struct WebRtcEdgeWhep<A: WhepAuth = AllowAllWhep> {
    hub: WebRtcEdgeHub,
    auth: Arc<A>,
}

impl WebRtcEdgeWhep<AllowAllWhep> {
    /// Binds one shared UDP mux socket and creates a WHEP edge bridge with open access.
    pub async fn bind(cfg: EdgeHubConfig) -> Result<Self, EdgeHubError> {
        let hub = WebRtcEdgeHub::bind(cfg).await?;
        Ok(Self {
            hub,
            auth: Arc::new(AllowAllWhep),
        })
    }
}

impl<A: WhepAuth> WebRtcEdgeWhep<A> {
    /// Binds one shared UDP mux socket and creates a WHEP edge bridge with custom auth.
    pub async fn bind_with_auth(cfg: EdgeHubConfig, auth: A) -> Result<Self, EdgeHubError> {
        let hub = WebRtcEdgeHub::bind(cfg).await?;
        Ok(Self {
            hub,
            auth: Arc::new(auth),
        })
    }

    /// Wraps an existing [`WebRtcEdgeHub`] with custom auth.
    pub fn from_hub(hub: WebRtcEdgeHub, auth: A) -> Self {
        Self {
            hub,
            auth: Arc::new(auth),
        }
    }

    /// Underlying [`WebRtcEdgeHub`].
    pub fn hub(&self) -> &WebRtcEdgeHub {
        &self.hub
    }

    /// Zero-copy non-blocking broadcast of a datagram (`AEP1`/`VEP1`) to all listeners on `stream_id`.
    pub fn broadcast(&self, stream_id: &str, payload: Bytes) -> BroadcastStats {
        self.hub.broadcast(stream_id, payload)
    }

    /// Handles a WHEP HTTP request (`OPTIONS /rtc/{stream}`, `POST /rtc/{stream}`,
    /// `DELETE /rtc/{stream}/{peer_id}`).
    pub async fn handle_whep_request<F>(
        &self,
        req: &Request<()>,
        body: Bytes,
        on_inbound: F,
    ) -> HandlerResponse
    where
        F: Fn(EdgePeerId, Bytes) + Send + Sync + 'static,
    {
        let path = req.uri().path();
        let rest = match path.strip_prefix("/rtc/") {
            Some(r) if !r.is_empty() => r.trim_end_matches('/'),
            _ => return whep_error(StatusCode::NOT_FOUND, "missing /rtc/{stream} path"),
        };

        if req.method() == Method::OPTIONS {
            return HandlerResponse {
                status: StatusCode::NO_CONTENT,
                headers: cors_headers(),
                ..Default::default()
            };
        }

        let mut parts = rest.split('/');
        let stream_id = match parts.next() {
            Some(s) if !s.is_empty() => s,
            _ => return whep_error(StatusCode::BAD_REQUEST, "empty stream id"),
        };

        match *req.method() {
            Method::POST => {
                if !self.auth.authorize(stream_id, req) {
                    return whep_error(StatusCode::UNAUTHORIZED, "unauthorized");
                }
                let Ok(offer_sdp) = std::str::from_utf8(&body) else {
                    return whep_error(StatusCode::BAD_REQUEST, "offer SDP must be UTF-8");
                };
                if offer_sdp.trim().is_empty() {
                    return whep_error(StatusCode::BAD_REQUEST, "empty SDP offer");
                }

                match self
                    .hub
                    .accept_whep_offer(stream_id, offer_sdp, on_inbound)
                    .await
                {
                    Ok(answer) => {
                        let mut headers = cors_headers();
                        headers.push((
                            Cow::Borrowed("location"),
                            Cow::Owned(format!("/rtc/{}/{}", stream_id, answer.peer_id.0)),
                        ));
                        headers.push((
                            Cow::Borrowed("x-wavey-peer-id"),
                            Cow::Owned(answer.peer_id.0.to_string()),
                        ));
                        HandlerResponse {
                            status: StatusCode::CREATED,
                            body: Some(Bytes::from(answer.answer_sdp)),
                            content_type: Some("application/sdp".into()),
                            headers,
                            ..Default::default()
                        }
                    }
                    Err(EdgeHubError::CapacityExceeded(_)) => {
                        whep_error(StatusCode::SERVICE_UNAVAILABLE, "edge capacity reached")
                    }
                    Err(EdgeHubError::InvalidSdp(msg)) => whep_error(StatusCode::BAD_REQUEST, &msg),
                    Err(err) => whep_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
                }
            }
            Method::DELETE => {
                let Some(peer_raw) = parts.next() else {
                    return whep_error(StatusCode::BAD_REQUEST, "missing peer id");
                };
                let Ok(peer_num) = peer_raw.parse::<u64>() else {
                    return whep_error(StatusCode::BAD_REQUEST, "invalid peer id");
                };
                self.hub.remove_peer(EdgePeerId(peer_num)).await;
                HandlerResponse {
                    status: StatusCode::NO_CONTENT,
                    headers: cors_headers(),
                    ..Default::default()
                }
            }
            _ => whep_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
        }
    }
}

fn cors_headers() -> Vec<(Cow<'static, str>, Cow<'static, str>)> {
    vec![
        (Cow::Borrowed("access-control-allow-origin"), Cow::Borrowed("*")),
        (
            Cow::Borrowed("access-control-allow-methods"),
            Cow::Borrowed("POST, DELETE, OPTIONS"),
        ),
        (
            Cow::Borrowed("access-control-allow-headers"),
            Cow::Borrowed("Authorization, Content-Type"),
        ),
        (
            Cow::Borrowed("access-control-expose-headers"),
            Cow::Borrowed("Location, X-Wavey-Peer-Id"),
        ),
    ]
}

fn whep_error(status: StatusCode, msg: &str) -> HandlerResponse {
    HandlerResponse {
        status,
        body: Some(Bytes::from(msg.to_string())),
        content_type: Some("text/plain; charset=utf-8".into()),
        headers: cors_headers(),
        ..Default::default()
    }
}
