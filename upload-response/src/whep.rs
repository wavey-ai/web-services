//! Stateless 1-RTT WHEP HTTP bridge over [`matchbox_socket::WebRtcEdgeHub`].
//!
//! Bridges browser unreliable WebRTC DataChannel listeners (`POST /rtc/{stream}`,
//! `DELETE /rtc/{stream}/{peer_id}`, `OPTIONS /rtc/{stream}`) directly to an
//! ICE-Lite, single-port UDP-muxed edge fanout hub without any WebSocket signaling server.

use bytes::Bytes;
use http::{Method, Request, StatusCode};
pub use matchbox_socket::{
    BroadcastStats, EdgeHubConfig, EdgeHubError, EdgePeerId, WebRtcEdgeHub, WhepAnswer,
};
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

/// Edge WHEP bridge wrapping [`WebRtcEdgeHub`] with HTTP `POST/DELETE/OPTIONS` handling
/// and zero-copy `Bytes` datagram fanout (`AEP1`/`VEP1`).
#[derive(Clone)]
pub struct WebRtcEdgeWhep<A: WhepAuth = AllowAllWhep> {
    hub: WebRtcEdgeHub,
    auth: Arc<A>,
}

impl WebRtcEdgeWhep<AllowAllWhep> {
    /// Binds one shared UDP mux socket and creates a WHEP edge bridge with open access.
    pub async fn bind(cfg: EdgeHubConfig) -> Result<Self, EdgeHubError> {
        let _ = rustls::crypto::ring::default_provider().install_default();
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
        let _ = rustls::crypto::ring::default_provider().install_default();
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
                            "location".into(),
                            format!("/rtc/{}/{}", stream_id, answer.peer_id.0).into(),
                        ));
                        headers.push((
                            "x-wavey-peer-id".into(),
                            answer.peer_id.0.to_string().into(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;
    use tokio::sync::oneshot;
    use webrtc::api::setting_engine::SettingEngine;
    use webrtc::api::APIBuilder;
    use webrtc::data_channel::data_channel_init::RTCDataChannelInit;
    use webrtc::data_channel::data_channel_message::DataChannelMessage;
    use webrtc::peer_connection::configuration::RTCConfiguration;
    use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;

    struct BearerAuth(&'static str);
    impl WhepAuth for BearerAuth {
        fn authorize(&self, _stream_id: &str, req: &Request<()>) -> bool {
            req.headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v == self.0)
        }
    }

    #[tokio::test]
    async fn whep_http_handler_auth_roundtrip_and_teardown() {
        let whep = WebRtcEdgeWhep::bind_with_auth(
            EdgeHubConfig {
                udp_mux_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                ice_lite: true,
                ..Default::default()
            },
            BearerAuth("Bearer NTL1test-token"),
        )
        .await
        .expect("bind whep");

        // 1. CORS preflight
        let opt_req = Request::builder()
            .method(Method::OPTIONS)
            .uri("/rtc/2001")
            .body(())
            .unwrap();
        let opt_res = whep
            .handle_whep_request(&opt_req, Bytes::new(), |_, _| {})
            .await;
        assert_eq!(opt_res.status, StatusCode::NO_CONTENT);

        // 2. Unauthenticated POST rejected with 401
        let unauth_req = Request::builder()
            .method(Method::POST)
            .uri("/rtc/2001")
            .body(())
            .unwrap();
        let unauth_res = whep
            .handle_whep_request(&unauth_req, Bytes::from_static(b"v=0\r\n"), |_, _| {})
            .await;
        assert_eq!(unauth_res.status, StatusCode::UNAUTHORIZED);

        // 3. Authenticated WHEP offer -> 201 Created -> real DataChannel UDP fanout
        let mut client_se = SettingEngine::default();
        client_se.set_include_loopback_candidate(true);
        let client_api = APIBuilder::new().with_setting_engine(client_se).build();
        let client_pc = Arc::new(
            client_api
                .new_peer_connection(RTCConfiguration::default())
                .await
                .unwrap(),
        );
        let client_dc = client_pc
            .create_data_channel(
                "wavey-aep1",
                Some(RTCDataChannelInit {
                    ordered: Some(false),
                    max_retransmits: Some(0),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();

        let (open_tx, open_rx) = oneshot::channel::<()>();
        let open_tx = Arc::new(tokio::sync::Mutex::new(Some(open_tx)));
        client_dc.on_open(Box::new(move || {
            let open_tx = Arc::clone(&open_tx);
            Box::pin(async move {
                if let Some(tx) = open_tx.lock().await.take() {
                    let _ = tx.send(());
                }
            })
        }));

        let (got_tx, got_rx) = oneshot::channel::<Bytes>();
        let got_tx = Arc::new(tokio::sync::Mutex::new(Some(got_tx)));
        client_dc.on_message(Box::new(move |msg: DataChannelMessage| {
            let got_tx = Arc::clone(&got_tx);
            Box::pin(async move {
                if let Some(tx) = got_tx.lock().await.take() {
                    let _ = tx.send(msg.data);
                }
            })
        }));

        let offer = client_pc.create_offer(None).await.unwrap();
        let mut gather = client_pc.gathering_complete_promise().await;
        client_pc.set_local_description(offer).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), gather.recv()).await;
        let offer_sdp = client_pc.local_description().await.unwrap().sdp;

        let post_req = Request::builder()
            .method(Method::POST)
            .uri("/rtc/2001")
            .header("authorization", "Bearer NTL1test-token")
            .header("content-type", "application/sdp")
            .body(())
            .unwrap();
        let res = whep
            .handle_whep_request(&post_req, Bytes::from(offer_sdp), |_, _| {})
            .await;
        assert_eq!(res.status, StatusCode::CREATED);
        assert_eq!(res.content_type.as_deref(), Some("application/sdp"));
        let location = res
            .headers
            .iter()
            .find(|(k, _)| k.as_ref() == "location")
            .map(|(_, v)| v.to_string())
            .expect("Location header");
        assert!(location.starts_with("/rtc/2001/"));

        let answer_sdp = std::str::from_utf8(res.body.as_ref().unwrap()).unwrap();
        assert!(answer_sdp.contains("a=ice-lite"));
        client_pc
            .set_remote_description(RTCSessionDescription::answer(answer_sdp.to_string()).unwrap())
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), open_rx)
            .await
            .expect("DC open")
            .unwrap();

        let datagram = Bytes::from_static(b"AEP1-edge-whep-live-datagram");
        let stats = whep.broadcast("2001", datagram.clone());
        assert_eq!(stats.peers, 1);
        assert_eq!(stats.queued, 1);

        let received = tokio::time::timeout(Duration::from_secs(3), got_rx)
            .await
            .expect("datagram recv")
            .unwrap();
        assert_eq!(received, datagram);

        // 4. DELETE /rtc/2001/{peer_id} tears down peer cleanly
        let del_req = Request::builder()
            .method(Method::DELETE)
            .uri(&location)
            .body(())
            .unwrap();
        let del_res = whep
            .handle_whep_request(&del_req, Bytes::new(), |_, _| {})
            .await;
        assert_eq!(del_res.status, StatusCode::NO_CONTENT);
        assert_eq!(whep.hub().peer_count(), 0);

        client_pc.close().await.unwrap();
    }
}
