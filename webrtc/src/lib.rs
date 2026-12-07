//! Wavey WebRTC Edge Transport (`av-webrtc`):
//! ICE-Lite + single-port UDP mux + stateless 1-RTT WHEP HTTP bridge on `webrtc 0.21`
//! (`runtime-tokio`, `crypto-ring`), with zero `matchbox`/`bevy`/`smol` dependencies.

mod hub;
mod udp_mux;
mod whep;

pub use hub::{
    BroadcastStats, EdgeHubConfig, EdgeHubError, EdgePeerId, WebRtcEdgeHub, WhepAnswer,
};
pub use whep::{AllowAllWhep, WebRtcEdgeWhep, WhepAuth};

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bytes::{Bytes, BytesMut};
    use http::{Method, Request, StatusCode};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{oneshot, watch};
    use webrtc::data_channel::{DataChannel, DataChannelEvent, RTCDataChannelInit};
    use webrtc::peer_connection::{
        PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler, RTCConfigurationBuilder,
        RTCIceGatheringState, RTCSessionDescription, SettingEngineBuilder,
    };

    struct GatherHandler(watch::Sender<bool>);
    #[async_trait]
    impl PeerConnectionEventHandler for GatherHandler {
        async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
            if state == RTCIceGatheringState::Complete {
                let _ = self.0.send(true);
            }
        }
    }

    async fn make_client_peer() -> (
        Arc<dyn PeerConnection>,
        Arc<dyn DataChannel>,
        String,
        oneshot::Receiver<()>,
        oneshot::Receiver<Bytes>,
    ) {
        let (gather_tx, mut gather_rx) = watch::channel(false);
        let se = SettingEngineBuilder::new()
            .with_include_loopback_candidate(true)
            .build();
        let pc: Arc<dyn PeerConnection> = Arc::new(
            PeerConnectionBuilder::new()
                .with_configuration(RTCConfigurationBuilder::new().build())
                .with_setting_engine(se)
                .with_handler(Arc::new(GatherHandler(gather_tx)))
                .with_udp_addrs(vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)])
                .build()
                .await
                .unwrap(),
        );
        let dc = pc
            .create_data_channel(
                "wavey-aep1",
                Some(RTCDataChannelInit {
                    ordered: false,
                    max_retransmits: Some(0),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();

        let (open_tx, open_rx) = oneshot::channel();
        let (msg_tx, msg_rx) = oneshot::channel();
        let dc_poll = Arc::clone(&dc);
        tokio::spawn(async move {
            let mut open_tx = Some(open_tx);
            let mut msg_tx = Some(msg_tx);
            while let Some(ev) = dc_poll.poll().await {
                match ev {
                    DataChannelEvent::OnOpen => {
                        if let Some(tx) = open_tx.take() {
                            let _ = tx.send(());
                        }
                    }
                    DataChannelEvent::OnMessage(m) => {
                        if let Some(tx) = msg_tx.take() {
                            let _ = tx.send(m.data.freeze());
                        }
                    }
                    DataChannelEvent::OnClose => break,
                    _ => {}
                }
            }
        });

        let offer = pc.create_offer(None).await.unwrap();
        pc.set_local_description(offer).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), gather_rx.wait_for(|d| *d)).await;
        let offer_sdp = pc.local_description().await.unwrap().sdp;
        (pc, dc, offer_sdp, open_rx, msg_rx)
    }

    #[tokio::test]
    async fn single_port_udp_mux_ice_lite_multi_peer_fanout() {
        let hub = WebRtcEdgeHub::bind(EdgeHubConfig {
            udp_mux_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            ice_lite: true,
            ..Default::default()
        })
        .await
        .expect("bind hub");

        let mux_port = hub.local_udp_addr().port();

        let (pc1, dc1, offer1, open1, rx1) = make_client_peer().await;
        let (pc2, _dc2, offer2, open2, rx2) = make_client_peer().await;
        let (pc3, _dc3, offer3, open3, mut rx3) = make_client_peer().await;

        let (hub_got_tx, hub_got_rx) = oneshot::channel::<Bytes>();
        let hub_got_tx = Arc::new(std::sync::Mutex::new(Some(hub_got_tx)));
        let ans1 = hub
            .accept_whep_offer("2001", &offer1, move |_peer, data| {
                if let Some(tx) = hub_got_tx.lock().unwrap().take() {
                    let _ = tx.send(data);
                }
            })
            .await
            .unwrap();
        let ans2 = hub
            .accept_whep_offer("2001", &offer2, |_, _| {})
            .await
            .unwrap();
        let ans3 = hub
            .accept_whep_offer("2002", &offer3, |_, _| {})
            .await
            .unwrap();

        // All 3 peers advertise the exact same single shared UDP mux port & RFC 8445 ice-lite!
        for ans in [&ans1, &ans2, &ans3] {
            assert!(ans.answer_sdp.contains("a=ice-lite"));
            assert!(!ans.answer_sdp.contains("a=ice-lite:ice-lite"));
            assert!(ans.answer_sdp.contains(&format!(" {mux_port} typ host")));
        }

        pc1.set_remote_description(RTCSessionDescription::answer(ans1.answer_sdp).unwrap())
            .await
            .unwrap();
        pc2.set_remote_description(RTCSessionDescription::answer(ans2.answer_sdp).unwrap())
            .await
            .unwrap();
        pc3.set_remote_description(RTCSessionDescription::answer(ans3.answer_sdp).unwrap())
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), open1)
            .await
            .expect("peer 1 open")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), open2)
            .await
            .expect("peer 2 open")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), open3)
            .await
            .expect("peer 3 open")
            .unwrap();

        // Client 1 sends WAVEY-AUDIO-EPOCH/2 subscription
        let sub = b"WAVEY-AUDIO-EPOCH/2 1764900000000000000 NTL1mux";
        dc1.send(BytesMut::from(&sub[..])).await.unwrap();
        let got_sub = tokio::time::timeout(Duration::from_secs(3), hub_got_rx)
            .await
            .expect("hub recv sub")
            .unwrap();
        assert_eq!(got_sub.as_ref(), sub);

        // Broadcast zero-copy AEP1 datagram to stream "2001" -> both peer 1 & peer 2 receive; peer 3 isolated
        assert_eq!(hub.peer_count(), 3);
        assert_eq!(hub.stream_peer_count("2001"), 2);
        let aep1 = Bytes::from_static(b"AEP1-webrtc-0.21-single-udp-mux-fanout");
        let stats = hub.broadcast("2001", aep1.clone());
        assert_eq!(stats.peers, 2);
        assert_eq!(stats.queued, 2);
        assert_eq!(stats.dropped_congested, 0);

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), rx1).await.unwrap().unwrap(),
            aep1
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), rx2).await.unwrap().unwrap(),
            aep1
        );
        assert!(rx3.try_recv().is_err(), "stream 2002 must stay isolated");

        pc1.close().await.unwrap();
        pc2.close().await.unwrap();
        pc3.close().await.unwrap();
        hub.shutdown().await;
    }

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
            BearerAuth("Bearer NTL1edge-secret"),
        )
        .await
        .expect("bind whep");

        // OPTIONS CORS preflight
        let opt = Request::builder().method(Method::OPTIONS).uri("/rtc/2001").body(()).unwrap();
        assert_eq!(
            whep.handle_whep_request(&opt, Bytes::new(), |_, _| {}).await.status,
            StatusCode::NO_CONTENT
        );

        // Unauthorized POST rejected with 401
        let unauth = Request::builder().method(Method::POST).uri("/rtc/2001").body(()).unwrap();
        assert_eq!(
            whep.handle_whep_request(&unauth, Bytes::from_static(b"v=0\r\n"), |_, _| {}).await.status,
            StatusCode::UNAUTHORIZED
        );

        // Authorized POST -> 201 Created -> live UDP datagram -> DELETE 204 teardown
        let (pc, _dc, offer_sdp, open_rx, msg_rx) = make_client_peer().await;
        let post = Request::builder()
            .method(Method::POST)
            .uri("/rtc/2001")
            .header("authorization", "Bearer NTL1edge-secret")
            .header("content-type", "application/sdp")
            .body(())
            .unwrap();
        let res = whep
            .handle_whep_request(&post, Bytes::from(offer_sdp), |_, _| {})
            .await;
        assert_eq!(res.status, StatusCode::CREATED);
        assert_eq!(res.content_type.as_deref(), Some("application/sdp"));
        let location = res
            .headers
            .iter()
            .find(|(k, _)| k.as_ref() == "location")
            .map(|(_, v)| v.to_string())
            .expect("Location header");

        let answer_sdp = std::str::from_utf8(res.body.as_ref().unwrap()).unwrap();
        pc.set_remote_description(RTCSessionDescription::answer(answer_sdp.to_string()).unwrap())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), open_rx)
            .await
            .expect("DC open")
            .unwrap();

        let datagram = Bytes::from_static(b"VEP1-av-webrtc-whep-live");
        let stats = whep.broadcast("2001", datagram.clone());
        assert_eq!(stats.peers, 1);
        assert_eq!(stats.queued, 1);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), msg_rx).await.unwrap().unwrap(),
            datagram
        );

        let del = Request::builder().method(Method::DELETE).uri(&location).body(()).unwrap();
        assert_eq!(
            whep.handle_whep_request(&del, Bytes::new(), |_, _| {}).await.status,
            StatusCode::NO_CONTENT
        );
        assert_eq!(whep.hub().peer_count(), 0);

        pc.close().await.unwrap();
        whep.hub().shutdown().await;
    }

    #[tokio::test]
    async fn wildcard_bind_with_nat_1to1_public_ip_advertises_public_mux_candidate() {
        let hub = WebRtcEdgeHub::bind(EdgeHubConfig {
            udp_mux_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            public_ips: vec!["45.33.70.167".to_string()],
            ice_lite: true,
            ..Default::default()
        })
        .await
        .expect("bind wildcard hub");

        let mux_port = hub.local_udp_addr().port();
        let (_pc, _dc, offer_sdp, _open, _msg) = make_client_peer().await;
        let ans = hub
            .accept_whep_offer("2001", &offer_sdp, |_, _| {})
            .await
            .expect("accept offer");

        assert!(ans.answer_sdp.contains("a=ice-lite"));
        assert!(
            ans.answer_sdp
                .contains(&format!(" 45.33.70.167 {mux_port} typ host")),
            "expected public IP 45.33.70.167 on mux port {mux_port}, got:\n{}",
            ans.answer_sdp
        );
        hub.shutdown().await;
    }

    #[tokio::test]
    async fn by_stream_index_updates_cleanly_on_connect_broadcast_and_disconnect() {
        let hub = WebRtcEdgeHub::bind(EdgeHubConfig {
            udp_mux_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            ice_lite: true,
            ..Default::default()
        })
        .await
        .expect("bind hub");

        assert_eq!(hub.peer_count(), 0);
        assert_eq!(hub.stream_peer_count("stream-a"), 0);
        assert_eq!(hub.broadcast("stream-a", Bytes::from_static(b"empty")).peers, 0);

        let (pc1, _dc1, offer1, open1, rx1) = make_client_peer().await;
        let (pc2, _dc2, offer2, open2, rx2) = make_client_peer().await;
        let (pc3, _dc3, offer3, open3, rx3) = make_client_peer().await;

        let ans1 = hub.accept_whep_offer("stream-a", &offer1, |_, _| {}).await.unwrap();
        let ans2 = hub.accept_whep_offer("stream-a", &offer2, |_, _| {}).await.unwrap();
        let ans3 = hub.accept_whep_offer("stream-b", &offer3, |_, _| {}).await.unwrap();

        assert_eq!(hub.peer_count(), 3);
        assert_eq!(hub.stream_peer_count("stream-a"), 2);
        assert_eq!(hub.stream_peer_count("stream-b"), 1);
        assert_eq!(hub.stream_peer_count("stream-c"), 0);

        pc1.set_remote_description(RTCSessionDescription::answer(ans1.answer_sdp).unwrap())
            .await
            .unwrap();
        pc2.set_remote_description(RTCSessionDescription::answer(ans2.answer_sdp).unwrap())
            .await
            .unwrap();
        pc3.set_remote_description(RTCSessionDescription::answer(ans3.answer_sdp).unwrap())
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), open1)
            .await
            .expect("peer 1 open")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), open2)
            .await
            .expect("peer 2 open")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), open3)
            .await
            .expect("peer 3 open")
            .unwrap();

        let payload_a = Bytes::from_static(b"WRQ1-stream-a");
        let stats_a = hub.broadcast("stream-a", payload_a.clone());
        assert_eq!(stats_a.peers, 2);
        assert_eq!(stats_a.queued, 2);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), rx1).await.unwrap().unwrap(),
            payload_a
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), rx2).await.unwrap().unwrap(),
            payload_a
        );

        // Removing peer 1 leaves stream-a with 1 peer and stream-b untouched.
        hub.remove_peer(ans1.peer_id).await;
        assert_eq!(hub.peer_count(), 2);
        assert_eq!(hub.stream_peer_count("stream-a"), 1);
        assert_eq!(hub.stream_peer_count("stream-b"), 1);
        let stats_a_after_one = hub.broadcast("stream-a", Bytes::from_static(b"WRQ1-a-2"));
        assert_eq!(stats_a_after_one.peers, 1);
        assert_eq!(stats_a_after_one.queued, 1);

        // Removing peer 2 empties stream-a completely.
        hub.remove_peer(ans2.peer_id).await;
        assert_eq!(hub.peer_count(), 1);
        assert_eq!(hub.stream_peer_count("stream-a"), 0);
        assert_eq!(hub.stream_peer_count("stream-b"), 1);
        assert_eq!(
            hub.broadcast("stream-a", Bytes::from_static(b"WRQ1-a-3")).peers,
            0
        );

        // Stream-b still receives cleanly before disconnect.
        let payload_b = Bytes::from_static(b"WRQ1-stream-b");
        let stats_b = hub.broadcast("stream-b", payload_b.clone());
        assert_eq!(stats_b.peers, 1);
        assert_eq!(stats_b.queued, 1);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), rx3).await.unwrap().unwrap(),
            payload_b
        );

        // Removing peer 3 empties the hub completely.
        hub.remove_peer(ans3.peer_id).await;
        assert_eq!(hub.peer_count(), 0);
        assert_eq!(hub.stream_peer_count("stream-b"), 0);

        pc1.close().await.unwrap();
        pc2.close().await.unwrap();
        pc3.close().await.unwrap();
        hub.shutdown().await;
    }
}
