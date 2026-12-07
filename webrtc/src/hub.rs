//! High-fanout ICE-Lite WebRTC Unreliable UDP Edge Hub on `webrtc 0.21` (`runtime-tokio` + `crypto-ring`).
//!
//! Designed for 1-to-many Wavey / Needletail CDN edge fanout:
//! - Multiplexes all WebRTC listeners onto **one shared UDP port** via [`SharedUdpMux`].
//! - Runs in **ICE-Lite** mode with optional static public IPv4 1:1 NAT injection (0 ms server STUN).
//! - Terminates **stateless 1-RTT WHEP SDP** offer -> answer directly (no WebSocket signaling server).
//! - Fans out zero-copy [`Bytes`] (`AEP1`/`VEP1` datagrams) using non-blocking per-peer bounded queues
//!   and `DataChannel::try_send` so a congested listener never backpressures other listeners.

use crate::udp_mux::{PeerMuxHandle, SharedUdpMux, extract_sdp_ice_ufrag};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use webrtc::data_channel::{DataChannel, DataChannelEvent};
use webrtc::peer_connection::{
    PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler, RTCConfigurationBuilder,
    RTCIceCandidateType, RTCIceGatheringState, RTCPeerConnectionState, RTCSessionDescription,
    SettingEngineBuilder,
};

/// Unique identifier for a connected edge listener peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EdgePeerId(pub u64);

/// Configuration for [`WebRtcEdgeHub`].
#[derive(Debug, Clone)]
pub struct EdgeHubConfig {
    /// Local UDP socket address to bind the single shared ICE UDP mux port (e.g. `0.0.0.0:19445`).
    pub udp_mux_addr: SocketAddr,
    /// Optional public IPv4 addresses advertised as 1:1 NAT host candidates (for cloud edge hosts).
    pub public_ips: Vec<String>,
    /// Enable ICE-Lite mode (recommended on edges with public static IPv4; skips server STUN).
    pub ice_lite: bool,
    /// Advertise loopback (`127.0.0.1` / `::1`) ICE candidates (auto-enabled when binding loopback).
    pub include_loopback: bool,
    /// Maximum concurrent WebRTC peers accepted by this hub.
    pub max_peers: usize,
    /// Bounded outbound datagram queue per peer (dropped without blocking on congestion).
    pub per_peer_queue: usize,
    /// Per-DataChannel SCTP send buffer limit in bytes (default 1 MiB for 4K keyframes / bursts).
    pub send_buffer_limit_bytes: usize,
    /// Size of `webrtc` dedicated reactor thread pool (0 = ambient Tokio runtime).
    pub reactor_pool_size: usize,
    /// Maximum time to wait for server-side ICE gathering before returning the SDP answer.
    pub gather_timeout: Duration,
}

impl Default for EdgeHubConfig {
    fn default() -> Self {
        Self {
            udp_mux_addr: SocketAddr::from(([0, 0, 0, 0], 19445)),
            public_ips: Vec::new(),
            ice_lite: true,
            include_loopback: false,
            max_peers: 4096,
            per_peer_queue: 512,
            send_buffer_limit_bytes: 1024 * 1024,
            reactor_pool_size: 0,
            gather_timeout: Duration::from_millis(500),
        }
    }
}

/// Returned by [`WebRtcEdgeHub::accept_whep_offer`].
#[derive(Debug, Clone)]
pub struct WhepAnswer {
    /// Assigned edge peer ID.
    pub peer_id: EdgePeerId,
    /// Complete SDP answer to return as `Content-Type: application/sdp` (HTTP `201 Created`).
    pub answer_sdp: String,
}

/// Counters returned by [`WebRtcEdgeHub::broadcast`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BroadcastStats {
    /// Peers currently subscribed to the stream.
    pub peers: usize,
    /// Peers that accepted the datagram into their outbound queue.
    pub queued: usize,
    /// Peers whose outbound queue was full (datagram dropped without blocking).
    pub dropped_congested: usize,
}

/// Errors returned by [`WebRtcEdgeHub`].
#[derive(Debug, Error)]
pub enum EdgeHubError {
    /// Failed to bind the shared UDP mux socket.
    #[error("failed to bind UDP mux socket: {0}")]
    Bind(#[from] std::io::Error),
    /// Peer capacity reached.
    #[error("edge hub peer capacity reached ({0})")]
    CapacityExceeded(usize),
    /// WebRTC stack error.
    #[error("webrtc error: {0}")]
    WebRtc(#[from] webrtc::error::Error),
    /// Invalid SDP offer or answer.
    #[error("invalid SDP: {0}")]
    InvalidSdp(String),
}

struct PeerHandle {
    stream_id: String,
    tx: mpsc::Sender<Bytes>,
    pc: Arc<dyn PeerConnection>,
    _mux_guard: PeerMuxHandle,
}

type StreamPeerList = Vec<(EdgePeerId, mpsc::Sender<Bytes>)>;

/// Synchronized peer registry maintaining both `O(1)` lookup by [`EdgePeerId`] and
/// per-stream peer lists so `stream_peer_count` is `O(1)` and `broadcast` touches only
/// peers subscribed to the target stream.
///
/// Lock order invariant: mutators always acquire `peers` before `by_stream`; readers lock
/// only one map at a time.
#[derive(Default)]
struct PeerRegistry {
    peers: RwLock<HashMap<EdgePeerId, PeerHandle>>,
    by_stream: RwLock<HashMap<String, StreamPeerList>>,
}

impl PeerRegistry {
    fn insert(&self, peer_id: EdgePeerId, handle: PeerHandle) {
        let stream_id = handle.stream_id.clone();
        let tx = handle.tx.clone();
        if let Ok(mut peers) = self.peers.write() {
            peers.insert(peer_id, handle);
            if let Ok(mut by_stream) = self.by_stream.write() {
                by_stream.entry(stream_id).or_default().push((peer_id, tx));
            }
        }
    }

    fn remove(&self, peer_id: EdgePeerId) -> Option<PeerHandle> {
        let mut peers = self.peers.write().ok()?;
        let removed = peers.remove(&peer_id)?;
        if let Ok(mut by_stream) = self.by_stream.write()
            && let Some(list) = by_stream.get_mut(&removed.stream_id)
        {
            if let Some(pos) = list.iter().position(|(id, _)| *id == peer_id) {
                list.swap_remove(pos);
            }
            if list.is_empty() {
                by_stream.remove(&removed.stream_id);
            }
        }
        Some(removed)
    }

    fn drain_all(&self) -> Vec<PeerHandle> {
        let Ok(mut peers) = self.peers.write() else {
            return Vec::new();
        };
        let handles: Vec<PeerHandle> = peers.drain().map(|(_, v)| v).collect();
        if let Ok(mut by_stream) = self.by_stream.write() {
            by_stream.clear();
        }
        handles
    }

    fn peer_count(&self) -> usize {
        self.peers.read().map(|g| g.len()).unwrap_or(0)
    }

    fn stream_peer_count(&self, stream_id: &str) -> usize {
        self.by_stream
            .read()
            .ok()
            .and_then(|g| g.get(stream_id).map(Vec::len))
            .unwrap_or(0)
    }

    fn broadcast(&self, stream_id: &str, payload: Bytes) -> BroadcastStats {
        let mut stats = BroadcastStats::default();
        let Ok(guard) = self.by_stream.read() else {
            return stats;
        };
        let Some(list) = guard.get(stream_id) else {
            return stats;
        };
        for (_, tx) in list {
            stats.peers += 1;
            match tx.try_send(payload.clone()) {
                Ok(()) => stats.queued += 1,
                Err(_) => stats.dropped_congested += 1,
            }
        }
        stats
    }

    fn send_to(&self, peer_id: EdgePeerId, payload: Bytes) -> bool {
        let Ok(guard) = self.peers.read() else {
            return false;
        };
        guard
            .get(&peer_id)
            .is_some_and(|h| h.tx.try_send(payload).is_ok())
    }
}

struct EdgePeerHandler {
    peer_id: EdgePeerId,
    gather_done: watch::Sender<bool>,
    rx_slot: Arc<tokio::sync::Mutex<Option<mpsc::Receiver<Bytes>>>>,
    on_inbound: Arc<dyn Fn(EdgePeerId, Bytes) + Send + Sync>,
    registry: Arc<PeerRegistry>,
}

#[async_trait]
impl PeerConnectionEventHandler for EdgePeerHandler {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            let _ = self.gather_done.send(true);
        }
    }

    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        if matches!(
            state,
            RTCPeerConnectionState::Failed
                | RTCPeerConnectionState::Closed
                | RTCPeerConnectionState::Disconnected
        ) {
            let removed = self.registry.remove(self.peer_id);
            if let Some(handle) = removed {
                let _ = handle.pc.close().await;
            }
        }
    }

    async fn on_data_channel(&self, dc: Arc<dyn DataChannel>) {
        let maybe_rx = self.rx_slot.lock().await.take();
        let on_inbound = Arc::clone(&self.on_inbound);
        let registry = Arc::clone(&self.registry);
        let peer_id = self.peer_id;

        // Spawn writer loop forwarding bounded `Bytes` datagrams via non-blocking `try_send`.
        if let Some(mut rx) = maybe_rx {
            let dc_writer = Arc::clone(&dc);
            tokio::spawn(async move {
                while let Some(pkt) = rx.recv().await {
                    let buf = pkt
                        .try_into_mut()
                        .unwrap_or_else(|shared| BytesMut::from(shared.as_ref()));
                    match dc_writer.try_send(buf).await {
                        Ok(()) => {}
                        Err(webrtc::error::Error::ErrSendBufferFull) => {
                            // Drop congested datagram cleanly without blocking broadcast loop
                        }
                        Err(_) => break,
                    }
                }
            });
        }

        // Spawn reader loop polling DataChannel events (`OnMessage`, `OnClose`).
        tokio::spawn(async move {
            while let Some(ev) = dc.poll().await {
                match ev {
                    DataChannelEvent::OnMessage(msg) => {
                        on_inbound(peer_id, msg.data.freeze());
                    }
                    DataChannelEvent::OnClose => {
                        let _ = registry.remove(peer_id);
                        break;
                    }
                    _ => {}
                }
            }
        });
    }
}

/// High-fanout ICE-Lite WebRTC Unreliable DataChannel hub bound to one shared UDP mux port.
#[derive(Clone)]
pub struct WebRtcEdgeHub {
    cfg: EdgeHubConfig,
    mux: SharedUdpMux,
    next_id: Arc<AtomicU64>,
    registry: Arc<PeerRegistry>,
}

impl WebRtcEdgeHub {
    /// Binds one shared UDP socket and initializes the ICE-Lite WebRTC hub on `webrtc 0.21`.
    pub async fn bind(cfg: EdgeHubConfig) -> Result<Self, EdgeHubError> {
        let mux = SharedUdpMux::bind(cfg.udp_mux_addr).await?;
        Ok(Self {
            cfg,
            mux,
            next_id: Arc::new(AtomicU64::new(1)),
            registry: Arc::new(PeerRegistry::default()),
        })
    }

    /// Returns the actual bound local UDP mux address (useful when binding port `0` in tests).
    pub fn local_udp_addr(&self) -> SocketAddr {
        self.mux.local_addr()
    }

    /// Returns total connected peers across all streams.
    pub fn peer_count(&self) -> usize {
        self.registry.peer_count()
    }

    /// Returns connected peers subscribed to `stream_id` in `O(1)` time.
    pub fn stream_peer_count(&self, stream_id: &str) -> usize {
        self.registry.stream_peer_count(stream_id)
    }

    /// Accepts a browser WHEP SDP offer (`POST /rtc/{stream}`), attaches a bounded non-blocking
    /// outbound queue to the client's unreliable DataChannel, and returns the SDP answer in 1 RTT.
    pub async fn accept_whep_offer<F>(
        &self,
        stream_id: impl Into<String>,
        offer_sdp: &str,
        on_inbound: F,
    ) -> Result<WhepAnswer, EdgeHubError>
    where
        F: Fn(EdgePeerId, Bytes) + Send + Sync + 'static,
    {
        if self.peer_count() >= self.cfg.max_peers {
            return Err(EdgeHubError::CapacityExceeded(self.cfg.max_peers));
        }

        let stream_id = stream_id.into();
        let peer_id = EdgePeerId(self.next_id.fetch_add(1, Ordering::Relaxed));

        let bound = self.mux.local_addr();
        // The internal probe socket always binds loopback (`127.0.0.1:0` / `[::1]:0`) so
        // loopback gathering must stay enabled; when `public_ips` is set, NAT 1:1 rewrites
        // the advertised host candidate IP to the configured public edge address(es).
        let mut se_builder = SettingEngineBuilder::new()
            .with_lite(self.cfg.ice_lite)
            .with_include_loopback_candidate(true);
        if !self.cfg.public_ips.is_empty() {
            se_builder = se_builder
                .with_nat_1to1_ips(self.cfg.public_ips.clone(), RTCIceCandidateType::Host);
        }
        let setting_engine = se_builder.build();

        let (tx, rx) = mpsc::channel::<Bytes>(self.cfg.per_peer_queue.max(1));
        let (gather_tx, mut gather_rx) = watch::channel(false);
        let handler = Arc::new(EdgePeerHandler {
            peer_id,
            gather_done: gather_tx,
            rx_slot: Arc::new(tokio::sync::Mutex::new(Some(rx))),
            on_inbound: Arc::new(on_inbound),
            registry: Arc::clone(&self.registry),
        });

        let (peer_runtime, mux_guard) = self.mux.new_peer_runtime(256);
        let probe_addr = if bound.ip().is_ipv4() {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
        } else {
            SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::LOCALHOST), 0)
        };

        let pc: Arc<dyn PeerConnection> = Arc::new(
            PeerConnectionBuilder::new()
                .with_configuration(RTCConfigurationBuilder::new().build())
                .with_setting_engine(setting_engine)
                .with_runtime(peer_runtime)
                .with_handler(handler)
                .with_udp_addrs(vec![probe_addr])
                .with_data_channel_send_buffer_limit(self.cfg.send_buffer_limit_bytes)
                .with_dedicated_reactor_pool_size(self.cfg.reactor_pool_size)
                .build()
                .await?,
        );

        let offer = RTCSessionDescription::offer(offer_sdp.to_string())
            .map_err(|e| EdgeHubError::InvalidSdp(e.to_string()))?;
        pc.set_remote_description(offer).await?;

        let answer = pc.create_answer(None).await?;
        // Register ICE ufrag on the shared UDP mux BEFORE set_local_description starts listening
        if let Some(ufrag) = extract_sdp_ice_ufrag(&answer.sdp) {
            mux_guard.register_ufrag(ufrag);
        }

        pc.set_local_description(answer).await?;
        let _ = tokio::time::timeout(
            self.cfg.gather_timeout,
            gather_rx.wait_for(|done| *done),
        )
        .await;

        let local_desc = pc
            .local_description()
            .await
            .ok_or_else(|| EdgeHubError::InvalidSdp("missing local SDP description".into()))?;
        if let Some(ufrag) = extract_sdp_ice_ufrag(&local_desc.sdp) {
            mux_guard.register_ufrag(ufrag);
        }

        // Rewrite internal probe address/port to the real shared UDP mux port (and public IP if configured)
        let probe_port = mux_guard.probe_port();
        let mux_port = bound.port();
        let probe_ip_str = probe_addr.ip().to_string();
        let advertised_ip = self
            .cfg
            .public_ips
            .first()
            .cloned()
            .unwrap_or_else(|| {
                if bound.ip().is_unspecified() {
                    probe_ip_str.clone()
                } else {
                    bound.ip().to_string()
                }
            });
        let mut answer_sdp = local_desc.sdp.replace("a=ice-lite:ice-lite", "a=ice-lite");
        if probe_port != 0 {
            let from = format!(" {probe_ip_str} {probe_port} typ host");
            let to = format!(" {advertised_ip} {mux_port} typ host");
            answer_sdp = answer_sdp.replace(&from, &to);
            if probe_port != mux_port {
                answer_sdp = answer_sdp.replace(
                    &format!(" {probe_port} typ host"),
                    &format!(" {mux_port} typ host"),
                );
            }
        }

        self.registry.insert(
            peer_id,
            PeerHandle {
                stream_id,
                tx,
                pc: Arc::clone(&pc),
                _mux_guard: mux_guard,
            },
        );

        Ok(WhepAnswer {
            peer_id,
            answer_sdp,
        })
    }

    /// Zero-copy non-blocking broadcast of a [`Bytes`] datagram to every listener of `stream_id`.
    /// Never awaits; drops for any peer whose bounded queue is full.
    pub fn broadcast(&self, stream_id: &str, payload: Bytes) -> BroadcastStats {
        self.registry.broadcast(stream_id, payload)
    }

    /// Sends one datagram to a specific peer without blocking.
    pub fn send_to(&self, peer_id: EdgePeerId, payload: Bytes) -> bool {
        self.registry.send_to(peer_id, payload)
    }

    /// Disconnects and removes a peer.
    pub async fn remove_peer(&self, peer_id: EdgePeerId) {
        let removed = self.registry.remove(peer_id);
        if let Some(handle) = removed {
            let _ = handle.pc.close().await;
        }
    }

    /// Closes all active peer connections and stops the shared UDP mux task cleanly.
    pub async fn shutdown(&self) {
        let handles = self.registry.drain_all();
        for h in handles {
            let _ = h.pc.close().await;
        }
        self.mux.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_edge_hub_config_sizes_queues_for_4k_bursts() {
        let cfg = EdgeHubConfig::default();
        assert_eq!(cfg.per_peer_queue, 512);
        assert_eq!(cfg.send_buffer_limit_bytes, 1024 * 1024);
    }
}
