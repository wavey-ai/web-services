//! Single-port UDP multiplexer implementing [`webrtc::runtime::Runtime`] and
//! [`webrtc::runtime::AsyncUdpSocket`] over one shared [`tokio::net::UdpSocket`].
//!
//! Routes inbound packets to per-peer virtual sockets:
//! - Fast path: O(1) lookup by remote [`SocketAddr`] for DTLS/SCTP and ongoing STUN traffic.
//! - First-packet path: parses RFC 5389/8489 STUN `USERNAME` (`<local_ufrag>:<remote_ufrag>`)
//!   to bind the remote address to the peer owning `local_ufrag`.

use std::collections::HashMap;
use std::future::Future;
use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use webrtc::runtime::{
    AsyncInterval, AsyncTcpListener, AsyncTcpStream, AsyncUdpSocket, JoinHandle, RecvMeta, Runtime,
    TokioRuntime, Transmit,
};

const STUN_MAGIC_COOKIE: [u8; 4] = [0x21, 0x12, 0xA4, 0x42];
const STUN_ATTR_USERNAME: u16 = 0x0006;

#[derive(Clone)]
pub(crate) struct SharedUdpMux {
    inner: Arc<SharedUdpMuxInner>,
}

struct SharedUdpMuxInner {
    socket: Arc<UdpSocket>,
    local_addr: SocketAddr,
    by_ufrag: RwLock<HashMap<String, mpsc::Sender<(Vec<u8>, SocketAddr)>>>,
    by_addr: RwLock<HashMap<SocketAddr, (String, mpsc::Sender<(Vec<u8>, SocketAddr)>)>>,
    shutdown_tx: watch::Sender<bool>,
}

impl SharedUdpMux {
    /// Binds one shared UDP socket and starts the background demux loop.
    pub(crate) async fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = Arc::new(UdpSocket::bind(addr).await?);
        let local_addr = socket.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let inner = Arc::new(SharedUdpMuxInner {
            socket: Arc::clone(&socket),
            local_addr,
            by_ufrag: RwLock::new(HashMap::new()),
            by_addr: RwLock::new(HashMap::new()),
            shutdown_tx,
        });

        let loop_inner = Arc::clone(&inner);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65_535];
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    res = loop_inner.socket.recv_from(&mut buf) => {
                        match res {
                            Ok((n, remote)) => {
                                let pkt = &buf[..n];
                                loop_inner.dispatch_inbound(pkt, remote);
                            }
                            Err(err) => {
                                if matches!(
                                    err.kind(),
                                    io::ErrorKind::Interrupted
                                        | io::ErrorKind::WouldBlock
                                        | io::ErrorKind::ConnectionReset
                                        | io::ErrorKind::ConnectionRefused
                                ) {
                                    continue;
                                }
                                tracing::warn!(%err, "shared WebRTC UDP mux recv error");
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self { inner })
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr
    }

    /// Creates a per-peer virtual socket and runtime wrapper backed by this shared UDP port.
    pub(crate) fn new_peer_runtime(
        &self,
        rx_capacity: usize,
    ) -> (Arc<dyn Runtime>, PeerMuxHandle) {
        let (tx, rx) = mpsc::channel(rx_capacity.max(64));
        let ufrag_slot = Arc::new(RwLock::new(None::<String>));
        let probe_port = Arc::new(std::sync::atomic::AtomicU16::new(0));
        let rt = Arc::new(MuxedUdpRuntime {
            mux: Arc::clone(&self.inner),
            tx: tx.clone(),
            rx: Mutex::new(Some(rx)),
            ufrag: Arc::clone(&ufrag_slot),
            probe_port: Arc::clone(&probe_port),
        });
        let handle = PeerMuxHandle {
            mux: Arc::clone(&self.inner),
            tx,
            ufrag: ufrag_slot,
            probe_port,
        };
        (rt, handle)
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
    }
}

impl SharedUdpMuxInner {
    fn dispatch_inbound(&self, pkt: &[u8], remote: SocketAddr) {
        // Fast path: already-mapped remote SocketAddr (DTLS, SCTP, subsequent STUN)
        if let Ok(guard) = self.by_addr.read()
            && let Some((_, tx)) = guard.get(&remote)
        {
            let _ = tx.try_send((pkt.to_vec(), remote));
            return;
        }

        // First-packet path: STUN Binding Request carrying USERNAME = "<local_ufrag>:<remote_ufrag>"
        if let Some(local_ufrag) = extract_stun_local_ufrag(pkt) {
            let tx = self
                .by_ufrag
                .read()
                .ok()
                .and_then(|g| g.get(local_ufrag).cloned());
            if let Some(tx) = tx {
                if let Ok(mut addrs) = self.by_addr.write() {
                    addrs.insert(remote, (local_ufrag.to_string(), tx.clone()));
                }
                let _ = tx.try_send((pkt.to_vec(), remote));
            }
        }
    }

    fn register_addr(&self, remote: SocketAddr, ufrag: &str, tx: &mpsc::Sender<(Vec<u8>, SocketAddr)>) {
        if let Ok(guard) = self.by_addr.read()
            && guard.contains_key(&remote)
        {
            return;
        }
        if let Ok(mut guard) = self.by_addr.write() {
            guard.insert(remote, (ufrag.to_string(), tx.clone()));
        }
    }
}

/// Registration guard for one peer's ICE ufrag on [`SharedUdpMux`].
pub(crate) struct PeerMuxHandle {
    mux: Arc<SharedUdpMuxInner>,
    tx: mpsc::Sender<(Vec<u8>, SocketAddr)>,
    ufrag: Arc<RwLock<Option<String>>>,
    probe_port: Arc<std::sync::atomic::AtomicU16>,
}

impl PeerMuxHandle {
    pub(crate) fn register_ufrag(&self, ufrag: String) {
        if let Ok(mut slot) = self.ufrag.write() {
            *slot = Some(ufrag.clone());
        }
        if let Ok(mut map) = self.mux.by_ufrag.write() {
            map.insert(ufrag, self.tx.clone());
        }
    }

    pub(crate) fn probe_port(&self) -> u16 {
        self.probe_port.load(std::sync::atomic::Ordering::Acquire)
    }
}

impl Drop for PeerMuxHandle {
    fn drop(&mut self) {
        let ufrag = self.ufrag.write().ok().and_then(|mut s| s.take());
        if let Some(ufrag) = ufrag {
            if let Ok(mut map) = self.mux.by_ufrag.write() {
                map.remove(&ufrag);
            }
            if let Ok(mut addrs) = self.mux.by_addr.write() {
                addrs.retain(|_, (u, _)| u != &ufrag);
            }
        }
    }
}

/// Runtime wrapper delegating everything to [`TokioRuntime`] except UDP socket binding,
/// which attaches to the hub's single shared [`SharedUdpMux`] port.
struct MuxedUdpRuntime {
    mux: Arc<SharedUdpMuxInner>,
    tx: mpsc::Sender<(Vec<u8>, SocketAddr)>,
    rx: Mutex<Option<mpsc::Receiver<(Vec<u8>, SocketAddr)>>>,
    ufrag: Arc<RwLock<Option<String>>>,
    probe_port: Arc<std::sync::atomic::AtomicU16>,
}

impl std::fmt::Debug for MuxedUdpRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MuxedUdpRuntime")
            .field("mux_addr", &self.mux.local_addr)
            .finish()
    }
}

impl Runtime for MuxedUdpRuntime {
    fn spawn(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) -> Box<dyn JoinHandle> {
        TokioRuntime.spawn(future)
    }

    fn spawn_reactor(
        &self,
        reactor_pool_size: usize,
        future: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Box<dyn JoinHandle> {
        TokioRuntime.spawn_reactor(reactor_pool_size, future)
    }

    fn wrap_udp_socket(&self, socket: std::net::UdpSocket) -> io::Result<Arc<dyn AsyncUdpSocket>> {
        let probe_addr = socket.local_addr()?;
        // Delegate mDNS socket (port 5353) or any secondary socket directly to TokioRuntime.
        if probe_addr.port() == 5353 {
            return TokioRuntime.wrap_udp_socket(socket);
        }
        let maybe_rx = self
            .rx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let Some(rx) = maybe_rx else {
            return TokioRuntime.wrap_udp_socket(socket);
        };
        self.probe_port
            .store(probe_addr.port(), std::sync::atomic::Ordering::Release);
        // Drop the ephemeral probe socket and route all I/O through the shared single UDP mux port.
        drop(socket);
        Ok(Arc::new(MuxedPeerSocket {
            mux: Arc::clone(&self.mux),
            local_addr: probe_addr,
            tx: self.tx.clone(),
            rx: Mutex::new(rx),
            ufrag: Arc::clone(&self.ufrag),
        }) as Arc<dyn AsyncUdpSocket>)
    }

    fn wrap_tcp_listener(
        &self,
        listener: std::net::TcpListener,
    ) -> io::Result<Arc<dyn AsyncTcpListener>> {
        TokioRuntime.wrap_tcp_listener(listener)
    }

    fn connect_tcp<'a>(
        &'a self,
        remote_addr: SocketAddr,
    ) -> Pin<Box<dyn Future<Output = io::Result<Arc<dyn AsyncTcpStream>>> + Send + 'a>> {
        TokioRuntime.connect_tcp(remote_addr)
    }

    fn resolve_host<'a>(
        &'a self,
        host: &'a str,
    ) -> Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'a>> {
        TokioRuntime.resolve_host(host)
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        TokioRuntime.sleep(duration)
    }

    fn interval(&self, period: Duration) -> Box<dyn AsyncInterval> {
        TokioRuntime.interval(period)
    }

    fn block_on(&self, future: Pin<Box<dyn Future<Output = ()> + '_>>) {
        TokioRuntime.block_on(future)
    }

    fn yield_now(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        TokioRuntime.yield_now()
    }

    fn name(&self) -> &'static str {
        "tokio-udp-mux"
    }
}

struct MuxedPeerSocket {
    mux: Arc<SharedUdpMuxInner>,
    local_addr: SocketAddr,
    tx: mpsc::Sender<(Vec<u8>, SocketAddr)>,
    rx: Mutex<mpsc::Receiver<(Vec<u8>, SocketAddr)>>,
    ufrag: Arc<RwLock<Option<String>>>,
}

impl std::fmt::Debug for MuxedPeerSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MuxedPeerSocket")
            .field("local_addr", &self.local_addr)
            .finish()
    }
}

impl AsyncUdpSocket for MuxedPeerSocket {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local_addr)
    }

    fn poll_send(&self, cx: &mut Context<'_>, transmit: &Transmit<'_>) -> Poll<io::Result<usize>> {
        if let Ok(guard) = self.ufrag.read()
            && let Some(ufrag) = guard.as_deref()
        {
            self.mux.register_addr(transmit.destination, ufrag, &self.tx);
        }
        self.mux
            .socket
            .poll_send_to(cx, transmit.contents, transmit.destination)
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        if bufs.is_empty() || meta.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut rx = self
            .rx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "shared UDP mux closed",
            ))),
            Poll::Ready(Some((data, remote))) => {
                let copy_len = data.len().min(bufs[0].len());
                bufs[0][..copy_len].copy_from_slice(&data[..copy_len]);
                meta[0].addr = remote;
                meta[0].len = copy_len;
                meta[0].stride = copy_len.max(1);
                meta[0].ecn = None;
                meta[0].dst_ip = Some(self.local_addr.ip());
                Poll::Ready(Ok(1))
            }
        }
    }
}

/// Extracts the local ICE ufrag from an RFC 5389/8489 STUN packet's `USERNAME` attribute
/// (`"<local_ufrag>:<remote_ufrag>"`). Returns `None` for non-STUN packets (DTLS/SCTP/RTP).
pub(crate) fn extract_stun_local_ufrag(pkt: &[u8]) -> Option<&str> {
    // STUN header is 20 bytes; top 2 bits of byte 0 must be 00, bytes 4..8 == magic cookie.
    if pkt.len() < 20 || (pkt[0] & 0xC0) != 0 || pkt[4..8] != STUN_MAGIC_COOKIE {
        return None;
    }
    let msg_len = u16::from_be_bytes([pkt[2], pkt[3]]) as usize;
    let end = (20 + msg_len).min(pkt.len());
    let mut pos = 20;
    while pos + 4 <= end {
        let attr_type = u16::from_be_bytes([pkt[pos], pkt[pos + 1]]);
        let attr_len = u16::from_be_bytes([pkt[pos + 2], pkt[pos + 3]]) as usize;
        pos += 4;
        if pos + attr_len > end {
            break;
        }
        if attr_type == STUN_ATTR_USERNAME {
            let s = std::str::from_utf8(&pkt[pos..pos + attr_len]).ok()?;
            return s.split(':').next().filter(|u| !u.is_empty());
        }
        // STUN attributes are padded to 4-byte boundaries.
        pos += (attr_len + 3) & !3;
    }
    None
}

/// Extracts the first `a=ice-ufrag:<value>` line from an SDP string.
pub(crate) fn extract_sdp_ice_ufrag(sdp: &str) -> Option<String> {
    for line in sdp.lines() {
        let trimmed = line.trim();
        if let Some(ufrag) = trimmed.strip_prefix("a=ice-ufrag:")
            && !ufrag.is_empty()
        {
            return Some(ufrag.to_string());
        }
    }
    None
}
