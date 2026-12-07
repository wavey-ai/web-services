use crate::UploadResponseService;
use bytes::Bytes;
use http_pack::stream::{StreamHeaders, StreamRequestHeaders};
use http_pack::{HeaderField, HttpVersion};
use srt::{AsyncListener, AsyncStream, ListenerCallbackAction, ListenerOption};
use std::net::SocketAddr;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;
use tokio::time::{timeout, Duration};
use tracing::{debug, error, info};

const MAX_SRT_PACKET_SIZE: usize = 1316;
const READ_TIMEOUT_SECS: u64 = 300;
const DEFAULT_LIVE_LATENCY_MS: i32 = 120;
const DEFAULT_RECEIVE_BUFFER_BYTES: i32 = 36_400_000;

/// Live-mode SRT transport parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SrtLiveConfig {
    /// TSBPD peer latency in milliseconds (default: 120 ms).
    pub latency_ms: i32,
    /// Socket receive buffer size in bytes (default: 36,400,000 bytes).
    pub receive_buffer_bytes: i32,
    /// Whether packets past the TSBPD recovery window are dropped (default: true).
    pub too_late_packet_drop: bool,
}

impl Default for SrtLiveConfig {
    fn default() -> Self {
        Self {
            latency_ms: DEFAULT_LIVE_LATENCY_MS,
            receive_buffer_bytes: DEFAULT_RECEIVE_BUFFER_BYTES,
            too_late_packet_drop: true,
        }
    }
}

/// Auth callback for SRT connections
/// The stream_id typically contains: "bearer:<token>" or just the stream key
pub trait SrtAuth: Send + Sync + 'static {
    /// Returns None to deny, Some(None) to allow without encryption,
    /// or Some(Some(passphrase)) to allow with encryption
    fn authenticate(&self, stream_id: Option<&str>) -> Option<Option<String>>;
}

/// Default auth that allows all connections without encryption
pub struct AllowAll;

impl SrtAuth for AllowAll {
    fn authenticate(&self, _stream_id: Option<&str>) -> Option<Option<String>> {
        Some(None) // Allow without encryption
    }
}

/// Auth that allows all connections with encryption using a fixed passphrase
pub struct AllowAllEncrypted {
    passphrase: String,
}

impl AllowAllEncrypted {
    pub fn new(passphrase: impl Into<String>) -> Self {
        Self {
            passphrase: passphrase.into(),
        }
    }
}

impl SrtAuth for AllowAllEncrypted {
    fn authenticate(&self, _stream_id: Option<&str>) -> Option<Option<String>> {
        Some(Some(self.passphrase.clone())) // Allow with encryption
    }
}

/// Auth that optionally requires a matching SRT `streamid` and/or fixed passphrase.
#[derive(Debug, Clone, Default)]
pub struct AllowStreamId {
    expected_stream_id: Option<String>,
    passphrase: Option<String>,
}

impl AllowStreamId {
    pub fn new(expected_stream_id: Option<String>, passphrase: Option<String>) -> Self {
        Self {
            expected_stream_id,
            passphrase,
        }
    }
}

impl SrtAuth for AllowStreamId {
    fn authenticate(&self, stream_id: Option<&str>) -> Option<Option<String>> {
        if let Some(expected) = &self.expected_stream_id {
            let actual = stream_id?;
            if actual.len() != expected.len()
                || !bool::from(actual.as_bytes().ct_eq(expected.as_bytes()))
            {
                return None;
            }
        }
        Some(self.passphrase.clone())
    }
}

/// Wrapper that enforces encrypted SRT ingest (refusing any connection where
/// the inner [`SrtAuth`] returns `Some(None)` or a passphrase shorter than
/// `min_passphrase_bytes` — default 32 bytes for high-entropy AES-256 PSKs).
pub struct EnforceSrtEncryption<A: SrtAuth> {
    inner: A,
    min_passphrase_bytes: usize,
}

impl<A: SrtAuth> EnforceSrtEncryption<A> {
    pub const MIN_PQ_SAFE_PASSPHRASE_BYTES: usize = 32;

    pub fn new(inner: A) -> Self {
        Self {
            inner,
            min_passphrase_bytes: Self::MIN_PQ_SAFE_PASSPHRASE_BYTES,
        }
    }

    pub fn with_min_passphrase_bytes(inner: A, min_passphrase_bytes: usize) -> Self {
        Self {
            inner,
            min_passphrase_bytes: min_passphrase_bytes.max(10),
        }
    }
}

impl<A: SrtAuth> SrtAuth for EnforceSrtEncryption<A> {
    fn authenticate(&self, stream_id: Option<&str>) -> Option<Option<String>> {
        match self.inner.authenticate(stream_id) {
            Some(Some(passphrase)) if passphrase.len() >= self.min_passphrase_bytes => {
                Some(Some(passphrase))
            }
            _ => None,
        }
    }
}

/// SRT ingest server that feeds into UploadResponseService
pub struct SrtIngest<A: SrtAuth = AllowAll> {
    service: Arc<UploadResponseService>,
    auth: Arc<A>,
    live_config: SrtLiveConfig,
}

impl SrtIngest<AllowAll> {
    pub fn new(service: Arc<UploadResponseService>) -> Self {
        Self {
            service,
            auth: Arc::new(AllowAll),
            live_config: SrtLiveConfig::default(),
        }
    }
}

impl<A: SrtAuth> SrtIngest<A> {
    pub fn with_auth(service: Arc<UploadResponseService>, auth: A) -> Self {
        Self {
            service,
            auth: Arc::new(auth),
            live_config: SrtLiveConfig::default(),
        }
    }

    pub fn with_live_latency_ms(mut self, latency_ms: i32) -> Self {
        self.live_config.latency_ms = latency_ms.max(0);
        self
    }

    pub fn with_live_config(mut self, live_config: SrtLiveConfig) -> Self {
        self.live_config = live_config;
        self
    }

    /// Start the SRT listener on the given address
    /// Returns a shutdown sender to stop the server
    pub async fn start(
        self,
        addr: SocketAddr,
    ) -> Result<watch::Sender<()>, Box<dyn std::error::Error + Send + Sync>> {
        self.start_with_options(addr, false).await
    }

    /// Start the SRT listener with high-throughput mode
    /// High-throughput mode adds larger send buffer and zero peer latency for bulk transfer
    pub async fn start_high_throughput(
        self,
        addr: SocketAddr,
    ) -> Result<watch::Sender<()>, Box<dyn std::error::Error + Send + Sync>> {
        self.start_with_options(addr, true).await
    }

    async fn start_with_options(
        self,
        addr: SocketAddr,
        high_throughput: bool,
    ) -> Result<watch::Sender<()>, Box<dyn std::error::Error + Send + Sync>> {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let service = self.service;
        let auth = self.auth;
        let live_config = self.live_config;

        let auth_clone = Arc::clone(&auth);

        let options: Vec<ListenerOption> = if high_throughput {
            // High-throughput mode: maximize buffer sizes and minimize latency
            vec![
                ListenerOption::TimestampBasedPacketDeliveryMode(false),
                ListenerOption::TooLatePacketDrop(false),
                ListenerOption::ReceiveBufferSize(live_config.receive_buffer_bytes),
                ListenerOption::SendBufferSize(live_config.receive_buffer_bytes),
                ListenerOption::PeerLatency(0),
            ]
        } else {
            // Live mode preserves SRT's timestamp-based receive ordering and
            // recovery window. Disabling TSBPD exposes arrival order and can
            // corrupt an MPEG-TS byte stream when packets are retransmitted.
            vec![
                ListenerOption::TimestampBasedPacketDeliveryMode(true),
                ListenerOption::TooLatePacketDrop(live_config.too_late_packet_drop),
                ListenerOption::ReceiveBufferSize(live_config.receive_buffer_bytes),
                ListenerOption::PeerLatency(live_config.latency_ms),
            ]
        };

        let listener = AsyncListener::bind_with_options(addr, options)?.with_callback(
            move |stream_id: Option<&str>| match auth_clone.authenticate(stream_id) {
                Some(passphrase) => ListenerCallbackAction::Allow { passphrase },
                None => ListenerCallbackAction::Deny,
            },
        )?;

        info!("SRT ingest server listening on {}", addr);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        info!("SRT ingest server shutting down");
                        break;
                    }
                    accept_result = listener.accept() => {
                        match accept_result {
                            Ok((stream, peer_addr)) => {
                                let service = Arc::clone(&service);
                                tokio::spawn(async move {
                                    if let Err(e) = handle_srt_connection(stream, peer_addr, service).await {
                                        error!("SRT connection error: {}", e);
                                    }
                                });
                            }
                            Err(e) => {
                                error!("SRT accept error: {:?}", e);
                            }
                        }
                    }
                }
            }
        });

        Ok(shutdown_tx)
    }
}

async fn handle_srt_connection(
    mut stream: AsyncStream,
    peer_addr: SocketAddr,
    service: Arc<UploadResponseService>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let upload_stream = service
        .open_stream()
        .await
        .map_err(|e| format!("Failed to open stream: {}", e))?;
    let stream_id = upload_stream.stream_id();
    let rx = service.register_response(stream_id).await;
    let srt_stream_id = stream.id().cloned().unwrap_or_default();

    debug!(
        stream_id,
        srt_stream_id = %srt_stream_id,
        peer = %peer_addr,
        "SRT connection established"
    );

    // Slot 1: Headers (synthesize HTTP-like headers for consistency)
    let headers = StreamHeaders::Request(StreamRequestHeaders {
        stream_id,
        version: HttpVersion::Http11,
        method: b"POST".to_vec(),
        scheme: None,
        authority: None,
        path: format!("/srt/{}", srt_stream_id).into_bytes(),
        headers: vec![
            HeaderField {
                name: b"x-srt-stream-id".to_vec(),
                value: srt_stream_id.clone().into_bytes(),
            },
            HeaderField {
                name: b"x-peer-addr".to_vec(),
                value: peer_addr.to_string().into_bytes(),
            },
        ],
    });

    service
        .write_request_headers(stream_id, headers)
        .await
        .map_err(|e| format!("Failed to write headers: {}", e))?;

    let slot_bytes = service.config.slot_bytes();
    let mut buf = vec![0u8; MAX_SRT_PACKET_SIZE];
    let mut pending = Vec::new();
    let mut packets_read: u64 = 0;
    let mut bytes_read: u64 = 0;
    let mut body_slots_written: u64 = 0;

    // Read SRT packets and write to request cache
    loop {
        match timeout(
            Duration::from_secs(READ_TIMEOUT_SECS),
            stream.read(&mut buf),
        )
        .await
        {
            Ok(Ok(0)) => {
                // Connection closed
                debug!(stream_id, "SRT connection closed by peer");
                break;
            }
            Ok(Ok(n)) => {
                packets_read = packets_read.saturating_add(1);
                bytes_read = bytes_read.saturating_add(n as u64);
                pending.extend_from_slice(&buf[..n]);
                debug!(
                    stream_id,
                    packet_bytes = n,
                    pending_bytes = pending.len(),
                    packets_read,
                    bytes_read,
                    "SRT packet read"
                );

                // Write full slots
                while pending.len() >= slot_bytes {
                    let chunk: Vec<u8> = pending.drain(..slot_bytes).collect();
                    let chunk_bytes = chunk.len();
                    service
                        .append_request_body(stream_id, Bytes::from(chunk))
                        .await
                        .map_err(|e| format!("Failed to write body: {}", e))?;
                    body_slots_written = body_slots_written.saturating_add(1);
                    debug!(
                        stream_id,
                        chunk_bytes,
                        pending_bytes = pending.len(),
                        body_slots_written,
                        "SRT body slot written"
                    );
                }
            }
            Ok(Err(e)) => {
                if is_srt_peer_closed_error(&e) {
                    debug!(stream_id, error = %e, "SRT peer closed stream");
                } else {
                    error!(stream_id, error = %e, "SRT read error");
                }
                break;
            }
            Err(_) => {
                debug!(stream_id, "SRT read timeout");
                break;
            }
        }
    }

    // Flush remaining data
    if !pending.is_empty() {
        let final_bytes = pending.len();
        service
            .append_request_body(stream_id, Bytes::from(pending))
            .await
            .map_err(|e| format!("Failed to write final body: {}", e))?;
        body_slots_written = body_slots_written.saturating_add(1);
        debug!(
            stream_id,
            final_bytes, body_slots_written, "SRT final body slot written"
        );
    }

    // End marker
    service
        .end_request(stream_id)
        .await
        .map_err(|e| format!("Failed to end request: {}", e))?;

    debug!(
        stream_id,
        packets_read, bytes_read, body_slots_written, "SRT request complete, waiting for response"
    );

    let timeout_duration = Duration::from_millis(service.timeouts().response_deadline_ms);
    let result = match timeout(timeout_duration, rx).await {
        Ok(Ok(Ok(cached))) => {
            debug!(stream_id, status = ?cached.status, len = cached.body.len(), "Sending SRT response");
            if let Err(e) = stream.write_all(&cached.body).await {
                error!(stream_id, error = %e, "Failed to send SRT response");
            }
            Ok(())
        }
        Ok(Ok(Err(e))) => {
            error!(stream_id, error = %e, "Response error");
            service.drop_response_channel(stream_id).await;
            Ok(())
        }
        Ok(Err(_)) => {
            error!(stream_id, "Response channel closed");
            service.drop_response_channel(stream_id).await;
            Ok(())
        }
        Err(_) => {
            error!(stream_id, "Response timeout");
            service.drop_response_channel(stream_id).await;
            Ok(())
        }
    };

    upload_stream.close().await;
    result
}

fn is_srt_peer_closed_error(error: &std::io::Error) -> bool {
    let text = error.to_string();
    text.contains("srt_recv error: 2001")
}

#[cfg(test)]
mod tests {
    use super::{is_srt_peer_closed_error, AllowStreamId, SrtAuth, SrtLiveConfig};
    use std::io;

    #[test]
    fn classifies_srt_peer_close_error() {
        let error = io::Error::other("srt_recv error: 2001 (errno = 0)");
        assert!(is_srt_peer_closed_error(&error));
    }

    #[test]
    fn leaves_other_srt_errors_as_errors() {
        let error = io::Error::other("srt_recv error: 1001 (errno = 0)");
        assert!(!is_srt_peer_closed_error(&error));
    }

    #[test]
    fn allow_stream_id_enforces_expected_id_and_passphrase() {
        let auth = AllowStreamId::new(Some("live/1".to_owned()), Some("secret-pass".to_owned()));
        assert_eq!(auth.authenticate(Some("live/1")), Some(Some("secret-pass".to_owned())));
        assert_eq!(auth.authenticate(Some("live/2")), None);
        assert_eq!(auth.authenticate(None), None);

        let open_encrypted = AllowStreamId::new(None, Some("secret-pass".to_owned()));
        assert_eq!(open_encrypted.authenticate(None), Some(Some("secret-pass".to_owned())));

        let open_clear = AllowStreamId::new(None, None);
        assert_eq!(open_clear.authenticate(Some("anything")), Some(None));
    }

    #[test]
    fn srt_live_config_defaults_match_live_window() {
        let cfg = SrtLiveConfig::default();
        assert_eq!(cfg.latency_ms, 120);
        assert_eq!(cfg.receive_buffer_bytes, 36_400_000);
        assert!(cfg.too_late_packet_drop);
    }
}
