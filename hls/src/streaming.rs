use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use h3_quinn::Connection as QuinnConnection;
use h3_webtransport::server::WebTransportSession;
use http::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use playlists::chunk_cache::ChunkCache;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::time::{Duration, sleep, timeout};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
use tracing::{debug, error, info};
use web_service::{
    HandlerResult, ServerError, StreamWriter, StreamingHandler, WebSocketHandler,
    WebTransportHandler,
};
use xmpegts::define::epsi_stream_type;
use xmpegts::ts::TsMuxer;

use crate::ChunkStream;

pub const AUDIO_EPOCH_SUBSCRIPTION: &[u8] = b"WAVEY-AUDIO-EPOCH/1";
const RAW_TS_DATAGRAM_CHUNK_BYTES: usize = 188 * 6;

fn two_segment_path(path: &str) -> Option<(&str, &str)> {
    let mut segments = path.split('/').filter(|s| !s.is_empty());
    let first = segments.next()?;
    let second = segments.next()?;
    segments.next().is_none().then_some((first, second))
}

fn ring_capacity(chunk_cache: &ChunkCache) -> usize {
    chunk_cache
        .options
        .max_segments
        .max(1)
        .saturating_mul(chunk_cache.options.max_parts_per_segment.max(1))
}

fn advance_past_eviction(
    stream: ChunkStream,
    chunk_cache: &ChunkCache,
    next: &mut usize,
) -> Option<usize> {
    let latest = stream.last(chunk_cache)?;
    if latest >= *next && latest.saturating_sub(*next) >= ring_capacity(chunk_cache) {
        let skipped = latest.saturating_sub(*next);
        *next = latest;
        Some(skipped)
    } else {
        None
    }
}

/// Fans out already encoded multichannel audio epochs. Lagging sessions skip
/// stale packets instead of increasing playout latency.
pub struct AudioEpochWebTransportHandler {
    audio_epochs: broadcast::Sender<Bytes>,
}

impl AudioEpochWebTransportHandler {
    pub fn new(audio_epochs: broadcast::Sender<Bytes>) -> Self {
        Self { audio_epochs }
    }
}

#[async_trait]
impl WebTransportHandler for AudioEpochWebTransportHandler {
    async fn handle_session(
        &self,
        session: WebTransportSession<QuinnConnection, Bytes>,
    ) -> HandlerResult<()> {
        let mut reader = session.datagram_reader();
        let subscription = timeout(Duration::from_secs(5), reader.read_datagram())
            .await
            .map_err(|_| ServerError::Config("audio epoch subscription timed out".into()))?
            .map_err(|error| {
                ServerError::Handler(Box::new(std::io::Error::other(error.to_string())))
            })?
            .into_payload();
        if subscription.as_ref() != AUDIO_EPOCH_SUBSCRIPTION {
            return Err(ServerError::Config(
                "invalid audio epoch WebTransport subscription".into(),
            ));
        }

        let mut audio_epochs = self.audio_epochs.subscribe();
        let mut sender = session.datagram_sender();
        info!("WebTransport multichannel audio epoch session started");
        loop {
            match audio_epochs.recv().await {
                Ok(datagram) => {
                    if let Err(error) = sender.send_datagram(datagram) {
                        debug!("WebTransport audio epoch session closed: {}", error);
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    debug!(
                        skipped,
                        "WebTransport audio epoch receiver skipped stale datagrams"
                    );
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
        Ok(())
    }
}

/// Tail streaming handler
pub struct TailStreamHandler {
    chunk_cache: Arc<ChunkCache>,
}

impl TailStreamHandler {
    pub fn new(chunk_cache: Arc<ChunkCache>) -> Self {
        Self { chunk_cache }
    }
}

#[async_trait]
impl StreamingHandler for TailStreamHandler {
    async fn handle_stream(
        &self,
        req: Request<()>,
        parts: Vec<&str>,
        mut writer: Box<dyn StreamWriter>,
    ) -> HandlerResult<()> {
        if parts.len() != 2 || parts[1] != "tail" {
            return Err(ServerError::Config("Invalid tail request path".into()));
        }
        let stream_id = parts[0]
            .parse::<u64>()
            .map_err(|_| ServerError::Config("Invalid stream ID".into()))?;
        let stream = ChunkStream::resolve(&self.chunk_cache, stream_id)
            .ok_or_else(|| ServerError::Config("Stream not found".into()))?;
        let request = TailRequest::from_request(&req);
        let current_last = stream.last(&self.chunk_cache).unwrap_or(0);
        let mut next = request
            .after
            .map(|after| after.saturating_add(1))
            .unwrap_or_else(|| current_last.saturating_add(1));
        info!(
            "{} [{}] tail from sequence {} (last cached {}, mode {:?})",
            stream_id,
            stream.index(),
            next,
            current_last,
            request.mode
        );

        if request.mode == TailMode::OnePart {
            let evicted = stream
                .last(&self.chunk_cache)
                .is_some_and(|latest| latest >= next && latest.saturating_sub(next) >= ring_capacity(&self.chunk_cache));
            let fetched = if evicted {
                stream.get(&self.chunk_cache, next).await
            } else {
                stream
                    .get_with_timeout(&self.chunk_cache, next, Duration::from_secs(30))
                    .await
            };
            if let Some((data, _)) = fetched {
                let response = Response::builder()
                    .status(StatusCode::OK)
                    .header("Stream-Id", stream_id.to_string())
                    .header("x-sequence", next.to_string())
                    .header("content-type", "video/mp2t")
                    .header("cache-control", "no-store")
                    .body(())
                    .unwrap();
                writer.send_response(response).await?;
                if let Err(e) = writer.send_data(data).await {
                    info!(
                        "tail client disconnected for stream {} [{}]: {}",
                        stream_id,
                        stream.index(),
                        e
                    );
                }
            } else {
                let response = Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .header("Stream-Id", stream_id.to_string())
                    .header("cache-control", "no-store")
                    .body(())
                    .unwrap();
                writer.send_response(response).await?;
            }
            return Ok(());
        }

        let response = Response::builder()
            .status(StatusCode::OK)
            .header("Stream-Id", stream_id.to_string())
            .header("content-type", "video/mp2t")
            .header("cache-control", "no-store")
            .body(())
            .unwrap();
        writer.send_response(response).await?;

        loop {
            if let Some(skipped) = advance_past_eviction(stream, &self.chunk_cache, &mut next) {
                debug!(
                    stream_id,
                    skipped,
                    jumped_to = next,
                    "tail stream jumped past evicted ring window"
                );
            }
            if let Some((data, _)) = stream
                .get_with_timeout(&self.chunk_cache, next, Duration::from_secs(3))
                .await
            {
                if let Err(e) = writer.send_data(data).await {
                    info!(
                        "tail client disconnected for stream {} [{}]: {}",
                        stream_id,
                        stream.index(),
                        e
                    );
                    return Ok(());
                }
                next += 1;
            } else {
                if !stream.is_current(&self.chunk_cache) {
                    return Ok(());
                }
                if let Some(latest) = stream.last(&self.chunk_cache)
                    && latest >= next
                {
                    debug!(
                        stream_id,
                        from = next,
                        jumped_to = latest,
                        "tail stream caught up after missing sequence"
                    );
                    next = latest;
                    continue;
                }
                sleep(Duration::from_millis(5)).await;
            }
        }
    }

    fn is_streaming(&self, path: &str) -> bool {
        two_segment_path(path).is_some_and(|(_, second)| second == "tail")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TailMode {
    Stream,
    OnePart,
}

#[derive(Debug, Clone, Copy)]
struct TailRequest {
    mode: TailMode,
    after: Option<usize>,
}

impl TailRequest {
    fn from_request(req: &Request<()>) -> Self {
        let mut mode = TailMode::Stream;
        let mut after = None;

        if let Some(query) = req.uri().query() {
            for pair in query.split('&') {
                let mut parts = pair.splitn(2, '=');
                let key = parts.next().unwrap_or_default();
                let value = parts.next().unwrap_or_default();
                match key {
                    "after" => after = value.parse::<usize>().ok(),
                    "mode" if matches!(value, "part" | "once" | "long-poll") => {
                        mode = TailMode::OnePart;
                    }
                    "once" | "poll" if matches!(value, "1" | "true") => {
                        mode = TailMode::OnePart;
                    }
                    _ => {}
                }
            }
        }

        Self { mode, after }
    }
}

/// WebTransport streaming handler for HLS
pub struct HlsWebTransportHandler {
    chunk_cache: Arc<ChunkCache>,
}

impl HlsWebTransportHandler {
    pub fn new(chunk_cache: Arc<ChunkCache>) -> Self {
        Self { chunk_cache }
    }
}

#[async_trait]
impl WebTransportHandler for HlsWebTransportHandler {
    async fn handle_session(
        &self,
        session: WebTransportSession<QuinnConnection, Bytes>,
    ) -> HandlerResult<()> {
        handle_transport_session(session, Arc::clone(&self.chunk_cache)).await
    }
}

async fn handle_transport_session(
    session: WebTransportSession<QuinnConnection, Bytes>,
    chunk_cache: Arc<ChunkCache>,
) -> HandlerResult<()> {
    let mut muxer = TsMuxer::new();

    // 1) Add the AAC stream to the muxer, logging + returning on error
    let pid = match muxer.add_stream(epsi_stream_type::PSI_STREAM_AAC, BytesMut::new()) {
        Ok(pid) => pid,
        Err(e) => {
            error!("Failed to add stream to TS muxer: {:?}", e);
            let io_err = std::io::Error::other(e.to_string());
            return Err(ServerError::Handler(Box::new(io_err)));
        }
    };

    let mut reader = session.datagram_reader();
    let mut sender = session.datagram_sender();

    loop {
        let datagram = match reader.read_datagram().await {
            Ok(d) => d,
            Err(e) => {
                error!("Failed to read datagram: {}", e);
                break;
            }
        };

        let mut buf = datagram.into_payload();
        if buf.remaining() < 8 {
            continue;
        }
        let stream_id_u64 = buf.get_u64();
        let Some(stream) = ChunkStream::resolve(&chunk_cache, stream_id_u64) else {
            continue;
        };
        let mut last = stream.last(&chunk_cache).unwrap_or(0);

        while let Some((data, _seq)) = stream.get(&chunk_cache, last).await {
            // 2) Mux to TS, logging + returning on error
            if let Err(e) = muxer.write(pid, 0, 0, 0, BytesMut::from(data)) {
                error!("TS muxer write error: {:?}", e);
                let io_err = std::io::Error::other(e.to_string());
                return Err(ServerError::Handler(Box::new(io_err)));
            }

            let encoded = muxer.get_data();
            for chunk in encoded.chunks(188 * 6) {
                let mut out = BytesMut::with_capacity(8 + chunk.len());
                out.put_u64(stream_id_u64);
                out.put_slice(chunk);

                // 3) Send datagram, logging + returning on error
                if let Err(e) = sender.send_datagram(out.freeze()) {
                    error!("Failed to send datagram: {:?}", e);
                    let io_err = std::io::Error::other(e.to_string());
                    return Err(ServerError::Handler(Box::new(io_err)));
                }
            }

            last += 1;
        }
    }

    info!("WebTransport session finished");
    Ok(())
}

/// WebTransport handler for streams that are already MPEG-TS chunks.
pub struct RawTsWebTransportHandler {
    chunk_cache: Arc<ChunkCache>,
}

impl RawTsWebTransportHandler {
    pub fn new(chunk_cache: Arc<ChunkCache>) -> Self {
        Self { chunk_cache }
    }
}

#[async_trait]
impl WebTransportHandler for RawTsWebTransportHandler {
    async fn handle_session(
        &self,
        session: WebTransportSession<QuinnConnection, Bytes>,
    ) -> HandlerResult<()> {
        handle_raw_ts_transport_session(session, Arc::clone(&self.chunk_cache)).await
    }
}

async fn handle_raw_ts_transport_session(
    session: WebTransportSession<QuinnConnection, Bytes>,
    chunk_cache: Arc<ChunkCache>,
) -> HandlerResult<()> {
    let mut reader = session.datagram_reader();
    let mut sender = session.datagram_sender();

    let datagram = match reader.read_datagram().await {
        Ok(d) => d,
        Err(e) => {
            error!("Failed to read stream subscription datagram: {}", e);
            let io_err = std::io::Error::other(e.to_string());
            return Err(ServerError::Handler(Box::new(io_err)));
        }
    };

    let mut buf = datagram.into_payload();
    if buf.remaining() < 8 {
        return Err(ServerError::Config(
            "WebTransport subscription datagram missing stream id".into(),
        ));
    }

    let stream_id_u64 = buf.get_u64();
    let stream = ChunkStream::resolve(&chunk_cache, stream_id_u64)
        .ok_or_else(|| ServerError::Config("WebTransport stream not found".into()))?;
    let mut next = match stream.last(&chunk_cache) {
        Some(0) | None => 1,
        Some(last) => last,
    };
    info!(
        "WebTransport raw TS tail started for stream {}",
        stream_id_u64
    );

    loop {
        if let Some(skipped) = advance_past_eviction(stream, &chunk_cache, &mut next) {
            debug!(
                stream_id = stream_id_u64,
                skipped,
                jumped_to = next,
                "WebTransport raw TS tail jumped past evicted ring window"
            );
        }
        tokio::select! {
            datagram = reader.read_datagram() => match datagram {
                Ok(_) => {}
                Err(error) => {
                    debug!(
                        stream_id = stream_id_u64,
                        %error,
                        "WebTransport raw TS session closed by peer"
                    );
                    return Ok(());
                }
            },
            chunk = stream.get_with_timeout(&chunk_cache, next, Duration::from_secs(30)) => match chunk {
                Some((data, _seq)) => {
                    let mut offset = 0;
                    while offset < data.len() {
                        let end = (offset + RAW_TS_DATAGRAM_CHUNK_BYTES).min(data.len());
                        if let Err(e) = sender.send_datagram(data.slice(offset..end)) {
                            error!("Failed to send raw TS datagram: {:?}", e);
                            let io_err = std::io::Error::other(e.to_string());
                            return Err(ServerError::Handler(Box::new(io_err)));
                        }
                        offset = end;
                    }
                    next += 1;
                }
                None => {
                    if !stream.is_current(&chunk_cache) {
                        info!(
                            stream_id = stream_id_u64,
                            "WebTransport raw TS stream ended"
                        );
                        return Ok(());
                    }
                    if let Some(latest) = stream.last(&chunk_cache)
                        && latest >= next
                    {
                        debug!(
                            stream_id = stream_id_u64,
                            from = next,
                            jumped_to = latest,
                            "WebTransport raw TS tail caught up after missing sequence"
                        );
                        next = latest;
                    }
                }
            }
        }
    }
}

/// WebSocket tail handler (binary frames carrying fMP4 parts)
pub struct TailWebSocketHandler {
    chunk_cache: Arc<ChunkCache>,
}

impl TailWebSocketHandler {
    pub fn new(chunk_cache: Arc<ChunkCache>) -> Self {
        Self { chunk_cache }
    }
}

#[async_trait]
impl WebSocketHandler for TailWebSocketHandler {
    async fn handle_websocket(
        &self,
        req: Request<()>,
        mut stream: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    ) -> HandlerResult<()> {
        let Some((stream_id_str, "ws")) = two_segment_path(req.uri().path()) else {
            return Err(ServerError::Config("Invalid WebSocket path".into()));
        };

        let stream_id = stream_id_str
            .parse::<u64>()
            .map_err(|_| ServerError::Config("Invalid stream ID".into()))?;

        let chunk_stream = ChunkStream::resolve(&self.chunk_cache, stream_id)
            .ok_or_else(|| ServerError::Config("Stream not found".into()))?;
        let mut last = chunk_stream.last(&self.chunk_cache).unwrap_or(0);

        loop {
            if let Some(skipped) = advance_past_eviction(chunk_stream, &self.chunk_cache, &mut last)
            {
                debug!(
                    stream_id,
                    skipped,
                    jumped_to = last,
                    "WebSocket tail jumped past evicted ring window"
                );
            }
            tokio::select! {
                message = stream.next() => match message {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(payload))) => {
                        let _ = stream.send(Message::Pong(payload)).await;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(error)) => return Err(ServerError::Handler(Box::new(error))),
                },
                data = chunk_stream.get_with_timeout(
                    &self.chunk_cache,
                    last,
                    Duration::from_secs(30),
                ) => match data {
                    Some((data, _)) => {
                        if let Err(error) = stream.send(Message::Binary(data)).await {
                            return Err(ServerError::Handler(Box::new(error)));
                        }
                        last += 1;
                    }
                    None if !chunk_stream.is_current(&self.chunk_cache) => break,
                    None => {
                        if let Some(latest) = chunk_stream.last(&self.chunk_cache)
                            && latest >= last
                        {
                            debug!(
                                stream_id,
                                from = last,
                                jumped_to = latest,
                                "WebSocket tail caught up after missing sequence"
                            );
                            last = latest;
                        }
                    }
                }
            }
        }

        Ok(())
    }

    fn can_handle(&self, path: &str) -> bool {
        two_segment_path(path).is_some_and(|(_, second)| second == "ws")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use playlists::Options;

    #[test]
    fn zero_alloc_path_matching_handles_slashes() {
        let cache = Arc::new(ChunkCache::new(Options::default()));
        let tail = TailStreamHandler::new(Arc::clone(&cache));
        let ws = TailWebSocketHandler::new(cache);

        assert!(tail.is_streaming("/42/tail"));
        assert!(tail.is_streaming("//42/tail/"));
        assert!(!tail.is_streaming("/42/tail/extra"));
        assert!(!tail.is_streaming("/tail"));

        assert!(ws.can_handle("/42/ws"));
        assert!(ws.can_handle("42/ws/"));
        assert!(!ws.can_handle("/42/ws/extra"));
        assert!(!ws.can_handle("/ws"));
    }

    #[tokio::test]
    async fn slow_viewer_advances_past_evicted_ring_window() {
        let options = Options {
            max_segments: 1,
            max_parts_per_segment: 4,
            ..Options::default()
        };
        let cache = Arc::new(ChunkCache::new(options));
        let handle = cache.resolve_or_create_stream(7).await;
        for seq in 1..=10 {
            cache
                .add_for_handle(handle, seq, Bytes::from(format!("chunk-{seq}")))
                .await
                .unwrap();
        }
        let stream = ChunkStream::resolve(&cache, 7).unwrap();
        let mut next = 1;
        assert_eq!(advance_past_eviction(stream, &cache, &mut next), Some(9));
        assert_eq!(next, 10);
        assert_eq!(advance_past_eviction(stream, &cache, &mut next), None);
    }
}
