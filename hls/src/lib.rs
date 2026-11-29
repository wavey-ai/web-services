use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use flate2::read::GzDecoder;
use http::{
    Method, Request, StatusCode,
    header::{
        ACCEPT_ENCODING, ACCEPT_RANGES, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_RANGE, RANGE, VARY,
    },
};
use playlists::chunk_cache::{ChunkCache, StreamHandle};
use playlists::m3u8_cache::{M3u8Cache, M3u8StreamHandle};
use std::borrow::Cow;
use std::io::Read;
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};
#[cfg(test)]
use tokio::time::timeout;
use tokio::time::{Duration, Instant, sleep, timeout_at};
use tracing::debug;
use web_service::{
    HandlerResponse, HandlerResult, RequestHandler, Router, ServerError, StreamWriter,
    StreamingHandler, WebSocketHandler, WebTransportHandler,
};

pub mod streaming;

const BLOCKING_RELOAD_TIMEOUT: Duration = Duration::from_secs(18);
const BLOCKING_RELOAD_POLL_INTERVAL: Duration = Duration::from_millis(3);
const SEGMENT_AVAILABILITY_TIMEOUT: Duration = Duration::from_secs(3);
const PRIORITY_HEADER: &str = "priority";
const PLAYLIST_PRIORITY: &str = "u=1, i";
const MEDIA_PRIORITY: &str = "u=2";
const LIVE_PLAYLIST_CACHE_CONTROL: &str = "no-cache";
const IMMUTABLE_MEDIA_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
const PLAYLIST_META_CACHE_SHARDS: usize = 16;
const MAX_CACHED_PLAYLISTS_PER_SHARD: usize = 64;

/// One chunk-cache address resolved for a request or subscription lifetime.
///
/// Logical streams retain their generation-safe handle. The fixed variant is
/// only for the legacy callers that deliberately write an unregistered cache
/// lane whose numeric index is also exposed as the stream ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ChunkStream {
    Logical(StreamHandle),
    Fixed(usize),
}

impl ChunkStream {
    pub(crate) fn resolve(cache: &ChunkCache, stream_id: u64) -> Option<Self> {
        if let Some(handle) = cache.resolve_stream(stream_id) {
            return Some(Self::Logical(handle));
        }

        let index = usize::try_from(stream_id).ok()?;
        (index < cache.options.num_playlists).then_some(Self::Fixed(index))
    }

    pub(crate) fn index(self) -> usize {
        match self {
            Self::Logical(handle) => handle.index(),
            Self::Fixed(index) => index,
        }
    }

    pub(crate) fn last(self, cache: &ChunkCache) -> Option<usize> {
        match self {
            Self::Logical(handle) => cache.last_for_handle(handle),
            Self::Fixed(index) => cache.last(index),
        }
    }

    pub(crate) async fn get(self, cache: &ChunkCache, id: usize) -> Option<(Bytes, u64)> {
        match self {
            Self::Logical(handle) => cache.get_for_handle(handle, id).await,
            Self::Fixed(index) => cache.get(index, id).await,
        }
    }

    pub(crate) fn is_current(self, cache: &ChunkCache) -> bool {
        match self {
            Self::Logical(handle) => cache.resolve_stream(handle.stream_id()) == Some(handle),
            Self::Fixed(index) => index < cache.options.num_playlists,
        }
    }

    fn exact_part_notifier(
        self,
        cache: &ChunkCache,
        id: usize,
    ) -> Option<Arc<tokio::sync::Notify>> {
        match self {
            Self::Logical(handle) => cache.exact_part_waiter(handle.stream_id(), id),
            Self::Fixed(index) => cache.update_notifier(index),
        }
    }

    pub(crate) async fn get_with_timeout(
        self,
        cache: &ChunkCache,
        id: usize,
        wait: Duration,
    ) -> Option<(Bytes, u64)> {
        let deadline = Instant::now() + wait;
        loop {
            if let Some(data) = self.get(cache, id).await {
                return Some(data);
            }
            if !self.is_current(cache) {
                return None;
            }

            if let Some(notifier) = self.exact_part_notifier(cache, id) {
                let update = notifier.notified();
                tokio::pin!(update);
                update.as_mut().enable();
                if let Some(data) = self.get(cache, id).await {
                    return Some(data);
                }
                if !self.is_current(cache) {
                    return None;
                }
                timeout_at(deadline, update).await.ok()?;
            } else {
                timeout_at(deadline, sleep(BLOCKING_RELOAD_POLL_INTERVAL))
                    .await
                    .ok()?;
            }
        }
    }
}

enum BlockingPlaylistReload {
    Found(Bytes, u64),
    Status(StatusCode),
}

enum SegmentResponse {
    Found {
        body: Bytes,
        immutable: bool,
    },
    Partial {
        body: Bytes,
        start: usize,
        end: usize,
        total_len: usize,
        immutable: bool,
    },
    RangeNotSatisfiable {
        total_len: usize,
    },
    Status(StatusCode),
}

enum SegmentRead {
    Found {
        parts: Vec<Bytes>,
        total_len: usize,
    },
    TooShort,
    Missing(ChunkStream, usize),
    NotFound,
}

#[derive(Clone)]
struct CachedPlaylistMeta {
    generation: u64,
    version: u64,
    full_hash: u64,
    part_target_seconds: Option<f64>,
    preload_hint: Option<(usize, usize)>,
    plain_bytes: Option<Bytes>,
    delta_plain: Option<(u64, Bytes)>,
}

#[derive(Clone, Copy, Debug)]
struct ByteRangeRequest {
    start: usize,
    end: Option<usize>,
}

/// HLS-specific router implementation
pub struct HlsRouter {
    handlers: Vec<Box<dyn RequestHandler>>,
    streaming_handlers: Vec<Box<dyn StreamingHandler>>,
    webtransport_handler: Option<Box<dyn WebTransportHandler>>,
    websocket_handlers: Vec<Box<dyn WebSocketHandler>>,
}

impl HlsRouter {
    pub fn new() -> Self {
        Self {
            handlers: Vec::new(),
            streaming_handlers: Vec::new(),
            webtransport_handler: None,
            websocket_handlers: Vec::new(),
        }
    }
    pub fn add_handler(mut self, handler: Box<dyn RequestHandler>) -> Self {
        self.handlers.push(handler);
        self
    }
    pub fn add_streaming_handler(mut self, handler: Box<dyn StreamingHandler>) -> Self {
        self.streaming_handlers.push(handler);
        self
    }
    pub fn with_webtransport(mut self, handler: Box<dyn WebTransportHandler>) -> Self {
        self.webtransport_handler = Some(handler);
        self
    }
    pub fn add_websocket_handler(mut self, handler: Box<dyn WebSocketHandler>) -> Self {
        self.websocket_handlers.push(handler);
        self
    }
    pub fn with_websocket_tail(mut self, chunk_cache: Arc<ChunkCache>) -> Self {
        self.websocket_handlers
            .push(Box::new(streaming::TailWebSocketHandler::new(chunk_cache)));
        self
    }
    fn parse_path(path: &str) -> Vec<&str> {
        path.split('/').filter(|s| !s.is_empty()).collect()
    }
}

impl Default for HlsRouter {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Router for HlsRouter {
    async fn route(&self, req: Request<()>) -> HandlerResult<HandlerResponse> {
        if req.method() == Method::OPTIONS {
            return Ok(HandlerResponse {
                status: StatusCode::OK,
                ..Default::default()
            });
        }
        let path_str = req.uri().path().to_string();
        let path_parts = Self::parse_path(&path_str);
        let query_str = req.uri().query().map(str::to_string);
        for handler in &self.handlers {
            if handler.can_handle(&path_str) {
                return handler.handle(req, path_parts, query_str.as_deref()).await;
            }
        }
        Ok(HandlerResponse {
            status: StatusCode::NOT_FOUND,
            ..Default::default()
        })
    }
    fn is_streaming(&self, path: &str) -> bool {
        self.streaming_handlers.iter().any(|h| h.is_streaming(path))
    }
    async fn route_stream(
        &self,
        req: Request<()>,
        writer: Box<dyn StreamWriter>,
    ) -> HandlerResult<()> {
        let path_str = req.uri().path().to_string();
        let parts = Self::parse_path(&path_str);
        for handler in &self.streaming_handlers {
            if handler.is_streaming(&path_str) {
                return handler.handle_stream(req, parts, writer).await;
            }
        }
        Err(ServerError::Config(
            "No streaming handler found for path".into(),
        ))
    }
    fn webtransport_handler(&self) -> Option<&dyn WebTransportHandler> {
        self.webtransport_handler.as_deref()
    }
    fn websocket_handler(&self, path: &str) -> Option<&dyn WebSocketHandler> {
        self.websocket_handlers
            .iter()
            .find(|handler| handler.can_handle(path))
            .map(|handler| handler.as_ref())
    }
}

/// Main HLS handler
pub struct HlsHandler {
    chunk_cache: Arc<ChunkCache>,
    m3u8_cache: Arc<M3u8Cache>,
    playlist_meta_cache: [RwLock<HashMap<u64, CachedPlaylistMeta>>; PLAYLIST_META_CACHE_SHARDS],
}
impl HlsHandler {
    pub fn new(chunk_cache: Arc<ChunkCache>, m3u8_cache: Arc<M3u8Cache>) -> Self {
        Self {
            chunk_cache,
            m3u8_cache,
            playlist_meta_cache: std::array::from_fn(|_| RwLock::new(HashMap::new())),
        }
    }
    fn detect_content_type(file: &str) -> Option<&'static str> {
        if file.ends_with(".m3u8") {
            Some("application/vnd.apple.mpegurl")
        } else if file.ends_with(".mp4") {
            Some("video/mp4")
        } else if file.ends_with(".ts") {
            Some("video/mp2t")
        } else if file.ends_with(".jpeg") {
            Some("image/jpeg")
        } else {
            None
        }
    }

    fn priority_header(value: &'static str) -> (Cow<'static, str>, Cow<'static, str>) {
        (Cow::Borrowed(PRIORITY_HEADER), Cow::Borrowed(value))
    }

    fn cache_control_header(value: &'static str) -> (Cow<'static, str>, Cow<'static, str>) {
        (Cow::Borrowed(CACHE_CONTROL.as_str()), Cow::Borrowed(value))
    }

    fn playlist_meta_shard(&self, stream_id: u64) -> &RwLock<HashMap<u64, CachedPlaylistMeta>> {
        &self.playlist_meta_cache[(stream_id as usize) % PLAYLIST_META_CACHE_SHARDS]
    }

    fn cached_playlist_meta(&self, handle: M3u8StreamHandle) -> Option<CachedPlaylistMeta> {
        let version = self.m3u8_cache.version_for_handle(handle)?;
        let sid = handle.stream_id();
        let generation = handle.generation();
        let shard = self.playlist_meta_shard(sid);

        {
            let guard = shard
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = guard.get(&sid)
                && entry.generation == generation
                && entry.version == version
            {
                return Some(entry.clone());
            }
        }

        let (playlist_gz, full_hash) = self.m3u8_cache.last_for_handle(handle).ok()??;
        let decoded = Self::decompress_gzip_playlist_bytes(&playlist_gz).ok()?;
        let (part_target_seconds, preload_hint) = match std::str::from_utf8(&decoded) {
            Ok(playlist) => (
                parse_part_target_seconds(playlist),
                parse_preload_hint(playlist),
            ),
            Err(_) => (None, None),
        };
        let meta = CachedPlaylistMeta {
            generation,
            version,
            full_hash,
            part_target_seconds,
            preload_hint,
            plain_bytes: Some(Bytes::from(decoded)),
            delta_plain: None,
        };

        let mut guard = shard
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.len() >= MAX_CACHED_PLAYLISTS_PER_SHARD && !guard.contains_key(&sid) {
            guard.retain(|&cached_sid, cached| {
                self.m3u8_cache
                    .resolve_stream(cached_sid)
                    .is_some_and(|resolved| resolved.generation() == cached.generation)
            });
            if guard.len() >= MAX_CACHED_PLAYLISTS_PER_SHARD {
                guard.clear();
            }
        }
        guard.insert(sid, meta.clone());
        Some(meta)
    }

    fn plain_playlist_bytes(
        &self,
        handle: M3u8StreamHandle,
        gzip_bytes: Bytes,
        hash: u64,
    ) -> HandlerResult<Bytes> {
        if let Some(meta) = self.cached_playlist_meta(handle) {
            if meta.full_hash == hash
                && let Some(plain) = meta.plain_bytes
            {
                return Ok(plain);
            }
            if let Some((delta_hash, delta_bytes)) = meta.delta_plain
                && delta_hash == hash
            {
                return Ok(delta_bytes);
            }
            let plain = Self::decompress_gzip_playlist(gzip_bytes)?;
            let sid = handle.stream_id();
            let shard = self.playlist_meta_shard(sid);
            let mut guard = shard
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = guard.get_mut(&sid)
                && entry.generation == meta.generation
                && entry.version == meta.version
                && entry.full_hash != hash
            {
                entry.delta_plain = Some((hash, plain.clone()));
            }
            return Ok(plain);
        }
        Self::decompress_gzip_playlist(gzip_bytes)
    }
    fn extract_id(s: &str) -> Option<usize> {
        let bytes = s.as_bytes();
        if !matches!(bytes.first(), Some(b's' | b'p')) {
            return None;
        }
        let numeric = s[1..]
            .strip_suffix(".mp4")
            .or_else(|| s[1..].strip_suffix(".ts"))?;
        if numeric.is_empty() || !numeric.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        numeric.parse().ok()
    }

    fn request_byte_range(req: &Request<()>) -> Option<ByteRangeRequest> {
        let range = req.headers().get(RANGE)?.to_str().ok()?;
        let spec = range.trim().strip_prefix("bytes=")?;
        if spec.contains(',') {
            return None;
        }
        let (start, _) = spec.split_once('-')?;
        if start.is_empty() {
            return None;
        }
        let (start, end) = spec.split_once('-')?;
        let start = start.parse().ok()?;
        let end = if end.is_empty() {
            None
        } else {
            Some(end.parse().ok()?)
        };
        Some(ByteRangeRequest { start, end })
    }

    fn resolve_chunk_stream(&self, stream_id: u64) -> Option<ChunkStream> {
        ChunkStream::resolve(&self.chunk_cache, stream_id)
    }

    async fn handle_m3u8(
        &self,
        req: &Request<()>,
        id: u64,
        qp: HashMap<&str, &str>,
    ) -> HandlerResult<HandlerResponse> {
        debug!(
            stream_id = id,
            hls_msn = qp.get("_HLS_msn").copied().unwrap_or(""),
            hls_part = qp.get("_HLS_part").copied().unwrap_or(""),
            hls_skip = qp.get("_HLS_skip").copied().unwrap_or(""),
            "LL-HLS playlist request received"
        );
        if qp.contains_key("_HLS_part") && !qp.contains_key("_HLS_msn") {
            debug!(
                stream_id = id,
                "rejecting LL-HLS playlist request with _HLS_part but no _HLS_msn"
            );
            return Ok(HandlerResponse {
                status: StatusCode::BAD_REQUEST,
                ..Default::default()
            });
        }
        let skip = Self::skip_requested(&qp);

        let blocking_request = if let Some(msn) = qp.get("_HLS_msn") {
            let Ok(msn) = msn.parse::<usize>() else {
                debug!(
                    stream_id = id,
                    hls_msn = *msn,
                    "rejecting LL-HLS playlist request with invalid _HLS_msn"
                );
                return Ok(HandlerResponse {
                    status: StatusCode::BAD_REQUEST,
                    ..Default::default()
                });
            };
            let part = match qp.get("_HLS_part") {
                Some(part) => match part.parse::<usize>() {
                    Ok(part) => Some(part),
                    Err(_) => {
                        debug!(
                            stream_id = id,
                            hls_part = *part,
                            "rejecting LL-HLS playlist request with invalid _HLS_part"
                        );
                        return Ok(HandlerResponse {
                            status: StatusCode::BAD_REQUEST,
                            ..Default::default()
                        });
                    }
                },
                None => None,
            };
            Some((msn, part))
        } else {
            None
        };

        let Some(handle) = self.m3u8_cache.resolve_stream(id) else {
            debug!(stream_id = id, skip, "LL-HLS playlist response not found");
            return Ok(HandlerResponse {
                status: StatusCode::NOT_FOUND,
                ..Default::default()
            });
        };

        let data = if let Some((msn, part)) = blocking_request {
            match self.get_m3u8_with_blocking(handle, msn, part, skip).await {
                BlockingPlaylistReload::Found(bytes, hash) => {
                    debug!(
                        stream_id = id,
                        msn,
                        part = part.unwrap_or(0),
                        skip,
                        bytes = bytes.len(),
                        hash,
                        "LL-HLS blocking playlist request resolved"
                    );
                    Some((bytes, hash))
                }
                BlockingPlaylistReload::Status(status) => {
                    debug!(
                        stream_id = id,
                        msn,
                        part = part.unwrap_or(0),
                        skip,
                        status = status.as_u16(),
                        "LL-HLS blocking playlist request returned status"
                    );
                    return Ok(HandlerResponse {
                        status,
                        ..Default::default()
                    });
                }
            }
        } else {
            self.latest_m3u8(handle, skip)
        };

        if let Some((bytes, hash)) = data {
            debug!(
                stream_id = id,
                skip,
                bytes = bytes.len(),
                hash,
                "LL-HLS playlist response ready"
            );
            let gzip = Self::request_accepts_gzip(req) && !req.headers().contains_key(RANGE);
            let body = if gzip {
                bytes
            } else {
                self.plain_playlist_bytes(handle, bytes, hash)?
            };
            let mut headers = vec![
                (Cow::Borrowed(ACCEPT_RANGES.as_str()), Cow::Borrowed("none")),
                (
                    Cow::Borrowed(VARY.as_str()),
                    Cow::Borrowed("accept-encoding"),
                ),
                Self::cache_control_header(LIVE_PLAYLIST_CACHE_CONTROL),
                Self::priority_header(PLAYLIST_PRIORITY),
            ];
            if gzip {
                headers.push(("content-encoding".into(), "gzip".into()));
            }
            Ok(HandlerResponse {
                status: StatusCode::OK,
                body: Some(body),
                content_type: Some("application/vnd.apple.mpegurl".into()),
                headers,
                etag: Some(hash),
            })
        } else {
            debug!(stream_id = id, skip, "LL-HLS playlist response not found");
            Ok(HandlerResponse {
                status: StatusCode::NOT_FOUND,
                ..Default::default()
            })
        }
    }

    fn request_accepts_gzip(req: &Request<()>) -> bool {
        let Some(value) = req
            .headers()
            .get(ACCEPT_ENCODING)
            .and_then(|value| value.to_str().ok())
        else {
            return false;
        };

        let mut wildcard_accepts = false;
        for encoding in value.split(',') {
            let mut parts = encoding.split(';').map(str::trim);
            let Some(coding) = parts.next().filter(|coding| !coding.is_empty()) else {
                continue;
            };
            let q = parts
                .find_map(|part| {
                    let (name, value) = part.split_once('=')?;
                    name.trim()
                        .eq_ignore_ascii_case("q")
                        .then(|| value.trim().parse::<f32>().ok())
                        .flatten()
                })
                .unwrap_or(1.0);

            if coding.eq_ignore_ascii_case("gzip") {
                return q > 0.0;
            }
            if coding == "*" {
                wildcard_accepts = q > 0.0;
            }
        }

        wildcard_accepts
    }

    fn decompress_gzip_playlist_bytes(bytes: &[u8]) -> std::io::Result<Vec<u8>> {
        let mut decoder = GzDecoder::new(bytes);
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded)?;
        Ok(decoded)
    }

    fn decompress_gzip_playlist(bytes: Bytes) -> HandlerResult<Bytes> {
        let decoded = Self::decompress_gzip_playlist_bytes(bytes.as_ref()).map_err(|error| {
            ServerError::Config(format!("failed to decompress playlist: {error}"))
        })?;
        Ok(Bytes::from(decoded))
    }

    fn skip_requested(qp: &HashMap<&str, &str>) -> bool {
        matches!(qp.get("_HLS_skip"), Some(&"YES" | &"v2"))
    }

    fn latest_m3u8(&self, handle: M3u8StreamHandle, skip: bool) -> Option<(Bytes, u64)> {
        let sid = handle.stream_id();
        if skip {
            match self.m3u8_cache.last_delta_for_handle(handle) {
                Ok(Some(delta)) => {
                    debug!(
                        stream_id = sid,
                        bytes = delta.0.len(),
                        hash = delta.1,
                        "serving latest LL-HLS delta playlist"
                    );
                    return Some(delta);
                }
                Ok(None) => {
                    debug!(
                        stream_id = sid,
                        "latest LL-HLS delta unavailable; falling back to full playlist"
                    );
                }
                Err(error) => {
                    debug!(
                        stream_id = sid,
                        %error,
                        "failed to produce LL-HLS delta playlist"
                    );
                }
            }
        }
        self.m3u8_cache.last_for_handle(handle).unwrap_or(None)
    }

    fn blocking_request_is_behind_latest(
        &self,
        handle: M3u8StreamHandle,
        msn: usize,
        part: Option<usize>,
    ) -> bool {
        let Some(position) = self.m3u8_cache.position_for_handle(handle) else {
            return false;
        };
        let (last_msn, last_part) = (position.segment_id, position.part_idx);
        msn < last_msn || (msn == last_msn && part.unwrap_or(0) <= last_part)
    }

    fn blocking_request_is_too_far_ahead(
        &self,
        handle: M3u8StreamHandle,
        msn: usize,
        part: Option<usize>,
    ) -> bool {
        let Some(position) = self.m3u8_cache.position_for_handle(handle) else {
            return false;
        };
        let (last_msn, last_part) = (position.segment_id, position.part_idx);
        if msn > last_msn.saturating_add(2) {
            return true;
        }
        let Some(part) = part else {
            return false;
        };
        let advance_part_limit = self.advance_part_limit(handle).unwrap_or(3);
        part > last_part.saturating_add(advance_part_limit)
    }

    fn advance_part_limit(&self, handle: M3u8StreamHandle) -> Option<usize> {
        let part_target = self.cached_playlist_meta(handle)?.part_target_seconds?;
        if part_target < 1.0 {
            Some((3.0 / part_target).ceil().max(1.0) as usize)
        } else {
            Some(3)
        }
    }

    fn preload_hint_start(&self, handle: M3u8StreamHandle, segment_id: usize) -> Option<usize> {
        let (hint_segment_id, hint_start) = self.cached_playlist_meta(handle)?.preload_hint?;
        (hint_segment_id == segment_id).then_some(hint_start)
    }

    fn get_m3u8_snapshot(
        &self,
        handle: M3u8StreamHandle,
        msn: usize,
        part: usize,
        skip: bool,
    ) -> Option<(Bytes, u64)> {
        if skip {
            match self.m3u8_cache.get_delta_for_handle(handle, msn, part) {
                Ok(Some(delta)) => return Some(delta),
                Ok(None) => {}
                Err(error) => {
                    debug!(
                        stream_id = handle.stream_id(),
                        msn,
                        part,
                        %error,
                        "failed to produce LL-HLS delta playlist snapshot"
                    );
                }
            }
        }

        match self.m3u8_cache.get_for_handle(handle, msn, part) {
            Ok(Some(d)) => Some(d),
            Ok(None) => None,
            Err(error) => {
                debug!(
                    stream_id = handle.stream_id(),
                    msn,
                    part,
                    %error,
                    "failed to read LL-HLS playlist snapshot"
                );
                None
            }
        }
    }

    async fn get_m3u8_with_blocking(
        &self,
        handle: M3u8StreamHandle,
        msn: usize,
        part: Option<usize>,
        skip: bool,
    ) -> BlockingPlaylistReload {
        let sid = handle.stream_id();
        if self.blocking_request_is_too_far_ahead(handle, msn, part) {
            debug!(
                stream_id = sid,
                msn,
                part = part.unwrap_or(0),
                skip,
                "rejecting LL-HLS blocking playlist request beyond advance MSN limit"
            );
            return BlockingPlaylistReload::Status(StatusCode::BAD_REQUEST);
        }

        if self.blocking_request_is_behind_latest(handle, msn, part) {
            debug!(
                stream_id = sid,
                msn,
                part = part.unwrap_or(0),
                skip,
                "LL-HLS blocking playlist request is behind latest cache"
            );
            return self
                .latest_m3u8(handle, skip)
                .map(|(bytes, hash)| BlockingPlaylistReload::Found(bytes, hash))
                .unwrap_or(BlockingPlaylistReload::Status(StatusCode::NOT_FOUND));
        }

        let Some(notifier) = self.m3u8_cache.update_notifier_for_handle(handle) else {
            return BlockingPlaylistReload::Status(StatusCode::NOT_FOUND);
        };
        let requested_part = part.unwrap_or(0);
        let deadline = Instant::now() + BLOCKING_RELOAD_TIMEOUT;
        loop {
            let notified = notifier.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some((bytes, hash)) = self.get_m3u8_snapshot(handle, msn, requested_part, skip) {
                return BlockingPlaylistReload::Found(bytes, hash);
            }
            if part.is_some()
                && let Some(next_msn) = msn.checked_add(1)
                && let Some((bytes, hash)) = self.get_m3u8_snapshot(handle, next_msn, 0, skip)
            {
                return BlockingPlaylistReload::Found(bytes, hash);
            }
            if self.blocking_request_is_behind_latest(handle, msn, part) {
                debug!(
                    stream_id = sid,
                    msn,
                    part = part.unwrap_or(0),
                    "LL-HLS blocking playlist request fell behind cache; serving latest playlist"
                );
                return self
                    .latest_m3u8(handle, skip)
                    .map(|(bytes, hash)| BlockingPlaylistReload::Found(bytes, hash))
                    .unwrap_or(BlockingPlaylistReload::Status(StatusCode::NOT_FOUND));
            }
            if self.m3u8_cache.resolve_stream(sid) != Some(handle) {
                return BlockingPlaylistReload::Status(StatusCode::NOT_FOUND);
            }
            if timeout_at(deadline, notified).await.is_err() {
                debug!(
                    stream_id = sid,
                    msn,
                    part = part.unwrap_or(0),
                    "LL-HLS blocking playlist request timed out"
                );
                return BlockingPlaylistReload::Status(StatusCode::SERVICE_UNAVAILABLE);
            }
        }
    }

    async fn read_segment(
        &self,
        playlist: M3u8StreamHandle,
        segment_id: usize,
        minimum_length: Option<usize>,
    ) -> SegmentRead {
        let Some((start, end)) = self
            .m3u8_cache
            .get_idxs_for_handle(playlist, segment_id)
            .ok()
            .flatten()
        else {
            return SegmentRead::NotFound;
        };
        let Some(stream) = self.resolve_chunk_stream(playlist.stream_id()) else {
            return SegmentRead::NotFound;
        };
        let mut parts = Vec::with_capacity(end.saturating_sub(start));
        let mut total_len: usize = 0;
        for part_id in start..end {
            let Some((part, _hash)) = stream.get(&self.chunk_cache, part_id).await else {
                return if stream.is_current(&self.chunk_cache) {
                    SegmentRead::Missing(stream, part_id)
                } else {
                    SegmentRead::NotFound
                };
            };
            total_len = total_len.saturating_add(part.len());
            parts.push(part);
        }
        if !stream.is_current(&self.chunk_cache)
            || self.m3u8_cache.resolve_stream(playlist.stream_id()) != Some(playlist)
        {
            return SegmentRead::NotFound;
        }
        if total_len == 0 {
            return SegmentRead::NotFound;
        }
        if minimum_length.is_some_and(|minimum| total_len <= minimum) {
            return SegmentRead::TooShort;
        }
        SegmentRead::Found { parts, total_len }
    }

    fn segment_response_is_immutable(
        &self,
        playlist: M3u8StreamHandle,
        segment_id: usize,
        byte_range: Option<ByteRangeRequest>,
    ) -> bool {
        if byte_range.is_some_and(|range| range.end.is_some()) {
            return true;
        }
        self.m3u8_cache
            .position_for_handle(playlist)
            .is_some_and(|position| segment_id < position.segment_id)
    }

    fn materialize_segment_response(
        &self,
        playlist: M3u8StreamHandle,
        segment_id: usize,
        parts: Vec<Bytes>,
        total_len: usize,
        byte_range: Option<ByteRangeRequest>,
    ) -> SegmentResponse {
        let immutable = self.segment_response_is_immutable(playlist, segment_id, byte_range);
        if let Some(range) = byte_range {
            if total_len == 0
                || range.start >= total_len
                || range.end.is_some_and(|end| end < range.start)
            {
                return SegmentResponse::RangeNotSatisfiable { total_len };
            }
            let slice_start = range.start;
            let slice_end = range
                .end
                .map_or(total_len - 1, |end| end.min(total_len - 1));
            let slice_end_excl = slice_end + 1;
            let slice_len = slice_end_excl - slice_start;

            let mut offset = 0usize;
            for part in &parts {
                let part_start = offset;
                let part_end = offset + part.len();
                if part_start <= slice_start && slice_end_excl <= part_end {
                    let body = part.slice((slice_start - part_start)..(slice_end_excl - part_start));
                    return SegmentResponse::Partial {
                        body,
                        start: slice_start,
                        end: slice_end,
                        total_len,
                        immutable,
                    };
                }
                offset = part_end;
                if part_start >= slice_end_excl {
                    break;
                }
            }

            let mut bytes = BytesMut::with_capacity(slice_len);
            let mut offset = 0usize;
            for part in parts {
                let part_start = offset;
                let part_end = offset + part.len();
                if part_end > slice_start && part_start < slice_end_excl {
                    let copy_start = slice_start.saturating_sub(part_start);
                    let copy_end = slice_end_excl.min(part_end) - part_start;
                    bytes.extend_from_slice(&part[copy_start..copy_end]);
                }
                offset = part_end;
                if offset >= slice_end_excl {
                    break;
                }
            }
            return SegmentResponse::Partial {
                body: bytes.freeze(),
                start: slice_start,
                end: slice_end,
                total_len,
                immutable,
            };
        }

        if parts.len() == 1 {
            return SegmentResponse::Found {
                body: parts.into_iter().next().unwrap(),
                immutable,
            };
        }

        let mut bytes = BytesMut::with_capacity(total_len);
        for part in parts {
            bytes.extend_from_slice(&part);
        }
        SegmentResponse::Found {
            body: bytes.freeze(),
            immutable,
        }
    }

    fn segment_is_advertised(&self, playlist: M3u8StreamHandle, segment_id: usize) -> bool {
        self.m3u8_cache
            .get_idxs_for_handle(playlist, segment_id)
            .ok()
            .flatten()
            .is_some()
    }

    async fn wait_for_segment(
        &self,
        playlist: M3u8StreamHandle,
        segment_id: usize,
        byte_range: Option<ByteRangeRequest>,
        minimum_length: Option<usize>,
        allow_missing_range: bool,
        wait: Duration,
    ) -> SegmentResponse {
        let Some(playlist_notifier) = self.m3u8_cache.update_notifier_for_handle(playlist) else {
            return SegmentResponse::Status(StatusCode::NOT_FOUND);
        };
        let deadline = Instant::now() + wait;

        loop {
            let playlist_update = playlist_notifier.notified();
            tokio::pin!(playlist_update);
            playlist_update.as_mut().enable();

            match self.read_segment(playlist, segment_id, minimum_length).await {
                SegmentRead::Found { parts, total_len } => {
                    return self.materialize_segment_response(
                        playlist, segment_id, parts, total_len, byte_range,
                    );
                }
                SegmentRead::TooShort => {}
                SegmentRead::Missing(stream, part_id) => {
                    if let Some(part_notifier) =
                        stream.exact_part_notifier(&self.chunk_cache, part_id)
                    {
                        let part_update = part_notifier.notified();
                        tokio::pin!(part_update);
                        part_update.as_mut().enable();
                        if stream.get(&self.chunk_cache, part_id).await.is_some() {
                            continue;
                        }
                        if !stream.is_current(&self.chunk_cache) {
                            return SegmentResponse::Status(StatusCode::NOT_FOUND);
                        }
                        let woke = tokio::select! {
                            result = timeout_at(deadline, playlist_update) => result.is_ok(),
                            result = timeout_at(deadline, part_update) => result.is_ok(),
                        };
                        if woke {
                            continue;
                        }
                        return SegmentResponse::Status(StatusCode::SERVICE_UNAVAILABLE);
                    }

                    let woke = tokio::select! {
                        result = timeout_at(deadline, playlist_update) => result.is_ok(),
                        result = timeout_at(deadline, sleep(BLOCKING_RELOAD_POLL_INTERVAL)) => {
                            result.is_ok()
                        }
                    };
                    if woke {
                        continue;
                    }
                    return SegmentResponse::Status(StatusCode::SERVICE_UNAVAILABLE);
                }
                SegmentRead::NotFound if !allow_missing_range => {
                    return SegmentResponse::Status(StatusCode::NOT_FOUND);
                }
                SegmentRead::NotFound => {
                    if self.m3u8_cache.resolve_stream(playlist.stream_id()) != Some(playlist) {
                        return SegmentResponse::Status(StatusCode::NOT_FOUND);
                    }
                }
            }

            if timeout_at(deadline, playlist_update).await.is_err() {
                return SegmentResponse::Status(StatusCode::SERVICE_UNAVAILABLE);
            }
        }
    }

    async fn get_segment_for_request(
        &self,
        req: &Request<()>,
        sid: u64,
        segment_id: usize,
    ) -> SegmentResponse {
        let Some(playlist) = self.m3u8_cache.resolve_stream(sid) else {
            return SegmentResponse::Status(StatusCode::NOT_FOUND);
        };
        let byte_range = Self::request_byte_range(req);
        let blocking_start = byte_range.and_then(|range| {
            let hint_start = self.preload_hint_start(playlist, segment_id)?;
            let overlaps_hint =
                range.start >= hint_start || range.end.is_none_or(|end| end >= hint_start);
            overlaps_hint.then_some(range.start.max(hint_start))
        });

        let Some(blocking_start) = blocking_start else {
            match self.read_segment(playlist, segment_id, None).await {
                SegmentRead::Found { parts, total_len } => {
                    return self.materialize_segment_response(
                        playlist, segment_id, parts, total_len, byte_range,
                    );
                }
                SegmentRead::NotFound => {
                    return SegmentResponse::Status(StatusCode::NOT_FOUND);
                }
                SegmentRead::TooShort | SegmentRead::Missing(_, _) => {}
            }
            if !self.segment_is_advertised(playlist, segment_id) {
                return SegmentResponse::Status(StatusCode::NOT_FOUND);
            }

            debug!(
                stream_id = sid,
                segment_id, "LL-HLS advertised segment request is waiting for complete part bytes"
            );

            let result = self
                .wait_for_segment(
                    playlist,
                    segment_id,
                    byte_range,
                    None,
                    false,
                    SEGMENT_AVAILABILITY_TIMEOUT,
                )
                .await;
            if matches!(
                result,
                SegmentResponse::Status(StatusCode::SERVICE_UNAVAILABLE)
            ) {
                debug!(
                    stream_id = sid,
                    segment_id, "LL-HLS advertised segment request timed out"
                );
            }
            return result;
        };

        debug!(
            stream_id = sid,
            segment_id,
            range_start = byte_range.map(|range| range.start).unwrap_or_default(),
            blocking_start,
            "LL-HLS segment preload range request is waiting for complete part bytes"
        );

        let result = self
            .wait_for_segment(
                playlist,
                segment_id,
                byte_range,
                Some(blocking_start),
                true,
                BLOCKING_RELOAD_TIMEOUT,
            )
            .await;
        if matches!(
            result,
            SegmentResponse::Status(StatusCode::SERVICE_UNAVAILABLE)
        ) {
            debug!(
                stream_id = sid,
                segment_id,
                range_start = byte_range.map(|range| range.start).unwrap_or_default(),
                blocking_start,
                "LL-HLS segment preload range request timed out"
            );
        }
        result
    }
}
#[async_trait]
impl RequestHandler for HlsHandler {
    async fn handle(
        &self,
        req: Request<()>,
        parts: Vec<&str>,
        query: Option<&str>,
    ) -> HandlerResult<HandlerResponse> {
        if req.method() != Method::GET && req.method() != Method::HEAD {
            return Ok(HandlerResponse {
                status: StatusCode::METHOD_NOT_ALLOWED,
                ..Default::default()
            });
        }
        let qp: HashMap<&str, &str> = query
            .map(|q| q.split('&').filter_map(|p| p.split_once('=')).collect())
            .unwrap_or_default();
        match parts.as_slice() {
            ["up"] => Ok(HandlerResponse {
                status: StatusCode::OK,
                body: Some(Bytes::from("OK")),
                content_type: Some("text/plain".into()),
                ..Default::default()
            }),
            ["play"] => {
                let html = include_str!("../public/index.html");
                Ok(HandlerResponse {
                    status: StatusCode::OK,
                    body: Some(Bytes::from(html)),
                    content_type: Some("text/html".into()),
                    ..Default::default()
                })
            }
            ["hls.min.js"] => {
                let js = include_str!("../public/hls.min.js");
                Ok(HandlerResponse {
                    status: StatusCode::OK,
                    body: Some(Bytes::from(js)),
                    content_type: Some("text/javascript".into()),
                    ..Default::default()
                })
            }
            [sid, file] => {
                let sid = sid
                    .parse::<u64>()
                    .map_err(|_| ServerError::Config("Invalid stream ID".into()))?;
                if file == &"stream.m3u8" {
                    self.handle_m3u8(&req, sid, qp).await
                } else if file == &"init.mp4" {
                    if let Ok(data) = self.m3u8_cache.get_init(sid) {
                        Ok(HandlerResponse {
                            status: StatusCode::OK,
                            body: Some(data),
                            content_type: Some("video/mp4".into()),
                            headers: vec![
                                Self::cache_control_header(IMMUTABLE_MEDIA_CACHE_CONTROL),
                                Self::priority_header(MEDIA_PRIORITY),
                            ],
                            ..Default::default()
                        })
                    } else {
                        Ok(HandlerResponse {
                            status: StatusCode::NOT_FOUND,
                            ..Default::default()
                        })
                    }
                } else if file.starts_with('s') {
                    if let Some(id) = Self::extract_id(file) {
                        match self.get_segment_for_request(&req, sid, id).await {
                            SegmentResponse::Found { body, immutable } => {
                                let cache_control = if immutable {
                                    IMMUTABLE_MEDIA_CACHE_CONTROL
                                } else {
                                    LIVE_PLAYLIST_CACHE_CONTROL
                                };
                                Ok(HandlerResponse {
                                    status: StatusCode::OK,
                                    body: Some(body),
                                    content_type: Self::detect_content_type(file).map(Into::into),
                                    headers: vec![
                                        Self::cache_control_header(cache_control),
                                        Self::priority_header(MEDIA_PRIORITY),
                                    ],
                                    ..Default::default()
                                })
                            }
                            SegmentResponse::Partial {
                                body,
                                start,
                                end,
                                total_len,
                                immutable,
                            } => {
                                let cache_control = if immutable {
                                    IMMUTABLE_MEDIA_CACHE_CONTROL
                                } else {
                                    LIVE_PLAYLIST_CACHE_CONTROL
                                };
                                Ok(HandlerResponse {
                                    status: StatusCode::PARTIAL_CONTENT,
                                    headers: vec![
                                        (
                                            Cow::Borrowed(ACCEPT_RANGES.as_str()),
                                            Cow::Borrowed("bytes"),
                                        ),
                                        (
                                            Cow::Borrowed(CONTENT_RANGE.as_str()),
                                            Cow::Owned(format!("bytes {start}-{end}/{total_len}")),
                                        ),
                                        (
                                            Cow::Borrowed(CONTENT_LENGTH.as_str()),
                                            Cow::Owned(body.len().to_string()),
                                        ),
                                        Self::cache_control_header(cache_control),
                                        Self::priority_header(MEDIA_PRIORITY),
                                    ],
                                    body: Some(body),
                                    content_type: Self::detect_content_type(file).map(Into::into),
                                    ..Default::default()
                                })
                            }
                            SegmentResponse::RangeNotSatisfiable { total_len } => {
                                Ok(HandlerResponse {
                                    status: StatusCode::RANGE_NOT_SATISFIABLE,
                                    body: Some(Bytes::new()),
                                    headers: vec![
                                        (
                                            Cow::Borrowed(ACCEPT_RANGES.as_str()),
                                            Cow::Borrowed("bytes"),
                                        ),
                                        (
                                            Cow::Borrowed(CONTENT_RANGE.as_str()),
                                            Cow::Owned(format!("bytes */{total_len}")),
                                        ),
                                        (
                                            Cow::Borrowed(CONTENT_LENGTH.as_str()),
                                            Cow::Borrowed("0"),
                                        ),
                                    ],
                                    ..Default::default()
                                })
                            }
                            SegmentResponse::Status(status) => Ok(HandlerResponse {
                                status,
                                ..Default::default()
                            }),
                        }
                    } else {
                        Ok(HandlerResponse {
                            status: StatusCode::NOT_FOUND,
                            ..Default::default()
                        })
                    }
                } else if file.starts_with('p') {
                    if let Some(id) = Self::extract_id(file) {
                        if let Some(stream) = self.resolve_chunk_stream(sid) {
                            if let Some(d) = stream.get(&self.chunk_cache, id).await {
                                Ok(HandlerResponse {
                                    status: StatusCode::OK,
                                    body: Some(d.0),
                                    content_type: Self::detect_content_type(file).map(Into::into),
                                    headers: vec![
                                        Self::cache_control_header(IMMUTABLE_MEDIA_CACHE_CONTROL),
                                        Self::priority_header(MEDIA_PRIORITY),
                                    ],
                                    etag: Some(d.1),
                                })
                            } else {
                                Ok(HandlerResponse {
                                    status: StatusCode::NOT_FOUND,
                                    ..Default::default()
                                })
                            }
                        } else {
                            Ok(HandlerResponse {
                                status: StatusCode::NOT_FOUND,
                                ..Default::default()
                            })
                        }
                    } else {
                        Ok(HandlerResponse {
                            status: StatusCode::NOT_FOUND,
                            ..Default::default()
                        })
                    }
                } else {
                    Ok(HandlerResponse {
                        status: StatusCode::NOT_FOUND,
                        ..Default::default()
                    })
                }
            }
            _ => Ok(HandlerResponse {
                status: StatusCode::NOT_FOUND,
                ..Default::default()
            }),
        }
    }
    fn can_handle(&self, _path: &str) -> bool {
        true
    }
}

fn parse_part_target_seconds(playlist: &str) -> Option<f64> {
    playlist.lines().find_map(|line| {
        let attrs = line.strip_prefix("#EXT-X-PART-INF:")?;
        parse_attribute_value(attrs, "PART-TARGET")
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value > 0.0)
    })
}

fn parse_preload_hint(playlist: &str) -> Option<(usize, usize)> {
    playlist.lines().find_map(|line| {
        let attrs = line.strip_prefix("#EXT-X-PRELOAD-HINT:")?;
        if parse_attribute_value(attrs, "TYPE")? != "PART" {
            return None;
        }
        let uri = parse_attribute_value(attrs, "URI")?;
        let segment_id = uri
            .strip_prefix('s')?
            .strip_suffix(".mp4")?
            .parse::<usize>()
            .ok()?;
        let start = parse_attribute_value(attrs, "BYTERANGE-START")?
            .parse::<usize>()
            .ok()?;
        Some((segment_id, start))
    })
}

fn parse_attribute_value<'a>(attributes: &'a str, name: &str) -> Option<&'a str> {
    attributes.split(',').find_map(|attribute| {
        let (attribute_name, value) = attribute.split_once('=')?;
        (attribute_name == name).then_some(value.trim_matches('"'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use http::header::CONTENT_ENCODING;
    use playlists::{
        Options, chunk_cache::ChunkCache, m3u8_cache::M3u8Cache, m3u8_manifest::M3u8Manifest,
    };
    use std::io::Read;

    fn response_header<'a>(response: &'a HandlerResponse, name: &str) -> Option<&'a str> {
        response.headers.iter().find_map(|(candidate, value)| {
            candidate
                .eq_ignore_ascii_case(name)
                .then_some(value.as_ref())
        })
    }

    #[test]
    fn media_id_parser_accepts_only_canonical_names() {
        assert_eq!(HlsHandler::extract_id("p12.mp4"), Some(12));
        assert_eq!(HlsHandler::extract_id("s3.ts"), Some(3));
        assert_eq!(HlsHandler::extract_id("p0.ts"), Some(0));
        assert_eq!(HlsHandler::extract_id("x12.mp4"), None);
        assert_eq!(HlsHandler::extract_id("p.mp4"), None);
        assert_eq!(HlsHandler::extract_id("p12.json"), None);
        assert_eq!(HlsHandler::extract_id("p12x.mp4"), None);
        assert_eq!(HlsHandler::extract_id("p184467440737095516160.mp4"), None);
    }

    fn decompress_body(response: &HandlerResponse) -> String {
        let body = response.body.as_ref().expect("response body");
        if response_header(response, CONTENT_ENCODING.as_str())
            .is_some_and(|value| value.eq_ignore_ascii_case("gzip"))
        {
            let mut decoder = GzDecoder::new(body.as_ref());
            let mut decoded = String::new();
            decoder.read_to_string(&mut decoded).unwrap();
            decoded
        } else {
            String::from_utf8(body.to_vec()).expect("playlist utf8")
        }
    }

    fn generated_ll_playlist(options: Options) -> (Bytes, usize, usize, usize) {
        let mut manifest = M3u8Manifest::new(options);
        let mut latest = None;
        for _ in 0..12 {
            latest = Some(manifest.add_part(1000, true));
        }
        let (playlist, segment_id, seq, idx, _) = latest.unwrap();
        (playlist, segment_id, seq, idx)
    }

    fn handler_with_cached_playlist(options: Options) -> (HlsHandler, String) {
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let playlist = M3u8Manifest::new(options).m3u8();
        let playlist_text = String::from_utf8(playlist.to_vec()).expect("playlist utf8");
        m3u8_cache.add(1, 1, 0, 0, playlist).unwrap();
        (HlsHandler::new(chunk_cache, m3u8_cache), playlist_text)
    }

    #[tokio::test]
    async fn playlist_range_request_serves_identity_full_playlist() {
        let (handler, expected_playlist) = handler_with_cached_playlist(Options::default());

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8")
                    .header(RANGE, "bytes=0-1445")
                    .header(ACCEPT_ENCODING, "identity")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                None,
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            response_header(&response, ACCEPT_RANGES.as_str()),
            Some("none")
        );
        assert_eq!(
            response_header(&response, PRIORITY_HEADER),
            Some(PLAYLIST_PRIORITY)
        );
        assert!(response_header(&response, CONTENT_ENCODING.as_str()).is_none());
        assert_eq!(decompress_body(&response), expected_playlist);
    }

    #[tokio::test]
    async fn playlist_gzip_request_serves_gzip_full_playlist() {
        let (handler, expected_playlist) = handler_with_cached_playlist(Options::default());

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8")
                    .header(ACCEPT_ENCODING, "gzip, identity;q=0.5")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                None,
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            response_header(&response, ACCEPT_RANGES.as_str()),
            Some("none")
        );
        assert_eq!(
            response_header(&response, PRIORITY_HEADER),
            Some(PLAYLIST_PRIORITY)
        );
        assert_eq!(
            response_header(&response, CONTENT_ENCODING.as_str()),
            Some("gzip")
        );
        assert_eq!(decompress_body(&response), expected_playlist);
    }

    #[tokio::test]
    async fn stale_blocking_playlist_reload_serves_latest_playlist() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        m3u8_cache
            .add(1, 137, 0, 0, Bytes::from_static(b"latest-playlist"))
            .unwrap();
        m3u8_cache
            .add(1, 137, 1, 1, Bytes::from_static(b"newer-playlist"))
            .unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_msn=137&_HLS_part=0&_HLS_skip=YES")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_msn=137&_HLS_part=0&_HLS_skip=YES"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            response.content_type.as_deref(),
            Some("application/vnd.apple.mpegurl")
        );
    }

    #[tokio::test]
    async fn skip_directive_returns_delta_playlist_when_advertised() {
        let options = Options {
            max_segments: 10,
            segment_min_ms: 1000,
            target_duration_ms: 1000,
            part_target_ms: 1000,
            ..Options::default()
        };
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let (playlist, segment_id, seq, idx) = generated_ll_playlist(options);
        m3u8_cache.add(1, segment_id, seq, idx, playlist).unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_skip=YES")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_skip=YES"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            response.content_type.as_deref(),
            Some("application/vnd.apple.mpegurl")
        );
        let playlist = decompress_body(&response);
        assert!(playlist.contains("CAN-SKIP-UNTIL=6.00000"));
        assert!(playlist.contains("#EXT-X-SKIP:SKIPPED-SEGMENTS="));
        assert_eq!(playlist.matches("#EXT-X-SKIP:").count(), 1);
    }

    #[tokio::test]
    async fn skip_directive_is_ignored_when_not_advertised() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let playlist = M3u8Manifest::new(options).m3u8();
        m3u8_cache.add(1, 1, 0, 0, playlist).unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_skip=YES")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_skip=YES"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        let playlist = decompress_body(&response);
        assert!(!playlist.contains("#EXT-X-SKIP:"));
        assert!(!playlist.contains("CAN-SKIP-UNTIL"));
    }

    #[tokio::test]
    async fn stale_blocking_reload_with_skip_returns_delta_playlist() {
        let options = Options {
            max_segments: 10,
            segment_min_ms: 1000,
            target_duration_ms: 1000,
            part_target_ms: 1000,
            ..Options::default()
        };
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let (playlist, segment_id, seq, idx) = generated_ll_playlist(options);
        m3u8_cache.add(1, segment_id, seq, idx, playlist).unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_msn=1&_HLS_part=0&_HLS_skip=YES")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_msn=1&_HLS_part=0&_HLS_skip=YES"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        let playlist = decompress_body(&response);
        assert!(playlist.contains("#EXT-X-SKIP:SKIPPED-SEGMENTS="));
    }

    #[tokio::test]
    async fn stale_old_blocking_playlist_reload_serves_latest_playlist() {
        let options = Options {
            max_segments: 1,
            max_parts_per_segment: 2,
            ..Options::default()
        };
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        m3u8_cache
            .add(1, 12, 0, 0, Bytes::from_static(b"old-playlist"))
            .unwrap();
        m3u8_cache
            .add(1, 14, 0, 0, Bytes::from_static(b"latest-playlist"))
            .unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_msn=12&_HLS_part=0&_HLS_skip=YES")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_msn=12&_HLS_part=0&_HLS_skip=YES"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
    }

    #[tokio::test]
    async fn part_directive_without_msn_returns_bad_request() {
        let options = Options::default();
        let handler = HlsHandler::new(
            Arc::new(ChunkCache::new(options)),
            Arc::new(M3u8Cache::new(options)),
        );

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_part=0")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_part=0"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn future_blocking_playlist_reload_waits_for_snapshot() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let writer_cache = Arc::clone(&m3u8_cache);
        m3u8_cache
            .add(1, 137, 0, 0, Bytes::from_static(b"latest-playlist"))
            .unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response_fut = handler.handle(
            Request::builder()
                .uri("/1/stream.m3u8?_HLS_msn=139&_HLS_part=0")
                .body(())
                .unwrap(),
            vec!["1", "stream.m3u8"],
            Some("_HLS_msn=139&_HLS_part=0"),
        );
        let publish_fut = async move {
            sleep(Duration::from_millis(10)).await;
            writer_cache
                .add(1, 139, 0, 0, Bytes::from_static(b"future-playlist"))
                .unwrap();
        };

        let (response, _) = tokio::join!(response_fut, publish_fut);
        let response = response.unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_ne!(response.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn future_blocking_playlist_reload_rejects_msn_more_than_two_ahead() {
        let options = Options::default();
        let handler = HlsHandler::new(
            Arc::new(ChunkCache::new(options)),
            Arc::new(M3u8Cache::new(options)),
        );
        handler
            .m3u8_cache
            .add(1, 137, 0, 0, Bytes::from_static(b"latest-playlist"))
            .unwrap();

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_msn=140&_HLS_part=0")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_msn=140&_HLS_part=0"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn blocking_playlist_reload_rejects_part_beyond_advance_limit() {
        let options = Options::default();
        let handler = HlsHandler::new(
            Arc::new(ChunkCache::new(options)),
            Arc::new(M3u8Cache::new(options)),
        );
        handler
            .m3u8_cache
            .add(
                1,
                9,
                1,
                1,
                Bytes::from_static(b"#EXTM3U\n#EXT-X-PART-INF:PART-TARGET=0.05000\n"),
            )
            .unwrap();

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_msn=9&_HLS_part=70")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_msn=9&_HLS_part=70"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn blocking_playlist_reload_waits_for_high_part_index_snapshot() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let writer_cache = Arc::clone(&m3u8_cache);
        m3u8_cache
            .add(1, 9, 49, 49, Bytes::from_static(b"part-49-playlist"))
            .unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response_fut = handler.handle(
            Request::builder()
                .uri("/1/stream.m3u8?_HLS_msn=9&_HLS_part=50")
                .body(())
                .unwrap(),
            vec!["1", "stream.m3u8"],
            Some("_HLS_msn=9&_HLS_part=50"),
        );
        let publish_fut = async move {
            sleep(Duration::from_millis(10)).await;
            writer_cache
                .add(1, 9, 50, 50, Bytes::from_static(b"part-50-playlist"))
                .unwrap();
        };

        let (response, _) = timeout(Duration::from_secs(1), async {
            tokio::join!(response_fut, publish_fut)
        })
        .await
        .expect("blocking reload resolved before server timeout");
        let response = response.unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_ne!(response.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn blocking_playlist_reload_for_missing_part_resolves_on_next_segment() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let writer_cache = Arc::clone(&m3u8_cache);
        m3u8_cache
            .add(1, 9, 49, 49, Bytes::from_static(b"part-49-playlist"))
            .unwrap();
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let response_fut = handler.handle(
            Request::builder()
                .uri("/1/stream.m3u8?_HLS_msn=9&_HLS_part=50")
                .body(())
                .unwrap(),
            vec!["1", "stream.m3u8"],
            Some("_HLS_msn=9&_HLS_part=50"),
        );
        let publish_fut = async move {
            sleep(Duration::from_millis(10)).await;
            writer_cache
                .add(1, 10, 50, 0, Bytes::from_static(b"segment-10-playlist"))
                .unwrap();
        };

        let (response, _) = timeout(Duration::from_secs(1), async {
            tokio::join!(response_fut, publish_fut)
        })
        .await
        .expect("blocking reload resolved on next segment");
        let response = response.unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_ne!(response.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn non_numeric_blocking_reload_directives_return_bad_request() {
        let options = Options::default();
        let handler = HlsHandler::new(
            Arc::new(ChunkCache::new(options)),
            Arc::new(M3u8Cache::new(options)),
        );

        let response = handler
            .handle(
                Request::builder()
                    .uri("/1/stream.m3u8?_HLS_msn=bad&_HLS_part=0")
                    .body(())
                    .unwrap(),
                vec!["1", "stream.m3u8"],
                Some("_HLS_msn=bad&_HLS_part=0"),
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn closed_segment_uri_serves_concatenated_media_parts() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_handle = chunk_cache.resolve_or_create_stream(1).await;
        chunk_cache
            .add_for_handle(stream_handle, 1, Bytes::from_static(b"part-one"))
            .await
            .unwrap();
        chunk_cache
            .add_for_handle(stream_handle, 2, Bytes::from_static(b"part-two"))
            .await
            .unwrap();
        chunk_cache
            .add_for_handle(stream_handle, 3, Bytes::from_static(b"next-segment"))
            .await
            .unwrap();
        m3u8_cache
            .add(1, 1, 1, 0, Bytes::from_static(b"playlist-a"))
            .unwrap();
        m3u8_cache
            .add(1, 1, 2, 1, Bytes::from_static(b"playlist-b"))
            .unwrap();
        m3u8_cache
            .add(1, 2, 3, 0, Bytes::from_static(b"playlist-c"))
            .unwrap();

        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response = handler
            .handle(
                Request::builder().uri("/1/s1.mp4").body(()).unwrap(),
                vec!["1", "s1.mp4"],
                None,
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(
            response_header(&response, PRIORITY_HEADER),
            Some(MEDIA_PRIORITY)
        );
        assert_eq!(response.body.as_deref(), Some(&b"part-onepart-two"[..]));
    }

    #[tokio::test]
    async fn open_segment_uri_serves_current_concatenated_media_parts() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_handle = chunk_cache.resolve_or_create_stream(1).await;
        chunk_cache
            .add_for_handle(stream_handle, 1, Bytes::from_static(b"part-one"))
            .await
            .unwrap();
        chunk_cache
            .add_for_handle(stream_handle, 2, Bytes::from_static(b"part-two"))
            .await
            .unwrap();
        m3u8_cache
            .add(1, 1, 1, 0, Bytes::from_static(b"playlist-a"))
            .unwrap();
        m3u8_cache
            .add(1, 1, 2, 1, Bytes::from_static(b"playlist-b"))
            .unwrap();

        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response = handler
            .handle(
                Request::builder().uri("/1/s1.mp4").body(()).unwrap(),
                vec!["1", "s1.mp4"],
                None,
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(response.body.as_deref(), Some(&b"part-onepart-two"[..]));
    }

    #[tokio::test]
    async fn retained_segment_uri_serves_after_playlist_window_advances() {
        let options = Options {
            segment_min_ms: 1_000,
            target_duration_ms: 6_000,
            part_target_ms: 80,
            ..Options::default()
        };
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_handle = chunk_cache.resolve_or_create_stream(1).await;
        let mut manifest = M3u8Manifest::new(options);
        let mut expected_segment = BytesMut::new();

        for part in 1..=560 {
            let key = part == 1 || (part - 1) % 16 == 0;
            let payload = Bytes::from(format!("part-{part};"));
            let (playlist, segment_id, seq, idx, _) =
                manifest.add_part_with_byte_len(80, key, payload.len());
            assert_eq!(seq, part);

            if segment_id == 32 {
                expected_segment.extend_from_slice(&payload);
            }

            chunk_cache
                .add_for_handle(stream_handle, part, payload)
                .await
                .unwrap();
            m3u8_cache.add(1, segment_id, seq, idx, playlist).unwrap();
        }

        assert!(!expected_segment.is_empty());
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response = handler
            .handle(
                Request::builder().uri("/1/s32.mp4").body(()).unwrap(),
                vec!["1", "s32.mp4"],
                None,
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(response.body.as_deref(), Some(&expected_segment[..]));
    }

    #[tokio::test]
    async fn retained_segment_uri_serves_from_unregistered_numeric_stream_slot() {
        let options = Options {
            segment_min_ms: 1_000,
            target_duration_ms: 6_000,
            part_target_ms: 80,
            ..Options::default()
        };
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_idx = 1;
        let mut manifest = M3u8Manifest::new(options);
        let mut expected_segment = BytesMut::new();

        for part in 1..=560 {
            let key = part == 1 || (part - 1) % 16 == 0;
            let payload = Bytes::from(format!("part-{part};"));
            let (playlist, segment_id, seq, idx, _) =
                manifest.add_part_with_byte_len(80, key, payload.len());
            assert_eq!(seq, part);

            if segment_id == 32 {
                expected_segment.extend_from_slice(&payload);
            }

            chunk_cache.add(stream_idx, part, payload).await.unwrap();
            m3u8_cache.add(1, segment_id, seq, idx, playlist).unwrap();
        }

        assert!(!expected_segment.is_empty());
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response = handler
            .handle(
                Request::builder().uri("/1/s32.mp4").body(()).unwrap(),
                vec!["1", "s32.mp4"],
                None,
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(response.body.as_deref(), Some(&expected_segment[..]));
    }

    #[tokio::test]
    async fn open_segment_uri_serves_at_segment_ring_boundary() {
        let options = Options {
            segment_min_ms: 1_000,
            target_duration_ms: 6_000,
            part_target_ms: 80,
            ..Options::default()
        };
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_idx = 1;
        let mut manifest = M3u8Manifest::new(options);
        let mut expected_segment = BytesMut::new();
        let mut reached_boundary = false;
        let mut segment32_start_seq = None;
        let mut segment32_last_seq = None;
        let mut segment32_last_idx = None;

        for part in 1..=520 {
            let key = part == 1 || (part - 1) % 16 == 0;
            let payload = Bytes::from(format!("part-{part};"));
            let (playlist, segment_id, seq, idx, _) =
                manifest.add_part_with_byte_len(80, key, payload.len());
            assert_eq!(seq, part);

            if segment_id == 32 {
                reached_boundary = true;
                segment32_start_seq.get_or_insert(seq);
                segment32_last_seq = Some(seq);
                segment32_last_idx = Some(idx);
                expected_segment.extend_from_slice(&payload);
            }

            chunk_cache.add(stream_idx, part, payload).await.unwrap();
            m3u8_cache.add(1, segment_id, seq, idx, playlist).unwrap();

            if reached_boundary && expected_segment.len() > 64 {
                break;
            }
        }

        assert!(reached_boundary);
        assert!(!expected_segment.is_empty());
        assert_eq!(
            m3u8_cache.last_position(1),
            Some((32, segment32_last_idx.unwrap()))
        );
        assert_eq!(
            m3u8_cache.get_idxs(1, 32).unwrap(),
            Some((
                segment32_start_seq.unwrap(),
                segment32_last_seq.unwrap() + 1
            ))
        );
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response = handler
            .handle(
                Request::builder().uri("/1/s32.mp4").body(()).unwrap(),
                vec!["1", "s32.mp4"],
                None,
            )
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(response.body.as_deref(), Some(&expected_segment[..]));
    }

    #[tokio::test]
    async fn advertised_segment_uri_waits_for_complete_part_bytes() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_handle = chunk_cache.resolve_or_create_stream(1).await;
        let mut manifest = M3u8Manifest::new(options);
        let (first_playlist, first_segment, first_seq, first_idx, _) =
            manifest.add_part_with_byte_len(100, true, 8);
        let (second_playlist, second_segment, second_seq, second_idx, _) =
            manifest.add_part_with_byte_len(100, false, 8);

        chunk_cache
            .add_for_handle(stream_handle, 1, Bytes::from_static(b"part-one"))
            .await
            .unwrap();
        m3u8_cache
            .add(1, first_segment, first_seq, first_idx, first_playlist)
            .unwrap();
        m3u8_cache
            .add(1, second_segment, second_seq, second_idx, second_playlist)
            .unwrap();

        let writer_chunk_cache = Arc::clone(&chunk_cache);
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response_fut = handler.handle(
            Request::builder().uri("/1/s1.mp4").body(()).unwrap(),
            vec!["1", "s1.mp4"],
            None,
        );
        let publish_fut = async move {
            sleep(Duration::from_millis(10)).await;
            writer_chunk_cache
                .add_for_handle(stream_handle, 2, Bytes::from_static(b"part-two"))
                .await
                .unwrap();
        };

        let (response, _) = tokio::join!(response_fut, publish_fut);
        let response = response.unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(response.body.as_deref(), Some(&b"part-onepart-two"[..]));
    }

    #[tokio::test]
    async fn open_segment_preload_range_waits_for_next_complete_part() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_handle = chunk_cache.resolve_or_create_stream(1).await;
        let mut manifest = M3u8Manifest::new(options);
        let (first_playlist, first_segment, first_seq, first_idx, _) =
            manifest.add_part_with_byte_len(100, true, 8);
        let (second_playlist, second_segment, second_seq, second_idx, _) =
            manifest.add_part_with_byte_len(100, false, 8);

        chunk_cache
            .add_for_handle(stream_handle, 1, Bytes::from_static(b"part-one"))
            .await
            .unwrap();
        m3u8_cache
            .add(1, first_segment, first_seq, first_idx, first_playlist)
            .unwrap();

        let writer_chunk_cache = Arc::clone(&chunk_cache);
        let writer_m3u8_cache = Arc::clone(&m3u8_cache);
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response_fut = handler.handle(
            Request::builder()
                .uri("/1/s1.mp4")
                .header(RANGE, "bytes=8-")
                .body(())
                .unwrap(),
            vec!["1", "s1.mp4"],
            None,
        );
        let publish_fut = async move {
            sleep(Duration::from_millis(10)).await;
            writer_chunk_cache
                .add_for_handle(stream_handle, 2, Bytes::from_static(b"part-two"))
                .await
                .unwrap();
            writer_m3u8_cache
                .add(1, second_segment, second_seq, second_idx, second_playlist)
                .unwrap();
        };

        let (response, _) = tokio::join!(response_fut, publish_fut);
        let response = response.unwrap();

        assert_eq!(response.status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(
            response_header(&response, CONTENT_RANGE.as_str()),
            Some("bytes 8-15/16")
        );
        assert_eq!(response.body.as_deref(), Some(&b"part-two"[..]));
    }

    #[tokio::test]
    async fn open_segment_preload_overlapping_range_waits_for_next_complete_part() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_handle = chunk_cache.resolve_or_create_stream(1).await;
        let mut manifest = M3u8Manifest::new(options);
        let (first_playlist, first_segment, first_seq, first_idx, _) =
            manifest.add_part_with_byte_len(100, true, 8);
        let (second_playlist, second_segment, second_seq, second_idx, _) =
            manifest.add_part_with_byte_len(100, false, 8);

        chunk_cache
            .add_for_handle(stream_handle, 1, Bytes::from_static(b"part-one"))
            .await
            .unwrap();
        m3u8_cache
            .add(1, first_segment, first_seq, first_idx, first_playlist)
            .unwrap();

        let writer_chunk_cache = Arc::clone(&chunk_cache);
        let writer_m3u8_cache = Arc::clone(&m3u8_cache);
        let handler = HlsHandler::new(chunk_cache, m3u8_cache);
        let response_fut = handler.handle(
            Request::builder()
                .uri("/1/s1.mp4")
                .header(RANGE, "bytes=0-15")
                .body(())
                .unwrap(),
            vec!["1", "s1.mp4"],
            None,
        );
        let publish_fut = async move {
            sleep(Duration::from_millis(10)).await;
            writer_chunk_cache
                .add_for_handle(stream_handle, 2, Bytes::from_static(b"part-two"))
                .await
                .unwrap();
            writer_m3u8_cache
                .add(1, second_segment, second_seq, second_idx, second_playlist)
                .unwrap();
        };

        let (response, _) = tokio::join!(response_fut, publish_fut);
        let response = response.unwrap();

        assert_eq!(response.status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.content_type.as_deref(), Some("video/mp4"));
        assert_eq!(
            response_header(&response, CONTENT_RANGE.as_str()),
            Some("bytes 0-15/16")
        );
        assert_eq!(response.body.as_deref(), Some(&b"part-onepart-two"[..]));
    }

    #[tokio::test]
    async fn segment_range_slices_single_part_and_emits_cache_control_headers() {
        let options = Options::default();
        let chunk_cache = Arc::new(ChunkCache::new(options));
        let m3u8_cache = Arc::new(M3u8Cache::new(options));
        let stream_handle = chunk_cache.resolve_or_create_stream(1).await;
        chunk_cache
            .add_for_handle(stream_handle, 1, Bytes::from_static(b"aaaaaaaa"))
            .await
            .unwrap();
        chunk_cache
            .add_for_handle(stream_handle, 2, Bytes::from_static(b"bbbbbbbb"))
            .await
            .unwrap();
        chunk_cache
            .add_for_handle(stream_handle, 3, Bytes::from_static(b"cccccccc"))
            .await
            .unwrap();
        m3u8_cache
            .add(
                1,
                1,
                1,
                0,
                Bytes::from_static(b"#EXTM3U\n#EXT-X-PART-INF:PART-TARGET=0.25000\n"),
            )
            .unwrap();
        m3u8_cache
            .add(
                1,
                1,
                2,
                1,
                Bytes::from_static(b"#EXTM3U\n#EXT-X-PART-INF:PART-TARGET=0.25000\n"),
            )
            .unwrap();
        m3u8_cache
            .add(
                1,
                2,
                3,
                0,
                Bytes::from_static(b"#EXTM3U\n#EXT-X-PART-INF:PART-TARGET=0.25000\n"),
            )
            .unwrap();
        m3u8_cache
            .set_init(1, Bytes::from_static(b"init-mp4"))
            .unwrap();

        let handler = HlsHandler::new(chunk_cache, m3u8_cache);

        let playlist_resp = handler
            .handle(
                Request::builder().uri("/1/stream.m3u8").body(()).unwrap(),
                vec!["1", "stream.m3u8"],
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            response_header(&playlist_resp, CACHE_CONTROL.as_str()),
            Some(LIVE_PLAYLIST_CACHE_CONTROL)
        );

        let init_resp = handler
            .handle(
                Request::builder().uri("/1/init.mp4").body(()).unwrap(),
                vec!["1", "init.mp4"],
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            response_header(&init_resp, CACHE_CONTROL.as_str()),
            Some(IMMUTABLE_MEDIA_CACHE_CONTROL)
        );

        let part_resp = handler
            .handle(
                Request::builder().uri("/1/p1.mp4").body(()).unwrap(),
                vec!["1", "p1.mp4"],
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            response_header(&part_resp, CACHE_CONTROL.as_str()),
            Some(IMMUTABLE_MEDIA_CACHE_CONTROL)
        );

        let range_resp = handler
            .handle(
                Request::builder()
                    .uri("/1/s1.mp4")
                    .header(RANGE, "bytes=9-14")
                    .body(())
                    .unwrap(),
                vec!["1", "s1.mp4"],
                None,
            )
            .await
            .unwrap();
        assert_eq!(range_resp.status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response_header(&range_resp, CONTENT_RANGE.as_str()),
            Some("bytes 9-14/16")
        );
        assert_eq!(
            response_header(&range_resp, CACHE_CONTROL.as_str()),
            Some(IMMUTABLE_MEDIA_CACHE_CONTROL)
        );
        assert_eq!(range_resp.body.as_deref(), Some(&b"bbbbbb"[..]));

        let open_seg_resp = handler
            .handle(
                Request::builder().uri("/1/s2.mp4").body(()).unwrap(),
                vec!["1", "s2.mp4"],
                None,
            )
            .await
            .unwrap();
        assert_eq!(open_seg_resp.status, StatusCode::OK);
        assert_eq!(
            response_header(&open_seg_resp, CACHE_CONTROL.as_str()),
            Some(LIVE_PLAYLIST_CACHE_CONTROL)
        );
    }
}
