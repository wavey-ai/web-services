use crate::{
    config::ServerConfig,
    error::{H3Error, ServerError, ServerResult},
    http_range::apply_byte_range,
    request_limit::{RequestLimiter, RequestPermit},
    traits::{
        response_header_name, response_header_value, BodyStream, Router, StartupSender,
        StreamWriter,
    },
};
use bytes::{Buf, Bytes};
use futures_util::stream::unfold;
use h3::error::Code;
use h3::ext::Protocol;
use h3::server::{Connection, RequestResolver, RequestStream};
use h3_quinn::quinn::{self, crypto::rustls::QuicServerConfig};
use h3_webtransport::server::WebTransportSession;
use http::{header::RANGE, HeaderName, HeaderValue, Method, Response, StatusCode};
use std::net::SocketAddr;
use std::sync::Arc;
use tls_helpers::{load_certs_from_base64, load_keys_from_base64};
use tokio::{
    sync::{mpsc, watch, Mutex, Semaphore},
    task::{JoinError, JoinSet},
    time::{timeout, Duration},
};

// Stay below the 16,384-byte QUIC varint boundary to avoid 4-byte length encodings.
const H3_MAX_DATA_CHUNK: usize = 16 * 1024 - 1;

// Keep request work independently schedulable while bounding the tasks retained by a connection.
// This matches the QUIC concurrent bidirectional-stream limit configured below.
const H3_MAX_IN_FLIGHT_REQUESTS: usize = 256;
const H3_MAX_WEBTRANSPORT_SESSIONS_PER_CONNECTION: u64 = 1;

pub struct Http3Server {
    config: ServerConfig,
    router: Arc<dyn Router>,
    request_limit: Arc<RequestLimiter>,
}

pub struct H3StreamWriter {
    stream: RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    finished: bool,
}

impl Drop for H3StreamWriter {
    fn drop(&mut self) {
        // A handler that stops without finishing has produced a short body.
        // Reset the stream so the peer cannot mistake it for a complete one.
        if !self.finished {
            self.stream.stop_stream(Code::H3_INTERNAL_ERROR);
        }
    }
}

#[async_trait::async_trait]
impl StreamWriter for H3StreamWriter {
    async fn send_response(&mut self, mut response: Response<()>) -> Result<(), ServerError> {
        add_cors_response_headers(&mut response);
        self.stream
            .send_response(response)
            .await
            .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))
    }

    async fn send_data(&mut self, data: Bytes) -> Result<(), ServerError> {
        if data.len() <= H3_MAX_DATA_CHUNK {
            return self
                .stream
                .send_data(data)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))));
        }

        let mut remaining = data;
        while remaining.len() > H3_MAX_DATA_CHUNK {
            let chunk = remaining.split_to(H3_MAX_DATA_CHUNK);
            self.stream
                .send_data(chunk)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        }
        if !remaining.is_empty() {
            self.stream
                .send_data(remaining)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), ServerError> {
        self.stream
            .finish()
            .await
            .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        self.finished = true;
        Ok(())
    }
}

/// Stream writer that uses a shared (mutex-protected) stream for bidirectional streaming
pub struct H3SharedStreamWriter {
    stream: Arc<Mutex<RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>>>,
}

#[async_trait::async_trait]
impl StreamWriter for H3SharedStreamWriter {
    async fn send_response(&mut self, mut response: Response<()>) -> Result<(), ServerError> {
        add_cors_response_headers(&mut response);
        let mut guard = self.stream.lock().await;
        guard
            .send_response(response)
            .await
            .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))
    }

    async fn send_data(&mut self, data: Bytes) -> Result<(), ServerError> {
        let mut guard = self.stream.lock().await;
        if data.len() <= H3_MAX_DATA_CHUNK {
            return guard
                .send_data(data)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))));
        }

        let mut remaining = data;
        while remaining.len() > H3_MAX_DATA_CHUNK {
            let chunk = remaining.split_to(H3_MAX_DATA_CHUNK);
            guard
                .send_data(chunk)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        }
        if !remaining.is_empty() {
            guard
                .send_data(remaining)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), ServerError> {
        // Don't finish here - the caller will finish after route_body_stream returns
        Ok(())
    }
}

/// Stream writer using split send half for true bidirectional streaming without lock contention
pub struct H3SplitStreamWriter {
    stream: RequestStream<h3_quinn::SendStream<Bytes>, Bytes>,
    finished: bool,
}

impl Drop for H3SplitStreamWriter {
    fn drop(&mut self) {
        if !self.finished {
            self.stream.stop_stream(Code::H3_INTERNAL_ERROR);
        }
    }
}

#[async_trait::async_trait]
impl StreamWriter for H3SplitStreamWriter {
    async fn send_response(&mut self, mut response: Response<()>) -> Result<(), ServerError> {
        add_cors_response_headers(&mut response);
        self.stream
            .send_response(response)
            .await
            .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))
    }

    async fn send_data(&mut self, data: Bytes) -> Result<(), ServerError> {
        if data.len() <= H3_MAX_DATA_CHUNK {
            return self
                .stream
                .send_data(data)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))));
        }

        let mut remaining = data;
        while remaining.len() > H3_MAX_DATA_CHUNK {
            let chunk = remaining.split_to(H3_MAX_DATA_CHUNK);
            self.stream
                .send_data(chunk)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        }
        if !remaining.is_empty() {
            self.stream
                .send_data(remaining)
                .await
                .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), ServerError> {
        self.stream
            .finish()
            .await
            .map_err(|e| ServerError::Handler(Box::new(H3Error::Transport(e.to_string()))))?;
        self.finished = true;
        Ok(())
    }
}

impl Http3Server {
    pub fn new(config: ServerConfig, router: Arc<dyn Router>) -> Self {
        let request_limit = Arc::new(RequestLimiter::new(config.max_in_flight_requests));
        Self {
            config,
            router,
            request_limit,
        }
    }

    pub(crate) fn new_with_request_limit(
        config: ServerConfig,
        router: Arc<dyn Router>,
        request_limit: Arc<RequestLimiter>,
    ) -> Self {
        Self {
            config,
            router,
            request_limit,
        }
    }

    pub async fn start(&self, shutdown_rx: watch::Receiver<()>) -> ServerResult<()> {
        self.run(shutdown_rx, None).await
    }

    pub(crate) async fn start_with_ready(
        &self,
        shutdown_rx: watch::Receiver<()>,
        startup_tx: StartupSender,
    ) -> ServerResult<()> {
        self.run(shutdown_rx, Some(startup_tx)).await
    }

    async fn run(
        &self,
        mut shutdown_rx: watch::Receiver<()>,
        startup_tx: Option<StartupSender>,
    ) -> ServerResult<()> {
        let startup: ServerResult<_> = (|| {
            let certs = load_certs_from_base64(&self.config.cert_pem_base64)
                .map_err(|e| ServerError::Tls(e.to_string()))?;
            let key = load_keys_from_base64(&self.config.privkey_pem_base64)
                .map_err(|e| ServerError::Tls(e.to_string()))?;

            let mut tls_config = rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(|e| ServerError::Tls(e.to_string()))?;

            tls_config.max_early_data_size = u32::MAX;
            tls_config.alpn_protocols = vec![b"h3".to_vec()];

            let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(
                QuicServerConfig::try_from(tls_config)
                    .map_err(|e| ServerError::Tls(e.to_string()))?,
            ));
            server_config.transport_config(Arc::new(build_quic_transport_config()));

            let addr = SocketAddr::new(self.config.bind_addr, self.config.port);
            let endpoint = quinn::Endpoint::server(server_config, addr)
                .map_err(|e| ServerError::Io(std::io::Error::other(e)))?;
            Ok(endpoint)
        })();
        let endpoint = match startup {
            Ok(endpoint) => endpoint,
            Err(error) => {
                if let Some(startup_tx) = startup_tx {
                    let _ = startup_tx.send(Err(error.to_string()));
                }
                return Err(error);
            }
        };
        if let Some(startup_tx) = startup_tx {
            let _ = startup_tx.send(Ok(()));
        }

        let router = Arc::clone(&self.router);
        let connection_limit = Arc::new(Semaphore::new(self.config.max_connections.max(1)));
        let handshake_timeout = Duration::from_millis(self.config.handshake_timeout_ms.max(1));
        let mut connection_tasks = JoinSet::new();

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                Some(result) = connection_tasks.join_next(), if !connection_tasks.is_empty() => {
                    if let Err(error) = result {
                        tracing::error!(%error, "HTTP/3 connection task failed");
                    }
                }
                res = endpoint.accept() => {
                    if let Some(new_conn) = res {
                        let Ok(connection_permit) = Arc::clone(&connection_limit).try_acquire_owned() else {
                            tracing::debug!("HTTP/3 connection limit reached");
                            continue;
                        };
                        let router = Arc::clone(&router);
                        let config = self.config.clone();
                        let request_limit = Arc::clone(&self.request_limit);
                        connection_tasks.spawn(async move {
                            let _connection_permit = connection_permit;
                            let conn = match timeout(handshake_timeout, new_conn).await {
                                Ok(Ok(conn)) => conn,
                                Ok(Err(error)) => {
                                    tracing::debug!(%error, "QUIC handshake failed");
                                    return;
                                }
                                Err(_) => {
                                    tracing::debug!("QUIC handshake timed out");
                                    return;
                                }
                            };
                            let h3_config = Http3Config::from_server_config(&config);
                            let builder = configure_h3_connection(h3::server::builder(), &h3_config);
                            match builder.build(h3_quinn::Connection::new(conn)).await {
                                Ok(h3_conn) => {
                                    if let Err(e) = handle_h3_connection(
                                        h3_conn,
                                        router,
                                        request_limit,
                                    ).await {
                                        tracing::error!("Failed to handle HTTP/3 connection: {}", e);
                                    }
                                }
                                Err(error) => tracing::debug!(%error, "HTTP/3 handshake failed"),
                            }
                        });
                    }
                }
            }
        }

        endpoint.close(0u32.into(), b"server shutdown");
        connection_tasks.shutdown().await;

        Ok(())
    }
}

type PendingWebTransport = (
    http::Request<()>,
    RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    RequestPermit,
);

async fn handle_h3_connection(
    mut conn: Connection<h3_quinn::Connection, Bytes>,
    router: Arc<dyn Router>,
    request_limit: Arc<RequestLimiter>,
) -> Result<(), H3Error> {
    let mut request_tasks = JoinSet::new();
    let has_webtransport = router.webtransport_handler().is_some();
    let (wt_tx, mut wt_rx) = mpsc::channel::<PendingWebTransport>(1);
    loop {
        tokio::select! {
            accepted = conn.accept(), if request_tasks.len() < H3_MAX_IN_FLIGHT_REQUESTS => match accepted {
                Ok(Some(resolver)) => {
                    let router = Arc::clone(&router);
                    let request_limit = Arc::clone(&request_limit);
                    let wt_tx = has_webtransport.then(|| wt_tx.clone());
                    request_tasks.spawn(resolve_and_dispatch_h3_request(
                        resolver,
                        router,
                        request_limit,
                        wt_tx,
                    ));
                }
                Ok(None) => break,
                Err(_) => break,
            },
            Some((req, stream, _request_permit)) = wt_rx.recv(), if has_webtransport => {
                if let Some(handler) = router.webtransport_handler() {
                    let session = WebTransportSession::accept(req, stream, conn)
                        .await
                        .map_err(|e| H3Error::Transport(e.to_string()))?;
                    let result = handler
                        .handle_session(session)
                        .await
                        .map_err(H3Error::Router);
                    request_tasks.abort_all();
                    while let Some(task_result) = request_tasks.join_next().await {
                        log_h3_request_task_result(
                            task_result,
                            "HTTP/3 request failed while closing connection",
                        );
                    }
                    return result;
                }
                if let Err(error) = send_h3_empty_response(StatusCode::NOT_FOUND, stream).await {
                    tracing::debug!(%error, "failed to send H3 404 for disabled WebTransport");
                }
            }
            Some(result) = request_tasks.join_next(), if !request_tasks.is_empty() => {
                log_h3_request_task_result(result, "HTTP/3 request failed");
            }
        }
    }

    // A request can be blocked waiting for future live media. Once the owning
    // QUIC connection is gone, keeping those tasks alive until their router
    // deadline wastes capacity and lets one load tier bleed into the next.
    request_tasks.abort_all();
    while let Some(result) = request_tasks.join_next().await {
        log_h3_request_task_result(result, "HTTP/3 request failed while closing connection");
    }
    Ok(())
}

async fn resolve_and_dispatch_h3_request(
    resolver: RequestResolver<h3_quinn::Connection, Bytes>,
    router: Arc<dyn Router>,
    request_limit: Arc<RequestLimiter>,
    wt_tx: Option<mpsc::Sender<PendingWebTransport>>,
) -> Result<(), H3Error> {
    let (req, stream) = resolver
        .resolve_request()
        .await
        .map_err(|e| H3Error::Transport(e.to_string()))?;
    let Ok(request_permit) = Arc::clone(&request_limit).try_acquire_owned() else {
        if let Err(error) = send_h3_empty_response(StatusCode::SERVICE_UNAVAILABLE, stream).await {
            tracing::debug!(%error, "failed to send H3 503 overload response");
        }
        return Ok(());
    };
    if req.method() == Method::CONNECT
        && req.extensions().get::<Protocol>() == Some(&Protocol::WEB_TRANSPORT)
    {
        if let Some(wt_tx) = wt_tx {
            let _ = wt_tx.send((req, stream, request_permit)).await;
        } else if let Err(error) = send_h3_empty_response(StatusCode::NOT_FOUND, stream).await {
            tracing::debug!(%error, "failed to send H3 404 for disabled WebTransport");
        }
        return Ok(());
    }
    let has_body_stream_handler = router.has_body_stream_handler(req.uri().path());
    let is_streaming = !has_body_stream_handler && router.is_streaming(req.uri().path());
    let has_body_handler =
        !has_body_stream_handler && !is_streaming && router.has_body_handler(req.uri().path());
    dispatch_h3_request(
        req,
        stream,
        router,
        has_body_stream_handler,
        is_streaming,
        has_body_handler,
        request_permit,
    )
    .await
}

fn log_h3_request_task_result(
    result: Result<Result<(), H3Error>, JoinError>,
    message: &'static str,
) {
    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::debug!(%error, message),
        Err(error) if error.is_cancelled() => {}
        Err(error) => tracing::warn!(%error, message = "HTTP/3 request task failed"),
    }
}

async fn dispatch_h3_request(
    req: http::Request<()>,
    stream: RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    router: Arc<dyn Router>,
    has_body_stream_handler: bool,
    is_streaming: bool,
    has_body_handler: bool,
    _request_permit: RequestPermit,
) -> Result<(), H3Error> {
    if has_body_stream_handler {
        handle_h3_body_stream_request(req, stream, router).await
    } else if is_streaming {
        let writer = H3StreamWriter {
            stream,
            finished: false,
        };
        router
            .route_stream(req, Box::new(writer))
            .await
            .map_err(H3Error::Router)
    } else {
        handle_h3_request(req, stream, router, has_body_handler).await
    }
}

async fn handle_h3_body_stream_request(
    req: http::Request<()>,
    stream: RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    router: Arc<dyn Router>,
) -> Result<(), H3Error> {
    let (send_stream, recv_stream) = stream.split();
    let body_stream: BodyStream = Box::pin(unfold(recv_stream, |mut recv| async move {
        match recv.recv_data().await {
            Ok(Some(mut chunk)) => {
                let data = chunk.copy_to_bytes(chunk.remaining());
                Some((Ok(data), recv))
            }
            Ok(None) => None,
            Err(e) => Some((Err(ServerError::Handler(Box::new(e))), recv)),
        }
    }));
    let writer = H3SplitStreamWriter {
        stream: send_stream,
        finished: false,
    };
    router
        .route_body_stream(req, body_stream, Box::new(writer))
        .await
        .map_err(H3Error::Router)
}

async fn handle_h3_request(
    req: http::Request<()>,
    mut stream: RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    router: Arc<dyn Router>,
    has_body_handler: bool,
) -> Result<(), H3Error> {
    let is_preflight = req.method() == Method::OPTIONS;
    let range_header = req.headers().get(RANGE).cloned();
    if has_body_handler {
        let (mut send_stream, recv_stream) = stream.split();
        let body_stream: BodyStream = Box::pin(unfold(recv_stream, |mut recv| async move {
            match recv.recv_data().await {
                Ok(Some(mut chunk)) => {
                    let data = chunk.copy_to_bytes(chunk.remaining());
                    Some((Ok(data), recv))
                }
                Ok(None) => None,
                Err(e) => Some((Err(ServerError::Handler(Box::new(e))), recv)),
            }
        }));
        let handler_response = router
            .route_body(req, body_stream)
            .await
            .map_err(H3Error::Router)?;
        return send_h3_response(
            apply_byte_range(range_header.as_ref(), handler_response),
            &mut send_stream,
            is_preflight,
        )
        .await;
    }

    let handler_response = router.route(req).await.map_err(H3Error::Router)?;
    send_h3_response(
        apply_byte_range(range_header.as_ref(), handler_response),
        &mut stream,
        is_preflight,
    )
    .await
}

async fn send_h3_response<S>(
    handler_response: crate::traits::HandlerResponse,
    stream: &mut RequestStream<S, Bytes>,
    is_preflight: bool,
) -> Result<(), H3Error>
where
    S: h3::quic::SendStream<Bytes>,
{
    let mut builder = http::Response::builder().status(handler_response.status);
    if let Some(ct) = handler_response.content_type {
        builder = builder.header(
            "content-type",
            response_header_value(ct).map_err(|error| H3Error::Header(error.into()))?,
        );
    }
    if let Some(etag) = handler_response.etag {
        builder = builder.header("etag", etag.to_string());
    }
    for (key, value) in handler_response.headers {
        builder = builder.header(
            response_header_name(key).map_err(|error| H3Error::Header(error.into()))?,
            response_header_value(value).map_err(|error| H3Error::Header(error.into()))?,
        );
    }
    let mut resp = builder.body(()).map_err(H3Error::Header)?;
    if is_preflight {
        add_cors_preflight_headers(&mut resp);
    } else {
        add_cors_response_headers(&mut resp);
    }

    stream
        .send_response(resp)
        .await
        .map_err(|e| H3Error::Transport(e.to_string()))?;
    if let Some(body) = handler_response.body {
        stream
            .send_data(body)
            .await
            .map_err(|e| H3Error::Transport(e.to_string()))?;
    }
    stream
        .finish()
        .await
        .map_err(|e| H3Error::Transport(e.to_string()))
}

pub struct Http3Config {
    pub enable_webtransport: bool,
    pub enable_connect: bool,
    pub enable_datagram: bool,
    pub max_webtransport_sessions: u64,
    pub send_grease: bool,
}

impl Default for Http3Config {
    fn default() -> Self {
        Self {
            enable_webtransport: true,
            enable_connect: true,
            enable_datagram: true,
            max_webtransport_sessions: H3_MAX_WEBTRANSPORT_SESSIONS_PER_CONNECTION,
            send_grease: true,
        }
    }
}

impl Http3Config {
    fn from_server_config(config: &ServerConfig) -> Self {
        Self {
            enable_webtransport: config.enable_webtransport,
            ..Self::default()
        }
    }
}

fn configure_h3_connection(
    mut builder: h3::server::Builder,
    config: &Http3Config,
) -> h3::server::Builder {
    builder.enable_extended_connect(config.enable_connect);
    builder.enable_datagram(config.enable_datagram);
    builder.send_grease(config.send_grease);
    if config.enable_webtransport {
        builder.enable_webtransport(true);
        builder.max_webtransport_sessions(config.max_webtransport_sessions);
    }
    builder
}

async fn send_h3_empty_response(
    status: StatusCode,
    mut stream: RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
) -> Result<(), H3Error> {
    let mut response = Response::builder()
        .status(status)
        .body(())
        .map_err(H3Error::Header)?;
    if status == StatusCode::SERVICE_UNAVAILABLE {
        response.headers_mut().insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("1"),
        );
    }
    add_cors_response_headers(&mut response);
    stream
        .send_response(response)
        .await
        .map_err(|e| H3Error::Transport(e.to_string()))?;
    stream
        .finish()
        .await
        .map_err(|e| H3Error::Transport(e.to_string()))
}

pub(crate) fn add_cors_response_headers<B>(res: &mut Response<B>) {
    res.headers_mut().insert(
        HeaderName::from_static("access-control-allow-origin"),
        HeaderValue::from_static("*"),
    );
    res.headers_mut()
        .remove(HeaderName::from_static("access-control-allow-methods"));
    res.headers_mut()
        .remove(HeaderName::from_static("access-control-allow-headers"));
    res.headers_mut()
        .entry(HeaderName::from_static("access-control-expose-headers"))
        .or_insert_with(|| {
            HeaderValue::from_static(
                "x-sequence, stream-id, etag, content-length, accept-ranges, content-range",
            )
        });
}

pub(crate) fn add_cors_preflight_headers<B>(res: &mut Response<B>) {
    add_cors_response_headers(res);
    res.headers_mut().insert(
        HeaderName::from_static("access-control-allow-methods"),
        HeaderValue::from_static("GET, POST, PUT, DELETE, OPTIONS"),
    );
    res.headers_mut().insert(
        HeaderName::from_static("access-control-allow-headers"),
        HeaderValue::from_static("*"),
    );
}

fn build_quic_transport_config() -> quinn::TransportConfig {
    // Increase flow-control headroom for large uploads and responses.
    const STREAM_WINDOW_BYTES: u32 = 16 * 1024 * 1024;
    const MAX_CONCURRENT_STREAMS: u32 = 256;

    let mut transport = quinn::TransportConfig::default();
    transport
        .stream_receive_window(STREAM_WINDOW_BYTES.into())
        .max_concurrent_bidi_streams(MAX_CONCURRENT_STREAMS.into())
        .max_concurrent_uni_streams(MAX_CONCURRENT_STREAMS.into());
    transport
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinary_cors_response_omits_preflight_only_fields() {
        let mut response = Response::builder()
            .header("access-control-allow-methods", "GET")
            .header("access-control-allow-headers", "range")
            .body(())
            .unwrap();
        add_cors_response_headers(&mut response);
        assert_eq!(response.headers()["access-control-allow-origin"], "*");
        assert!(!response
            .headers()
            .contains_key("access-control-allow-methods"));
        assert!(!response
            .headers()
            .contains_key("access-control-allow-headers"));
        assert!(response
            .headers()
            .contains_key("access-control-expose-headers"));
    }

    #[test]
    fn ordinary_cors_response_keeps_handler_exposure_fields() {
        let mut response = Response::builder()
            .header(
                "access-control-expose-headers",
                "Link, Retry-After, X-Needletail-Alternate-Edges",
            )
            .body(())
            .unwrap();
        add_cors_response_headers(&mut response);
        assert_eq!(
            response.headers()["access-control-expose-headers"],
            "Link, Retry-After, X-Needletail-Alternate-Edges"
        );
    }

    #[test]
    fn preflight_cors_response_keeps_method_and_header_permissions() {
        let mut response = Response::new(());
        add_cors_preflight_headers(&mut response);
        assert!(response
            .headers()
            .contains_key("access-control-allow-methods"));
        assert!(response
            .headers()
            .contains_key("access-control-allow-headers"));
    }

    #[test]
    fn webtransport_advertises_one_session_per_connection() {
        assert_eq!(
            Http3Config::default().max_webtransport_sessions,
            H3_MAX_WEBTRANSPORT_SESSIONS_PER_CONNECTION
        );
    }
}
