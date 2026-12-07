// h2h3-server/src/server.rs

use crate::{
    config::{H3Backend, ServerConfig, TlsProfile},
    error::ServerError,
    h2::Http2Server,
    h3::Http3Server,
    raw_tcp::RawTcpServer,
    request_limit::RequestLimiter,
    traits::{HandlerResult, RawTcpHandler, Router, Server, ServerBuilder, ServerHandle},
};
use std::{net::IpAddr, sync::Arc};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

pub struct H2H3Server {
    config: ServerConfig,
    router: Arc<dyn Router>,
    raw_tcp_handler: Option<Arc<dyn RawTcpHandler>>,
}

impl H2H3Server {
    pub fn builder() -> H2H3ServerBuilder {
        H2H3ServerBuilder::new()
    }
}

#[async_trait::async_trait]
impl Server for H2H3Server {
    async fn start(&self) -> HandlerResult<ServerHandle> {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let (ready_tx, ready_rx) = oneshot::channel();
        let (finished_tx, finished_rx) = oneshot::channel();

        let mut tasks = JoinSet::new();
        let mut startups = Vec::new();
        let request_limit = Arc::new(RequestLimiter::new(self.config.max_in_flight_requests));

        // Start Raw TCP server if enabled
        if self.config.enable_raw_tcp {
            if let Some(handler) = &self.raw_tcp_handler {
                let raw_server = RawTcpServer::new_with_request_limit(
                    self.config.clone(),
                    Arc::clone(handler),
                    Arc::clone(&request_limit),
                );
                let shutdown_rx = shutdown_rx.clone();
                let (startup_tx, startup_rx) = oneshot::channel();

                tasks.spawn(async move {
                    (
                        "Raw TCP",
                        raw_server.start_with_ready(shutdown_rx, startup_tx).await,
                    )
                });
                startups.push(("Raw TCP", startup_rx));
            } else {
                tracing::warn!("Raw TCP enabled but no handler configured");
            }
        }

        // Start HTTP/2 server if enabled
        if self.config.enable_h2 {
            let h3_alt_svc_port = (self.config.enable_h3 && self.config.port != 0)
                .then_some(self.config.port);
            let h2_server = Http2Server::new_with_request_limit(
                self.config.clone(),
                Arc::clone(&self.router),
                Arc::clone(&request_limit),
            )
            .with_h3_alt_svc_port(h3_alt_svc_port);
            let shutdown_rx = shutdown_rx.clone();
            let (startup_tx, startup_rx) = oneshot::channel();

            tasks.spawn(async move {
                (
                    "HTTP/1.1+HTTP/2",
                    h2_server.start_with_ready(shutdown_rx, startup_tx).await,
                )
            });
            startups.push(("HTTP/1.1+HTTP/2", startup_rx));
        }

        // Start HTTP/3 server if enabled
        if self.config.enable_h3 {
            let shutdown_rx = shutdown_rx.clone();
            let (startup_tx, startup_rx) = oneshot::channel();

            match self.config.h3_backend {
                H3Backend::Quinn => {
                    let h3_server = Http3Server::new_with_request_limit(
                        self.config.clone(),
                        Arc::clone(&self.router),
                        Arc::clone(&request_limit),
                    );
                    tasks.spawn(async move {
                        (
                            "HTTP/3 (quinn)",
                            h3_server.start_with_ready(shutdown_rx, startup_tx).await,
                        )
                    });
                    startups.push(("HTTP/3 (quinn)", startup_rx));
                }
                #[cfg(feature = "h3-tokio-quiche")]
                H3Backend::TokioQuiche => {
                    let h3_server =
                        crate::h3_tokio_quiche::TokioQuicheHttp3Server::new_with_request_limit(
                            self.config.clone(),
                            Arc::clone(&self.router),
                            Arc::clone(&request_limit),
                        );
                    tasks.spawn(async move {
                        (
                            "HTTP/3 (tokio-quiche)",
                            h3_server.start_with_ready(shutdown_rx, startup_tx).await,
                        )
                    });
                    startups.push(("HTTP/3 (tokio-quiche)", startup_rx));
                }
            }
        }

        for (transport, startup_rx) in startups {
            let startup_error = match startup_rx.await {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(error),
                Err(_) => Some("startup task stopped before it reported readiness".into()),
            };
            if let Some(error) = startup_error {
                let _ = shutdown_tx.send(());
                tasks.shutdown().await;
                return Err(ServerError::Config(format!(
                    "{transport} failed to start: {error}"
                )));
            }
        }

        // Stop every transport if one transport exits.
        let supervisor_shutdown = shutdown_tx.clone();
        tokio::spawn(async move {
            let mut stop_sent = false;
            while let Some(result) = tasks.join_next().await {
                match result {
                    Ok((transport, Ok(()))) => {
                        tracing::info!(transport, "server transport stopped");
                    }
                    Ok((transport, Err(error))) => {
                        tracing::error!(transport, %error, "server transport failed");
                    }
                    Err(error) => {
                        tracing::error!(%error, "server transport task failed");
                    }
                }
                if !stop_sent {
                    let _ = supervisor_shutdown.send(());
                    stop_sent = true;
                }
            }
            let _ = finished_tx.send(());
        });

        // Signal that servers are ready
        let _ = ready_tx.send(());

        Ok(ServerHandle {
            shutdown_tx,
            ready_rx,
            finished_rx,
        })
    }
}

pub struct H2H3ServerBuilder {
    config: ServerConfig,
    router: Option<Box<dyn Router>>,
    raw_tcp_handler: Option<Box<dyn RawTcpHandler>>,
}

impl ServerBuilder for H2H3ServerBuilder {
    type Server = H2H3Server;

    fn new() -> Self {
        Self {
            config: ServerConfig::default(),
            router: None,
            raw_tcp_handler: None,
        }
    }

    fn with_tls(mut self, cert: String, key: String) -> Self {
        self.config.cert_pem_base64 = cert;
        self.config.privkey_pem_base64 = key;
        self
    }

    fn with_port(mut self, port: u16) -> Self {
        self.config.port = port;
        self
    }

    fn with_router(mut self, router: Box<dyn Router>) -> Self {
        self.router = Some(router);
        self
    }

    fn enable_h2(mut self, enable: bool) -> Self {
        self.config.enable_h2 = enable;
        self
    }

    fn enable_h3(mut self, enable: bool) -> Self {
        self.config.enable_h3 = enable;
        self
    }

    fn enable_websocket(mut self, enable: bool) -> Self {
        self.config.enable_websocket = enable;
        self
    }

    fn enable_webtransport(mut self, enable: bool) -> Self {
        self.config.enable_webtransport = enable;
        self
    }

    fn enable_raw_tcp(mut self, enable: bool) -> Self {
        self.config.enable_raw_tcp = enable;
        self
    }

    fn with_raw_tcp_port(mut self, port: u16) -> Self {
        self.config.raw_tcp_port = port;
        self
    }

    fn with_raw_tcp_tls(mut self, enable: bool) -> Self {
        self.config.raw_tcp_tls = enable;
        self
    }

    fn with_raw_tcp_handler(mut self, handler: Box<dyn RawTcpHandler>) -> Self {
        self.raw_tcp_handler = Some(handler);
        self
    }

    fn build(self) -> Result<Self::Server, ServerError> {
        let router = self
            .router
            .ok_or_else(|| ServerError::Config("Router not configured".into()))?;

        #[cfg(feature = "plain-http")]
        let plain_http = self.config.plain_http;
        #[cfg(not(feature = "plain-http"))]
        let plain_http = false;
        if plain_http {
            if !self.config.enable_h2 || self.config.enable_h3 {
                return Err(ServerError::Config(
                    "Plain HTTP serves HTTP/1.1 only: enable HTTP/2 and disable HTTP/3".into(),
                ));
            }
            if self.config.client_ca_pem_base64.is_some() {
                return Err(ServerError::Config(
                    "Client certificate authentication requires TLS".into(),
                ));
            }
        } else if self.config.cert_pem_base64.is_empty()
            || self.config.privkey_pem_base64.is_empty()
        {
            return Err(ServerError::Config(
                "TLS certificate and key must be provided".into(),
            ));
        }

        if !self.config.enable_h2 && !self.config.enable_h3 {
            return Err(ServerError::Config(
                "At least one protocol (HTTP/2 or HTTP/3) must be enabled".into(),
            ));
        }
        if self
            .config
            .client_ca_pem_base64
            .as_deref()
            .is_some_and(str::is_empty)
        {
            return Err(ServerError::Config("Client CA must not be empty".into()));
        }
        if self.config.client_ca_pem_base64.is_some()
            && (!self.config.enable_h2 || self.config.enable_h3)
        {
            return Err(ServerError::Config(
                "Client certificate authentication requires an HTTP/2-only server".into(),
            ));
        }
        #[cfg(feature = "h3-tokio-quiche")]
        if self.config.enable_h3
            && self.config.h3_backend == H3Backend::TokioQuiche
            && self.config.enable_webtransport
        {
            return Err(ServerError::Config(
                "tokio-quiche H3 backend cannot be selected while WebTransport is enabled".into(),
            ));
        }
        if self.config.enable_raw_tcp && self.raw_tcp_handler.is_none() {
            return Err(ServerError::Config(
                "Raw TCP enabled but no handler provided".into(),
            ));
        }

        Ok(H2H3Server {
            config: self.config,
            router: Arc::from(router),
            raw_tcp_handler: self.raw_tcp_handler.map(Arc::from),
        })
    }
}

impl H2H3ServerBuilder {
    pub fn with_bind_address(mut self, bind_addr: IpAddr) -> Self {
        self.config.bind_addr = bind_addr;
        self
    }

    /// Require a client certificate signed by this CA.
    ///
    /// This option requires HTTP/2 and rejects HTTP/3.
    pub fn with_client_ca(mut self, client_ca_pem_base64: String) -> Self {
        self.config.client_ca_pem_base64 = Some(client_ca_pem_base64);
        self
    }

    pub fn with_h3_backend(mut self, backend: H3Backend) -> Self {
        self.config.h3_backend = backend;
        self
    }

    pub fn with_tls_profile(mut self, profile: TlsProfile) -> Self {
        self.config.tls_profile = profile;
        self
    }

    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.config.max_connections = max_connections.max(1);
        self
    }

    pub fn with_max_in_flight_requests(mut self, max_requests: usize) -> Self {
        self.config.max_in_flight_requests = max_requests.max(1);
        self
    }

    pub fn with_handshake_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.config.handshake_timeout_ms = timeout_ms.max(1);
        self
    }

    /// Let an HTTP/1.1 or HTTP/2 request wait this long for an in-flight slot before it is
    /// answered 503. The default, zero, refuses at once.
    pub fn with_request_queue_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.config.request_queue_timeout_ms = timeout_ms;
        self
    }

    /// Paths, matched exactly, that skip the in-flight request limit: health checks.
    pub fn with_limit_exempt_paths<I, S>(mut self, paths: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.config.limit_exempt_paths = paths.into_iter().map(Into::into).collect();
        self
    }

    /// Give open HTTP/1.1 and HTTP/2 connections this long to finish after shutdown.
    pub fn with_shutdown_drain_ms(mut self, drain_ms: u64) -> Self {
        self.config.shutdown_drain_ms = drain_ms;
        self
    }

    pub fn with_max_unread_body_bytes(mut self, max_bytes: u64) -> Self {
        self.config.max_unread_body_bytes = max_bytes;
        self
    }

    pub fn with_http1_header_read_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.config.http1_header_read_timeout_ms = timeout_ms;
        self
    }

    /// Serve cleartext HTTP/1.1 instead of TLS, for a listener behind a proxy that terminates
    /// TLS. Disables HTTP/3 and WebTransport, which need TLS; no certificate is required.
    #[cfg(feature = "plain-http")]
    pub fn with_plain_http(mut self) -> Self {
        self.config.plain_http = true;
        self.config.enable_h3 = false;
        self.config.enable_webtransport = false;
        self
    }
}
