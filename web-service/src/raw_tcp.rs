use crate::{
    config::ServerConfig,
    error::{ServerError, ServerResult},
    h2::disable_nagle,
    request_limit::RequestLimiter,
    traits::{RawStream, RawTcpHandler, StartupSender},
};
use bytes::Bytes;
use std::io::{self, IoSlice};
use std::{net::SocketAddr, sync::Arc};
use tls_helpers::{certs_from_base64, privkey_from_base64};
use tokio_rustls::TlsAcceptor;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tokio::time::{timeout, Duration};
use tracing::{debug, error, info};

type DynStream = Box<dyn RawStream>;

pub async fn read_length_prefixed_frame<R>(
    stream: &mut R,
    max_frame_bytes: usize,
) -> ServerResult<Option<Bytes>>
where
    R: AsyncRead + Unpin + ?Sized,
{
    let mut len_buf = [0u8; 4];
    let mut read = 0usize;
    while read < len_buf.len() {
        match stream.read(&mut len_buf[read..]).await {
            Ok(0) if read == 0 => return Ok(None),
            Ok(0) => {
                return Err(ServerError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated raw TCP frame length",
                )));
            }
            Ok(n) => read += n,
            Err(error) => return Err(ServerError::Io(error)),
        }
    }

    let frame_len = u32::from_be_bytes(len_buf) as usize;
    if frame_len == 0 {
        return Err(ServerError::Config(
            "raw TCP frames must not be empty".into(),
        ));
    }
    if frame_len > max_frame_bytes {
        return Err(ServerError::Config(format!(
            "raw TCP frame too large: {frame_len} bytes exceeds {max_frame_bytes}"
        )));
    }

    let mut frame = vec![0u8; frame_len];
    let mut read = 0usize;
    while read < frame.len() {
        match stream.read(&mut frame[read..]).await {
            Ok(0) => {
                return Err(ServerError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated raw TCP frame body",
                )));
            }
            Ok(n) => read += n,
            Err(error) => return Err(ServerError::Io(error)),
        }
    }

    Ok(Some(Bytes::from(frame)))
}

pub async fn write_length_prefixed_frame<W>(stream: &mut W, payload: &[u8]) -> ServerResult<()>
where
    W: AsyncWrite + Unpin + ?Sized,
{
    let response_len = u32::try_from(payload.len())
        .map_err(|_| ServerError::Config("raw TCP response too large for u32 frame".into()))?;
    // One vectored write for prefix and payload: two writes would leave as two segments.
    let prefix = response_len.to_be_bytes();
    let mut slices = [IoSlice::new(&prefix), IoSlice::new(payload)];
    let mut remaining: &mut [IoSlice<'_>] = &mut slices;
    while !remaining.is_empty() {
        let written = stream
            .write_vectored(remaining)
            .await
            .map_err(ServerError::Io)?;
        if written == 0 {
            return Err(ServerError::Io(io::ErrorKind::WriteZero.into()));
        }
        IoSlice::advance_slices(&mut remaining, written);
    }
    stream.flush().await.map_err(ServerError::Io)
}

pub struct RawTcpServer {
    config: ServerConfig,
    handler: Arc<dyn RawTcpHandler>,
    request_limit: Arc<RequestLimiter>,
}

impl RawTcpServer {
    pub fn new(config: ServerConfig, handler: Arc<dyn RawTcpHandler>) -> Self {
        let request_limit = Arc::new(RequestLimiter::new(config.max_in_flight_requests));
        Self {
            config,
            handler,
            request_limit,
        }
    }

    pub(crate) fn new_with_request_limit(
        config: ServerConfig,
        handler: Arc<dyn RawTcpHandler>,
        request_limit: Arc<RequestLimiter>,
    ) -> Self {
        Self {
            config,
            handler,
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
        let addr = SocketAddr::new(self.config.bind_addr, self.config.raw_tcp_port);
        let startup: ServerResult<_> = async {
            let listener = TcpListener::bind(addr).await.map_err(ServerError::Io)?;
            let tls_acceptor = if self.config.raw_tcp_tls {
                crate::tls::install_preferred_crypto_provider();
                let certs = certs_from_base64(&self.config.cert_pem_base64)
                    .map_err(|e| ServerError::Tls(e.to_string()))?;
                let key = privkey_from_base64(&self.config.privkey_pem_base64)
                    .map_err(|e| ServerError::Tls(e.to_string()))?;
                let provider =
                    Arc::new(crate::tls::crypto_provider_for_profile(self.config.tls_profile));
                let mut server_config = rustls::ServerConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|e| ServerError::Tls(e.to_string()))?
                    .with_no_client_auth()
                    .with_single_cert(certs, key)
                    .map_err(|e| ServerError::Tls(e.to_string()))?;
                server_config.ignore_client_order = true;
                server_config.alpn_protocols = vec![b"http/1.1".to_vec(), b"http/1.0".to_vec()];
                Some(TlsAcceptor::from(Arc::new(server_config)))
            } else {
                None
            };
            Ok((listener, tls_acceptor))
        }
        .await;
        let (listener, tls_acceptor) = match startup {
            Ok(startup) => startup,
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
        info!(
            "Raw TCP server listening at {} (tls={})",
            addr, self.config.raw_tcp_tls
        );

        let connection_limit = Arc::new(Semaphore::new(self.config.max_connections.max(1)));
        let handshake_timeout = Duration::from_millis(self.config.handshake_timeout_ms.max(1));
        let mut connection_tasks = JoinSet::new();

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    info!("Raw TCP server shutting down");
                    break;
                }
                Some(result) = connection_tasks.join_next(), if !connection_tasks.is_empty() => {
                    if let Err(error) = result {
                        error!(%error, "Raw TCP connection task failed");
                    }
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, peer)) => {
                            let Ok(connection_permit) = Arc::clone(&connection_limit).try_acquire_owned() else {
                                debug!(%peer, "Raw TCP connection limit reached");
                                continue;
                            };
                            let Ok(request_permit) = Arc::clone(&self.request_limit).try_acquire_owned() else {
                                debug!(%peer, "Global request limit reached for raw TCP connection");
                                continue;
                            };
                            let handler = Arc::clone(&self.handler);
                            let tls_acceptor = tls_acceptor.clone();
                            let is_tls = self.config.raw_tcp_tls;
                            disable_nagle(&stream, peer);
                            connection_tasks.spawn(async move {
                                let _connection_permit = connection_permit;
                                let _request_permit = request_permit;
                                let boxed_stream: DynStream = if let Some(acceptor) = tls_acceptor {
                                    match timeout(handshake_timeout, acceptor.accept(stream)).await {
                                        Ok(Ok(tls_stream)) => Box::new(tls_stream),
                                        Ok(Err(e)) => {
                                            error!("TLS accept failed: {}", e);
                                            return;
                                        }
                                        Err(_) => {
                                            debug!(%peer, "Raw TCP TLS handshake timed out");
                                            return;
                                        }
                                    }
                                } else {
                                    Box::new(stream)
                                };

                                if let Err(e) = handler.handle_stream(boxed_stream, is_tls).await {
                                    error!("Raw TCP handler error: {}", e);
                                }
                            });
                        }
                        Err(e) => {
                            error!("Raw TCP accept failed: {}", e);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        }

        connection_tasks.shutdown().await;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{read_length_prefixed_frame, write_length_prefixed_frame};
    use crate::ServerError;
    use tokio::io::AsyncWriteExt;

    fn frame(payload: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(4 + payload.len());
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes
    }

    #[tokio::test]
    async fn reads_length_prefixed_frame_and_clean_eof() {
        let (mut client, mut server) = tokio::io::duplex(64);
        client.write_all(&frame(b"mesh")).await.unwrap();
        drop(client);

        assert_eq!(
            read_length_prefixed_frame(&mut server, 16).await.unwrap(),
            Some(bytes::Bytes::from_static(b"mesh"))
        );
        assert_eq!(
            read_length_prefixed_frame(&mut server, 16).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn rejects_truncated_length_prefix() {
        let (mut client, mut server) = tokio::io::duplex(64);
        client.write_all(&[0, 0]).await.unwrap();
        drop(client);

        let error = read_length_prefixed_frame(&mut server, 16)
            .await
            .unwrap_err();
        assert!(matches!(error, ServerError::Io(_)));
    }

    #[tokio::test]
    async fn rejects_zero_length_frame() {
        let (mut client, mut server) = tokio::io::duplex(64);
        client.write_all(&0u32.to_be_bytes()).await.unwrap();
        drop(client);

        let error = read_length_prefixed_frame(&mut server, 16)
            .await
            .unwrap_err();
        assert!(matches!(error, ServerError::Config(_)));
    }

    #[tokio::test]
    async fn writes_length_prefixed_frame() {
        let (mut client, mut server) = tokio::io::duplex(64);
        let writer = tokio::spawn(async move {
            write_length_prefixed_frame(&mut client, b"response")
                .await
                .unwrap();
        });

        assert_eq!(
            read_length_prefixed_frame(&mut server, 16).await.unwrap(),
            Some(bytes::Bytes::from_static(b"response"))
        );
        writer.await.unwrap();
    }

    /// Records each write; takes at most `limit` bytes per write.
    struct Recorder {
        writes: Vec<Vec<u8>>,
        limit: usize,
    }

    impl tokio::io::AsyncWrite for Recorder {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let n = buf.len().min(self.limit);
            self.writes.push(buf[..n].to_vec());
            std::task::Poll::Ready(Ok(n))
        }

        fn poll_write_vectored(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            bufs: &[std::io::IoSlice<'_>],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let mut write = Vec::new();
            for buf in bufs {
                let n = buf.len().min(self.limit - write.len());
                write.extend_from_slice(&buf[..n]);
            }
            let n = write.len();
            self.writes.push(write);
            std::task::Poll::Ready(Ok(n))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_frame_goes_out_in_one_write_and_survives_partial_writes() {
        let mut whole = Recorder {
            writes: Vec::new(),
            limit: usize::MAX,
        };
        write_length_prefixed_frame(&mut whole, b"response")
            .await
            .unwrap();
        assert_eq!(whole.writes, vec![frame(b"response")]);

        let mut partial = Recorder {
            writes: Vec::new(),
            limit: 3,
        };
        write_length_prefixed_frame(&mut partial, b"response")
            .await
            .unwrap();
        assert_eq!(partial.writes.concat(), frame(b"response"));
    }
}
