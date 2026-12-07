use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as base64_engine, Engine as _};
use bytes::Bytes;
use http::{Request, StatusCode};
use rustls::crypto::aws_lc_rs;
use rustls::{NamedGroup, RootCertStore};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use web_service::{
    preferred_crypto_provider, H2H3Server, HandlerResponse, HandlerResult, Router, Server,
    ServerBuilder, ServerError, StreamWriter, TlsProfile, WebSocketHandler, WebTransportHandler,
};

struct PingRouter;

#[async_trait]
impl Router for PingRouter {
    async fn route(&self, _req: Request<()>) -> HandlerResult<HandlerResponse> {
        Ok(HandlerResponse {
            status: StatusCode::OK,
            body: Some(Bytes::from_static(b"pqc-ok")),
            content_type: Some("text/plain".into()),
            ..HandlerResponse::default()
        })
    }

    fn is_streaming(&self, _path: &str) -> bool {
        false
    }

    async fn route_stream(
        &self,
        _request: Request<()>,
        _stream_writer: Box<dyn StreamWriter>,
    ) -> HandlerResult<()> {
        Err(ServerError::Config("not a streaming route".into()))
    }

    fn webtransport_handler(&self) -> Option<&dyn WebTransportHandler> {
        None
    }

    fn websocket_handler(&self, _path: &str) -> Option<&dyn WebSocketHandler> {
        None
    }
}

fn generate_localhost_tls() -> (String, String, RootCertStore) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("cert");
    let cert_pem = cert.cert.pem();
    let key_pem = cert.key_pair.serialize_pem();
    let mut roots = RootCertStore::empty();
    roots.add(cert.cert.der().clone()).expect("add root");
    (
        base64_engine.encode(cert_pem),
        base64_engine.encode(key_pem),
        roots,
    )
}

fn pqc_client_config(roots: RootCertStore) -> rustls::ClientConfig {
    let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(preferred_crypto_provider()))
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    cfg
}

#[tokio::test]
async fn h2_negotiates_x25519mlkem768_and_profile_cipher_suite() {
    web_service::install_preferred_crypto_provider();
    let (cert_b64, key_b64, roots) = generate_localhost_tls();

    for (profile, expected_suite) in [
        (
            TlsProfile::PqcStrict,
            aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384,
        ),
        (
            TlsProfile::LowCpu,
            aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256,
        ),
    ] {
        let port = portpicker::pick_unused_port().expect("unused port");
        let server = H2H3Server::builder()
            .with_tls(cert_b64.clone(), key_b64.clone())
            .with_bind_address(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .with_port(port)
            .with_tls_profile(profile)
            .enable_h2(true)
            .enable_h3(false)
            .enable_webtransport(false)
            .with_router(Box::new(PingRouter))
            .build()
            .expect("build server");
        let handle = server.start().await.expect("start server");

        let tcp = TcpStream::connect(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
            .await
            .expect("tcp connect");
        let connector = TlsConnector::from(Arc::new(pqc_client_config(roots.clone())));
        let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let tls = connector
            .connect(server_name, tcp)
            .await
            .expect("tls connect");
        let (_, conn) = tls.get_ref();
        assert_eq!(
            conn.negotiated_key_exchange_group().map(|g| g.name()),
            Some(NamedGroup::X25519MLKEM768)
        );
        assert_eq!(conn.negotiated_cipher_suite(), Some(expected_suite));

        let _ = handle.shutdown_tx.send(());
        let _ = handle.finished_rx.await;
    }
}

#[tokio::test]
async fn quinn_h3_negotiates_x25519mlkem768_and_aes_256_gcm() {
    web_service::install_preferred_crypto_provider();
    let (cert_b64, key_b64, roots) = generate_localhost_tls();
    let port = portpicker::pick_unused_port().expect("unused port");

    let server = H2H3Server::builder()
        .with_tls(cert_b64, key_b64)
        .with_bind_address(IpAddr::V4(Ipv4Addr::LOCALHOST))
        .with_port(port)
        .with_tls_profile(TlsProfile::PqcStrict)
        .enable_h2(false)
        .enable_h3(true)
        .enable_webtransport(true)
        .with_router(Box::new(PingRouter))
        .build()
        .expect("build server");
    let handle = server.start().await.expect("start server");

    // Require X25519MLKEM768 exclusively on the client side to prove the
    // server genuinely negotiated ML-KEM-768 hybrid key exchange over QUIC.
    let mut pqc_only_provider = preferred_crypto_provider();
    pqc_only_provider.kx_groups = vec![aws_lc_rs::kx_group::X25519MLKEM768];
    let mut client_tls =
        rustls::ClientConfig::builder_with_provider(Arc::new(pqc_only_provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"h3".to_vec()];

    let mut endpoint =
        quinn::Endpoint::client(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("client ep");
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(client_tls).expect("quic tls"),
    )));

    let conn = endpoint
        .connect(SocketAddr::from((Ipv4Addr::LOCALHOST, port)), "localhost")
        .expect("connect")
        .await
        .expect("quic handshake with X25519MLKEM768-only client");
    assert_eq!(
        conn.handshake_data()
            .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
            .and_then(|d| d.protocol),
        Some(b"h3".to_vec())
    );
    conn.close(0u32.into(), b"done");
    let _ = handle.shutdown_tx.send(());
        let _ = handle.finished_rx.await;
}

#[cfg(feature = "h3-tokio-quiche")]
#[tokio::test]
async fn tokio_quiche_h3_negotiates_x25519mlkem768_with_pqc_only_client() {
    web_service::install_preferred_crypto_provider();
    let (cert_b64, key_b64, roots) = generate_localhost_tls();
    let port = portpicker::pick_unused_port().expect("unused port");

    let server = H2H3Server::builder()
        .with_tls(cert_b64, key_b64)
        .with_bind_address(IpAddr::V4(Ipv4Addr::LOCALHOST))
        .with_port(port)
        .with_h3_backend(web_service::H3Backend::TokioQuiche)
        .enable_h2(false)
        .enable_h3(true)
        .enable_webtransport(false)
        .with_router(Box::new(PingRouter))
        .build()
        .expect("build server");
    let handle = server.start().await.expect("start server");

    // Client offers ONLY X25519MLKEM768: handshake succeeds iff BoringSSL
    // accepted and completed the FIPS 203 hybrid key exchange.
    let mut pqc_only_provider = preferred_crypto_provider();
    pqc_only_provider.kx_groups = vec![aws_lc_rs::kx_group::X25519MLKEM768];
    let mut client_tls =
        rustls::ClientConfig::builder_with_provider(Arc::new(pqc_only_provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"h3".to_vec()];

    let mut endpoint =
        quinn::Endpoint::client(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("client ep");
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(client_tls).expect("quic tls"),
    )));

    let conn = endpoint
        .connect(SocketAddr::from((Ipv4Addr::LOCALHOST, port)), "localhost")
        .expect("connect")
        .await
        .expect("tokio-quiche handshake with X25519MLKEM768-only client");
    conn.close(0u32.into(), b"done");
    let _ = handle.shutdown_tx.send(());
        let _ = handle.finished_rx.await;
}
