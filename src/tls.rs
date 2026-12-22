//! Cross-platform `#![forbid(unsafe_code)]` Tokio TLS 1.3 and mutual TLS (mTLS)
//! transport layer built on [`rustls`] and [`tokio_rustls`].
//!
//! Provides:
//! - [`TlsTransportConfig`] with ergonomic PEM and DER mTLS builders pinned to
//!   TLS 1.3 (`rustls::crypto::ring`) with ALPN negotiation and `max_early_data_size = 0`.
//! - [`TokioTlsStream`] supporting full-duplex splitting ([`TokioTlsReadHalf`] /
//!   [`TokioTlsWriteHalf`]) implementing [`crate::remote::AsyncFrameRead`] and
//!   [`crate::remote::AsyncFrameWrite`].
//! - Lossless Shard 0 to Shard K stream re-registration via `std::net::TcpStream`
//!   handoff so live accepted TLS connections run directly on their target shard's
//!   Tokio I/O reactor on Linux, macOS, and Windows.

use core::fmt;
#[cfg(not(loom))]
use core::{
    pin::Pin,
    task::{Context, Poll},
};
#[cfg(not(loom))]
use std::io::IoSlice;
use std::{io, net::SocketAddr, sync::Arc};

use rustls::{
    ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier, version::TLS13,
};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
#[cfg(not(loom))]
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf},
    net::TcpStream,
};
#[cfg(not(loom))]
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

/// Re-export of [`rustls`] for downstream configuration builders.
pub use rustls;
/// Re-export of [`rustls_pki_types`] for certificates, private keys, and server names.
pub use rustls_pki_types;

#[cfg(not(loom))]
use actor_core::cluster::{AsyncFrameRead, AsyncFrameWrite, ClusterIoError};

#[cfg(not(loom))]
use crate::remote::driver::write_all_slices_async;

/// Default ALPN protocol identifier negotiated by `actors-tokio` cluster TLS links.
pub const DEFAULT_CLUSTER_ALPN: &[u8] = b"actors-tokio/1";

/// Errors returned while constructing TLS/mTLS configurations from PEM or DER material.
#[derive(Debug)]
pub enum TlsConfigError {
    /// Failed to parse PEM or DER certificate or private key material.
    InvalidKeyMaterial(String),
    /// Failed to construct a [`rustls`] client, server, or WebPKI verifier configuration.
    Rustls(String),
}

impl fmt::Display for TlsConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidKeyMaterial(msg) => write!(f, "invalid TLS key material: {msg}"),
            Self::Rustls(msg) => write!(f, "rustls configuration error: {msg}"),
        }
    }
}

impl std::error::Error for TlsConfigError {}

impl From<TlsConfigError> for io::Error {
    fn from(err: TlsConfigError) -> Self {
        Self::new(io::ErrorKind::InvalidInput, err.to_string())
    }
}

type PeerSniResolver = Arc<dyn Fn(SocketAddr) -> ServerName<'static> + Send + Sync>;

/// Reusable TLS 1.3 / mTLS configuration for [`TokioTlsStream`] and cluster peer links.
#[derive(Clone)]
pub struct TlsTransportConfig {
    /// Server-side [`rustls::ServerConfig`] used to accept inbound connections.
    pub server_config: Arc<ServerConfig>,
    /// Client-side [`rustls::ClientConfig`] used to dial outbound connections.
    pub client_config: Arc<ClientConfig>,
    /// Default SNI [`ServerName`] verified on outbound connections.
    pub default_server_name: ServerName<'static>,
    peer_sni_resolver: Option<PeerSniResolver>,
}

impl fmt::Debug for TlsTransportConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsTransportConfig")
            .field("default_server_name", &self.default_server_name)
            .field("has_peer_sni_resolver", &self.peer_sni_resolver.is_some())
            .finish()
    }
}

impl TlsTransportConfig {
    /// Wraps pre-built [`rustls::ServerConfig`] and [`rustls::ClientConfig`] handles.
    pub fn new(
        server_config: Arc<ServerConfig>,
        client_config: Arc<ClientConfig>,
        default_server_name: ServerName<'static>,
    ) -> Self {
        Self {
            server_config,
            client_config,
            default_server_name,
            peer_sni_resolver: None,
        }
    }

    /// Builds a strict TLS 1.3 mutual TLS (mTLS) configuration from PEM-encoded CA bundle,
    /// node certificate chain, and private key.
    ///
    /// Both inbound peers (via [`WebPkiClientVerifier`]) and outbound peers must present a
    /// valid certificate chain signed by `ca_pem`.
    pub fn from_pem_mtls(
        ca_pem: &[u8],
        cert_pem: &[u8],
        key_pem: &[u8],
        default_server_name: impl AsRef<str>,
        alpn_protocols: &[&[u8]],
    ) -> Result<Self, TlsConfigError> {
        let ca_certs = parse_pem_certs(ca_pem)?;
        let node_certs = parse_pem_certs(cert_pem)?;
        let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|err| {
            TlsConfigError::InvalidKeyMaterial(format!("parse private key PEM failed: {err}"))
        })?;
        Self::from_der_mtls(
            ca_certs,
            node_certs,
            key,
            default_server_name,
            alpn_protocols,
        )
    }

    /// Builds a strict TLS 1.3 mutual TLS (mTLS) configuration from DER-encoded CA
    /// certificates, node certificate chain, and private key.
    pub fn from_der_mtls(
        ca_certs: Vec<CertificateDer<'static>>,
        cert_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
        default_server_name: impl AsRef<str>,
        alpn_protocols: &[&[u8]],
    ) -> Result<Self, TlsConfigError> {
        if ca_certs.is_empty() {
            return Err(TlsConfigError::InvalidKeyMaterial(String::from(
                "at least one CA certificate is required for mTLS",
            )));
        }
        if cert_chain.is_empty() {
            return Err(TlsConfigError::InvalidKeyMaterial(String::from(
                "certificate chain must not be empty",
            )));
        }
        let server_name =
            ServerName::try_from(default_server_name.as_ref().to_owned()).map_err(|err| {
                TlsConfigError::InvalidKeyMaterial(format!("invalid default server name: {err}"))
            })?;

        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut root_store = RootCertStore::empty();
        for cert in ca_certs {
            root_store.add(cert).map_err(|err| {
                TlsConfigError::InvalidKeyMaterial(format!("add CA cert to root store: {err}"))
            })?;
        }
        let root_arc = Arc::new(root_store);

        let client_verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::clone(&root_arc),
            Arc::clone(&provider),
        )
        .build()
        .map_err(|err| {
            TlsConfigError::Rustls(format!("build WebPkiClientVerifier failed: {err}"))
        })?;

        let mut server_cfg = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&TLS13])
            .map_err(|err| TlsConfigError::Rustls(format!("server TLS 1.3 versions: {err}")))?
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(cert_chain.clone(), private_key.clone_key())
            .map_err(|err| TlsConfigError::Rustls(format!("server cert/key setup: {err}")))?;
        server_cfg.alpn_protocols = alpn_protocols.iter().map(|p| p.to_vec()).collect();
        server_cfg.max_early_data_size = 0;

        let mut client_cfg = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&TLS13])
            .map_err(|err| TlsConfigError::Rustls(format!("client TLS 1.3 versions: {err}")))?
            .with_root_certificates(root_arc)
            .with_client_auth_cert(cert_chain, private_key)
            .map_err(|err| TlsConfigError::Rustls(format!("client cert/key setup: {err}")))?;
        client_cfg.alpn_protocols = alpn_protocols.iter().map(|p| p.to_vec()).collect();

        Ok(Self::new(
            Arc::new(server_cfg),
            Arc::new(client_cfg),
            server_name,
        ))
    }

    /// Builds a standalone TLS 1.3 [`ServerConfig`] from PEM material with optional mTLS
    /// client CA verification.
    pub fn server_config_from_pem(
        cert_pem: &[u8],
        key_pem: &[u8],
        client_ca_pem: Option<&[u8]>,
        alpn_protocols: &[&[u8]],
    ) -> Result<Arc<ServerConfig>, TlsConfigError> {
        let certs = parse_pem_certs(cert_pem)?;
        let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|err| {
            TlsConfigError::InvalidKeyMaterial(format!("parse private key PEM failed: {err}"))
        })?;
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&TLS13])
            .map_err(|err| TlsConfigError::Rustls(format!("server TLS 1.3 versions: {err}")))?;

        let mut cfg = if let Some(ca_bytes) = client_ca_pem {
            let ca_certs = parse_pem_certs(ca_bytes)?;
            let mut roots = RootCertStore::empty();
            for c in ca_certs {
                roots.add(c).map_err(|err| {
                    TlsConfigError::InvalidKeyMaterial(format!("add client CA cert: {err}"))
                })?;
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|err| {
                    TlsConfigError::Rustls(format!("build WebPkiClientVerifier: {err}"))
                })?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(|err| TlsConfigError::Rustls(format!("server cert/key setup: {err}")))?
        } else {
            builder
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(|err| TlsConfigError::Rustls(format!("server cert/key setup: {err}")))?
        };

        cfg.alpn_protocols = alpn_protocols.iter().map(|p| p.to_vec()).collect();
        cfg.max_early_data_size = 0;
        Ok(Arc::new(cfg))
    }

    /// Registers a per-peer SNI resolver overriding [`Self::default_server_name`] when
    /// dialing a specific remote [`SocketAddr`].
    #[must_use]
    pub fn with_peer_server_name(
        mut self,
        resolver: impl Fn(SocketAddr) -> ServerName<'static> + Send + Sync + 'static,
    ) -> Self {
        self.peer_sni_resolver = Some(Arc::new(resolver));
        self
    }

    /// Resolves the SNI [`ServerName`] to verify when dialing `addr`.
    pub fn server_name_for(&self, addr: SocketAddr) -> ServerName<'static> {
        if let Some(ref resolver) = self.peer_sni_resolver {
            resolver(addr)
        } else {
            self.default_server_name.clone()
        }
    }
}

fn parse_pem_certs(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsConfigError> {
    let mut out = Vec::new();
    for item in CertificateDer::pem_slice_iter(pem) {
        let cert = item.map_err(|err| {
            TlsConfigError::InvalidKeyMaterial(format!("parse certificate PEM failed: {err}"))
        })?;
        out.push(cert);
    }
    if out.is_empty() {
        return Err(TlsConfigError::InvalidKeyMaterial(String::from(
            "PEM input contained zero certificates",
        )));
    }
    Ok(out)
}

#[cfg(not(loom))]
mod stream_io {
    use super::*;

    /// Internal TCP wrapper allowing a live `tokio_rustls::TlsStream` to detach its
    /// `tokio::net::TcpStream` from Shard 0's I/O reactor (`into_std`) and re-register it
    /// directly onto Shard K's Tokio I/O reactor (`from_std`) without losing TLS state.
    #[derive(Debug)]
    struct RebindableTcp(Option<TcpStream>);

    impl AsyncRead for RebindableTcp {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            match self.0.as_mut() {
                Some(tcp) => Pin::new(tcp).poll_read(cx, buf),
                None => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "TLS underlying TCP stream detached",
                ))),
            }
        }
    }

    impl AsyncWrite for RebindableTcp {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            match self.0.as_mut() {
                Some(tcp) => Pin::new(tcp).poll_write(cx, buf),
                None => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "TLS underlying TCP stream detached",
                ))),
            }
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            match self.0.as_mut() {
                Some(tcp) => Pin::new(tcp).poll_write_vectored(cx, bufs),
                None => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "TLS underlying TCP stream detached",
                ))),
            }
        }

        fn is_write_vectored(&self) -> bool {
            self.0.as_ref().is_some_and(AsyncWrite::is_write_vectored)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.0.as_mut() {
                Some(tcp) => Pin::new(tcp).poll_flush(cx),
                None => Poll::Ready(Ok(())),
            }
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.0.as_mut() {
                Some(tcp) => Pin::new(tcp).poll_shutdown(cx),
                None => Poll::Ready(Ok(())),
            }
        }
    }

    /// Encrypted Tokio TLS 1.3 / mTLS stream supporting full-duplex splitting and
    /// reactor-affine Shard 0 to Shard K handoff.
    pub struct TokioTlsStream {
        inner: TlsStream<RebindableTcp>,
    }

    impl fmt::Debug for TokioTlsStream {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("TokioTlsStream").finish()
        }
    }

    impl TokioTlsStream {
        /// Performs a client-side TLS handshake over `tcp`.
        pub async fn connect(
            tcp: TcpStream,
            config: Arc<ClientConfig>,
            server_name: ServerName<'static>,
        ) -> io::Result<Self> {
            let connector = TlsConnector::from(config);
            let client_stream = connector
                .connect(server_name, RebindableTcp(Some(tcp)))
                .await?;
            Ok(Self {
                inner: TlsStream::Client(client_stream),
            })
        }

        /// Performs a server-side TLS handshake over `tcp`.
        pub async fn accept(tcp: TcpStream, config: Arc<ServerConfig>) -> io::Result<Self> {
            let acceptor = TlsAcceptor::from(config);
            let server_stream = acceptor.accept(RebindableTcp(Some(tcp))).await?;
            Ok(Self {
                inner: TlsStream::Server(server_stream),
            })
        }

        /// Splits this TLS stream into full-duplex read and write halves.
        pub fn split(self) -> (TokioTlsReadHalf, TokioTlsWriteHalf) {
            let (r, w) = tokio::io::split(self.inner);
            (
                TokioTlsReadHalf { inner: r },
                TokioTlsWriteHalf { inner: w },
            )
        }

        pub(crate) fn into_rebind_parts(mut self) -> io::Result<(std::net::TcpStream, Self)> {
            let tcp = match &mut self.inner {
                TlsStream::Server(s) => s.get_mut().0.0.take(),
                TlsStream::Client(c) => c.get_mut().0.0.take(),
            }
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::BrokenPipe, "TCP stream already detached")
            })?;
            let std_tcp = tcp.into_std()?;
            Ok((std_tcp, self))
        }

        pub(crate) fn rebind_tcp(&mut self, tcp: TcpStream) {
            match &mut self.inner {
                TlsStream::Server(s) => s.get_mut().0.0 = Some(tcp),
                TlsStream::Client(c) => c.get_mut().0.0 = Some(tcp),
            }
        }
    }

    /// Read half of a split [`TokioTlsStream`].
    pub struct TokioTlsReadHalf {
        inner: ReadHalf<TlsStream<RebindableTcp>>,
    }

    impl fmt::Debug for TokioTlsReadHalf {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("TokioTlsReadHalf").finish()
        }
    }

    /// Write half of a split [`TokioTlsStream`].
    pub struct TokioTlsWriteHalf {
        inner: WriteHalf<TlsStream<RebindableTcp>>,
    }

    impl fmt::Debug for TokioTlsWriteHalf {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("TokioTlsWriteHalf").finish()
        }
    }

    impl AsyncFrameRead for TokioTlsStream {
        #[inline]
        async fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> Result<usize, ClusterIoError> {
            self.inner.read_buf(buf).await.map_err(ClusterIoError::from)
        }
    }

    impl AsyncFrameWrite for TokioTlsStream {
        #[inline]
        async fn write_all_slices(&mut self, bufs: &[&[u8]]) -> Result<(), ClusterIoError> {
            write_all_slices_async(&mut self.inner, bufs).await?;
            self.inner.flush().await.map_err(ClusterIoError::from)
        }
    }

    impl AsyncFrameRead for TokioTlsReadHalf {
        #[inline]
        async fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> Result<usize, ClusterIoError> {
            self.inner.read_buf(buf).await.map_err(ClusterIoError::from)
        }
    }

    impl AsyncFrameWrite for TokioTlsWriteHalf {
        #[inline]
        async fn write_all_slices(&mut self, bufs: &[&[u8]]) -> Result<(), ClusterIoError> {
            write_all_slices_async(&mut self.inner, bufs).await?;
            self.inner.flush().await.map_err(ClusterIoError::from)
        }
    }
}

#[cfg(not(loom))]
pub use self::stream_io::{TokioTlsReadHalf, TokioTlsStream, TokioTlsWriteHalf};
