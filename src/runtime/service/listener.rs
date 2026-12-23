//! How a broker gRPC listener takes connections: plaintext, TLS, or, while a
//! deployment moves its clients to TLS, both on the same port.

use std::collections::HashSet;
use std::error::Error;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::FutureExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tonic::body::BoxBody;
use tonic::codegen::{Body, Bytes, Service, http};
use tonic::service::Routes;
use tonic::transport::Server;

use crate::runtime::config::TlsSettings;

type BoxError = Box<dyn Error + Send + Sync>;

/// The first byte of every TLS connection (a handshake record). A plaintext
/// HTTP/2 connection starts with `PRI`, so one byte tells the two apart.
const TLS_HANDSHAKE_RECORD: u8 = 0x16;
/// How long a new connection may stay silent before it is dropped. A gRPC
/// client speaks first, over TLS and plaintext alike.
const FIRST_BYTE_TIMEOUT: Duration = Duration::from_secs(10);
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);
const HANDOFF_QUEUE: usize = 64;
/// Plaintext peers remembered so each is reported once.
const REPORTED_PEERS_MAX: usize = 1024;

/// One listener's server, plus its plaintext twin while
/// `UDB_TLS_ACCEPT_PLAINTEXT` is on.
pub(super) struct ListenerServer<L> {
    name: &'static str,
    main: Server<L>,
    plaintext: Option<Server<L>>,
}

impl<L: Clone> ListenerServer<L> {
    /// Apply the TLS settings to `server`. The certificates are loaded here, so
    /// an unusable one stops startup before anything is served.
    pub(super) fn new(
        name: &'static str,
        server: Server<L>,
        settings: &TlsSettings,
    ) -> Result<Self, Box<dyn Error>> {
        let Some(tls) = super::tls_config_from_settings(settings)? else {
            return Ok(Self {
                name,
                main: server,
                plaintext: None,
            });
        };
        Ok(Self {
            name,
            plaintext: settings.accept_plaintext.then(|| server.clone()),
            main: server.tls_config(tls)?,
        })
    }

    pub(super) async fn serve<F, ResBody>(
        self,
        routes: Routes,
        addr: SocketAddr,
        shutdown: F,
    ) -> Result<(), BoxError>
    where
        F: Future<Output = ()>,
        L: tower::Layer<Routes>,
        L::Service: Service<http::Request<BoxBody>, Response = http::Response<ResBody>>
            + Clone
            + Send
            + 'static,
        <L::Service as Service<http::Request<BoxBody>>>::Future: Send + 'static,
        <L::Service as Service<http::Request<BoxBody>>>::Error: Into<BoxError> + Send,
        ResBody: Body<Data = Bytes> + Send + 'static,
        ResBody::Error: Into<BoxError>,
    {
        if self.plaintext.is_none() {
            let mut server = self.main;
            server
                .add_routes(routes)
                .serve_with_shutdown(addr, shutdown)
                .await?;
            return Ok(());
        }
        let listener = TcpListener::bind(addr).await?;
        self.serve_both(routes, listener, shutdown).await
    }

    /// Serve TLS and plaintext connections of one bound listener.
    async fn serve_both<F, ResBody>(
        self,
        routes: Routes,
        listener: TcpListener,
        shutdown: F,
    ) -> Result<(), BoxError>
    where
        F: Future<Output = ()>,
        L: tower::Layer<Routes>,
        L::Service: Service<http::Request<BoxBody>, Response = http::Response<ResBody>>
            + Clone
            + Send
            + 'static,
        <L::Service as Service<http::Request<BoxBody>>>::Future: Send + 'static,
        <L::Service as Service<http::Request<BoxBody>>>::Error: Into<BoxError> + Send,
        ResBody: Body<Data = Bytes> + Send + 'static,
        ResBody::Error: Into<BoxError>,
    {
        let mut tls_server = self.main;
        let mut plaintext_server = self
            .plaintext
            .ok_or("this listener does not accept plaintext connections")?;
        tracing::warn!(
            listener = self.name,
            "UDB_TLS_ACCEPT_PLAINTEXT is on: this listener serves TLS and plaintext. Each \
             plaintext peer is logged once; turn the setting off when none is left"
        );
        let shutdown = shutdown.shared();
        let (tls_tx, tls_rx) = mpsc::channel(HANDOFF_QUEUE);
        let (plaintext_tx, plaintext_rx) = mpsc::channel(HANDOFF_QUEUE);
        tokio::try_join!(
            async {
                tls_server
                    .add_routes(routes.clone())
                    .serve_with_incoming_shutdown(incoming(tls_rx), shutdown.clone())
                    .await
                    .map_err(BoxError::from)
            },
            async {
                plaintext_server
                    .add_routes(routes.clone())
                    .serve_with_incoming_shutdown(incoming(plaintext_rx), shutdown.clone())
                    .await
                    .map_err(BoxError::from)
            },
            async {
                tokio::select! {
                    () = shutdown.clone() => {}
                    () = split_connections(self.name, listener, tls_tx, plaintext_tx) => {}
                }
                Ok(())
            },
        )?;
        Ok(())
    }
}

fn incoming(
    connections: mpsc::Receiver<TcpStream>,
) -> impl futures::Stream<Item = Result<TcpStream, std::io::Error>> {
    futures::stream::unfold(connections, |mut connections| async move {
        let connection = connections.recv().await?;
        Some((Ok(connection), connections))
    })
}

/// Accept forever, handing each connection to the server its first byte names.
async fn split_connections(
    name: &'static str,
    listener: TcpListener,
    tls: mpsc::Sender<TcpStream>,
    plaintext: mpsc::Sender<TcpStream>,
) {
    let reported = Arc::new(Mutex::new(HashSet::new()));
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(err) => {
                tracing::warn!(listener = name, error = %err, "accepting a connection failed");
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
        };
        let (tls, plaintext, reported) = (tls.clone(), plaintext.clone(), Arc::clone(&reported));
        // Per connection, so a silent peer never holds up the others.
        tokio::spawn(async move {
            let _ = stream.set_nodelay(true);
            let mut first = [0u8; 1];
            match tokio::time::timeout(FIRST_BYTE_TIMEOUT, stream.peek(&mut first)).await {
                Ok(Ok(1)) => {}
                _ => return,
            }
            if first[0] == TLS_HANDSHAKE_RECORD {
                let _ = tls.send(stream).await;
                return;
            }
            if first_report(&reported, peer.ip()) {
                tracing::warn!(
                    listener = name,
                    peer = %peer.ip(),
                    "plaintext connection accepted; this client has not moved to TLS yet"
                );
            }
            let _ = plaintext.send(stream).await;
        });
    }
}

/// Whether `peer` has not been reported yet. Stops remembering (and reporting)
/// new peers at [`REPORTED_PEERS_MAX`].
fn first_report(reported: &Mutex<HashSet<IpAddr>>, peer: IpAddr) -> bool {
    let mut reported = reported
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    reported.len() < REPORTED_PEERS_MAX && reported.insert(peer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
    use tonic_health::pb::HealthCheckRequest;
    use tonic_health::pb::health_client::HealthClient;

    struct Material {
        ca: String,
        server: (String, String),
        client: (String, String),
    }

    fn material() -> Material {
        let ca_key = rcgen::KeyPair::generate().expect("CA key");
        let mut ca_params = rcgen::CertificateParams::new(Vec::new()).expect("CA params");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).expect("CA certificate");
        let leaf = |usage| {
            let key = rcgen::KeyPair::generate().expect("leaf key");
            let mut params =
                rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("leaf params");
            params.extended_key_usages = vec![usage];
            let cert = params.signed_by(&key, &ca, &ca_key).expect("leaf");
            (cert.pem(), key.serialize_pem())
        };
        Material {
            ca: ca.pem(),
            server: leaf(rcgen::ExtendedKeyUsagePurpose::ServerAuth),
            client: leaf(rcgen::ExtendedKeyUsagePurpose::ClientAuth),
        }
    }

    /// Serve a health check that records whether each caller had a certificate.
    async fn serve(settings: TlsSettings) -> (SocketAddr, Arc<Mutex<Vec<bool>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let (_reporter, health) = tonic_health::server::health_reporter();
        let health =
            tonic::codegen::InterceptedService::new(health, move |request: tonic::Request<()>| {
                record
                    .lock()
                    .expect("record")
                    .push(request.peer_certs().is_some());
                Ok(request)
            });
        let server = ListenerServer::new("test", Server::builder(), &settings).expect("server");
        let routes = Routes::new(health);
        if settings.accept_plaintext {
            tokio::spawn(server.serve_both(routes, listener, std::future::pending()));
        } else {
            drop(listener);
            tokio::spawn(server.serve(routes, addr, std::future::pending()));
        }
        (addr, seen)
    }

    async fn check(endpoint: Endpoint) -> Result<(), String> {
        let mut last = String::new();
        // The non-split listener binds inside the spawned task.
        for _ in 0..40 {
            match endpoint.connect().await {
                Ok(channel) => return call(channel).await,
                Err(err) => last = format!("{err:?}"),
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Err(last)
    }

    async fn call(channel: Channel) -> Result<(), String> {
        HealthClient::new(channel)
            .check(HealthCheckRequest::default())
            .await
            .map(|_| ())
            .map_err(|status| status.to_string())
    }

    fn plaintext(addr: SocketAddr) -> Endpoint {
        Endpoint::from_shared(format!("http://{addr}")).expect("endpoint")
    }

    fn tls(addr: SocketAddr, material: &Material, with_certificate: bool) -> Endpoint {
        let mut config = ClientTlsConfig::new()
            .domain_name("localhost")
            .ca_certificate(Certificate::from_pem(&material.ca));
        if with_certificate {
            config = config.identity(Identity::from_pem(&material.client.0, &material.client.1));
        }
        Endpoint::from_shared(format!("https://{addr}"))
            .expect("endpoint")
            .tls_config(config)
            .expect("client TLS")
    }

    fn settings(material: &Material, optional: bool, accept_plaintext: bool) -> TlsSettings {
        TlsSettings {
            cert_pem: Some(material.server.0.clone()),
            key_pem: Some(material.server.1.clone()),
            client_ca_pem: Some(material.ca.clone()),
            client_cert: optional.then(|| "optional".to_string()),
            accept_plaintext,
            ..TlsSettings::default()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rollout_listener_serves_plaintext_tls_and_mtls_clients_on_one_port() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let material = material();
        let (addr, seen) = serve(settings(&material, true, true)).await;

        // A silent connection must not hold up the clients after it.
        let _silent = TcpStream::connect(addr).await.expect("silent peer");
        check(plaintext(addr)).await.expect("plaintext client");
        check(tls(addr, &material, false))
            .await
            .expect("TLS client without a certificate");
        check(tls(addr, &material, true))
            .await
            .expect("TLS client with a certificate");
        assert_eq!(*seen.lock().expect("seen"), vec![false, false, true]);

        // Optional is not unverified: another CA's certificate is refused.
        let mut foreign = self::material();
        foreign.ca = material.ca.clone();
        check(tls(addr, &foreign, true))
            .await
            .expect_err("a certificate the client CA did not sign");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_ca_alone_still_requires_a_certificate_and_tls() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let material = material();
        let (addr, seen) = serve(settings(&material, false, false)).await;
        check(tls(addr, &material, true))
            .await
            .expect("mTLS client");
        check(tls(addr, &material, false))
            .await
            .expect_err("no certificate");
        check(plaintext(addr)).await.expect_err("plaintext");
        assert_eq!(*seen.lock().expect("seen"), vec![true]);
    }

    #[test]
    fn a_plaintext_peer_is_reported_once() {
        let reported = Mutex::new(HashSet::new());
        let peer = IpAddr::from([10, 0, 0, 7]);
        assert!(first_report(&reported, peer));
        assert!(!first_report(&reported, peer));
    }
}
