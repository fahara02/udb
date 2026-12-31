//! The API key session against a fake broker: an in-process gRPC server that
//! serves `AuthnService.Authenticate` only.

use std::convert::Infallible;
use std::sync::atomic::{AtomicU32, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tonic::codegen::{http, BoxFuture, Context, Poll, Service};
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Response, Status};
use udb_client::proto::udb::core::authn::services::v1 as authn;
use udb_client::{ApiKeySession, Metadata};

const ACCEPT: u8 = 0;
const REVOKED: u8 = 1;
const OUTAGE: u8 = 2;

#[derive(Default)]
struct Broker {
    exchanges: AtomicU32,
    mode: AtomicU8,
}

#[derive(Clone)]
struct FakeAuthn(Arc<Broker>);

struct Authenticate(Arc<Broker>);

impl tonic::server::NamedService for FakeAuthn {
    const NAME: &'static str = "udb.core.authn.services.v1.AuthnService";
}

impl tonic::server::UnaryService<authn::AuthnRequest> for Authenticate {
    type Response = authn::AuthnResponse;
    type Future = BoxFuture<Response<authn::AuthnResponse>, Status>;

    fn call(&mut self, request: Request<authn::AuthnRequest>) -> Self::Future {
        let broker = self.0.clone();
        Box::pin(async move {
            let n = broker.exchanges.fetch_add(1, Ordering::SeqCst) + 1;
            // Long enough for concurrent callers to pile up behind one exchange.
            tokio::time::sleep(Duration::from_millis(50)).await;
            match broker.mode.load(Ordering::SeqCst) {
                REVOKED => return Err(Status::unauthenticated("api key is revoked")),
                OUTAGE => return Err(Status::unavailable("broker is restarting")),
                _ => {}
            }
            assert_eq!(request.get_ref().api_key, "key-1");
            assert!(request.metadata().get("authorization").is_none());
            assert!(request.metadata().get("x-api-key").is_none());
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_secs() as i64;
            Ok(Response::new(authn::AuthnResponse {
                access_token: format!("access-{n}"),
                expires_at_unix: now + 3600,
                principal: Some(authn::Principal {
                    principal_id: "svc-1".into(),
                    subject: "svc-1".into(),
                    tenant_id: "tenant-canonical".into(),
                    project_id: "project-canonical".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }))
        })
    }
}

impl Service<http::Request<tonic::body::Body>> for FakeAuthn {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Infallible>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let method = Authenticate(self.0.clone());
        Box::pin(async move {
            assert_eq!(
                request.uri().path(),
                "/udb.core.authn.services.v1.AuthnService/Authenticate"
            );
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(grpc.unary(method, request).await)
        })
    }
}

async fn start() -> (Arc<Broker>, Channel) {
    let broker = Arc::new(Broker::default());
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("address")).expect("bind");
    let address = incoming.local_addr().expect("local address");
    let server = Server::builder().add_service(FakeAuthn(broker.clone()));
    tokio::spawn(server.serve_with_incoming(incoming));
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .connect_lazy();
    (broker, channel)
}

fn meta() -> Metadata {
    Metadata::new("tenant-alias")
}

#[tokio::test(flavor = "multi_thread")]
async fn many_calls_make_one_exchange() {
    let (broker, channel) = start().await;
    let session = ApiKeySession::new(channel, "key-1", meta());
    let calls: Vec<_> = (0..32)
        .map(|_| {
            let session = session.clone();
            tokio::spawn(async move { session.access_token().await })
        })
        .collect();
    for call in calls {
        assert_eq!(call.await.expect("join").expect("token"), "access-1");
    }
    assert_eq!(broker.exchanges.load(Ordering::SeqCst), 1);
    let sent = session.authenticated_metadata().await.expect("metadata");
    assert_eq!(sent.tenant_id, "tenant-canonical");
    assert_eq!(sent.project_id, "project-canonical");
    assert_eq!(sent.bearer_token, "access-1");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bearer_is_renewed_again_and_again() {
    let (broker, channel) = start().await;
    // A skew longer than the bearer's life: every call is due.
    let session = ApiKeySession::with_skew(channel, "key-1", meta(), Duration::from_secs(7200));
    for n in 1..=4 {
        assert_eq!(
            session.access_token().await.expect("token"),
            format!("access-{n}")
        );
    }
    assert_eq!(broker.exchanges.load(Ordering::SeqCst), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_key_fails_clearly_and_is_not_retried_in_a_loop() {
    let (broker, channel) = start().await;
    let session = ApiKeySession::with_skew(channel, "key-1", meta(), Duration::from_secs(7200));
    session.access_token().await.expect("first exchange");
    broker.mode.store(REVOKED, Ordering::SeqCst);
    for _ in 0..5 {
        let err = session.access_token().await.expect_err("revoked");
        assert_eq!(err.code(), Code::Unauthenticated);
        assert!(err.message().contains("revoked"), "{err}");
    }
    assert_eq!(broker.exchanges.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_outage_keeps_the_valid_bearer() {
    let (broker, channel) = start().await;
    let session = ApiKeySession::with_skew(channel, "key-1", meta(), Duration::from_secs(7200));
    session.access_token().await.expect("first exchange");
    broker.mode.store(OUTAGE, Ordering::SeqCst);
    for _ in 0..5 {
        assert_eq!(session.access_token().await.expect("kept"), "access-1");
    }
    assert_eq!(broker.exchanges.load(Ordering::SeqCst), 2);
    assert_eq!(
        session.last_error().await.map(|e| e.code()),
        Some(Code::Unavailable)
    );
    // Once the backoff has passed and the broker is back, it renews.
    broker.mode.store(ACCEPT, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(session.access_token().await.expect("renewed"), "access-3");
    assert!(session.last_error().await.is_none());
}
