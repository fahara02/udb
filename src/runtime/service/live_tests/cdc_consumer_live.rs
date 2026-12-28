//! Real DataBroker settlement and named delivery against PostgreSQL. Signed
//! credentials traverse the production resolver; ordinary scopes stay narrow.
//! Building the existing idle CdcEngine requires the Kafka feature, as in the
//! LiveQuery journal tests. No tailer or Kafka delivery runs in this fixture.
use super::data_plane_live::{
    dp_insert_allow_rule, dp_live_pg_dsn, dp_pool, dp_prepare_deny_db, dp_service_deny,
    dp_warm_authz,
};
use crate::generation::CatalogManifest;
use crate::proto::data_broker_client::DataBrokerClient;
use crate::proto::data_broker_server::{DataBroker, DataBrokerServer};
use crate::proto::udb::core::authn::entity::v1 as authn_entity;
use crate::proto::udb::core::authn::services::v1 as authn;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::proto::{AckCdcEventsRequest, CdcSubscriptionRequest};
use crate::runtime::cdc::{CdcConfig, CdcEngine};
use crate::runtime::credential_layer::{CredentialResolveLayer, PreresolvedCredentials};
use crate::runtime::security::{SecurityConfig, sign_access_token};
use crate::runtime::service::DataBrokerService;
use crate::runtime::system::{SystemCatalogConfig, ensure_system_catalog};
use futures::StreamExt;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::{Code, Request};
use uuid::Uuid;

mod groups;

// Capture actual resolved evidence for deterministic lazy-stream polling below.
// This transport adapter never manufactures a principal or revalidation handle.
#[derive(Clone)]
struct CaptureLayer(Arc<Mutex<Option<PreresolvedCredentials>>>);
#[derive(Clone)]
struct CaptureService<S> {
    inner: S,
    captured: Arc<Mutex<Option<PreresolvedCredentials>>>,
}
impl<S> tower::Layer<S> for CaptureLayer {
    type Service = CaptureService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        CaptureService {
            inner,
            captured: self.0.clone(),
        }
    }
}
impl<S, B> tower::Service<tonic::codegen::http::Request<B>> for CaptureService<S>
where
    S: tower::Service<tonic::codegen::http::Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;
    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }
    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        if let Some(principal) = request.extensions().get::<PreresolvedCredentials>() {
            *self.captured.lock().expect("credential capture lock") = Some(principal.clone());
        }
        self.inner.call(request)
    }
}

struct SecurityRestore(SecurityConfig);
impl Drop for SecurityRestore {
    fn drop(&mut self) {
        SecurityConfig::install_global(self.0.clone());
    }
}

struct Fixture {
    pool: sqlx::PgPool,
    service: DataBrokerService,
    engine: Arc<CdcEngine>,
    remote: Arc<CdcEngine>,
    client: DataBrokerClient<tonic::transport::Channel>,
    captured: Arc<Mutex<Option<PreresolvedCredentials>>>,
    shutdown: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
    tenant: String,
    topic: String,
    users: Vec<String>,
    tokens: Vec<String>,
    security: SecurityConfig,
    _restore: SecurityRestore,
}

async fn build_engine(pool: &sqlx::PgPool, dsn: &str, load_policy: bool) -> Arc<CdcEngine> {
    let metrics: Arc<dyn crate::metrics::MetricsRecorder> = Arc::new(crate::metrics::NoopMetrics);
    let config = CdcConfig::default();
    #[cfg(feature = "redis")]
    let engine = CdcEngine::new(
        pool.clone(),
        None,
        "127.0.0.1:1",
        dsn.to_string(),
        metrics,
        config,
    );
    #[cfg(not(feature = "redis"))]
    let engine = CdcEngine::new(
        pool.clone(),
        "127.0.0.1:1",
        dsn.to_string(),
        metrics,
        config,
    );
    let engine = Arc::new(engine.expect("idle CDC engine for actual journal reads"));
    if load_policy {
        engine
            .load_topic_policies()
            .await
            .expect("load actual topic policies");
    }
    engine
}

fn token(
    security: &SecurityConfig,
    tenant: &str,
    user: &str,
    identity: &str,
    scopes: &[String],
) -> String {
    sign_access_token(
        security,
        user,
        tenant,
        "default",
        scopes,
        &[],
        identity,
        &format!("cdc-fixture-{}", Uuid::new_v4()),
        "pwd",
        if identity.is_empty() {
            0
        } else {
            authn_entity::AccountKind::ServiceAccount as i32
        },
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .expect("sign actual fixture bearer")
    .expect("fixture signing key configured")
    .0
}

fn request<T>(body: T, token: &str) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
        .metadata_mut()
        .insert("x-purpose", "cdc.consumer.ci".parse().unwrap());
    request.metadata_mut().insert(
        "x-correlation-id",
        Uuid::new_v4().to_string().parse().unwrap(),
    );
    request
}

fn acknowledgment(name: &str, topic: &str, event: Uuid) -> AckCdcEventsRequest {
    AckCdcEventsRequest {
        consumer_name: name.into(),
        topic_pattern: topic.into(),
        event_id: event.to_string(),
        ..Default::default()
    }
}
/// These fixtures seed retained events before a name's first subscription, so
/// the claim asks for the earliest retained event. `fresh_subscription` keeps
/// the default start at the journal head.
fn subscription(name: &str, topic: &str) -> CdcSubscriptionRequest {
    CdcSubscriptionRequest {
        start: crate::proto::CdcConsumerStart::Earliest as i32,
        ..fresh_subscription(name, topic)
    }
}
fn fresh_subscription(name: &str, topic: &str) -> CdcSubscriptionRequest {
    CdcSubscriptionRequest {
        consumer_name: name.into(),
        topic_pattern: topic.into(),
        ..Default::default()
    }
}

async fn fixture() -> Fixture {
    let restore = SecurityRestore(SecurityConfig::current());
    let dsn = dp_live_pg_dsn().expect("G6 serving CI requires an actual PostgreSQL DSN");
    let pool = dp_pool(&dsn).await;
    dp_prepare_deny_db(&pool).await;
    ensure_system_catalog(&pool)
        .await
        .expect("durable system catalog");
    let tenant = Uuid::new_v4().to_string();
    let topic = format!("udb.cdc.consumer.{}.v1", Uuid::new_v4().simple());
    let policies = SystemCatalogConfig::current().topic_policy_relation();
    sqlx::query(&format!("INSERT INTO {policies} (topic, tenant_id, owning_project, owning_service, enabled) VALUES ($1, $2, 'default', 'consumer-ci', TRUE)"))
        .bind(&topic).bind(&tenant).execute(&pool).await.expect("narrow topic policy");
    let mut service = dp_service_deny(&dsn, CatalogManifest::default()).await;
    // Own the fixture's hash key before constructing any authn adapter. The
    // production constructor reads process environment; this fixture instead
    // supplies its real PostgreSQL stores and the same resolver/runtime wiring.
    let authn_config = crate::runtime::authn::AuthnConfig {
        session_hash_secret: format!("cdc-fixture-{}", Uuid::new_v4()),
        ..crate::runtime::authn::AuthnConfig::from_env()
    };
    let runtime = service.runtime_snapshot();
    let authn_service = crate::runtime::service::auth_service::AuthnServiceImpl::with_stores(
        authn_config.clone(),
        SecurityConfig::current(),
        Arc::new(crate::runtime::authn::PostgresSessionStore::new(
            pool.clone(),
            "",
        )),
        Arc::new(crate::runtime::authn::PostgresApiKeyStore::new(
            pool.clone(),
            "",
        )),
        Arc::new(crate::runtime::authn::PostgresUserStore::new(
            pool.clone(),
            "",
        )),
    )
    .with_runtime(Some(runtime.clone()))
    .with_authz_snapshot(Some(service.authz_snapshot()))
    .with_event_sink(Arc::new(
        crate::runtime::service::auth_service::events::OutboxAuthEventSink::new(
            pool.clone(),
            runtime.config().cdc.outbox_relation(),
        ),
    ));
    crate::runtime::service::auth_service::install_data_plane_credential_resolvers(
        pool.clone(),
        &authn_config,
        Arc::new(authn_service.clone()),
    );
    let mut users = Vec::new();
    for identity in ["", "", "unknown"] {
        let label = format!("cdc_{}", Uuid::new_v4().simple());
        let created = authn_service
            .create_user(Request::new(authn::CreateUserRequest {
                username: label.clone(),
                email: format!("{label}@example.test"),
                password: "CorrectHorse1!".into(),
                tenant_id: tenant.clone(),
                project_id: "default".into(),
                account_kind: if identity.is_empty() {
                    0
                } else {
                    authn_entity::AccountKind::ServiceAccount as i32
                },
                ..Default::default()
            }))
            .await
            .expect("create canonical fixture account")
            .into_inner()
            .user
            .unwrap();
        authn_service
            .change_user_status(Request::new(authn::ChangeUserStatusRequest {
                user_id: created.user_id.clone(),
                new_status: authn_entity::UserStatus::Active as i32,
                reason: "CDC fixture activation".into(),
                ..Default::default()
            }))
            .await
            .expect("activate canonical fixture account");
        if !identity.is_empty() {
            authn_service
                .create_service_account_grant(Request::new(
                    authn::CreateServiceAccountGrantRequest {
                        tenant_id: tenant.clone(),
                        user_id: created.user_id.clone(),
                        service_identity: identity.into(),
                        project_id: "default".into(),
                        approved_scopes: vec!["udb:cdc:read".into()],
                        reason: "CDC fixture".into(),
                    },
                ))
                .await
                .expect("canonical typed service grant");
        }
        users.push(created.user_id);
    }
    let mut ids = Vec::new();
    for user in &users {
        ids.push(dp_insert_allow_rule(&pool, &tenant, "default", user, &topic, "PublishCDC").await);
    }
    dp_warm_authz(
        &service,
        &ids.iter().map(String::as_str).collect::<Vec<_>>(),
    )
    .await;
    let security = SecurityConfig {
        tls_required: false,
        service_identity_required: false,
        mtls_required: false,
        allow_header_scopes: false,
        jwt_private_key: Some(include_str!("../../testdata/jwt_rs256_private.pem").into()),
        jwt_public_key: Some(include_str!("../../testdata/jwt_rs256_public.pem").into()),
        ..SecurityConfig::default()
    };
    SecurityConfig::install_global(security.clone());
    let tokens = users
        .iter()
        .enumerate()
        .map(|(index, user)| {
            token(
                &security,
                &tenant,
                user,
                if index == 2 { "unknown" } else { "" },
                &["udb:cdc:read".into()],
            )
        })
        .collect();
    let engine = build_engine(&pool, &dsn, true).await;
    let remote = build_engine(&pool, &dsn, true).await;
    service.cdc_engine = Some(engine.clone());
    let captured = Arc::new(Mutex::new(None));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind actual broker");
    let address = listener.local_addr().unwrap();
    let incoming = futures::stream::unfold(listener, |listener| async move {
        let connection = listener.accept().await.map(|(stream, _)| stream);
        Some((connection, listener))
    });
    let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
    let served = service.clone();
    let layers = tower::ServiceBuilder::new()
        .layer(CredentialResolveLayer::new())
        .layer(CaptureLayer(captured.clone()));
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(layers.into_inner())
            .add_service(DataBrokerServer::new(served))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve actual credential-resolved DataBroker");
    });
    let client = DataBrokerClient::connect(format!("http://{address}"))
        .await
        .expect("connect actual DataBroker");
    Fixture {
        pool,
        service,
        engine,
        remote,
        client,
        captured,
        shutdown,
        server,
        tenant,
        topic,
        users,
        tokens,
        security,
        _restore: restore,
    }
}

async fn seed(f: &Fixture, topic: &str, tenant: &str, project: &str, second: i32) -> Uuid {
    let id = Uuid::new_v4();
    let payload = serde_json::json!({"event_id":id,"event_type":topic,"tenant_id":tenant,"project_id":project});
    let journal = SystemCatalogConfig::current().cdc_journal_relation();
    sqlx::query(&format!("INSERT INTO {journal} (event_id, topic, payload, published_at) VALUES ($1,$2,$3,'2026-01-01'::timestamptz + make_interval(secs => $4::double precision))"))
        .bind(id).bind(topic).bind(payload).bind(f64::from(second)).execute(&f.pool).await.expect("seed retained event");
    id
}

/// Deliver a retained fixture row through the engine's actual fast-path sender.
/// The row is committed before this wake; the named stream must still drain the
/// durable journal instead of accepting this envelope ahead of an older row.
async fn broadcast_retained_fixture(f: &Fixture, engine: &CdcEngine, event: Uuid) {
    let journal = SystemCatalogConfig::current().cdc_journal_relation();
    let (topic, partition_key, payload, published_at): (
        String,
        String,
        serde_json::Value,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(&format!(
        "SELECT topic, partition_key, payload, published_at FROM {journal} WHERE event_id=$1"
    ))
    .bind(event)
    .fetch_one(&f.pool)
    .await
    .expect("broadcast uses the actual retained journal row");
    let _ = engine
        .broadcast_sender_for_live_test()
        .send(crate::runtime::cdc::CdcEnvelope {
            event_id: event.to_string(),
            topic,
            partition_key,
            payload_json: payload.to_string(),
            published_at,
            journal_position: 0,
            progress_only: false,
        });
}
async fn cursor(f: &Fixture, name: &str) -> (Uuid, String) {
    let table = SystemCatalogConfig::current().cdc_consumer_cursors_relation();
    sqlx::query_as(&format!("SELECT last_event_id, owner_identity FROM {table} WHERE tenant_id=$1 AND consumer_name=$2 AND topic_pattern=$3"))
        .bind(&f.tenant).bind(name).bind(&f.topic).fetch_one(&f.pool).await.expect("read actual durable cursor")
}
async fn next(stream: &mut tonic::Streaming<crate::proto::CdcEnvelope>) -> String {
    tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("three-second delivery deadline")
        .expect("open CDC stream")
        .expect("actual served event")
        .event_id
}

impl Fixture {
    async fn close(self) {
        let _ = self.shutdown.send(());
        tokio::time::timeout(Duration::from_secs(5), self.server)
            .await
            .expect("broker streams/permits released")
            .expect("broker task completes");
        let config = SystemCatalogConfig::current();
        for (table, column) in [
            (config.cdc_consumer_cursors_relation(), "tenant_id"),
            (config.cdc_journal_relation(), "payload->>'tenant_id'"),
            (config.topic_policy_relation(), "tenant_id"),
            (config.cdc.outbox_relation(), "payload->>'tenant_id'"),
        ] {
            sqlx::query(&format!("DELETE FROM {table} WHERE {column}=$1"))
                .bind(&self.tenant)
                .execute(&self.pool)
                .await
                .expect("remove fixture CDC rows");
        }
        for message in [
            "udb.core.authz.entity.v1.PolicyRule",
            "udb.core.authn.entity.v1.ServiceAccountGrant",
            "udb.core.authn.entity.v1.User",
        ] {
            let model = crate::runtime::native_catalog::native_model(message, &["tenant_id"]);
            sqlx::query(&format!(
                "DELETE FROM {} WHERE {}=$1",
                model.relation,
                model.q("tenant_id")
            ))
            .bind(&self.tenant)
            .execute(&self.pool)
            .await
            .expect("remove fixture identity/policy rows");
        }
    }
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_ack_binds_real_signed_owners_and_explicit_resume_claims() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    let first = seed(&f, &f.topic, &f.tenant, "default", 1).await;
    let mut stream = f
        .client
        .publish_cdc(request(subscription("reader", &f.topic), &f.tokens[0]))
        .await
        .expect("Alice claims before first ACK")
        .into_inner();
    assert_eq!(next(&mut stream).await, first.to_string());
    drop(stream);
    let mut explicit = subscription("reader", &f.topic);
    explicit.since_event_id = first.to_string();
    assert_eq!(
        f.client
            .publish_cdc(request(explicit, &f.tokens[1]))
            .await
            .err()
            .expect("g6: explicit resume must not bypass consumer ownership")
            .code(),
        Code::PermissionDenied,
        "g6: explicit resume must not bypass consumer ownership"
    );
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("reader", &f.topic, first),
                &f.tokens[1]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied,
        "g6: distinct verified users cannot share the audit sentinel as owner"
    );
    f.client
        .ack_cdc_events(request(
            acknowledgment("reader", &f.topic, first),
            &f.tokens[0],
        ))
        .await
        .expect("actual owner ACK");
    assert_eq!(cursor(&f, "reader").await.1, format!("user:{}", f.users[0]));
    f.client
        .ack_cdc_events(request(
            acknowledgment("service-reader", &f.topic, first),
            &f.tokens[2],
        ))
        .await
        .expect("literal unknown canonical service remains valid");
    assert_eq!(cursor(&f, "service-reader").await.1, "service:unknown");
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("service-reader", &f.topic, first),
                &f.tokens[0]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // Direct signed JWT fallback carries exactly the same owner as the served layer.
    f.service
        .ack_cdc_events(request(
            acknowledgment("reader", &f.topic, first),
            &f.tokens[0],
        ))
        .await
        .expect("direct signed JWT owner remains identical");
    let cursors = SystemCatalogConfig::current().cdc_consumer_cursors_relation();
    sqlx::query(&format!("INSERT INTO {cursors} (tenant_id,project_id,consumer_name,topic_pattern,last_event_id) VALUES ($1,'default','legacy',$2,$3)"))
        .bind(&f.tenant).bind(&f.topic).bind(first).execute(&f.pool).await.unwrap();
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("legacy", &f.topic, first),
                &f.tokens[0]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        cursor(&f, "legacy").await,
        (first, String::new()),
        "legacy refusal must preserve the original cursor"
    );
    f.close().await;
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_ack_validates_event_policy_and_keeps_monotonic_retained_cursor() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    let first = seed(&f, &f.topic, &f.tenant, "default", 1).await;
    let second = seed(&f, &f.topic, &f.tenant, "default", 2).await;
    let third = seed(&f, &f.topic, &f.tenant, "default", 3).await;
    f.client
        .ack_cdc_events(request(
            acknowledgment("reader", &f.topic, second),
            &f.tokens[0],
        ))
        .await
        .expect("valid retained ACK can claim owner atomically");
    f.client
        .ack_cdc_events(request(
            acknowledgment("reader", &f.topic, first),
            &f.tokens[0],
        ))
        .await
        .expect("stale ACK is idempotent success");
    let foreign = seed(&f, &f.topic, "foreign-tenant", "default", 4).await;
    let project = seed(&f, &f.topic, &f.tenant, "foreign-project", 5).await;
    let topic = seed(&f, "udb.cdc.foreign.v1", &f.tenant, "default", 6).await;
    let unstamped = seed(&f, &f.topic, "", "", 7).await;
    for event in [foreign, project, topic, unstamped] {
        assert_eq!(
            f.client
                .ack_cdc_events(request(
                    acknowledgment("reader", &f.topic, event),
                    &f.tokens[0]
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("reader", &f.topic, Uuid::new_v4()),
                &f.tokens[0]
            ))
            .await
            .err()
            .expect("g6: arbitrary UUID must not poison a consumer cursor")
            .code(),
        Code::NotFound,
        "g6: arbitrary UUID must not poison a consumer cursor"
    );
    let no_scope = token(&f.security, &f.tenant, &f.users[0], "", &[]);
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("scope-missing", &f.topic, second),
                &no_scope
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let mut unavailable = f.service.clone();
    unavailable.cdc_engine = Some(build_engine(&f.pool, &dp_live_pg_dsn().unwrap(), false).await);
    assert_eq!(
        unavailable
            .ack_cdc_events(request(
                acknowledgment("reader", &f.topic, third),
                &f.tokens[0]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable,
        "unavailable topic-policy authority must fail closed before cursor advancement",
    );
    let cursors = SystemCatalogConfig::current().cdc_consumer_cursors_relation();
    let absent: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {cursors} WHERE tenant_id=$1 AND consumer_name='scope-missing'"
    ))
    .bind(&f.tenant)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        absent, 0,
        "scope refusal cannot register or mutate a cursor"
    );
    let non_udb = format!("customer.consumer.{}", Uuid::new_v4().simple());
    let policies = SystemCatalogConfig::current().topic_policy_relation();
    sqlx::query(&format!("INSERT INTO {policies} (topic, tenant_id, owning_project, owning_service, enabled) VALUES ($1,$2,'default','consumer-ci',TRUE)"))
        .bind(&non_udb).bind(&f.tenant).execute(&f.pool).await.unwrap();
    let policy = dp_insert_allow_rule(
        &f.pool,
        &f.tenant,
        "default",
        &f.users[0],
        &non_udb,
        "PublishCDC",
    )
    .await;
    dp_warm_authz(&f.service, &[&policy]).await;
    f.engine.load_topic_policies().await.unwrap();
    let non_udb_unstamped = seed(&f, &non_udb, "", "", 8).await;
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("policy-owned", &non_udb, non_udb_unstamped),
                &f.tokens[0]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied,
        "policy-owned non-UDB topics must require the same tenant/project stamps as actual delivery",
    );
    let policies = SystemCatalogConfig::current().topic_policy_relation();
    sqlx::query(&format!(
        "UPDATE {policies} SET enabled=FALSE WHERE topic=$1"
    ))
    .bind(&f.topic)
    .execute(&f.pool)
    .await
    .unwrap();
    f.engine.load_topic_policies().await.unwrap();
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("reader", &f.topic, third),
                &f.tokens[0]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    sqlx::query(&format!(
        "UPDATE {policies} SET enabled=TRUE WHERE topic=$1"
    ))
    .bind(&f.topic)
    .execute(&f.pool)
    .await
    .unwrap();
    f.engine.load_topic_policies().await.unwrap();
    assert_eq!(
        cursor(&f, "reader").await.0,
        second,
        "g6: refused and stale ACKs must leave the highest valid cursor unchanged"
    );
    let journal = SystemCatalogConfig::current().cdc_journal_relation();
    sqlx::query(&format!("DELETE FROM {journal} WHERE event_id=$1"))
        .bind(second)
        .execute(&f.pool)
        .await
        .unwrap();
    let mut stream = f
        .client
        .publish_cdc(request(subscription("reader", &f.topic), &f.tokens[0]))
        .await
        .expect("retained watermark survives deleted anchor row")
        .into_inner();
    assert_eq!(next(&mut stream).await, third.to_string());
    drop(stream);
    sqlx::query(&format!("DELETE FROM {journal} WHERE event_id = ANY($1)"))
        .bind(vec![foreign, project, topic, unstamped, non_udb_unstamped])
        .execute(&f.pool)
        .await
        .unwrap();
    f.close().await;
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_named_delivery_orders_cross_replica_journal_before_local_broadcast() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    for round in 0..4 {
        let name = format!("ordered-{round}");
        let anchor = seed(&f, &f.topic, &f.tenant, "default", round * 3).await;
        f.client
            .ack_cdc_events(request(
                acknowledgment(&name, &f.topic, anchor),
                &f.tokens[0],
            ))
            .await
            .unwrap();
        let resolved = f
            .captured
            .lock()
            .unwrap()
            .clone()
            .expect("actual production resolver evidence");
        assert_eq!(
            resolved.bearer.as_ref().unwrap().as_ref().unwrap().subject,
            f.users[0]
        );
        assert!(resolved.revalidator.is_some());
        let mut body = subscription(&name, &f.topic);
        if round % 2 == 1 {
            body.since_event_id = anchor.to_string();
        }
        let mut req = request(body, &f.tokens[0]);
        req.extensions_mut().insert(resolved);
        // Drive the actual lazy broker stream, so journal/broadcast timing is
        // controlled by this caller instead of HTTP/2 prefetch.
        let mut stream = f.service.publish_cdc(req).await.unwrap().into_inner();
        assert!(
            tokio::time::timeout(Duration::from_millis(5), stream.next())
                .await
                .is_err(),
            "fixture begins caught up before either publisher writes"
        );
        let started = tokio::time::Instant::now();
        let older = seed(&f, &f.topic, &f.tenant, "default", round * 3 + 1).await;
        broadcast_retained_fixture(&f, f.remote.as_ref(), older).await;
        let newer = seed(&f, &f.topic, &f.tenant, "default", round * 3 + 2).await;
        broadcast_retained_fixture(&f, f.engine.as_ref(), newer).await;
        let delivered = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            delivered.event_id,
            older.to_string(),
            "g6: local broadcast must not overtake an older durable cross-replica event"
        );
        eprintln!(
            "g6 named-order round={round} publish-and-delivery-ms={}",
            started.elapsed().as_millis()
        );
        f.client
            .ack_cdc_events(request(
                acknowledgment(&name, &f.topic, older),
                &f.tokens[0],
            ))
            .await
            .unwrap();
        drop(stream);
        let mut resumed = f
            .client
            .publish_cdc(request(subscription(&name, &f.topic), &f.tokens[0]))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            next(&mut resumed).await,
            newer.to_string(),
            "disconnect after ordered ACK must preserve the remaining event"
        );
        drop(resumed);
    }
    f.close().await;
}

fn dead_letter(name: &str, topic: &str, event: Uuid) -> crate::proto::NackCdcEventsRequest {
    crate::proto::NackCdcEventsRequest {
        consumer_name: name.into(),
        topic_pattern: topic.into(),
        event_id: event.to_string(),
        attempts: 3,
        failure_reason: "handler rejected fixture".into(),
        ..Default::default()
    }
}

/// NackCdcEvents settles a poison event for one verified named consumer: the
/// DLQ record and the cursor advance commit together, a database refusal rolls
/// both back, a retried settlement changes nothing, and the consumer then
/// continues with the next event. Refusals cover other owners, foreign tenant,
/// project and topic, and out-of-bounds diagnostics.
#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_cdc_nack_dead_letters_atomically_for_the_verified_owner() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let f = fixture().await;
    let config = SystemCatalogConfig::current();
    let journal = config.cdc_journal_relation();
    let dlq = config.dlq_relation();
    let first = seed(&f, &f.topic, &f.tenant, "default", 1).await;
    let poison = seed(&f, &f.topic, &f.tenant, "default", 2).await;
    let next_event = seed(&f, &f.topic, &f.tenant, "default", 3).await;
    let foreign = seed(&f, &f.topic, "foreign-tenant", "default", 4).await;
    let wrong_project = seed(&f, &f.topic, &f.tenant, "foreign-project", 5).await;
    let wrong_topic = seed(&f, "udb.cdc.foreign.v1", &f.tenant, "default", 6).await;
    let original: serde_json::Value =
        sqlx::query_scalar(&format!("SELECT payload FROM {journal} WHERE event_id=$1"))
            .bind(poison)
            .fetch_one(&f.pool)
            .await
            .expect("poison payload");
    let mut client = f.client.clone();
    client
        .ack_cdc_events(request(
            acknowledgment("reader", &f.topic, first),
            &f.tokens[0],
        ))
        .await
        .expect("owner claims the consumer");
    let (_, owner) = cursor(&f, "reader").await;

    // Another verified user cannot settle the owner's consumer.
    assert_eq!(
        client
            .nack_cdc_events(request(
                dead_letter("reader", &f.topic, poison),
                &f.tokens[1]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    for event in [foreign, wrong_project, wrong_topic] {
        assert_eq!(
            client
                .nack_cdc_events(request(
                    dead_letter("reader", &f.topic, event),
                    &f.tokens[0]
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    let mut zero_attempts = dead_letter("reader", &f.topic, poison);
    zero_attempts.attempts = 0;
    let mut many_attempts = dead_letter("reader", &f.topic, poison);
    many_attempts.attempts = 1001;
    let mut long_reason = dead_letter("reader", &f.topic, poison);
    long_reason.failure_reason = "x".repeat(2049);
    for invalid in [zero_attempts, many_attempts, long_reason] {
        assert_eq!(
            client
                .nack_cdc_events(request(invalid, &f.tokens[0]))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    let dlq_rows = |pool: sqlx::PgPool| {
        let dlq = dlq.clone();
        async move {
            sqlx::query_scalar::<_, i64>(&format!("SELECT count(*) FROM {dlq} WHERE event_id=$1"))
                .bind(poison)
                .fetch_one(&pool)
                .await
                .expect("count DLQ rows")
        }
    };
    assert_eq!(
        dlq_rows(f.pool.clone()).await,
        0,
        "refusals dead-letter nothing"
    );
    assert_eq!(cursor(&f, "reader").await.0, first);

    // A database refusal after the cursor write rolls the cursor back too.
    let constraint = format!("consumer_dlq_refusal_{}", Uuid::new_v4().simple());
    sqlx::query(&format!(
        "ALTER TABLE {dlq} ADD CONSTRAINT {constraint} CHECK (event_id <> '{poison}'::uuid) NOT VALID"
    ))
    .execute(&f.pool)
    .await
    .expect("inject one DLQ write refusal");
    let refused = client
        .nack_cdc_events(request(
            dead_letter("reader", &f.topic, poison),
            &f.tokens[0],
        ))
        .await;
    sqlx::query(&format!("ALTER TABLE {dlq} DROP CONSTRAINT {constraint}"))
        .execute(&f.pool)
        .await
        .expect("remove injected refusal");
    assert!(refused.is_err(), "a DLQ refusal fails the settlement");
    assert_eq!(
        cursor(&f, "reader").await.0,
        first,
        "and rolls the cursor back"
    );

    client
        .nack_cdc_events(request(
            dead_letter("reader", &f.topic, poison),
            &f.tokens[0],
        ))
        .await
        .expect("atomic poison settlement");
    assert_eq!(cursor(&f, "reader").await.0, poison);
    let (error_type, stored): (String, serde_json::Value) = sqlx::query_as(&format!(
        "SELECT error_type, payload FROM {dlq} WHERE event_id=$1"
    ))
    .bind(poison)
    .fetch_one(&f.pool)
    .await
    .expect("durable poison record");
    assert_eq!(error_type, "CONSUMER_HANDLER_FAILED");
    assert_eq!(
        stored["failed_event"], original,
        "the broker keeps the canonical payload"
    );
    let failures = stored["consumer_failures"].as_object().expect("failures");
    assert_eq!(failures.len(), 1);
    let failure = failures.values().next().unwrap();
    assert_eq!(
        failure["owner_identity"],
        serde_json::Value::String(owner.clone())
    );
    assert_eq!(failure["attempts"], 3);

    // A retried settlement (lost response) changes nothing.
    let mut repeated = dead_letter("reader", &f.topic, poison);
    repeated.failure_reason = "changed retry text".into();
    repeated.attempts = 99;
    client
        .nack_cdc_events(request(repeated, &f.tokens[0]))
        .await
        .expect("idempotent settlement retry");
    assert_eq!(dlq_rows(f.pool.clone()).await, 1);
    let after: serde_json::Value =
        sqlx::query_scalar(&format!("SELECT payload FROM {dlq} WHERE event_id=$1"))
            .bind(poison)
            .fetch_one(&f.pool)
            .await
            .unwrap();
    let kept = after["consumer_failures"].as_object().unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept.values().next().unwrap()["attempts"], 3);
    assert_eq!(
        cursor(&f, "reader").await.0,
        poison,
        "the cursor never rewinds"
    );

    // The consumer continues with the event after its poison.
    let mut stream = client
        .publish_cdc(request(subscription("reader", &f.topic), &f.tokens[0]))
        .await
        .expect("consumer continues after its poison")
        .into_inner();
    assert_eq!(next(&mut stream).await, next_event.to_string());
    drop(stream);

    sqlx::query(&format!("DELETE FROM {dlq} WHERE event_id=$1"))
        .bind(poison)
        .execute(&f.pool)
        .await
        .expect("clean DLQ fixture");
    f.close().await;
}

async fn journal_has(f: &Fixture, event: Uuid) -> bool {
    let journal = SystemCatalogConfig::current().cdc_journal_relation();
    sqlx::query_scalar(&format!(
        "SELECT EXISTS(SELECT 1 FROM {journal} WHERE event_id=$1)"
    ))
    .bind(event)
    .fetch_one(&f.pool)
    .await
    .expect("read actual journal row")
}

/// A named consumer is owned from its first subscription, settles only events
/// inside its tenant, project and topic, never rewinds, and resumes after the
/// acknowledged row is gone, whether removed by hand or by the real retention
/// sweep. Lag survives retention and ignores other scopes. A name subscribed
/// with the default start receives only events committed after it subscribed.
#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_named_consumer_enforces_owner_scope_and_resumes_after_retention() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    let first = seed(&f, &f.topic, &f.tenant, "default", 1).await;
    let second = seed(&f, &f.topic, &f.tenant, "default", 2).await;
    let third = seed(&f, &f.topic, &f.tenant, "default", 3).await;
    let foreign = seed(&f, &f.topic, "other-tenant", "default", 4).await;
    let wrong_project = seed(&f, &f.topic, &f.tenant, "other-project", 5).await;
    let other_topic = format!("udb.cdc.other.{}.v1", Uuid::new_v4().simple());
    let wrong_topic = seed(&f, &other_topic, &f.tenant, "default", 6).await;

    let mut stream = f
        .client
        .publish_cdc(request(subscription("reader", &f.topic), &f.tokens[0]))
        .await
        .expect("new named consumer opens the retained backlog")
        .into_inner();
    assert_eq!(next(&mut stream).await, first.to_string());
    drop(stream);
    // The name is owned at subscribe time, before its first acknowledgment.
    assert_eq!(
        f.client
            .publish_cdc(request(subscription("reader", &f.topic), &f.tokens[1]))
            .await
            .err()
            .expect("another principal cannot subscribe under the name")
            .code(),
        Code::PermissionDenied
    );
    for event in [foreign, wrong_project, wrong_topic] {
        assert_eq!(
            f.client
                .ack_cdc_events(request(
                    acknowledgment("reader", &f.topic, event),
                    &f.tokens[0]
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("reader", &f.topic, Uuid::new_v4()),
                &f.tokens[0]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    for event in [second, first] {
        f.client
            .ack_cdc_events(request(
                acknowledgment("reader", &f.topic, event),
                &f.tokens[0],
            ))
            .await
            .expect("owner acknowledgment");
    }
    assert_eq!(
        f.client
            .ack_cdc_events(request(
                acknowledgment("reader", &f.topic, third),
                &f.tokens[1]
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let (position, owner) = cursor(&f, "reader").await;
    assert_eq!(
        position, second,
        "a late acknowledgment must not rewind the cursor"
    );
    assert_eq!(owner, format!("user:{}", f.users[0]));

    let journal = SystemCatalogConfig::current().cdc_journal_relation();
    sqlx::query(&format!("DELETE FROM {journal} WHERE event_id=$1"))
        .bind(second)
        .execute(&f.pool)
        .await
        .expect("simulate journal retention of the acknowledged row");
    // The real sweep, scoped to this topic and aged from one second, removes
    // what the consumer has already passed and nothing beyond its position.
    f.engine
        .run_journal_retention_sweep_with(&crate::runtime::cdc::JournalRetention {
            global_secs: None,
            overrides: vec![(f.topic.clone(), 1)],
            only_topics: Some(f.topic.clone()),
        })
        .await
        .expect("scoped retention sweep");
    assert!(
        !journal_has(&f, first).await,
        "acknowledged history is pruned"
    );
    for kept in [third, foreign, wrong_project] {
        assert!(
            journal_has(&f, kept).await,
            "rows past the consumer's position are kept"
        );
    }

    let health = f
        .service
        .runtime_snapshot()
        .delivery_health(crate::runtime::core::delivery_health::DeliveryThresholds {
            consumer_max_lag_secs: 0,
            ..Default::default()
        })
        .await
        .expect("delivery health after retention");
    let reader_check = format!("consumer reader ({}, tenant {})", f.topic, f.tenant);
    let health = health
        .iter()
        .find(|check| check.check == reader_check)
        .expect("named consumer health");
    assert!(
        !health.passed && health.detail.starts_with("1s behind"),
        "lag must survive retention and ignore other scopes: {}",
        health.detail
    );

    let admin = token(
        &f.security,
        &f.tenant,
        &f.users[0],
        "",
        &[
            "udb:admin".into(),
            "udb:platform_admin".into(),
            "udb:cdc:read".into(),
        ],
    );
    let slot = format!("consumer-status-{}", Uuid::new_v4().simple());
    let control = crate::proto::CdcControlRequest {
        slot_name: slot.clone(),
        ..Default::default()
    };
    f.client
        .pause_cdc(request(control.clone(), &admin))
        .await
        .expect("create an owned control slot");
    let status = f
        .client
        .get_cdc_status(request(control.clone(), &admin))
        .await
        .expect("served consumer lag after retention")
        .into_inner();
    let reader = status
        .consumers
        .iter()
        .find(|consumer| consumer.consumer_name == "reader")
        .expect("named cursor appears in CDC status");
    assert_eq!(reader.last_event_id, second.to_string());
    assert_eq!(
        reader.lag_seconds, 1.0,
        "lag ignores foreign tenants/projects/topics"
    );
    assert_eq!(reader.owner_identity, owner);
    assert!(!reader.owner_migration_required);
    assert!(
        status
            .consumers
            .iter()
            .all(|consumer| consumer.tenant_id == f.tenant && consumer.project_id == "default")
    );

    let mut resumed = f
        .client
        .publish_cdc(request(subscription("reader", &f.topic), &f.tokens[0]))
        .await
        .expect("resume survives retention of the acknowledged row")
        .into_inner();
    assert_eq!(
        next(&mut resumed).await,
        third.to_string(),
        "resume must not replay the older event"
    );
    drop(resumed);

    // A new name with the default start begins at the journal head.
    let mut fresh = f
        .client
        .publish_cdc(request(fresh_subscription("fresh", &f.topic), &f.tokens[0]))
        .await
        .expect("fresh named consumer")
        .into_inner();
    let late = seed(&f, &f.topic, &f.tenant, "default", 7).await;
    assert_eq!(
        next(&mut fresh).await,
        late.to_string(),
        "a fresh consumer skips the retained backlog"
    );
    drop(fresh);

    // Pre-upgrade rows carry no verified owner and cannot be claimed silently.
    let cursors = SystemCatalogConfig::current().cdc_consumer_cursors_relation();
    sqlx::query(&format!(
        "UPDATE {cursors} SET owner_identity='' WHERE tenant_id=$1"
    ))
    .bind(&f.tenant)
    .execute(&f.pool)
    .await
    .expect("legacy cursor");
    let status = f
        .client
        .get_cdc_status(request(control, &admin))
        .await
        .expect("legacy ownership is visible to the operator")
        .into_inner();
    assert!(
        status
            .consumers
            .iter()
            .find(|consumer| consumer.consumer_name == "reader")
            .expect("legacy named cursor")
            .owner_migration_required
    );
    assert_eq!(
        f.client
            .publish_cdc(request(subscription("reader", &f.topic), &f.tokens[0]))
            .await
            .err()
            .expect("legacy ownership needs migration")
            .code(),
        Code::PermissionDenied
    );

    sqlx::query(&format!(
        "DELETE FROM {} WHERE slot_name=$1",
        SystemCatalogConfig::current().cdc_control_relation()
    ))
    .bind(slot)
    .execute(&f.pool)
    .await
    .expect("remove control slot");
    sqlx::query(&format!("DELETE FROM {journal} WHERE event_id=$1"))
        .bind(foreign)
        .execute(&f.pool)
        .await
        .expect("remove the other tenant's fixture row");
    f.close().await;
}

/// A durable consumer of a quiet topic acknowledges progress markers: the
/// token moves its stored position to the marker's journal position without
/// naming any event, the next subscription resumes there, and a marker cannot
/// be dead-lettered.
#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_progress_marker_ack_advances_named_cursor() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    let mut opened = fresh_subscription("quiet", &f.topic);
    opened.progress_markers = true;
    let mut stream = f
        .client
        .publish_cdc(request(opened, &f.tokens[0]))
        .await
        .expect("open a marker-aware named consumer")
        .into_inner();
    let marker = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("marker after replay")
        .expect("open CDC stream")
        .expect("served marker");
    drop(stream);
    assert!(marker.progress_only, "replay end is reported as a marker");
    assert_eq!(marker.topic, crate::runtime::cdc::journal::PROGRESS_TOPIC);
    let config = SystemCatalogConfig::current();
    let head = crate::runtime::cdc::journal::head(&f.pool, &config)
        .await
        .expect("journal head");
    assert!(marker.journal_position <= head);
    let token = Uuid::parse_str(&marker.event_id).expect("marker token is a UUID");

    assert_eq!(
        f.client
            .nack_cdc_events(request(dead_letter("quiet", &f.topic, token), &f.tokens[0]))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument,
        "a marker is not an event and cannot be dead-lettered"
    );
    f.client
        .ack_cdc_events(request(
            acknowledgment("quiet", &f.topic, token),
            &f.tokens[0],
        ))
        .await
        .expect("acknowledge the marker");
    let (stored_position, stored_id): (i64, Uuid) = sqlx::query_as(&format!(
        "SELECT last_journal_position, last_event_id FROM {} WHERE tenant_id=$1 AND consumer_name='quiet' AND topic_pattern=$2",
        config.cdc_consumer_cursors_relation()
    ))
    .bind(&f.tenant)
    .bind(&f.topic)
    .fetch_one(&f.pool)
    .await
    .expect("read the marker-acknowledged cursor");
    assert_eq!(stored_position, marker.journal_position);
    assert_eq!(stored_id, token);

    let after = seed(&f, &f.topic, &f.tenant, "default", 1).await;
    let mut resumed = f
        .client
        .publish_cdc(request(fresh_subscription("quiet", &f.topic), &f.tokens[0]))
        .await
        .expect("resume from the marker position")
        .into_inner();
    assert_eq!(next(&mut resumed).await, after.to_string());
    drop(resumed);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires actual signed broker and PostgreSQL; native CI"]
async fn live_cdc_anonymous_checkpoint_preserves_remote_order_from_fresh_head_and_resume() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    for round in 0..4 {
        let anchor = seed(&f, &f.topic, &f.tenant, "default", round * 3).await;
        let prime = f
            .client
            .publish_cdc(request(subscription("", &f.topic), &f.tokens[0]))
            .await
            .expect("actual anonymous credential resolution")
            .into_inner();
        let resolved = f
            .captured
            .lock()
            .unwrap()
            .clone()
            .expect("actual resolved credential evidence");
        assert_eq!(
            resolved.bearer.as_ref().unwrap().as_ref().unwrap().subject,
            f.users[0]
        );
        drop(prime);
        let mut body = subscription("", &f.topic);
        if round % 2 == 1 {
            body.since_event_id = anchor.to_string();
        }
        let mut req = request(body, &f.tokens[0]);
        req.extensions_mut().insert(resolved);
        let mut stream = f.service.publish_cdc(req).await.unwrap().into_inner();
        assert!(
            tokio::time::timeout(Duration::from_millis(5), stream.next())
                .await
                .is_err(),
            "fresh anonymous stream keeps its current-head anchor rather than replaying old history"
        );
        let started = tokio::time::Instant::now();
        let remote = seed(&f, &f.topic, &f.tenant, "default", round * 3 + 1).await;
        broadcast_retained_fixture(&f, f.remote.as_ref(), remote).await;
        let local = seed(&f, &f.topic, &f.tenant, "default", round * 3 + 2).await;
        broadcast_retained_fixture(&f, f.engine.as_ref(), local).await;
        let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            first.event_id,
            remote.to_string(),
            "g6-anonymous: a local checkpoint must not overtake an older remote committed event"
        );
        eprintln!(
            "g6-anonymous round={round} explicit={} first-delivery-ms={}",
            round % 2 == 1,
            started.elapsed().as_millis()
        );
        drop(stream);
        let mut body = subscription("", &f.topic);
        body.since_event_id = remote.to_string();
        let mut resumed = f
            .client
            .publish_cdc(request(body, &f.tokens[0]))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            next(&mut resumed).await,
            local.to_string(),
            "anonymous UUID reconnect must preserve the remaining committed event"
        );
        drop(resumed);
    }
    let config = SystemCatalogConfig::current();
    let registered: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {} WHERE tenant_id=$1",
        config.cdc_consumer_cursors_relation()
    ))
    .bind(&f.tenant)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        registered, 0,
        "anonymous ordering must not claim a durable named consumer"
    );
    for (anchor, expected) in [
        (Uuid::nil().to_string(), Code::NotFound),
        ("invalid-event-uuid".into(), Code::InvalidArgument),
    ] {
        let mut body = subscription("", &f.topic);
        body.since_event_id = anchor;
        assert_eq!(
            f.client
                .publish_cdc(request(body, &f.tokens[0]))
                .await
                .err()
                .unwrap()
                .code(),
            expected
        );
    }
    let pruned = seed(&f, &f.topic, &f.tenant, "default", 99).await;
    sqlx::query(&format!(
        "DELETE FROM {} WHERE event_id=$1",
        config.cdc_journal_relation()
    ))
    .bind(pruned)
    .execute(&f.pool)
    .await
    .unwrap();
    let mut body = subscription("", &f.topic);
    body.since_event_id = pruned.to_string();
    assert_eq!(
        f.client
            .publish_cdc(request(body, &f.tokens[0]))
            .await
            .err()
            .unwrap()
            .code(),
        Code::NotFound
    );
    f.close().await;
}

// BEGIN CDC_PREFIX_CI_REPRO
// This block references only pre-fix APIs: transplant it unchanged for CI RED.
#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_committed_prefix_survives_late_journal_transactions() {
    async fn write_row(
        conn: &mut sqlx::PgConnection,
        journal: &str,
        event: Uuid,
        topic: &str,
        tenant: &str,
    ) {
        let payload = serde_json::json!({"event_id":event,"event_type":topic,
            "tenant_id":tenant,"project_id":"default"});
        sqlx::query(&format!("INSERT INTO {journal} (event_id,topic,partition_key,payload,published_at,delivery_state) VALUES ($1,$2,'prefix-ci',$3::JSONB,NOW(),'published')"))
            .bind(event).bind(topic).bind(payload.to_string()).execute(conn).await
            .expect("actual journal fixture commit must succeed");
    }
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    let journal = SystemCatalogConfig::current().cdc_journal_relation();
    let anchor = seed(&f, &f.topic, &f.tenant, "default", 0).await;
    f.client
        .ack_cdc_events(request(
            acknowledgment("prefix-held", &f.topic, anchor),
            &f.tokens[0],
        ))
        .await
        .expect("claim actual verified durable consumer");
    let mut stream = f
        .client
        .publish_cdc(request(subscription("prefix-held", &f.topic), &f.tokens[0]))
        .await
        .expect("actual named subscription")
        .into_inner();
    let salt = Uuid::new_v4().as_u128() & !255;
    let a = Uuid::from_u128(salt | 1);
    let b = Uuid::from_u128(salt | 2);
    let mut first = f
        .pool
        .begin()
        .await
        .expect("begin held journal transaction");
    let first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *first)
        .await
        .unwrap();
    write_row(&mut first, &journal, a, &f.topic, &f.tenant).await;
    let (pid_tx, pid_rx) = tokio::sync::oneshot::channel();
    let pool = f.pool.clone();
    let relation = journal.clone();
    let topic = f.topic.clone();
    let tenant = f.tenant.clone();
    let prefix_wait_started = tokio::time::Instant::now();
    let mut second = tokio::spawn(async move {
        let mut tx = pool.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        pid_tx.send(pid).unwrap();
        write_row(&mut tx, &relation, b, &topic, &tenant).await;
        tx.commit().await.expect("second actual journal commit");
    });
    let second_pid = pid_rx.await.unwrap();
    let second_committed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            tokio::select! {
                result = &mut second => { result.expect("second publisher task"); break true; }
                _ = tokio::time::sleep(Duration::from_millis(10)) => {
                    let held: bool = sqlx::query_scalar("SELECT $1 = ANY(pg_blocking_pids($2))")
                        .bind(first_pid).bind(second_pid).fetch_one(&f.pool).await.unwrap();
                    if held { break false; }
                }
            }
        }
    })
    .await
    .expect("observe actual publisher commit or database prefix lock");
    eprintln!(
        "cdc-prefix-held publisher_committed_while_predecessor_held={second_committed} observed_wait_ms={}",
        prefix_wait_started.elapsed().as_millis()
    );
    let mut a_delivered = false;
    if second_committed {
        // Baseline permits B to overtake the uncommitted A. The ACK is real.
        assert_eq!(next(&mut stream).await, b.to_string());
        f.client
            .ack_cdc_events(request(
                acknowledgment("prefix-held", &f.topic, b),
                &f.tokens[0],
            ))
            .await
            .expect("actual served B ACK before A commit");
        first
            .commit()
            .await
            .expect("late A is now actually committed");
    } else {
        // Corrected database authority blocks B before allocating its position.
        // Release only after observing the real lock, not a guessed sleep.
        first
            .commit()
            .await
            .expect("release actual first journal commit");
        second
            .await
            .expect("second publisher commits after prefix release");
        assert_eq!(next(&mut stream).await, a.to_string());
        a_delivered = true;
        assert_eq!(next(&mut stream).await, b.to_string());
        f.client
            .ack_cdc_events(request(
                acknowledgment("prefix-held", &f.topic, b),
                &f.tokens[0],
            ))
            .await
            .expect("monotonic ACK after committed A then B");
    }
    let retained: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {journal} WHERE event_id=$1 AND payload->>'tenant_id'=$2 AND topic=$3"
    ))
    .bind(a)
    .bind(&f.tenant)
    .bind(&f.topic)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(retained, 1, "A must be actual retained in-scope evidence");
    drop(stream);
    if !a_delivered {
        let mut resumed = f
            .client
            .publish_cdc(request(subscription("prefix-held", &f.topic), &f.tokens[0]))
            .await
            .expect("actual reconnect from durable served B ACK")
            .into_inner();
        a_delivered = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(event) = resumed.next().await {
                if event.expect("served journal row").event_id == a.to_string() {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false);
        drop(resumed);
    }
    if !a_delivered {
        f.close().await;
        assert!(
            a_delivered,
            "g6-prefix: committed journal event must not fall behind a served durable ACK cursor"
        );
        return;
    }

    // A transaction begun earlier but inserting only after B is acknowledged
    // must receive a later publication position despite its older NOW().
    let late = Uuid::new_v4();
    let ahead = Uuid::new_v4();
    f.client
        .ack_cdc_events(request(
            acknowledgment("prefix-late-insert", &f.topic, b),
            &f.tokens[0],
        ))
        .await
        .unwrap();
    let mut resumed = f
        .client
        .publish_cdc(request(
            subscription("prefix-late-insert", &f.topic),
            &f.tokens[0],
        ))
        .await
        .unwrap()
        .into_inner();
    let mut old_tx = f.pool.begin().await.unwrap();
    let started: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT NOW()")
        .fetch_one(&mut *old_tx)
        .await
        .unwrap();
    let mut ahead_tx = f.pool.begin().await.unwrap();
    write_row(&mut ahead_tx, &journal, ahead, &f.topic, &f.tenant).await;
    ahead_tx.commit().await.unwrap();
    assert_eq!(next(&mut resumed).await, ahead.to_string());
    f.client
        .ack_cdc_events(request(
            acknowledgment("prefix-late-insert", &f.topic, ahead),
            &f.tokens[0],
        ))
        .await
        .unwrap();
    write_row(&mut old_tx, &journal, late, &f.topic, &f.tenant).await;
    old_tx.commit().await.unwrap();
    let published: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(&format!(
        "SELECT published_at FROM {journal} WHERE event_id=$1"
    ))
    .bind(late)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        published, started,
        "fixture preserves actual transaction-start timestamp"
    );
    let late_delivered = tokio::time::timeout(Duration::from_secs(3), resumed.next())
        .await
        .ok()
        .flatten()
        .map(|event| event.unwrap().event_id == late.to_string())
        .unwrap_or(false);
    drop(resumed);
    f.close().await;
    assert!(
        late_delivered,
        "g6-prefix: committed journal event must not fall behind a served durable ACK cursor"
    );
}
// END CDC_PREFIX_CI_REPRO

/// An open stream is not cut by the CDC request timeout (30 s here): consumers used
/// to reconnect once per timeout for ever. What ends it is its credential, checked
/// every 5 s: suspending the account closes the stream within that interval.
#[tokio::test]
#[ignore = "requires live Postgres (UDB_INTEGRATION_PG_DSN); runs in the CI --ignored live step"]
async fn live_cdc_stream_outlives_the_request_timeout_and_ends_on_revocation() {
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let mut f = fixture().await;
    let limit = f
        .service
        .runtime_snapshot()
        .channels()
        .deadline_secs(crate::runtime::channels::OperationChannel::Cdc, None);
    let mut stream = f
        .client
        .publish_cdc(request(fresh_subscription("", &f.topic), &f.tokens[0]))
        .await
        .expect("open the stream")
        .into_inner();
    let quiet = tokio::time::timeout(Duration::from_secs(limit + 3), stream.message()).await;
    assert!(
        quiet.is_err(),
        "the stream ended after {limit}s without a reason: {quiet:?}"
    );

    let users = crate::runtime::native_catalog::native_model(
        "udb.core.authn.entity.v1.User",
        &["user_id", "status"],
    );
    let changed = sqlx::query(&format!(
        "UPDATE {} SET {} = 'SUSPENDED' WHERE {}::TEXT = $1",
        users.relation,
        users.q("status"),
        users.q("user_id")
    ))
    .bind(&f.users[0])
    .execute(&f.pool)
    .await
    .expect("suspend the account")
    .rows_affected();
    assert_eq!(changed, 1);
    let ended = tokio::time::timeout(Duration::from_secs(9), stream.message())
        .await
        .expect("a revoked credential must end the open stream within its recheck interval")
        .expect_err("the stream ends with the refusal, not cleanly");
    assert_eq!(ended.code(), tonic::Code::Unauthenticated, "{ended:?}");
    f.close().await;
}
