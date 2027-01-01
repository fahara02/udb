//! LIVE: the operator calls of the DataBroker port, as the administrator of one
//! tenant. That port installs no claim context, so these run through the handlers
//! with request credentials exactly as an SDK call does.

use std::sync::{Arc, RwLock};

use serde_json::json;
use tonic::{Code, Request};
use uuid::Uuid;

use super::support::{live_native_service_db_lock, live_pg_dsn, live_pg_pool};
use crate::engine::FsmState;
use crate::generation::CatalogManifest;
use crate::metrics::{MetricsRecorder, PrometheusMetrics};
use crate::proto::data_broker_server::DataBroker;
use crate::proto::{
    AdminAuditLogRequest, EnqueueOutboxEventRequest, PolicyListRequest, SagaListRequest,
    SagaRequest,
};
use crate::runtime::DataBrokerRuntime;
use crate::runtime::canonical_store::system_store::{SagaInsert, SagaStatus, SagaStore};
use crate::runtime::config::UdbConfig;
use crate::runtime::executor_utils::json_to_struct;
use crate::runtime::security::SecurityConfig;
use crate::runtime::service::DataBrokerService;

const TENANT_ADMIN: &str = "udb:admin,udb:*";
const PLATFORM_ADMIN: &str = "udb:admin,udb:*,udb:platform_admin";

fn header_security() -> SecurityConfig {
    SecurityConfig {
        tls_required: false,
        service_identity_required: false,
        mtls_required: false,
        allow_header_scopes: true,
        ..SecurityConfig::default()
    }
}

fn as_caller<T>(message: T, tenant: &str, scopes: &str) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert("x-tenant-id", tenant.parse().unwrap());
    metadata.insert("x-purpose", "admin".parse().unwrap());
    metadata.insert("x-scopes", scopes.parse().unwrap());
    request
}

#[tokio::test]
#[ignore = "requires live Postgres; runs in the CI live lane (-- --ignored)"]
async fn a_tenant_admin_sees_and_writes_its_own_records_only_live() {
    let _guard = live_native_service_db_lock().lock().await;
    SecurityConfig::install_global(header_security());
    let pool = live_pg_pool().await;
    crate::runtime::system::ensure_system_catalog(&pool)
        .await
        .expect("bootstrap system catalog");
    let mut config = UdbConfig::from_env();
    config.primary.direct_dsn = live_pg_dsn();
    config.security = header_security();
    let runtime = DataBrokerRuntime::from_config(config).await;
    let metrics: Arc<dyn MetricsRecorder> = Arc::new(PrometheusMetrics::new().expect("metrics"));
    let mut manifest = CatalogManifest::default();
    manifest.checksum_sha256 = format!("sha256:{}", Uuid::new_v4().simple());
    let lifecycle = Arc::new(RwLock::new(FsmState::Completed));
    let service = DataBrokerService::with_runtime_and_state(
        manifest, runtime, lifecycle, metrics, None, true,
    );
    let mine = Uuid::new_v4().to_string();
    let other = Uuid::new_v4().to_string();

    // One saga and one audit row for each tenant.
    let runtime = service.runtime_snapshot();
    let store = runtime.default_system_stores().expect("system store");
    let mut sagas = Vec::new();
    for tenant in [&mine, &other] {
        let saga = SagaStore::record_saga(
            store.as_ref(),
            &SagaInsert {
                tx_id: Uuid::new_v4().to_string(),
                tenant_id: tenant.clone(),
                correlation_id: String::new(),
                backend_instance: "test".to_string(),
                operation: "boundary".to_string(),
                status: SagaStatus::ManualReview,
                steps: json!([]),
                compensations: json!([]),
            },
        )
        .await
        .expect("record saga");
        sagas.push(saga.to_string());
        runtime
            .write_audit_log("tester", "Boundary", "x", &json!({}), "ok", tenant, "", "")
            .await
            .expect("write audit row");
    }

    let list = |tenant_filter: &str, scopes: &'static str| {
        service.list_sagas(as_caller(
            SagaListRequest {
                tenant_id_filter: tenant_filter.to_string(),
                limit: 500,
                ..Default::default()
            },
            &mine,
            scopes,
        ))
    };
    let own = list("", TENANT_ADMIN)
        .await
        .expect("own sagas")
        .into_inner();
    assert!(own.sagas.iter().any(|saga| saga.saga_id == sagas[0]));
    assert!(own.sagas.iter().all(|saga| saga.tenant_id == mine));
    let refused = list(&other, TENANT_ADMIN)
        .await
        .expect_err("another tenant's sagas");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    let any = list(&other, PLATFORM_ADMIN)
        .await
        .expect("a platform admin")
        .into_inner();
    assert!(any.sagas.iter().any(|saga| saga.saga_id == sagas[1]));

    let of = |saga: &str| {
        as_caller(
            SagaRequest {
                saga_id: saga.to_string(),
                ..Default::default()
            },
            &mine,
            TENANT_ADMIN,
        )
    };
    service.get_saga(of(&sagas[0])).await.expect("own saga");
    for refused in [
        service.get_saga(of(&sagas[1])).await.map(|_| ()),
        service
            .retry_saga_compensation(of(&sagas[1]))
            .await
            .map(|_| ()),
        service.mark_saga_reviewed(of(&sagas[1])).await.map(|_| ()),
    ] {
        let refused = refused.expect_err("another tenant's saga");
        assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
    }

    let audit = service
        .list_admin_audit_logs(as_caller(
            AdminAuditLogRequest {
                operation_filter: "Boundary".to_string(),
                limit: 500,
                ..Default::default()
            },
            &mine,
            TENANT_ADMIN,
        ))
        .await
        .expect("own audit rows")
        .into_inner();
    assert!(!audit.logs.is_empty());
    assert!(audit.logs.iter().all(|row| row.tenant_id == mine));

    // The narrow audit scope reads this tenant's entries and nothing else.
    let narrow = |tenant_filter: &str| {
        service.list_admin_audit_logs(as_caller(
            AdminAuditLogRequest {
                operation_filter: "Boundary".to_string(),
                tenant_id_filter: tenant_filter.to_string(),
                limit: 500,
                ..Default::default()
            },
            &mine,
            "udb:audit:list-admin-logs",
        ))
    };
    let own_only = narrow("").await.expect("own audit rows").into_inner();
    assert!(!own_only.logs.is_empty());
    assert!(own_only.logs.iter().all(|row| row.tenant_id == mine));
    assert_eq!(
        narrow(&other)
            .await
            .expect_err("another tenant's audit rows")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        list("", "udb:audit:list-admin-logs")
            .await
            .expect_err("the audit scope opens nothing else")
            .code(),
        Code::PermissionDenied
    );

    let policies = service
        .list_policies(as_caller(
            PolicyListRequest {
                include_disabled: true,
                limit: 500,
                ..Default::default()
            },
            &mine,
            TENANT_ADMIN,
        ))
        .await
        .expect("own rules")
        .into_inner();
    assert!(policies.policies.iter().all(|rule| rule.tenant_id == mine));

    let publish = |topic: &str, tenant: &str| {
        let document = Uuid::new_v4().to_string();
        service.enqueue_outbox_event(as_caller(
            EnqueueOutboxEventRequest {
                topic: topic.to_string(),
                partition_key: document.clone(),
                payload: json_to_struct(&json!({
                    "event_id": Uuid::new_v4().to_string(),
                    "event_type": topic,
                    "correlation_id": "boundary",
                    "document_id": document,
                    "tenant_id": tenant,
                    "envelope_version": crate::runtime::cdc::EVENT_ENVELOPE_VERSION,
                })),
                ..Default::default()
            },
            &mine,
            TENANT_ADMIN,
        ))
    };
    publish("boundary.created.v1", &mine)
        .await
        .expect("an event of its own tenant");
    for (topic, tenant) in [
        ("boundary.created.v1", &other),
        ("udb.embedding.source.deleted.v1", &mine),
    ] {
        let refused = publish(topic, tenant)
            .await
            .expect_err("a forged event must be refused");
        assert_eq!(
            refused.code(),
            Code::PermissionDenied,
            "{topic}: {refused:?}"
        );
    }
}
