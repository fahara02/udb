//! Ignored live regression for durable project-catalog authority.
//!
//! This deliberately exercises one shared Postgres authority through two
//! independent broker instances. It is kept as one serialized test because the
//! individual assertions are one state-machine sequence: idempotent stage,
//! concurrent activation, stale replay, restart hydration, and project denial.

use std::sync::{Arc, RwLock};

use sqlx::PgPool;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::engine::FsmState;
use crate::metrics::{MetricsRecorder, NoopMetrics};
use crate::proto::CdcControlRequest;
use crate::proto::StageCatalogRequest;
use crate::runtime::config::UdbConfig;
use crate::runtime::security::SecurityConfig;
use crate::runtime::service::DataBrokerService;
use crate::runtime::service::method_security::{scope_claim_context_for_test, test_claim_context};
use crate::runtime::system::SystemCatalogConfig;
use crate::runtime::{DataBrokerRuntime, native_catalog};

fn catalog_live_dsn() -> Option<String> {
    [
        "UDB_LIVE_NATIVE_PG_DSN",
        "UDB_LIVE_AUTH_PG_DSN",
        "UDB_INTEGRATION_PG_DSN",
        "UDB_PG_DSN",
    ]
    .into_iter()
    .find_map(|key| {
        std::env::var(key)
            .ok()
            .filter(|value| !value.trim().is_empty())
    })
}

fn catalog_live_config(dsn: &str) -> UdbConfig {
    let mut config = UdbConfig::from_env();
    config.primary.direct_dsn = dsn.to_string();
    config.project_routing_mode = "permissive".to_string();
    config.security = SecurityConfig {
        tls_required: false,
        service_identity_required: false,
        mtls_required: false,
        allow_header_scopes: true,
        ..SecurityConfig::default()
    };
    config
}

pub(super) async fn catalog_live_service(dsn: &str) -> DataBrokerService {
    let runtime = DataBrokerRuntime::from_config(catalog_live_config(dsn)).await;
    let lifecycle = Arc::new(RwLock::new(FsmState::Completed));
    let metrics: Arc<dyn MetricsRecorder> = Arc::new(NoopMetrics);
    DataBrokerService::with_runtime_and_state(
        native_catalog::native_manifest().clone(),
        runtime,
        lifecycle,
        metrics,
        None,
        true,
    )
}

#[tokio::test]
#[ignore = "requires live Postgres; run in the CI live lane"]
async fn live_postgres_cdc_control_preserves_slot_ownership() {
    use super::support::{live_native_service_db_lock, live_pg_pool, migrate_native_service_db};
    let _guard = live_native_service_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_service_db(&pool).await;
    let service = catalog_live_service(&catalog_live_dsn().expect("live Postgres DSN")).await;
    let tenant = Uuid::new_v4().to_string();
    let project = Uuid::new_v4().to_string();
    let foreign_project = Uuid::new_v4().to_string();
    // Every RPC passes the catalog-authority gate first, which refuses a project
    // with no ACTIVE catalog. Give both test projects one, so the foreign-project
    // calls below reach the slot-ownership check this test is about.
    for project_id in [project.as_str(), foreign_project.as_str()] {
        service
            .catalog
            .stage_catalog(
                native_catalog::native_manifest().clone(),
                project_id.to_string(),
                String::new(),
                String::new(),
            )
            .await
            .expect("stage test project catalog");
        service
            .catalog
            .activate_catalog_for(project_id, "")
            .await
            .expect("activate test project catalog");
    }
    let slot = format!("control_{}", Uuid::new_v4().simple());
    let request = |tenant: &str, project: &str| {
        let mut request = Request::new(CdcControlRequest {
            slot_name: slot.clone(),
            reason: "operator pause".to_string(),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("x-tenant-id", tenant.parse().unwrap());
        request
            .metadata_mut()
            .insert("x-project-id", project.parse().unwrap());
        request
            .metadata_mut()
            .insert("x-purpose", "cdc.live".parse().unwrap());
        request
            .metadata_mut()
            .insert("x-correlation-id", slot.parse().unwrap());
        // CDC control takes a platform admin: the gate reads the request's scopes.
        request
            .metadata_mut()
            .insert("x-scopes", "udb:admin,udb:platform_admin".parse().unwrap());
        request
    };
    let claim = |tenant: &str, project: &str| {
        test_claim_context(
            "cdc-operator",
            tenant,
            project,
            &["udb:admin", "udb:platform_admin"],
            &[],
        )
    };
    let paused = scope_claim_context_for_test(
        claim(&tenant, &project),
        service.pause_cdc_inner(request(&tenant, &project)),
    )
    .await
    .expect("pause creates the owned control row")
    .into_inner();
    assert!(paused.paused);
    let status = scope_claim_context_for_test(
        claim(&tenant, &project),
        service.get_cdc_status_inner(request(&tenant, &project)),
    )
    .await
    .expect("read owned CDC status")
    .into_inner();
    assert!(status.paused);
    assert_eq!(status.pause_reason, "operator pause");

    let foreign_tenant = Uuid::new_v4().to_string();
    for (other_tenant, other_project) in [
        (foreign_tenant.as_str(), project.as_str()),
        (tenant.as_str(), foreign_project.as_str()),
    ] {
        let pause = scope_claim_context_for_test(
            claim(other_tenant, other_project),
            service.pause_cdc_inner(request(other_tenant, other_project)),
        )
        .await
        .expect_err("foreign slot cannot be paused");
        assert_eq!(pause.code(), Code::NotFound);
        let resume = scope_claim_context_for_test(
            claim(other_tenant, other_project),
            service.resume_cdc_inner(request(other_tenant, other_project)),
        )
        .await
        .expect_err("foreign slot cannot be resumed");
        assert_eq!(resume.code(), Code::NotFound);
        let status = scope_claim_context_for_test(
            claim(other_tenant, other_project),
            service.get_cdc_status_inner(request(other_tenant, other_project)),
        )
        .await
        .expect_err("foreign slot status is concealed");
        assert_eq!(status.code(), Code::NotFound);
    }
    let unchanged = scope_claim_context_for_test(
        claim(&tenant, &project),
        service.get_cdc_status_inner(request(&tenant, &project)),
    )
    .await
    .expect("foreign writes leave the owner paused")
    .into_inner();
    assert!(unchanged.paused);
    scope_claim_context_for_test(
        claim(&tenant, &project),
        service.resume_cdc_inner(request(&tenant, &project)),
    )
    .await
    .expect("owner can resume");
    let resumed = scope_claim_context_for_test(
        claim(&tenant, &project),
        service.get_cdc_status_inner(request(&tenant, &project)),
    )
    .await
    .expect("read resumed slot")
    .into_inner();
    assert!(!resumed.paused);
    assert!(resumed.pause_reason.is_empty());
}

async fn durable_active(pool: &PgPool, project_id: &str) -> (String, String, i64) {
    let config = SystemCatalogConfig::default();
    let catalog_relation = config.catalog_versions_relation();
    let binding_relation = config.project_catalog_bindings_relation();
    sqlx::query_as(&format!(
        "SELECT catalog.catalog_id::TEXT, binding.active_catalog_id::TEXT, COUNT(*) OVER ()::BIGINT
           FROM {catalog_relation} AS catalog
           JOIN {binding_relation} AS binding
             ON binding.project_id = catalog.project_id
            AND binding.active_catalog_id = catalog.catalog_id
          WHERE catalog.project_id = $1 AND catalog.status = 'ACTIVE'"
    ))
    .bind(project_id)
    .fetch_one(pool)
    .await
    .expect("load one exact durable ACTIVE catalog")
}

async fn cleanup_catalog_project(pool: &PgPool, project_id: &str) {
    let config = SystemCatalogConfig::default();
    sqlx::query(&format!(
        "DELETE FROM {} WHERE project_id = $1",
        config.migration_runs_relation()
    ))
    .bind(project_id)
    .execute(pool)
    .await
    .unwrap_or_else(|err| panic!("clean project migration runs: {err}"));
    for relation in [
        config.project_catalog_bindings_relation(),
        config.catalog_reload_log_relation(),
        config.catalog_activation_log_relation(),
        config.catalog_versions_relation(),
    ] {
        sqlx::query(&format!("DELETE FROM {relation} WHERE project_id = $1"))
            .bind(project_id)
            .execute(pool)
            .await
            .unwrap_or_else(|err| panic!("clean catalog project from {relation}: {err}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_catalog_authority_end_to_end() {
    let Some(dsn) = catalog_live_dsn() else {
        eprintln!("catalog authority live test skipped: no live Postgres DSN");
        return;
    };
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(&dsn)
        .await
        .unwrap_or_else(|err| panic!("connect catalog-authority live Postgres at {dsn}: {err}"));

    // Use the standard destructive live fixture once, then prove the system
    // migration itself is safe on two further startup passes.
    super::support::migrate_native_service_db(&pool).await;
    crate::runtime::system::ensure_system_catalog(&pool)
        .await
        .expect("second system-catalog startup is idempotent");
    crate::runtime::system::ensure_system_catalog(&pool)
        .await
        .expect("third system-catalog startup is idempotent");

    let project_id = format!("catalog-authority-{}", Uuid::new_v4());
    let denied_project_id = format!("catalog-denied-{}", Uuid::new_v4());
    let tenant_id = format!("tenant-{}", Uuid::new_v4());
    let manifest = serde_json::to_vec(native_catalog::native_manifest())
        .expect("serialize canonical native catalog manifest");
    let pretty_manifest = serde_json::to_vec_pretty(native_catalog::native_manifest())
        .expect("pretty-serialize canonical native catalog manifest");
    assert_ne!(
        manifest, pretty_manifest,
        "raw request evidence must differ"
    );

    let runtime = Arc::new(DataBrokerRuntime::from_config(catalog_live_config(&dsn)).await);

    let first = runtime
        .stage_catalog(
            &project_id,
            "1.0.0",
            &manifest,
            "initial",
            "live-test",
            "none",
            "stage-a",
        )
        .await
        .expect("stage initial catalog");
    let replay = runtime
        .stage_catalog(
            &project_id,
            "1.0.0",
            &manifest,
            "initial",
            "live-test",
            "none",
            "stage-a",
        )
        .await
        .expect("replay identical stage");
    assert!(replay.replayed);
    assert_eq!(first.catalog.catalog_id, replay.catalog.catalog_id);

    let conflict = runtime
        .stage_catalog(
            &project_id,
            "1.0.0",
            &pretty_manifest,
            "initial",
            "live-test",
            "none",
            "stage-a",
        )
        .await
        .expect_err("same idempotency key with different raw evidence must fail");
    assert_eq!(conflict.code(), Code::FailedPrecondition);

    runtime
        .activate_catalog(
            &project_id,
            &first.catalog.catalog_id,
            "initial activation",
            "live-test",
            "activate-a",
        )
        .await
        .expect("activate initial catalog");

    let staged_b = runtime
        .stage_catalog(
            &project_id,
            "1.1.0",
            &manifest,
            "candidate b",
            "live-test",
            "none",
            "stage-b",
        )
        .await
        .expect("stage candidate b");
    let staged_c = runtime
        .stage_catalog(
            &project_id,
            "1.2.0",
            &manifest,
            "candidate c",
            "live-test",
            "none",
            "stage-c",
        )
        .await
        .expect("stage candidate c");

    let runtime_b = Arc::clone(&runtime);
    let runtime_c = Arc::clone(&runtime);
    let project_b = project_id.clone();
    let project_c = project_id.clone();
    let catalog_b = staged_b.catalog.catalog_id.clone();
    let catalog_c = staged_c.catalog.catalog_id.clone();
    let (activate_b, activate_c) = tokio::join!(
        async move {
            runtime_b
                .activate_catalog(
                    &project_b,
                    &catalog_b,
                    "concurrent b",
                    "live-test-instance-b",
                    "activate-b",
                )
                .await
        },
        async move {
            runtime_c
                .activate_catalog(
                    &project_c,
                    &catalog_c,
                    "concurrent c",
                    "live-test-instance-c",
                    "activate-c",
                )
                .await
        }
    );
    let activation_successes = [&activate_b, &activate_c]
        .into_iter()
        .filter(|result| result.is_ok())
        .count();
    assert_eq!(
        activation_successes, 1,
        "two service instances racing from one baseline must commit exactly one ACTIVE"
    );
    let (winner_id, binding_id, active_count) = durable_active(&pool, &project_id).await;
    assert_eq!(winner_id, binding_id);
    assert_eq!(active_count, 1);

    runtime
        .rollback_catalog(
            &project_id,
            &first.catalog.catalog_id,
            "return to a",
            "live-test",
            "rollback-a",
        )
        .await
        .expect("rollback to initial catalog");
    let staged_d = runtime
        .stage_catalog(
            &project_id,
            "2.0.0",
            &manifest,
            "candidate d",
            "live-test",
            "none",
            "stage-d",
        )
        .await
        .expect("stage catalog d");
    runtime
        .activate_catalog(
            &project_id,
            &staged_d.catalog.catalog_id,
            "activate d",
            "live-test",
            "activate-d",
        )
        .await
        .expect("activate catalog d");

    let stale_replay = runtime
        .rollback_catalog(
            &project_id,
            &first.catalog.catalog_id,
            "return to a",
            "live-test",
            "rollback-a",
        )
        .await
        .expect_err("a replay of a replaced transition must not report it ACTIVE");
    assert_eq!(stale_replay.code(), Code::FailedPrecondition);
    assert!(
        stale_replay
            .message()
            .contains(&staged_d.catalog.catalog_id),
        "the refusal names the ACTIVE catalog: {}",
        stale_replay.message()
    );
    let (after_replay, binding_after_replay, active_count) =
        durable_active(&pool, &project_id).await;
    assert_eq!(after_replay, staged_d.catalog.catalog_id);
    assert_eq!(after_replay, binding_after_replay);
    assert_eq!(
        active_count, 1,
        "stale replay must not toggle durable state"
    );

    // The CLI path: going back and forth between two catalogs always changes
    // the ACTIVE one or says why not.
    let (a, d) = (&first.catalog.catalog_id, &staged_d.catalog.catalog_id);
    let refused = runtime
        .activate_project_catalog(&project_id, a, "cli", "live-test")
        .await
        .expect_err("an earlier catalog is not activated, it is rolled back to");
    assert!(
        refused.message().contains("RollbackCatalog"),
        "{}",
        refused.message()
    );
    for target in [a, d, a, d] {
        runtime
            .rollback_project_catalog(&project_id, target, "cli", "live-test", None)
            .await
            .expect("rollback to an earlier catalog");
        assert_eq!(&durable_active(&pool, &project_id).await.0, target);
    }
    for _ in 0..2 {
        runtime
            .activate_project_catalog(&project_id, d, "cli", "live-test")
            .await
            .expect("activating the ACTIVE catalog again is a no-op");
    }
    assert_eq!(&durable_active(&pool, &project_id).await.0, d);

    let service_one = catalog_live_service(&dsn).await;
    let service_two = catalog_live_service(&dsn).await;
    service_one
        .runtime_snapshot()
        .upgrade_and_validate_catalog_provenance()
        .await
        .expect("first instance validates durable provenance on restart");
    service_two
        .runtime_snapshot()
        .upgrade_and_validate_catalog_provenance()
        .await
        .expect("second instance validates durable provenance on restart");
    service_one
        .reconcile_durable_active_project_catalogs()
        .await
        .expect("first instance restart hydration");
    service_two
        .reconcile_durable_active_project_catalogs()
        .await
        .expect("second instance restart hydration");
    for service in [&service_one, &service_two] {
        let active = service
            .catalog
            .active_exact_for(&project_id)
            .expect("each instance publishes exact project authority");
        assert_eq!(active.metadata.checksum, staged_d.catalog.checksum_sha256);
        assert_eq!(active.metadata.version, staged_d.catalog.version);
    }

    let mut denied_request = Request::new(StageCatalogRequest {
        manifest_json: manifest.clone(),
        project_id: denied_project_id.clone(),
        reason: "cross-project denial".to_string(),
        idempotency_key: "denied-stage".to_string(),
        ..Default::default()
    });
    denied_request
        .metadata_mut()
        .insert("x-tenant-id", tenant_id.parse().expect("tenant metadata"));
    denied_request.metadata_mut().insert(
        "x-project-id",
        project_id.parse().expect("project metadata"),
    );
    denied_request.metadata_mut().insert(
        "x-purpose",
        "catalog.live".parse().expect("purpose metadata"),
    );
    denied_request
        .metadata_mut()
        .insert("x-scopes", "udb:admin".parse().expect("scope metadata"));
    let claim = test_claim_context(
        "catalog-live-user",
        &tenant_id,
        &project_id,
        &["udb:admin"],
        &[],
    );
    let denied =
        scope_claim_context_for_test(claim, service_one.stage_catalog_inner(denied_request))
            .await
            .expect_err("project-scoped admin must not stage another project's catalog");
    assert_eq!(denied.code(), Code::PermissionDenied);

    let config = SystemCatalogConfig::default();
    let denied_rows: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*)::BIGINT FROM {} WHERE project_id = $1",
        config.catalog_versions_relation()
    ))
    .bind(&denied_project_id)
    .fetch_one(&pool)
    .await
    .expect("count denied project rows");
    assert_eq!(denied_rows, 0, "denied project must leave no durable row");

    // A migration plan is bound to both the exact catalog transition and the
    // physical project PostgreSQL target. Superseding the catalog after
    // approval must refuse apply before any ledger operation executes.
    let migration_run = runtime
        .plan_migration(&project_id, false)
        .await
        .expect("plan against exact project catalog and routed PostgreSQL target");
    let migration_run_id: Uuid = migration_run.parse().expect("migration run UUID");
    let runs_relation = config.migration_runs_relation();
    let (planned_catalog_id, planned_checksum, target_backend, target_instance, target_provenance): (
        Option<Uuid>,
        String,
        String,
        String,
        String,
    ) = sqlx::query_as(&format!(
        "SELECT catalog_id, catalog_checksum_sha256, target_backend,
                target_instance, target_provenance_sha256
           FROM {runs_relation} WHERE run_id = $1 AND project_id = $2"
    ))
    .bind(migration_run_id)
    .bind(&project_id)
    .fetch_one(&pool)
    .await
    .expect("load persisted migration authority provenance");
    assert_eq!(
        planned_catalog_id.map(|id| id.to_string()).as_deref(),
        Some(staged_d.catalog.catalog_id.as_str())
    );
    assert_eq!(planned_checksum, staged_d.catalog.checksum_sha256);
    assert_eq!(target_backend, "postgres");
    assert!(!target_instance.is_empty());
    assert_eq!(target_provenance.len(), 64);
    runtime
        .approve_migration_plan(&project_id, &migration_run, "migration-live-approval")
        .await
        .expect("approve provenance-bound migration plan");

    let superseding = runtime
        .stage_catalog(
            &project_id,
            "2.1.0",
            &manifest,
            "supersede migration authority",
            "live-test",
            "none",
            "stage-migration-supersede",
        )
        .await
        .expect("stage superseding catalog");
    runtime
        .activate_catalog(
            &project_id,
            &superseding.catalog.catalog_id,
            "supersede migration authority",
            "live-test",
            "activate-migration-supersede",
        )
        .await
        .expect("activate superseding catalog");
    let stale_apply = runtime
        .apply_migration(&project_id, &migration_run, "migration-live-approval")
        .await
        .expect_err("migration planned against a superseded catalog must fail closed");
    assert_eq!(stale_apply.code(), Code::FailedPrecondition);
    let changed_ops: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*)::BIGINT FROM {} WHERE run_id = $1 AND status <> 'PENDING'",
        config.migration_op_ledger_relation()
    ))
    .bind(migration_run_id)
    .fetch_one(&pool)
    .await
    .expect("count migration operations changed by refused stale apply");
    assert_eq!(
        changed_ops, 0,
        "authority refusal must precede physical apply"
    );

    cleanup_catalog_project(&pool, &project_id).await;
    cleanup_catalog_project(&pool, &denied_project_id).await;
}

/// `udb catalog diff` on stored catalogs: it names each operation, answers what
/// activation would answer, changes nothing, and stays inside its project. A
/// catalog stored with another proto-root spelling is the same catalog.
#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_catalog_diff_reports_changes_without_making_them() {
    let Some(dsn) = catalog_live_dsn() else {
        eprintln!("catalog diff live test skipped: no live Postgres DSN");
        return;
    };
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let pool = super::support::live_pg_pool().await;
    super::support::migrate_native_service_db(&pool).await;
    let runtime = DataBrokerRuntime::from_config(catalog_live_config(&dsn)).await;
    let project = format!("catalog-diff-{}", Uuid::new_v4());
    let schema = format!("udb_diff_{}", Uuid::new_v4().simple());

    let catalog = |path: &str, columns: &str| {
        let source = format!(
            r#"syntax = "proto3";
package acme.diff.v1;
message Order {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "orders" schema_name: "{schema}" is_table: true audit_fields: false
  }};
  option (udb.core.common.v1.db_table_security) = {{
    tenant_isolation_mode: "row" tenant_column: "tenant_id"
    soft_delete_mode: "none" audit_mode: AUDIT_MODE_NONE
    encryption_profile: "none" pii_profile: "none" export_eligible: false
  }};
  string id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"TEXT" primary_key:true not_null:true}}];
  string tenant_id = 2 [(udb.core.common.v1.pg_column) = {{sql_type:"TEXT" tenant_column:true not_null:true}}];
  {columns}
}}
"#
        );
        let report = crate::parser::parse_proto_source(
            source.as_bytes(),
            path,
            &crate::parser::ParserConfig::default(),
        )
        .expect("the fixture parses");
        let manifest = crate::generation::CatalogManifest::from_schemas(&report.schemas)
            .expect("the fixture builds a manifest");
        let (manifest, _) = native_catalog::merge_native(&manifest, &report.schemas);
        serde_json::to_vec(&manifest).expect("serialize manifest")
    };
    let status = r#"string status = 3 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT"}];"#;
    let note = r#"string note = 4 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT"}];"#;
    let stage = |bytes: Vec<u8>, level: &'static str, key: &'static str| {
        let (runtime, project) = (&runtime, &project);
        async move {
            runtime
                .stage_catalog(project, "1.0.0", &bytes, "diff", "live-test", level, key)
                .await
                .expect("stage catalog")
                .catalog
                .catalog_id
        }
    };
    let activate = |catalog_id: String| {
        let (runtime, project) = (&runtime, &project);
        async move {
            runtime
                .activate_project_catalog(project, &catalog_id, "diff", "live-test")
                .await
                .expect("activate catalog");
        }
    };

    // An earlier release stored the proto root in the path.
    let first = stage(catalog("proto/acme/order.proto", status), "none", "first").await;
    let diff = runtime
        .diff_project_catalog(&project, &first, None)
        .await
        .expect("diff without an ACTIVE catalog");
    assert!(diff["against"].is_null(), "{diff}");
    assert_eq!(diff["activation"]["accepted"], true, "{diff}");
    activate(first.clone()).await;

    let same = stage(catalog("acme/order.proto", status), "exact", "same").await;
    let diff = runtime
        .diff_project_catalog(&project, &same, None)
        .await
        .expect("diff of the same protos");
    assert_eq!(diff["operation_counts"]["total"], 0, "{diff}");
    assert_eq!(diff["activation"]["accepted"], true, "{diff}");
    activate(same.clone()).await;
    runtime
        .upgrade_and_validate_catalog_provenance()
        .await
        .expect("catalogs with either path spelling validate on restart");

    let columns = format!("{status}\n  {note}");
    let wider = stage(catalog("acme/order.proto", &columns), "backward", "wider").await;
    let other = stage(catalog("acme/order.proto", note), "none", "other").await;
    let diff = runtime
        .diff_project_catalog(&project, &wider, None)
        .await
        .expect("diff of an added column");
    let added = diff["operations"]
        .as_array()
        .expect("operations")
        .iter()
        .find(|op| op["kind"] == "AddColumn")
        .unwrap_or_else(|| panic!("the added column is listed: {diff}"));
    assert_eq!(added["action"], "add");
    assert_eq!(added["schema"], schema.as_str());
    assert_eq!(added["column"], "note");
    assert_eq!(diff["activation"]["accepted"], true, "{diff}");
    assert_eq!(
        durable_active(&pool, &project).await.0,
        same,
        "a diff activates nothing"
    );

    // The answer follows the ACTIVE catalog, also with --against.
    activate(wider.clone()).await;
    let diff = runtime
        .diff_project_catalog(&project, &other, Some(&first))
        .await
        .expect("diff against a named catalog");
    assert_eq!(diff["against"]["catalog_id"], first.as_str());
    assert!(
        diff["operations"]
            .as_array()
            .expect("operations")
            .iter()
            .any(|op| op["action"] == "drop" && op["column"] == "status"),
        "{diff}"
    );
    assert_eq!(diff["activation"]["against_catalog_id"], wider.as_str());
    assert_eq!(diff["activation"]["accepted"], false, "{diff}");
    let refused = runtime
        .activate_project_catalog(&project, &other, "diff", "live-test")
        .await
        .expect_err("activation refuses what the diff said it would");
    assert_eq!(refused.code(), Code::FailedPrecondition);

    let foreign = runtime
        .diff_project_catalog("another-project", &wider, None)
        .await
        .expect_err("a catalog of another project is not found");
    assert_eq!(foreign.code(), Code::NotFound);

    cleanup_catalog_project(&pool, &project).await;
}

/// At the default compatibility level, a catalog that only added a table and a
/// column can be left again: the rollback runs no DDL, so nothing is dropped.
/// One that changed what the earlier catalog serves cannot.
#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_catalog_rollback_leaves_an_additive_catalog() {
    let Some(dsn) = catalog_live_dsn() else {
        eprintln!("catalog rollback live test skipped: no live Postgres DSN");
        return;
    };
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let pool = super::support::live_pg_pool().await;
    super::support::migrate_native_service_db(&pool).await;
    let runtime = DataBrokerRuntime::from_config(catalog_live_config(&dsn)).await;
    let project = format!("catalog-rollback-{}", Uuid::new_v4());
    let schema = format!("udb_rollback_{}", Uuid::new_v4().simple());

    let message = |name: &str, table: &str, columns: &str| {
        format!(
            r#"message {name} {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "{table}" schema_name: "{schema}" is_table: true audit_fields: false
  }};
  option (udb.core.common.v1.db_table_security) = {{
    tenant_isolation_mode: "row" tenant_column: "tenant_id"
    soft_delete_mode: "none" audit_mode: AUDIT_MODE_NONE
    encryption_profile: "none" pii_profile: "none" export_eligible: false
  }};
  string id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"TEXT" primary_key:true not_null:true}}];
  string tenant_id = 2 [(udb.core.common.v1.pg_column) = {{sql_type:"TEXT" tenant_column:true not_null:true}}];
  {columns}
}}
"#
        )
    };
    let status = r#"string status = 3 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT"}];"#;
    let note = r#"string note = 4 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT"}];"#;
    let first = message("Order", "orders", status);
    let wider = format!(
        "{}{}",
        message("Order", "orders", &format!("{status}\n  {note}")),
        message("Centre", "centres", "")
    );
    let changed = message("Order", "orders", &status.replace("TEXT", "INTEGER"));

    let stage = |body: &str, level: &'static str, key: &'static str| {
        let source = format!("syntax = \"proto3\";\npackage acme.rollback.v1;\n{body}");
        let report = crate::parser::parse_proto_source(
            source.as_bytes(),
            "acme/order.proto",
            &crate::parser::ParserConfig::default(),
        )
        .expect("the fixture parses");
        let manifest = crate::generation::CatalogManifest::from_schemas(&report.schemas)
            .expect("the fixture builds a manifest");
        let (manifest, _) = native_catalog::merge_native(&manifest, &report.schemas);
        let bytes = serde_json::to_vec(&manifest).expect("serialize manifest");
        let (runtime, project) = (&runtime, &project);
        async move {
            let staged = runtime
                .stage_catalog(
                    project,
                    "generator-3",
                    &bytes,
                    "rollback",
                    "live-test",
                    level,
                    key,
                )
                .await
                .expect("stage catalog")
                .catalog
                .catalog_id;
            runtime
                .activate_project_catalog(project, &staged, "rollback", "live-test")
                .await
                .expect("activate catalog");
            staged
        }
    };
    let first = stage(&first, "backward", "first").await;
    let wider = stage(&wider, "backward", "wider").await;
    for target in [&first, &wider, &first] {
        runtime
            .rollback_project_catalog(&project, target, "rollback", "live-test", None)
            .await
            .expect("rollback across an additive change");
        assert_eq!(&durable_active(&pool, &project).await.0, target);
        runtime
            .upgrade_and_validate_catalog_provenance()
            .await
            .expect("a restart accepts the catalog a rollback made ACTIVE");
    }

    let changed = stage(&changed, "none", "changed").await;
    let refused = runtime
        .rollback_project_catalog(&project, &wider, "rollback", "live-test", None)
        .await
        .expect_err("the ACTIVE catalog changed a column the earlier one serves");
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(durable_active(&pool, &project).await.0, changed);
}

/// The daily cleanup deleted old catalogs that newer ones still named as their
/// baseline, and the next start refused the whole database. Cleanup keeps them now,
/// and a baseline that is already lost stops a start only for the ACTIVE catalog.
#[tokio::test]
#[ignore = "requires live Postgres; covered by CI Native service live tests"]
async fn live_postgres_a_broker_starts_after_cleanup_of_old_catalogs() {
    use crate::runtime::cleanup::{CleanupSettings, Reclaim, run_cleanup_with};
    let Some(dsn) = catalog_live_dsn() else {
        eprintln!("catalog cleanup live test skipped: no live Postgres DSN");
        return;
    };
    let _guard = super::support::live_native_service_db_lock().lock().await;
    let pool = super::support::live_pg_pool().await;
    super::support::migrate_native_service_db(&pool).await;
    let runtime = DataBrokerRuntime::from_config(catalog_live_config(&dsn)).await;
    let project = format!("catalog-cleanup-{}", Uuid::new_v4());
    let manifest = serde_json::to_vec(native_catalog::native_manifest()).expect("manifest");
    let versions = SystemCatalogConfig::default().catalog_versions_relation();

    let stage = |number: usize| {
        let (runtime, project, manifest) = (&runtime, &project, &manifest);
        async move {
            runtime
                .stage_catalog(
                    project,
                    &format!("{number}.0.0"),
                    manifest,
                    "cleanup",
                    "live-test",
                    "none",
                    &format!("stage-{number}"),
                )
                .await
                .expect("stage catalog")
                .catalog
                .catalog_id
        }
    };
    // 25 catalogs, each activated over the one before; and one never activated.
    let mut chain = Vec::new();
    let mut unused = String::new();
    for number in 1..=25 {
        let id = stage(number).await;
        runtime
            .activate_project_catalog(&project, &id, "cleanup", "live-test")
            .await
            .expect("activate catalog");
        chain.push(id);
        if number == 1 {
            unused = stage(100).await;
        }
    }
    sqlx::query(&format!(
        "UPDATE {versions} SET created_at = created_at - interval '31 days' WHERE project_id = $1"
    ))
    .bind(&project)
    .execute(&pool)
    .await
    .expect("age the catalogs");

    let mut settings = CleanupSettings::from_env();
    let table = SystemCatalogConfig::default().catalog_versions_table;
    settings.targets.retain(|target| target.table == table);
    assert_eq!(settings.targets.len(), 1);
    settings.max_size = Ok(None);
    run_cleanup_with(&runtime, &settings, Reclaim::Vacuum, true, false)
        .await
        .expect("cleanup runs");
    let left: Vec<String> = sqlx::query_scalar(&format!(
        "SELECT catalog_id::TEXT FROM {versions} WHERE project_id = $1 ORDER BY created_at"
    ))
    .bind(&project)
    .fetch_all(&pool)
    .await
    .expect("read the catalogs");
    assert!(
        !left.contains(&unused),
        "nothing names it, so it is removed"
    );
    assert_eq!(left, chain, "every catalog a kept one names stays");
    runtime
        .upgrade_and_validate_catalog_provenance()
        .await
        .expect("a restart after cleanup");

    let lose = |id: String| {
        let (pool, versions) = (&pool, &versions);
        async move {
            sqlx::query(&format!(
                "DELETE FROM {versions} WHERE catalog_id::TEXT = $1"
            ))
            .bind(id)
            .execute(pool)
            .await
            .expect("lose a catalog");
        }
    };
    // What an earlier release left behind: the second names a catalog that is gone.
    let mine = async || {
        runtime
            .catalogs_without_baseline()
            .await
            .expect("list the catalogs whose baseline is gone")
            .into_iter()
            .filter(|catalog| catalog.contains(&project))
            .collect::<Vec<_>>()
    };
    assert!(mine().await.is_empty(), "nothing holds a step back up");
    lose(chain[0].clone()).await;
    // A step back to a broker before 0.6.33 is refused, and names both catalogs.
    let named = mine().await;
    assert!(
        named.len() == 1 && named[0].contains(&chain[1]) && named[0].contains(&chain[0]),
        "{named:?}"
    );
    for _ in 0..2 {
        runtime
            .upgrade_and_validate_catalog_provenance()
            .await
            .expect("an inactive catalog without its baseline does not stop a start");
    }
    let rejected: Vec<String> = sqlx::query_scalar(&format!(
        "SELECT catalog_id::TEXT FROM {versions} WHERE project_id = $1 AND status = 'REJECTED'"
    ))
    .bind(&project)
    .fetch_all(&pool)
    .await
    .expect("read the rejected catalogs");
    assert_eq!(rejected, vec![chain[1].clone()]);
    assert_eq!(durable_active(&pool, &project).await.0, chain[24]);
    runtime
        .rollback_project_catalog(&project, &chain[1], "cleanup", "live-test", None)
        .await
        .expect_err("a catalog that cannot be proven is not served again");
    runtime
        .rollback_project_catalog(&project, &chain[23], "cleanup", "live-test", None)
        .await
        .expect("the others still can be");

    // A step another release proved, in a way this one cannot derive again. With the
    // receipt of its activation it is settled; without one it is set aside.
    let log = SystemCatalogConfig::default().catalog_reload_log_relation();
    let (settled, unproven) = (chain[20].clone(), chain[18].clone());
    for (id, evidence) in [(&settled, "a".repeat(64)), (&unproven, "b".repeat(64))] {
        sqlx::query(&format!(
            "UPDATE {versions} SET compatibility_evidence_sha256 = $2 WHERE catalog_id::TEXT = $1"
        ))
        .bind(id)
        .bind(&evidence)
        .execute(&pool)
        .await
        .expect("store another release's evidence");
    }
    let receipts = sqlx::query(&format!(
        "UPDATE {log} SET compatibility_evidence_sha256 = $2
          WHERE catalog_id::TEXT = $1 AND action = 'ACTIVATE' AND result = 'ok'"
    ))
    .bind(&settled)
    .bind("a".repeat(64))
    .execute(&pool)
    .await
    .expect("its activation receipt");
    assert_eq!(receipts.rows_affected(), 1);
    runtime
        .check_catalog_provenance()
        .await
        .expect("the check before a start accepts them");
    let status = |id: String| {
        let (pool, versions) = (&pool, &versions);
        async move {
            sqlx::query_scalar::<_, String>(&format!(
                "SELECT status FROM {versions} WHERE catalog_id::TEXT = $1"
            ))
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("read a status")
        }
    };
    assert_ne!(
        status(unproven.clone()).await,
        "REJECTED",
        "a check changes nothing"
    );
    runtime
        .upgrade_and_validate_catalog_provenance()
        .await
        .expect("an old step this release cannot derive does not stop a start");
    assert_eq!(status(unproven).await, "REJECTED");
    assert_ne!(status(settled).await, "REJECTED");

    // The ACTIVE catalog stays strict, and says what to do.
    lose(chain[22].clone()).await;
    runtime
        .check_catalog_provenance()
        .await
        .expect_err("and is refused before a start changes anything");
    let refused = runtime
        .upgrade_and_validate_catalog_provenance()
        .await
        .expect_err("the ACTIVE catalog must be provable");
    cleanup_catalog_project(&pool, &project).await;
    assert!(
        refused.message().contains("from a backup") && refused.message().contains(&chain[22]),
        "{}",
        refused.message()
    );
}
