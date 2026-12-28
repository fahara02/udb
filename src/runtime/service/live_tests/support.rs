use crate::runtime::config::UdbConfig;
use crate::runtime::core::setup_data::object_request_json;
use crate::runtime::service::DataBrokerService;
use crate::runtime::service::asset_service::AssetServiceImpl;
use crate::runtime::service::native_helpers::DEFAULT_OBJECT_BUCKET;
use crate::runtime::service::scheduler_service::SchedulerServiceImpl;
use crate::runtime::service::storage_service::StorageServiceImpl;
use crate::runtime::service::webrtc_service::WebrtcServiceImpl;
use crate::runtime::service::workflow_service::WorkflowServiceImpl;
use crate::runtime::{DataBrokerRuntime, native_catalog};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

pub(crate) fn live_pg_dsn() -> String {
    std::env::var("UDB_LIVE_NATIVE_PG_DSN")
        .or_else(|_| std::env::var("UDB_LIVE_AUTH_PG_DSN"))
        .or_else(|_| std::env::var("UDB_INTEGRATION_PG_DSN"))
        .unwrap_or_else(|_| "postgres://udb:udb@127.0.0.1:55432/udb".to_string())
}

/// The env flags that mark THIS run as a CI live lane (the "Native service live
/// tests" step sets `UDB_LIVE_AUTH_TESTS=1`; `UDB_LIVE_REQUIRED=1` lets any other
/// lane opt in). Inside a lane a missing DSN is a provisioning bug, not a reason
/// to skip.
pub(crate) fn live_lane_active() -> bool {
    ["UDB_LIVE_AUTH_TESTS", "UDB_LIVE_REQUIRED"]
        .iter()
        .any(|flag| {
            std::env::var(flag)
                .map(|value| matches!(value.trim(), "1" | "true" | "TRUE" | "yes"))
                .unwrap_or(false)
        })
}

/// A live-lane setting, read from its `UDB_LIVE_*` alias first (`UDB_X` →
/// `UDB_LIVE_X`), then the name itself. The CI native live step publishes
/// backend DSNs ONLY under the alias, so runtimes built from env in unrelated
/// tests do not silently connect to (and register) every canonical backend.
pub(crate) fn live_env(name: &str) -> Option<String> {
    let alias = format!("UDB_LIVE_{}", name.strip_prefix("UDB_").unwrap_or(name));
    [alias.as_str(), name].iter().find_map(|key| {
        std::env::var(key)
            .ok()
            .filter(|value| !value.trim().is_empty())
    })
}

/// Resolve a live-test DSN from the first non-empty env var in `names`.
///
/// Outside a live lane a missing DSN returns `None` so a local `--ignored` run
/// without that backend can skip. INSIDE a live lane ([`live_lane_active`]) a
/// missing DSN PANICS naming every variable it looked for: an early `return`
/// there reports a green test that verified nothing, which is how a renamed or
/// unprovisioned DSN used to hide whole suites.
pub(crate) fn require_live_dsn_any(names: &[&str]) -> Option<String> {
    for name in names {
        if let Some(value) = live_env(name) {
            // A backend published only under its `UDB_LIVE_*` alias becomes
            // visible to runtimes built from env once a test asks for it.
            if std::env::var(name).map_or(true, |current| current.trim().is_empty()) {
                // SAFETY: the live lane runs single-threaded (--test-threads=1).
                unsafe { std::env::set_var(name, &value) };
            }
            return Some(value);
        }
    }
    if live_lane_active() {
        panic!(
            "live lane is active (UDB_LIVE_AUTH_TESTS / UDB_LIVE_REQUIRED) but none of {names:?} \
             is set: provision the DSN in the CI step instead of letting the test skip"
        );
    }
    None
}

/// Expose `UDB_LIVE_*` aliases under their real names for code that reads the
/// real names itself (e.g. an executor's `from_env`). Never overrides a value
/// that is already set.
pub(crate) fn export_live_env(names: &[&str]) {
    for name in names {
        if std::env::var(name).map_or(true, |current| current.trim().is_empty())
            && let Some(value) = live_env(name)
        {
            // SAFETY: the live lane runs single-threaded (--test-threads=1).
            unsafe { std::env::set_var(name, &value) };
        }
    }
}

/// Single-variable form of [`require_live_dsn_any`].
pub(crate) fn require_live_dsn(name: &str) -> Option<String> {
    require_live_dsn_any(&[name])
}

pub(crate) fn live_native_service_db_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

pub(crate) async fn live_pg_pool() -> sqlx::PgPool {
    let dsn = live_pg_dsn();
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&dsn)
        .await
        .unwrap_or_else(|err| panic!("connect live native-service postgres at {dsn}: {err}"))
}

pub(super) async fn cleanup_native_service_db(pool: &sqlx::PgPool) {
    // Drop EVERY native `udb_*` schema present plus the lifecycle's `public`
    // migration tables — NOT just the migration-enabled subset returned by
    // `native_schema_names()`. `native_service_catalog_ddl()` creates schemas that
    // subset omits (e.g. the control-plane registry `udb_control`) and the
    // migration-tracking tables live in `public`, so listing only the subset
    // leaks them across runs: the next `CREATE SCHEMA` fails with a duplicate and
    // control-plane rows accumulate. Enumerating live objects drops whatever
    // migrate created, regardless of that filter.
    end_abandoned_transactions(pool).await;
    let schemas: Vec<String> = sqlx::query_scalar(
        "SELECT nspname FROM pg_namespace WHERE nspname LIKE 'udb\\_%' ESCAPE '\\'",
    )
    .fetch_all(pool)
    .await
    .expect("list native udb_* schemas");
    for schema in schemas {
        let stmt = format!("DROP SCHEMA IF EXISTS {} CASCADE", quote_ident(&schema));
        drop_within_lock_timeout(pool, &stmt).await;
    }
    // Skip tables an EXTENSION owns: PostGIS installs `public.spatial_ref_sys`,
    // and dropping it fails ("extension postgis requires it"), which would fail
    // every later live test on a database where any test enabled PostGIS.
    // Extension-owned tables are not test residue, so they are not ours to drop.
    let public_tables: Vec<String> = sqlx::query_scalar(
        "SELECT t.tablename FROM pg_tables t \
         JOIN pg_class c ON c.relname = t.tablename \
         JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = t.schemaname \
         WHERE t.schemaname = 'public' \
           AND NOT EXISTS ( \
             SELECT 1 FROM pg_depend d \
             WHERE d.objid = c.oid AND d.classid = 'pg_class'::regclass AND d.deptype = 'e' \
           )",
    )
    .fetch_all(pool)
    .await
    .expect("list public tables");
    for table in public_tables {
        let stmt = format!(
            "DROP TABLE IF EXISTS public.{} CASCADE",
            quote_ident(&table)
        );
        drop_within_lock_timeout(pool, &stmt).await;
    }
    remove_partman(pool).await;
}

/// Removes pg_partman with all it knows. A role without superuser rights cannot drop
/// the extension an administrator installed for it; there, what earlier tests
/// registered goes. Left behind, it keeps a table of the same name that is created
/// again from getting partitions.
pub(crate) async fn remove_partman(pool: &sqlx::PgPool) {
    let installed_by_another: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_extension \
         WHERE extname = 'pg_partman' AND NOT pg_has_role(extowner, 'USAGE'))",
    )
    .fetch_one(pool)
    .await
    .expect("read the pg_partman owner");
    if !installed_by_another {
        for statement in [
            "DROP EXTENSION IF EXISTS pg_partman CASCADE",
            "DROP SCHEMA IF EXISTS partman CASCADE",
        ] {
            sqlx::query(statement)
                .execute(pool)
                .await
                .unwrap_or_else(|err| panic!("{statement}: {err}"));
        }
        return;
    }
    sqlx::query("DELETE FROM partman.part_config")
        .execute(pool)
        .await
        .expect("clear pg_partman registrations");
    let templates: Vec<String> = sqlx::query_scalar(
        "SELECT tablename::text FROM pg_tables \
         WHERE schemaname = 'partman' AND tablename LIKE 'template%' AND tableowner = current_user",
    )
    .fetch_all(pool)
    .await
    .expect("list pg_partman templates");
    for template in templates {
        sqlx::query(&format!("DROP TABLE partman.{}", quote_ident(&template)))
            .execute(pool)
            .await
            .expect("drop a pg_partman template");
    }
}

/// Ends sessions left idle inside a transaction. A test whose runtime shuts
/// down mid-transaction leaves its connection open with every lock it took, and
/// the next fixture DROP waits on those locks with no end: the live job then
/// stalls at whichever test happens to run next. No live session of a running
/// test sits idle in a transaction across fixture setup, so these are residue.
async fn end_abandoned_transactions(pool: &sqlx::PgPool) {
    let ended: Vec<i32> = sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity \
         WHERE datname = current_database() AND pid <> pg_backend_pid() \
           AND backend_type = 'client backend' \
           AND state IN ('idle in transaction', 'idle in transaction (aborted)') \
           AND pg_terminate_backend(pid)",
    )
    .fetch_all(pool)
    .await
    .expect("end abandoned transactions");
    if !ended.is_empty() {
        eprintln!(
            "live fixture: ended {} abandoned transaction(s): {ended:?}",
            ended.len()
        );
    }
}

/// Runs one fixture DROP with a lock timeout, so a session still holding a lock
/// fails the test naming that session instead of hanging the whole job.
async fn drop_within_lock_timeout(pool: &sqlx::PgPool, stmt: &str) {
    let mut tx = pool.begin().await.expect("begin fixture drop");
    sqlx::query("SET LOCAL lock_timeout = '30s'")
        .execute(&mut *tx)
        .await
        .expect("set fixture lock_timeout");
    if let Err(err) = sqlx::query(stmt).execute(&mut *tx).await {
        drop(tx);
        let holders: Vec<(i32, String, String)> = sqlx::query_as(
            "SELECT pid, coalesce(state, ''), left(query, 300) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() \
               AND backend_type = 'client backend' AND state <> 'idle'",
        )
        .fetch_all(pool)
        .await
        .unwrap_or_default();
        panic!("{stmt}: {err}\nother sessions: {holders:#?}");
    }
    tx.commit().await.expect("commit fixture drop");
}

fn quote_ident(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

pub(crate) async fn migrate_native_service_db(pool: &sqlx::PgPool) {
    cleanup_native_service_db(pool).await;
    let ddl = crate::runtime::native_catalog::native_service_catalog_ddl();
    assert!(
        !ddl.is_empty(),
        "native service DDL must be generated from embedded UDB protos"
    );
    for stmt in ddl {
        sqlx::raw_sql(&stmt)
            .execute(pool)
            .await
            .unwrap_or_else(|err| panic!("native service DDL failed: {err}\nSQL:\n{stmt}"));
    }
    // Native-service workers use singleton leases and other shared system
    // relations. Cleanup drops every `udb_*` schema, so mirror served startup
    // and the auth live fixture by restoring the system catalog before a test
    // constructs or starts any worker host.
    crate::runtime::system::ensure_system_catalog(pool)
        .await
        .expect("bootstrap udb_system catalog for native service tests");
}

pub(super) async fn reset_native_outbox(pool: &sqlx::PgPool) {
    sqlx::query("CREATE SCHEMA IF NOT EXISTS udb_system")
        .execute(pool)
        .await
        .expect("create udb_system schema");
    sqlx::query("DROP TABLE IF EXISTS udb_system.outbox_events CASCADE")
        .execute(pool)
        .await
        .expect("drop native-service test outbox");
    sqlx::query(
        "CREATE TABLE udb_system.outbox_events ( \
            event_seq BIGSERIAL PRIMARY KEY, event_id UUID NOT NULL UNIQUE, \
            topic TEXT NOT NULL, partition_key TEXT NOT NULL DEFAULT '', \
            payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW() )",
    )
    .execute(pool)
    .await
    .expect("create native-service test outbox");
}

pub(super) async fn live_runtime() -> Arc<DataBrokerRuntime> {
    Arc::new(DataBrokerRuntime::from_config(live_native_config()).await)
}

async fn native_broker_service() -> DataBrokerService {
    let config = live_native_config();
    DataBrokerService::with_runtime(
        native_catalog::native_manifest().clone(),
        DataBrokerRuntime::from_config(config).await,
    )
}

pub(crate) async fn vault_service() -> crate::runtime::service::vault_service::VaultServiceImpl {
    native_broker_service().await.build_vault_service()
}

pub(super) async fn backup_service_for_projects(
    project_ids: &[&str],
) -> crate::runtime::service::backup_service::BackupServiceImpl {
    let broker = native_broker_service().await;
    for project_id in project_ids {
        let checksum = broker
            .catalog
            .stage_catalog(
                broker.manifest.clone(),
                (*project_id).to_string(),
                "backup-live-project-isolation".to_string(),
                "exact".to_string(),
            )
            .await
            .unwrap_or_else(|err| panic!("stage backup catalog for {project_id}: {err}"));
        broker
            .catalog
            .activate_catalog_for(project_id, &checksum)
            .await
            .unwrap_or_else(|err| panic!("activate backup catalog for {project_id}: {err}"));
    }
    broker.build_backup_service()
}

fn live_native_config() -> UdbConfig {
    let mut config = UdbConfig::from_env();
    config.primary.direct_dsn = live_pg_dsn();
    if config.kafka_brokers.is_none()
        && let Ok(brokers) = std::env::var("UDB_INTEGRATION_KAFKA_BROKERS")
        && !brokers.trim().is_empty()
    {
        config.kafka_brokers = Some(brokers);
    }
    config
}

pub(super) async fn storage_service(_pool: sqlx::PgPool) -> StorageServiceImpl {
    native_broker_service().await.build_storage_service()
}

pub(super) async fn scheduler_service(_pool: sqlx::PgPool) -> SchedulerServiceImpl {
    native_broker_service().await.build_scheduler_service()
}

pub(super) async fn workflow_service(_pool: sqlx::PgPool) -> WorkflowServiceImpl {
    native_broker_service().await.build_workflow_service()
}

pub(super) async fn asset_service(_pool: sqlx::PgPool) -> AssetServiceImpl {
    native_broker_service().await.build_asset_service()
}

pub(super) async fn search_service(
    _pool: sqlx::PgPool,
) -> crate::runtime::service::search_service::SearchServiceImpl {
    native_broker_service().await.build_search_service()
}

pub(super) async fn webrtc_service(_pool: sqlx::PgPool) -> WebrtcServiceImpl {
    native_broker_service().await.build_webrtc_service()
}

/// Build the native `LockService` on the SAME live PG the data-plane broker uses,
/// so a lock acquired/released through the real LockService RPCs is the exact
/// durable row the data-plane fencing gate (`enforce_fencing_token_in_tx`) reads.
/// Mirrors `storage_service` / `asset_service`.
pub(super) async fn lock_service(
    _pool: sqlx::PgPool,
) -> crate::runtime::service::lock_service::LockServiceImpl {
    native_broker_service().await.build_lock_service()
}

/// Build the native `MessagingService` on the live PG, the way `serve()` does.
pub(crate) async fn messaging_service()
-> crate::runtime::service::messaging_service::MessagingServiceImpl {
    native_broker_service().await.build_messaging_service()
}

/// A served `DataBrokerService` on the live native PG for `PurgeSubject`: the
/// header-credential path is open (dev security profile, ABAC default-allow)
/// and the broker signs erasure receipts with the test RS256 key.
pub(crate) async fn purge_capable_broker_service() -> DataBrokerService {
    let mut config = live_native_config();
    config.security = crate::runtime::security::SecurityConfig {
        tls_required: false,
        service_identity_required: false,
        mtls_required: false,
        allow_header_scopes: true,
        jwt_private_key: Some(include_str!("../../testdata/jwt_rs256_private.pem").into()),
        ..crate::runtime::security::SecurityConfig::default()
    };
    let metrics: Arc<dyn crate::metrics::MetricsRecorder> = Arc::new(crate::metrics::NoopMetrics);
    DataBrokerService::with_runtime_and_state(
        native_catalog::native_manifest().clone(),
        DataBrokerRuntime::from_config(config).await,
        Arc::new(std::sync::RwLock::new(crate::engine::FsmState::Completed)),
        metrics,
        None,
        true,
    )
}

pub(super) async fn put_storage_object(object_key: &str, content_type: &str, bytes: &[u8]) {
    let runtime = DataBrokerRuntime::from_config(live_native_config()).await;
    let request = object_request_json("put", DEFAULT_OBJECT_BUCKET, object_key, content_type);
    runtime
        .put_object_backend_target("minio", None, &request, bytes.to_vec())
        .await
        .expect("put storage object bytes");
}

/// Register a PENDING storage file for `tenant_id` and return its `file_id`.
pub(super) async fn seed_storage_file(pool: &sqlx::PgPool, tenant_id: &str) -> String {
    use crate::proto::udb::core::storage::services::v1 as storage_pb;
    use crate::proto::udb::core::storage::services::v1::storage_service_server::StorageService;

    storage_service(pool.clone())
        .await
        .register_upload(tonic::Request::new(storage_pb::RegisterUploadRequest {
            tenant_id: tenant_id.to_string(),
            filename: "seed.txt".to_string(),
            content_type: "text/plain".to_string(),
            file_type: "DOCUMENT".to_string(),
            ..Default::default()
        }))
        .await
        .expect("seed storage file")
        .into_inner()
        .file_id
}

/// §1 read-after-write served-path assertion (13.7.1.2). A create-returning-id RPC
/// must return a NON-EMPTY id that is IMMEDIATELY gettable on the SAME served path
/// with the SAME tenant/project metadata a client uses. `created_id` is the id the
/// create RPC returned; `get` performs the served Get with that id and resolves
/// `true` when the row is present. Reverting any read-after-write guarantee (a
/// create that returns an id not gettable) fails this assertion.
pub(super) async fn assert_create_then_get<F, Fut>(label: &str, created_id: &str, get: F)
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Result<bool, tonic::Status>>,
{
    assert!(
        !created_id.is_empty(),
        "{label}: create RPC must return a non-empty id"
    );
    let present = get(created_id.to_string())
        .await
        .unwrap_or_else(|err| panic!("{label}: served Get for created id failed: {err}"));
    assert!(
        present,
        "{label}: id returned by create ({created_id}) must be immediately gettable on the served path"
    );
}

pub(super) async fn assert_native_table_columns(
    pool: &sqlx::PgPool,
    message_type: &str,
    fields: &[&str],
) {
    let (schema, table) = crate::runtime::native_catalog::native_relation(message_type)
        .unwrap_or_else(|| panic!("missing native relation for {message_type}"));
    let model = crate::runtime::native_catalog::native_model(message_type, fields);
    let regclass = format!("{schema}.{table}");
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(&regclass)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|err| panic!("check native relation {regclass}: {err}"));
    assert!(
        exists,
        "native relation {regclass} should exist after proto migration"
    );

    for field in fields {
        let column = model.column(field);
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = $1 AND table_name = $2 AND column_name = $3
            )",
        )
        .bind(&schema)
        .bind(&table)
        .bind(column)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|err| panic!("check native column {regclass}.{column}: {err}"));
        assert!(
            exists,
            "native column {message_type}.{field} -> {schema}.{table}.{column} should exist"
        );
    }
}
