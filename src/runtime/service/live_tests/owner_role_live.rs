//! The broker under a database owner that is neither a superuser nor
//! `BYPASSRLS`, where `FORCE ROW LEVEL SECURITY` filters the owner too.
//!
//! The test creates that role and its database itself, so it needs the live DSN
//! to be able to `CREATE ROLE`. Every assertion expects rows: a filtered
//! statement succeeds with none, so a zero count proves nothing.

use super::support::*;
use crate::generation::manifest::{CatalogManifest, ManifestColumn, ManifestTable};
use crate::proto::udb::core::notification::entity::v1 as notification_entity_pb;
use crate::proto::udb::core::notification::services::v1 as notification_pb;
use crate::proto::udb::core::notification::services::v1::notification_service_server::NotificationService;
use crate::proto::udb::core::scheduler::services::v1 as scheduler_pb;
use crate::proto::udb::core::scheduler::services::v1::scheduler_service_server::SchedulerService;
use crate::runtime::config::UdbConfig;
use crate::runtime::service::DataBrokerService;
use crate::runtime::system_scope::{self, Access};
use crate::runtime::{DataBrokerRuntime, native_catalog};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tonic::Request;
use uuid::Uuid;

const OUTBOX_RELATION: &str = "udb_system.outbox_events";

pub(crate) struct OwnerDatabase {
    server: PgPool,
    /// The bootstrap superuser, connected to the owner's database: fixtures and
    /// checks that must see every row.
    pub(crate) admin: PgPool,
    pub(crate) owner: PgPool,
    pub(crate) owner_dsn: String,
    /// The bootstrap superuser's DSN of the same database.
    pub(crate) admin_dsn: String,
    database: String,
    role: String,
}

async fn connect(dsn: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(4)
        .connect(dsn)
        .await
        .unwrap_or_else(|err| panic!("connect for the owner-role test: {err}"))
}

pub(crate) async fn run(pool: &PgPool, sql: &str) {
    sqlx::raw_sql(sql)
        .execute(pool)
        .await
        .unwrap_or_else(|err| panic!("{err}\nSQL: {sql}"));
}

pub(crate) async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|err| panic!("{err}\nSQL: {sql}"))
}

impl OwnerDatabase {
    pub(crate) async fn create() -> Self {
        let server = live_pg_pool().await;
        let suffix = Uuid::new_v4().simple().to_string();
        let role = format!("udb_owner_{suffix}");
        let database = format!("udb_owner_db_{suffix}");
        let password = Uuid::new_v4().simple().to_string();
        run(
            &server,
            &format!(
                "CREATE ROLE {role} LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE \
                 NOREPLICATION PASSWORD '{password}'"
            ),
        )
        .await;
        run(&server, &format!("CREATE DATABASE {database} OWNER {role}")).await;

        let dsn = live_pg_dsn();
        let (scheme, rest) = dsn.split_once("://").expect("live DSN has a scheme");
        let (_, host_and_path) = rest.rsplit_once('@').expect("live DSN names a user");
        let (host, path) = host_and_path
            .split_once('/')
            .expect("live DSN names a database");
        let query = path
            .split_once('?')
            .map(|(_, query)| format!("?{query}"))
            .unwrap_or_default();
        let (user, _) = rest.rsplit_once('@').expect("live DSN names a user");
        let admin_dsn = format!("{scheme}://{user}@{host}/{database}{query}");
        let owner_dsn = format!("{scheme}://{role}:{password}@{host}/{database}{query}");

        // What an administrator prepares: the extensions a non-superuser cannot
        // create itself.
        let admin = connect(&admin_dsn).await;
        for extension in ["pgcrypto", "pg_trgm", "btree_gin"] {
            run(
                &admin,
                &format!("CREATE EXTENSION IF NOT EXISTS {extension}"),
            )
            .await;
        }
        let partman = count(
            &admin,
            "SELECT count(*) FROM pg_available_extensions WHERE name = 'pg_partman'",
        )
        .await;
        if partman > 0 {
            run(
                &admin,
                &format!(
                    "CREATE SCHEMA partman; CREATE EXTENSION pg_partman SCHEMA partman; \
                     GRANT USAGE, CREATE ON SCHEMA partman TO {role}; \
                     GRANT ALL ON ALL TABLES IN SCHEMA partman TO {role}; \
                     GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA partman TO {role}; \
                     GRANT EXECUTE ON ALL PROCEDURES IN SCHEMA partman TO {role}"
                ),
            )
            .await;
        }

        let owner = connect(&owner_dsn).await;
        let (superuser, bypass): (bool, bool) = sqlx::query_as(
            "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user",
        )
        .fetch_one(&owner)
        .await
        .expect("read the owner role");
        assert!(
            !superuser && !bypass,
            "the role must be subject to row security"
        );

        Self {
            server,
            admin,
            owner,
            owner_dsn,
            admin_dsn,
            database,
            role,
        }
    }

    /// What an operator does to force row security on UDB's identity tables.
    pub(crate) async fn force_identity_tables(&self) {
        run(
            &self.admin,
            "DO $$ DECLARE target regclass; BEGIN \
               FOR target IN SELECT c.oid FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname IN ('udb_authn', 'udb_authz', 'udb_idp') \
                   AND c.relkind IN ('r', 'p') AND c.relrowsecurity LOOP \
                 EXECUTE format('ALTER TABLE %s FORCE ROW LEVEL SECURITY', target); \
               END LOOP; \
             END $$",
        )
        .await;
    }

    pub(crate) async fn broker(&self) -> DataBrokerService {
        let mut config = UdbConfig::from_env();
        config.primary.direct_dsn = self.owner_dsn.clone();
        DataBrokerService::with_runtime(
            native_catalog::native_manifest().clone(),
            DataBrokerRuntime::from_config(config).await,
        )
    }

    pub(crate) async fn destroy(self) {
        self.owner.close().await;
        self.admin.close().await;
        run(
            &self.server,
            &format!("DROP DATABASE {} WITH (FORCE)", self.database),
        )
        .await;
        run(&self.server, &format!("DROP ROLE {}", self.role)).await;
    }
}

fn scoped_request<T>(message: T, tenant_id: &str, project_id: &str) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("x-tenant-id", tenant_id.parse().expect("tenant metadata"));
    request.metadata_mut().insert(
        "x-udb-project-id",
        project_id.parse().expect("project metadata"),
    );
    request
}

#[tokio::test]
#[ignore = "requires live Postgres with CREATE ROLE and CREATE DATABASE; unfiltered native CI live lane"]
async fn live_owner_role_without_bypass_sees_its_rows() {
    let _guard = live_native_service_db_lock().lock().await;
    let db = OwnerDatabase::create().await;
    // The owner creates UDB's whole native schema itself.
    migrate_native_service_db(&db.owner).await;
    reset_native_outbox(&db.owner).await;

    // Tenant creation, and resolving it again.
    let (tenant_id, created) = crate::runtime::service::auth_service::ensure_tenant_reporting(
        &db.owner,
        "owner-acme",
        None,
    )
    .await
    .expect("the owner role creates a tenant");
    assert!(created);
    let again = crate::runtime::service::auth_service::ensure_tenant_reporting(
        &db.owner,
        "owner-acme",
        None,
    )
    .await
    .expect("the existing tenant is found");
    assert_eq!(again, (tenant_id.clone(), false));
    let tenants = "SELECT count(*) FROM udb_tenant.tenants";
    assert_eq!(count(&db.admin, tenants).await, 1);
    assert_eq!(
        count(&db.owner, tenants).await,
        0,
        "an unscoped read is filtered: this is what the scopes are for"
    );
    let system: i64 = sqlx::query_scalar(tenants)
        .fetch_one(system_scope::system(&db.owner))
        .await
        .expect("system read");
    assert_eq!(system, 1);
    assert_eq!(
        count(&db.owner, tenants).await,
        0,
        "the system setting ends with its transaction"
    );

    // A scheduled job: created, listed and fired.
    let broker = db.broker().await;
    let project_id = Uuid::new_v4().to_string();
    let scheduler = broker
        .build_scheduler_service()
        .with_outbox(Some(OUTBOX_RELATION.to_string()));
    scheduler
        .create_job(scoped_request(
            scheduler_pb::CreateJobRequest {
                tenant_id: tenant_id.clone(),
                project_id: project_id.clone(),
                name: "owner-job".to_string(),
                schedule_type: "CRON".to_string(),
                cron_expression: "@daily".to_string(),
                payload: "{}".to_string(),
                ..Default::default()
            },
            &tenant_id,
            &project_id,
        ))
        .await
        .expect("create a job");
    let listed = scheduler
        .list_jobs(scoped_request(
            scheduler_pb::ListJobsRequest {
                tenant_id: tenant_id.clone(),
                ..Default::default()
            },
            &tenant_id,
            &project_id,
        ))
        .await
        .expect("list jobs")
        .into_inner();
    assert_eq!(listed.total_count, 1);
    run(
        &db.admin,
        "UPDATE udb_scheduler.scheduled_jobs SET next_fire_at = NOW() - INTERVAL '1 minute'",
    )
    .await;
    let fired = crate::runtime::service::scheduler_service::run_scheduler_tick_once(
        &db.owner,
        Some(OUTBOX_RELATION),
        10,
    )
    .await
    .expect("scheduler tick");
    assert_eq!(fired, 1, "the tick sees the due job");

    // An opt-out is found by the lookup delivery makes. The service serves only a
    // project with an ACTIVE catalog.
    broker
        .catalog
        .stage_catalog(
            native_catalog::native_manifest().clone(),
            project_id.clone(),
            String::new(),
            String::new(),
        )
        .await
        .expect("stage the project's catalog");
    broker
        .catalog
        .activate_catalog_for(&project_id, "")
        .await
        .expect("activate the project's catalog");
    let user_id = Uuid::new_v4();
    let channel = notification_entity_pb::NotificationChannel::Email as i32;
    broker
        .build_notification_service()
        .set_preference(scoped_request(
            notification_pb::SetPreferenceRequest {
                user_id: user_id.to_string(),
                tenant_id: tenant_id.clone(),
                channel,
                event_type: "owner.event".to_string(),
                is_opted_out: true,
                ..Default::default()
            },
            &tenant_id,
            &project_id,
        ))
        .await
        .expect("store an opt-out");
    let opted_out = crate::runtime::service::notification_service::store::recipient_opted_out_db(
        system_scope::tenant_project(&db.owner, &tenant_id, &project_id),
        user_id,
        &tenant_id,
        &project_id,
        channel,
        "owner.event",
    )
    .await
    .expect("opt-out lookup");
    assert!(opted_out);

    // A forced consumer table with only a tenant policy: a system copy or purge
    // must refuse it, a tenant-scoped one may work on it.
    run(
        &db.owner,
        "CREATE SCHEMA app; \
         CREATE TABLE app.notes (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL); \
         ALTER TABLE app.notes ENABLE ROW LEVEL SECURITY; \
         ALTER TABLE app.notes FORCE ROW LEVEL SECURITY; \
         CREATE POLICY tenant_only ON app.notes \
             USING (tenant_id = current_setting('app.current_tenant_id', true))",
    )
    .await;
    run(
        &db.admin,
        "INSERT INTO app.notes VALUES ('1', 'a'), ('2', 'a')",
    )
    .await;
    let mut connection = db.owner.acquire().await.expect("connection");
    let refused = system_scope::ensure_rows_visible(
        &mut connection,
        "app.notes",
        Access::Delete,
        &[system_scope::PLATFORM_ADMIN_SETTING],
    )
    .await
    .expect_err("hidden rows are refused");
    assert!(refused.contains("app.notes"), "{refused}");
    system_scope::ensure_rows_visible(
        &mut connection,
        "app.notes",
        Access::Delete,
        &[system_scope::TENANT_SETTING],
    )
    .await
    .expect("the tenant setting opens it");
    drop(connection);

    // Rebuilding a forced table copies every row and leaves both forced.
    let table = ManifestTable {
        schema: "app".to_string(),
        table: "notes".to_string(),
        primary_key: vec!["id".to_string()],
        columns: ["id", "tenant_id"]
            .into_iter()
            .map(|name| ManifestColumn {
                field_name: name.to_string(),
                column_name: name.to_string(),
                sql_type: "TEXT".to_string(),
                not_null: true,
                ..ManifestColumn::default()
            })
            .collect(),
        ..ManifestTable::default()
    };
    let rebuild = crate::generation::sql::render_table_rebuild(&table);
    run(&db.owner, &format!("BEGIN;\n{rebuild}\nCOMMIT;")).await;
    assert_eq!(count(&db.admin, "SELECT count(*) FROM app.notes").await, 2);
    assert_eq!(
        count(
            &db.admin,
            "SELECT count(*) FROM pg_class WHERE oid = 'app.notes__pre_repartition'::regclass \
             AND relforcerowsecurity",
        )
        .await,
        1,
        "the previous table is forced again"
    );

    // Purging the tenant removes its rows from forced tables.
    let mut manifest: CatalogManifest = native_catalog::native_manifest().clone();
    manifest
        .tables
        .retain(|table| matches!(table.schema.as_str(), "udb_tenant" | "udb_scheduler"));
    #[cfg(feature = "redis")]
    let report =
        crate::runtime::core::purge_tenant(&db.owner, &manifest, &tenant_id, &[], None, 1, None)
            .await;
    #[cfg(not(feature = "redis"))]
    let report =
        crate::runtime::core::purge_tenant(&db.owner, &manifest, &tenant_id, &[], 1, None).await;
    let report = report.expect("tenant purge");
    assert!(report.total_deleted >= 2, "{}", report.total_deleted);
    assert_eq!(count(&db.admin, tenants).await, 0);
    assert_eq!(
        count(
            &db.admin,
            "SELECT count(*) FROM udb_scheduler.scheduled_jobs"
        )
        .await,
        0
    );

    drop(broker);
    db.destroy().await;
}

/// The object store the upload and backup paths write to.
fn configure_minio_env() {
    for (name, fallback) in [
        ("UDB_MINIO_ENDPOINT", "http://127.0.0.1:59000"),
        ("UDB_MINIO_ACCESS_KEY", "minio"),
        ("UDB_MINIO_SECRET_KEY", "minio123"),
    ] {
        let value = std::env::var(name).unwrap_or_else(|_| fallback.to_string());
        unsafe { std::env::set_var(name, value) };
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires live Postgres with CREATE ROLE and MinIO; unfiltered native CI live lane"]
async fn live_owner_role_workers_and_handlers_see_their_rows() {
    use crate::proto::udb::core::asset::services::v1 as asset_pb;
    use crate::proto::udb::core::asset::services::v1::asset_service_server::AssetService;
    use crate::proto::udb::core::storage::services::v1 as storage_pb;
    use crate::proto::udb::core::storage::services::v1::storage_service_server::StorageService;
    use crate::proto::udb::core::webrtc::services::v1 as webrtc_pb;
    use crate::proto::udb::core::webrtc::services::v1::peer_service_server::PeerService;
    use crate::proto::udb::core::webrtc::services::v1::room_service_server::RoomService;
    use crate::proto::udb::core::workflow::services::v1 as workflow_pb;
    use crate::proto::udb::core::workflow::services::v1::workflow_service_server::WorkflowService;

    let _guard = live_native_service_db_lock().lock().await;
    configure_minio_env();
    let db = OwnerDatabase::create().await;
    migrate_native_service_db(&db.owner).await;
    reset_native_outbox(&db.owner).await;
    let broker = db.broker().await;
    let tenant_id = Uuid::new_v4().to_string();
    let project_id = Uuid::new_v4().to_string();

    // Upload registration, then an asset pipeline over that file.
    let storage = broker.build_storage_service();
    let register = |name: &str| {
        Request::new(storage_pb::RegisterUploadRequest {
            tenant_id: tenant_id.clone(),
            filename: name.to_string(),
            content_type: "text/plain".to_string(),
            file_type: "DOCUMENT".to_string(),
            ..Default::default()
        })
    };
    let file_id = storage
        .register_upload(register("kept.txt"))
        .await
        .expect("register a file")
        .into_inner()
        .file_id;
    run(&db.admin, "UPDATE udb_storage.files SET status = 'ACTIVE'").await;

    let asset = broker.build_asset_service();
    let definition = asset
        .create_pipeline_definition(Request::new(asset_pb::CreatePipelineDefinitionRequest {
            tenant_id: tenant_id.clone(),
            name: "text-default".to_string(),
            media_type: "text".to_string(),
            steps: r#"[{"name":"extract","type":"EXTRACT"},{"name":"embed","type":"EMBED"}]"#
                .to_string(),
            ..Default::default()
        }))
        .await
        .expect("create a pipeline definition")
        .into_inner();
    let registered = asset
        .register_asset(Request::new(asset_pb::RegisterAssetRequest {
            tenant_id: tenant_id.clone(),
            file_id,
            name: "notes.txt".to_string(),
            media_type: "text".to_string(),
            ..Default::default()
        }))
        .await
        .expect("register an asset")
        .into_inner();
    let started = asset
        .start_pipeline(Request::new(asset_pb::StartPipelineRequest {
            tenant_id: tenant_id.clone(),
            definition_id: definition.definition_id,
            asset_id: registered.asset_id.clone(),
            correlation_id: "owner-pipeline".to_string(),
            ..Default::default()
        }))
        .await
        .expect("start the pipeline")
        .into_inner();
    let pipeline = asset
        .get_pipeline(Request::new(asset_pb::GetPipelineRequest {
            tenant_id: tenant_id.clone(),
            instance_id: started.instance_id,
        }))
        .await
        .expect("read the pipeline")
        .into_inner();
    assert_eq!(pipeline.steps.len(), 2);
    assert!(
        pipeline.steps.iter().all(|step| step.status == 3),
        "both in-process steps complete"
    );

    // The orphan reaper sees a stale pending upload of some tenant.
    storage
        .register_upload(register("orphan.txt"))
        .await
        .expect("register an orphan");
    run(
        &db.admin,
        "UPDATE udb_storage.files SET created_at = NOW() - INTERVAL '3 days' \
         WHERE status = 'PENDING'",
    )
    .await;
    assert_eq!(storage.reap_orphans(60, 500).await.expect("reaper"), 1);

    // A room, a peer and the room listing.
    let webrtc = broker.build_webrtc_service();
    let room = RoomService::create_room(
        &webrtc,
        Request::new(webrtc_pb::CreateRoomRequest {
            tenant_id: tenant_id.clone(),
            name: "owner-room".to_string(),
            max_participants: 4,
            ..Default::default()
        }),
    )
    .await
    .expect("create a room")
    .into_inner();
    let joined = PeerService::join_room(
        &webrtc,
        Request::new(webrtc_pb::JoinRoomRequest {
            tenant_id: tenant_id.clone(),
            room_id: room.room_id.clone(),
            display_name: "Ada".to_string(),
            ..Default::default()
        }),
    )
    .await
    .expect("join the room")
    .into_inner();
    let rooms = RoomService::list_rooms(
        &webrtc,
        Request::new(webrtc_pb::ListRoomsRequest {
            tenant_id: tenant_id.clone(),
            ..Default::default()
        }),
    )
    .await
    .expect("list rooms")
    .into_inner();
    assert_eq!(rooms.total_count, 1);
    let left = PeerService::leave_room(
        &webrtc,
        Request::new(webrtc_pb::LeaveRoomRequest {
            tenant_id: tenant_id.clone(),
            room_id: room.room_id,
            peer_id: joined.peer.expect("peer").peer_id,
            ..Default::default()
        }),
    )
    .await
    .expect("leave the room")
    .into_inner();
    assert!(left.success);

    // The workflow tick claims the tenant's due workflow.
    let workflow = broker
        .build_workflow_service()
        .with_outbox(Some(OUTBOX_RELATION.to_string()));
    workflow
        .start_workflow(scoped_request(
            workflow_pb::StartWorkflowRequest {
                tenant_id: tenant_id.clone(),
                project_id: project_id.clone(),
                workflow_type: "owner-flow".to_string(),
                total_steps: 2,
                payload: "{}".to_string(),
                compensations: "[]".to_string(),
                ..Default::default()
            },
            &tenant_id,
            &project_id,
        ))
        .await
        .expect("start a workflow");
    let advanced = crate::runtime::service::workflow_service::run_workflow_tick_once(
        &db.owner,
        Some(OUTBOX_RELATION),
        None,
        10,
    )
    .await
    .expect("workflow tick");
    assert!(advanced >= 1, "the tick sees the due workflow");

    drop((storage, asset, webrtc, workflow, broker));
    db.destroy().await;
}

#[cfg(feature = "http-client")]
#[tokio::test]
#[ignore = "requires live Postgres with CREATE ROLE and CREATE DATABASE; unfiltered native CI live lane"]
async fn live_owner_role_webhook_worker_sees_endpoints() {
    use super::webhook_delivery_live::{insert_endpoint, journal_event};
    use crate::runtime::service::webhook_service::{
        WEBHOOK_JOURNAL_READER, run_webhook_delivery_worker_once,
    };

    let _guard = live_native_service_db_lock().lock().await;
    let db = OwnerDatabase::create().await;
    migrate_native_service_db(&db.owner).await;
    let mut config = UdbConfig::from_env();
    config.primary.direct_dsn = db.owner_dsn.clone();
    let runtime = DataBrokerRuntime::from_config(config).await;
    let catalog = crate::runtime::system::SystemCatalogConfig::current();
    let head = crate::runtime::cdc::journal::head(&db.owner, &catalog)
        .await
        .expect("journal head");
    crate::runtime::cdc::journal::advance_reader(&db.owner, &catalog, WEBHOOK_JOURNAL_READER, head)
        .await
        .expect("position the reader");
    let tenant_id = Uuid::new_v4().to_string();
    // A secret no key opens: the event is dead-lettered without a POST, which
    // needs the worker to see the endpoint and to write the delivery row.
    insert_endpoint(
        &db.admin,
        &tenant_id,
        "https://example.invalid/hook",
        "udb-aead:v1:not-a-real-envelope",
    )
    .await;
    journal_event(&db.admin, &tenant_id, "owner", 1.0).await;
    run_webhook_delivery_worker_once(
        &reqwest::Client::new(),
        &db.owner,
        None,
        &catalog.cdc_journal_relation(),
        200,
        None,
        &runtime,
    )
    .await
    .expect("webhook tick");
    assert_eq!(
        count(
            &db.admin,
            "SELECT count(*) FROM udb_webhook.webhook_deliveries"
        )
        .await,
        1
    );
    drop(runtime);
    db.destroy().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires live Postgres with CREATE ROLE and MinIO; unfiltered native CI live lane"]
async fn live_owner_role_backup_and_restore_carry_forced_rows() {
    use crate::proto::udb::core::backup::services::v1 as backup_pb;
    use crate::proto::udb::core::backup::services::v1::backup_service_server::BackupService;
    use crate::runtime::service::method_security::{
        scope_claim_context_for_test, test_claim_context,
    };

    let _guard = live_native_service_db_lock().lock().await;
    configure_minio_env();
    let db = OwnerDatabase::create().await;
    migrate_native_service_db(&db.owner).await;
    reset_native_outbox(&db.owner).await;
    let broker = db.broker().await;
    let source = Uuid::new_v4().to_string();
    let target = Uuid::new_v4().to_string();
    let project_id = Uuid::new_v4().to_string();

    broker
        .build_scheduler_service()
        .with_outbox(Some(OUTBOX_RELATION.to_string()))
        .create_job(scoped_request(
            scheduler_pb::CreateJobRequest {
                tenant_id: source.clone(),
                project_id: project_id.clone(),
                name: "owner-backup-job".to_string(),
                schedule_type: "CRON".to_string(),
                cron_expression: "@daily".to_string(),
                payload: "{}".to_string(),
                ..Default::default()
            },
            &source,
            &project_id,
        ))
        .await
        .expect("seed a job");

    let checksum = broker
        .catalog
        .stage_catalog(
            broker.manifest.clone(),
            project_id.clone(),
            "owner-backup".to_string(),
            "exact".to_string(),
        )
        .await
        .expect("stage the catalog");
    broker
        .catalog
        .activate_catalog_for(&project_id, &checksum)
        .await
        .expect("activate the catalog");
    let backups = broker.build_backup_service();
    let backup = backups
        .start_tenant_backup(scoped_request(
            backup_pb::StartTenantBackupRequest {
                tenant_id: source.clone(),
                object_backend: "minio".to_string(),
                object_bucket: "udb-storage".to_string(),
                ..Default::default()
            },
            &source,
            &project_id,
        ))
        .await
        .expect("back up the tenant")
        .into_inner();
    assert!(backup.total_rows >= 1, "the forced table is exported");

    // The job's primary key must be free again for the restored row.
    run(&db.admin, "DELETE FROM udb_scheduler.scheduled_jobs").await;
    let restored = scope_claim_context_for_test(
        test_claim_context(
            "owner-backup-admin",
            "",
            "",
            &["udb:platform_admin"],
            &["platform_admin"],
        ),
        backups.restore_tenant(scoped_request(
            backup_pb::RestoreTenantRequest {
                source_tenant_id: source.clone(),
                target_tenant_id: target.clone(),
                backup_id: backup.backup_id,
                confirmation_token: "confirm".to_string(),
                allow_cross_tenant: true,
                metadata_json: "{}".to_string(),
                ..Default::default()
            },
            &target,
            &project_id,
        )),
    )
    .await
    .expect("restore into another tenant")
    .into_inner();
    assert!(restored.restored_rows >= 1);
    let jobs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM udb_scheduler.scheduled_jobs WHERE tenant_id::text = $1",
    )
    .bind(&target)
    .fetch_one(&db.admin)
    .await
    .expect("count restored jobs");
    assert_eq!(jobs, 1);

    drop((backups, broker));
    db.destroy().await;
}
