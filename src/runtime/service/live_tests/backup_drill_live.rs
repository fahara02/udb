//! `udb db backup-drill`: a real dump restored into a new database and compared.

use super::owner_role_live::{count, run};
use super::support::{live_native_service_db_lock, live_pg_dsn, live_pg_pool};
use crate::migration::backup_drill::{BackupDrillOptions, backup_drill};
use crate::migration::pg_target::PgTarget;
use futures::FutureExt;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires live Postgres with CREATE DATABASE and pg_dump/pg_restore of its version; unfiltered native CI live lane"]
async fn live_backup_drill_restores_compares_and_cleans_up() {
    let _guard = live_native_service_db_lock().lock().await;
    let server = live_pg_pool().await;
    let database = format!("udb_drill_src_{}", Uuid::new_v4().simple());
    run(&server, &format!("CREATE DATABASE {database}")).await;
    let source_dsn = PgTarget::dsn_for(&live_pg_dsn(), &database);
    let source = PgPoolOptions::new()
        .max_connections(2)
        .connect(&source_dsn)
        .await
        .expect("connect the source");

    let outcome = std::panic::AssertUnwindSafe(async {
        run(
            &source,
            "CREATE SCHEMA app; \
             CREATE TABLE app.notes (id serial PRIMARY KEY, tenant_id text NOT NULL, \
                 at timestamptz DEFAULT now(), ratio double precision, blob bytea, doc jsonb); \
             INSERT INTO app.notes (tenant_id, ratio, blob, doc) \
                 SELECT 't' || (g % 3), g / 7.0, decode('00ff', 'hex'), jsonb_build_object('g', g) \
                   FROM generate_series(1, 500) g; \
             ALTER TABLE app.notes ENABLE ROW LEVEL SECURITY; \
             ALTER TABLE app.notes FORCE ROW LEVEL SECURITY; \
             CREATE POLICY own ON app.notes \
                 USING (tenant_id = current_setting('app.current_tenant_id', true)); \
             CREATE TABLE app.parts (id int, at date) PARTITION BY RANGE (id); \
             CREATE TABLE app.parts_1 PARTITION OF app.parts FOR VALUES FROM (0) TO (10); \
             INSERT INTO app.parts VALUES (1, '2026-01-02'), (1, '2026-01-02'); \
             CREATE TABLE app.empty (id int)",
        )
        .await;
        let report = backup_drill(&BackupDrillOptions {
            source_dsn: source_dsn.clone(),
            target_server_dsn: live_pg_dsn(),
            database: String::new(),
        })
        .await;
        assert!(report.ok, "{:?} {:?}", report.problems, report.tables);
        let compared: Vec<(&str, Option<i64>)> = report
            .tables
            .iter()
            .map(|table| (table.table.as_str(), table.restored_rows))
            .collect();
        assert_eq!(
            compared,
            [
                ("app.empty", Some(0)),
                ("app.notes", Some(500)),
                ("app.parts_1", Some(2)),
            ]
        );
        let steps: Vec<&str> = report.steps.iter().map(|step| step.step).collect();
        assert_eq!(
            steps,
            [
                "backup",
                "checksum source",
                "restore",
                "checksum restored",
                "clean up"
            ]
        );
        let left = format!(
            "SELECT count(*) FROM pg_database WHERE datname = '{}'",
            report.drill_database
        );
        assert_eq!(count(&server, &left).await, 0, "the drill database stayed");

        // A database that exists is refused and left alone.
        let refused = backup_drill(&BackupDrillOptions {
            source_dsn: source_dsn.clone(),
            target_server_dsn: live_pg_dsn(),
            database: database.clone(),
        })
        .await;
        assert!(!refused.ok);
        assert!(
            refused
                .problems
                .iter()
                .any(|p| p.contains("already exists")),
            "{:?}",
            refused.problems
        );
        assert_eq!(count(&source, "SELECT count(*) FROM app.notes").await, 500);
    })
    .catch_unwind()
    .await;

    source.close().await;
    run(&server, &format!("DROP DATABASE {database} WITH (FORCE)")).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
