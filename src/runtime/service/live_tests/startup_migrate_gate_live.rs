//! `UDB_MIGRATE_ENABLED=false` holds the project's schema on start. The setting was written by
//! the enterprise env template and read by nothing, so every restart applied the protos'
//! safe changes anyway. Off now means: a start changes no project table unless an approved
//! plan covers it, refuses while a change is pending, and still starts when nothing changed.

use super::support::{live_native_service_db_lock, require_live_dsn_any};
use crate::generation::CatalogManifest;
use crate::lifecycle::run_startup_lifecycle;
use crate::parser::{ParserConfig, parse_proto_source};
use crate::runtime::DataBrokerRuntime;
use crate::runtime::config::UdbConfig;
use futures::FutureExt;
use std::time::Duration;
use uuid::Uuid;

fn database_dsn(base: &str, database: &str) -> String {
    let (base, query) = base
        .split_once('?')
        .map_or((base, None), |(base, query)| (base, Some(query)));
    let slash = base
        .rfind('/')
        .expect("CI Postgres DSN has a database path");
    let mut dsn = format!("{}{database}", &base[..=slash]);
    if let Some(query) = query {
        dsn.push('?');
        dsn.push_str(query);
    }
    dsn
}

async fn pool(dsn: &str) -> sqlx::PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect(dsn)
        .await
        .expect("connect the startup gate database")
}

fn protos(schema: &str, with_note: bool) -> (CatalogManifest, Vec<crate::ast::ProtoSchema>) {
    let note = if with_note {
        "\n  string note = 3 [(udb.core.common.v1.pg_column) = {sql_type:\"TEXT\"}];"
    } else {
        ""
    };
    let source = format!(
        r#"syntax = "proto3";
package startup.gate.live.v1;
message Item {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "items" schema_name: "{schema}" is_table: true audit_fields: false
  }};
  string item_id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" primary_key:true not_null:true}}];
  string name = 2 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)"}}];{note}
}}
"#
    );
    let report = parse_proto_source(
        source.as_bytes(),
        "startup-gate-live.proto",
        &ParserConfig::default(),
    )
    .expect("parse the startup gate protos");
    let manifest = CatalogManifest::from_schemas(&report.schemas).expect("build the manifest");
    (manifest, report.schemas)
}

/// A first start on an empty database whose system store could not be created yet: the
/// broker used to serve without it until a restart, and refused every keyed write.
#[tokio::test]
#[ignore = "requires actual Postgres/CREATE DATABASE; unfiltered native CI live lane"]
async fn a_system_store_that_failed_at_start_is_registered_after_provisioning_live() {
    let Some(dsn) = require_live_dsn_any(&[
        "UDB_LIVE_NATIVE_PG_DSN",
        "UDB_LIVE_AUTH_PG_DSN",
        "UDB_INTEGRATION_PG_DSN",
        "UDB_PG_DSN",
    ]) else {
        return;
    };
    let _lock = live_native_service_db_lock().lock().await;
    let administration = pool(&dsn).await;
    let database = format!("udb_first_start_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE \"{database}\""))
        .execute(&administration)
        .await
        .expect("create the empty database");
    let first_dsn = database_dsn(&dsn, &database);
    let first = pool(&first_dsn).await;
    let outcome = std::panic::AssertUnwindSafe(async {
        // The database refuses the first two CREATE TABLE commands. A sequence keeps
        // its value when the refused command is rolled back, so it can count them.
        for sql in [
            "CREATE SEQUENCE public.refused_tables",
            "CREATE FUNCTION public.refuse_tables() RETURNS event_trigger LANGUAGE plpgsql AS \
             $$ BEGIN IF nextval('public.refused_tables') <= 2 THEN \
             RAISE EXCEPTION 'not ready for tables yet'; END IF; END $$",
            "CREATE EVENT TRIGGER refuse_tables ON ddl_command_start \
             WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION public.refuse_tables()",
        ] {
            sqlx::query(sql)
                .execute(&first)
                .await
                .expect("make the first tables fail");
        }
        let mut config = UdbConfig::from_env();
        config.primary.direct_dsn = first_dsn.clone();
        let runtime = DataBrokerRuntime::from_config(config).await;
        let registered = |runtime: &DataBrokerRuntime| {
            runtime.default_system_stores().is_some_and(|store| {
                crate::runtime::canonical_store::CanonicalStore::backend_label(store.as_ref())
                    == "postgres"
            })
        };
        assert!(!registered(&runtime), "the first attempt must have failed");
        runtime
            .ensure_postgres_canonical_store()
            .await
            .expect_err("still blocked: the broker must not serve");
        for _ in 0..2 {
            runtime
                .ensure_postgres_canonical_store()
                .await
                .expect("registered without a restart");
            assert!(registered(&runtime));
            assert!(runtime.current_init_report().full_system_store_registered);
        }
    })
    .catch_unwind()
    .await;
    first.close().await;
    let _ = sqlx::query(&format!(
        "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
    ))
    .execute(&administration)
    .await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[ignore = "requires actual Postgres/CREATE DATABASE; unfiltered native CI live lane"]
async fn migrate_disabled_holds_project_schema_on_start_live() {
    let Some(dsn) = require_live_dsn_any(&[
        "UDB_LIVE_NATIVE_PG_DSN",
        "UDB_LIVE_AUTH_PG_DSN",
        "UDB_INTEGRATION_PG_DSN",
        "UDB_PG_DSN",
    ]) else {
        return;
    };
    let _lock = live_native_service_db_lock().lock().await;
    let administration = pool(&dsn).await;
    let database = format!("udb_startup_gate_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE \"{database}\""))
        .execute(&administration)
        .await
        .expect("create the startup gate database");
    let gate_dsn = database_dsn(&dsn, &database);
    let gate = pool(&gate_dsn).await;
    let schema = format!("gate_{}", Uuid::new_v4().simple());

    let start = async |apply_on_start: bool, with_note: bool| -> Result<(), String> {
        let mut config = UdbConfig::from_env();
        config.primary.direct_dsn = gate_dsn.clone();
        config.migration.apply_on_start = apply_on_start;
        config.migration.require_approval_plan = String::new();
        config.migration.skip_if_unchanged = false;
        let runtime = DataBrokerRuntime::from_config(config).await;
        let (manifest, schemas) = protos(&schema, with_note);
        run_startup_lifecycle(&runtime, &manifest, &schemas, false, false)
            .await
            .map(|_| ())
    };
    let table_exists = async || -> bool {
        sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("\"{schema}\".items"))
            .fetch_one(&gate)
            .await
            .expect("look up the project table")
    };
    let note_exists = async || -> bool {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = 'items' AND column_name = 'note')",
        )
        .bind(&schema)
        .fetch_one(&gate)
        .await
        .expect("look up the new column")
    };
    let refused_naming = |result: Result<(), String>, what: &str| {
        let err = result.expect_err("a start with migration off and a pending change is refused");
        assert!(
            err.contains("UDB_MIGRATE_ENABLED=false") && err.contains(what),
            "the refusal names the switch and the change: {err}"
        );
    };

    let outcome = std::panic::AssertUnwindSafe(async {
        // A new project table is a pending change: off refuses, every time, and creates nothing.
        for _ in 0..2 {
            refused_naming(start(false, false).await, &schema);
            assert!(
                !table_exists().await,
                "migration off created a project table"
            );
        }
        // UDB's own system catalog still bootstrapped, so the broker's tables are there.
        let system: bool =
            sqlx::query_scalar("SELECT to_regclass('public.schema_migrations') IS NOT NULL")
                .fetch_one(&gate)
                .await
                .expect("look up the ledger");
        assert!(system, "migration off skipped UDB's own bootstrap");
        // On applies it.
        start(true, false)
            .await
            .expect("migration on applies the new table");
        assert!(table_exists().await);
        // Nothing pending: off starts, repeatedly.
        for _ in 0..2 {
            start(false, false)
                .await
                .expect("migration off starts when nothing changed");
        }
        // A new column is pending: off refuses and leaves the table as it was.
        for _ in 0..2 {
            refused_naming(start(false, true).await, "note");
            assert!(!note_exists().await, "migration off added a column");
        }
        start(true, true)
            .await
            .expect("migration on applies the new column");
        assert!(note_exists().await);
        start(false, true)
            .await
            .expect("migration off starts once the change is applied");

        // The way back: a start with the older schema reads `note` as a column to
        // drop and refuses. After the step back it starts, and `note` stays.
        let refused = start(true, false)
            .await
            .expect_err("an older schema is refused on a newer database");
        assert!(
            refused.contains("protos are older")
                && refused.contains("items.note")
                && refused.contains("udb upgrade step-back"),
            "{refused}"
        );
        let mut config = UdbConfig::from_env();
        config.primary.direct_dsn = gate_dsn.clone();
        let runtime = DataBrokerRuntime::from_config(config).await;
        let step_back = async |apply: bool| {
            crate::migration::step_back::step_back(&runtime, "", apply, true)
                .await
                .expect("step back answers")
        };
        assert_eq!(
            runtime.ledger_broker_version().await.expect("ledger"),
            Some(env!("CARGO_PKG_VERSION").to_string()),
            "a start records its release"
        );
        // A later release that started on this schema without bringing one of its own:
        // the schema before is not the one to go back to, so none is picked.
        let versions = async |first: Option<&str>, last: Option<&str>| {
            sqlx::query(
                "UPDATE public.proto_schema_versions \
                 SET first_broker_version = $1, broker_version = $2 \
                 WHERE id = (SELECT id FROM public.proto_schema_versions \
                             ORDER BY applied_at DESC NULLS LAST, id DESC LIMIT 1)",
            )
            .bind(first)
            .bind(last)
            .execute(&gate)
            .await
            .expect("set the recorded releases");
        };
        for (first, last, said) in [
            (Some("0.6.33"), Some("0.6.34"), "nothing to step back"),
            (None, None, "--to"),
        ] {
            versions(first, last).await;
            let refused = crate::migration::step_back::step_back(&runtime, "", true, true)
                .await
                .expect_err("no schema is picked");
            assert!(refused.contains(said), "{refused}");
        }
        versions(
            Some(env!("CARGO_PKG_VERSION")),
            Some(env!("CARGO_PKG_VERSION")),
        )
        .await;
        let report = step_back(false).await;
        assert!(!report.applied && report.blockers.is_empty(), "{report:?}");
        assert!(report.kept.iter().any(|kept| kept.contains("note")));
        start(true, false)
            .await
            .expect_err("a report alone changes nothing");
        assert!(step_back(true).await.applied);
        for _ in 0..2 {
            start(true, false)
                .await
                .expect("the older schema starts after the step back");
        }
        assert!(note_exists().await, "the added column stays");
        // Forward again, and the reverse direction is not a step back.
        start(true, true).await.expect("the newer schema returns");
        assert!(note_exists().await);
        start(true, true).await.expect("and starts again");
    })
    .catch_unwind()
    .await;

    gate.close().await;
    let _ = sqlx::query(&format!(
        "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
    ))
    .execute(&administration)
    .await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A required column added to a table with rows: `lint` recommends `backfill_sql` for it and
/// the plan calls the change safe, so the start must fill the existing rows and succeed.
#[tokio::test]
#[ignore = "requires actual Postgres/CREATE DATABASE; unfiltered native CI live lane"]
async fn a_required_column_with_backfill_sql_is_added_to_a_table_with_rows_live() {
    let Some(dsn) = require_live_dsn_any(&[
        "UDB_LIVE_NATIVE_PG_DSN",
        "UDB_LIVE_AUTH_PG_DSN",
        "UDB_INTEGRATION_PG_DSN",
        "UDB_PG_DSN",
    ]) else {
        return;
    };
    let _lock = live_native_service_db_lock().lock().await;
    let administration = pool(&dsn).await;
    let database = format!("udb_backfill_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE \"{database}\""))
        .execute(&administration)
        .await
        .expect("create the backfill database");
    let live_dsn = database_dsn(&dsn, &database);
    let live = pool(&live_dsn).await;
    let schema = format!("backfill_{}", Uuid::new_v4().simple());
    let start = async |added: &str| -> Result<(), String> {
        let source = format!(
            r#"syntax = "proto3";
package startup.backfill.live.v1;
message Item {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "items" schema_name: "{schema}" is_table: true audit_fields: false
  }};
  string item_id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" primary_key:true not_null:true}}];
  string name = 2 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)"}}];
  {added}
}}
"#
        );
        let report = parse_proto_source(
            source.as_bytes(),
            "startup-backfill-live.proto",
            &ParserConfig::default(),
        )
        .expect("parse the backfill protos");
        let manifest = CatalogManifest::from_schemas(&report.schemas).expect("build the manifest");
        let mut config = UdbConfig::from_env();
        config.primary.direct_dsn = live_dsn.clone();
        config.migration.apply_on_start = true;
        config.migration.require_approval_plan = String::new();
        config.migration.skip_if_unchanged = false;
        config.ddl_concurrency = 1;
        let runtime = DataBrokerRuntime::from_config(config).await;
        run_startup_lifecycle(&runtime, &manifest, &report.schemas, false, false)
            .await
            .map(|_| ())
    };
    let outcome = std::panic::AssertUnwindSafe(async {
        start("").await.expect("create the table");
        sqlx::query(&format!(
            "INSERT INTO \"{schema}\".items (item_id, name) VALUES ('a', 'Ann'), ('b', NULL)"
        ))
        .execute(&live)
        .await
        .expect("insert rows before the change");

        // The first column's rule reads the second one, which is added in the same start.
        // The quote and the dollar signs must reach Postgres unchanged.
        let added = r#"string label = 3 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT" not_null:true backfill_sql:"COALESCE(name, 'none $$') || kind"}];
  string kind = 4 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT" not_null:true default_value:"'-x'"}];"#;
        for _ in 0..2 {
            start(added)
                .await
                .expect("a required column with backfill_sql is added");
        }
        let labels: Vec<String> = sqlx::query_scalar(&format!(
            "SELECT label FROM \"{schema}\".items ORDER BY item_id"
        ))
        .fetch_all(&live)
        .await
        .expect("read the filled column");
        assert_eq!(labels, ["Ann-x", "none $$-x"]);
        let nullable: String = sqlx::query_scalar(
            "SELECT is_nullable FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = 'items' AND column_name = 'label'",
        )
        .bind(&schema)
        .fetch_one(&live)
        .await
        .expect("look up the new column");
        assert_eq!(nullable, "NO");

        // A start that fails halfway says what it committed: here a view holds the name of
        // the second table, after the first one has got its new column.
        sqlx::query(&format!("CREATE VIEW \"{schema}\".later AS SELECT 1 AS one"))
            .execute(&live)
            .await
            .expect("take the second table's name");
        let halfway = format!(
            r#"{added}
  string extra = 5 [(udb.core.common.v1.pg_column) = {{sql_type:"TEXT"}}];
}}
message Later {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "later" schema_name: "{schema}" is_table: true audit_fields: false
  }};
  string later_id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" primary_key:true not_null:true}}];"#
        );
        let failed = start(&halfway).await.expect_err("the name is taken");
        let report: serde_json::Value = serde_json::from_str(&failed).expect("a JSON report");
        let committed = report["committed_sql_files"].as_array().expect("a list");
        let names = |what: &str| {
            committed
                .iter()
                .any(|file| file.as_str().is_some_and(|file| file.ends_with(what)))
        };
        assert!(names("_items.sql") && !names("_later.sql"), "{committed:?}");
        assert_eq!(report["applied_sql_artifacts"], committed.len());
        let error = report["errors"][0].as_str().expect("an error");
        assert!(
            error.contains("_items.sql") && error.contains("Already committed"),
            "{error}"
        );
        // The cause removed, the same start completes.
        sqlx::query(&format!("DROP VIEW \"{schema}\".later"))
            .execute(&live)
            .await
            .expect("free the name");
        start(&halfway).await.expect("the same change resumes");
    })
    .catch_unwind()
    .await;
    live.close().await;
    let _ = sqlx::query(&format!(
        "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
    ))
    .execute(&administration)
    .await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// Rows that break a new rule stop the start before its first change, all of them named and
/// no value shown. Rows that will be right once the change is applied do not.
#[tokio::test]
#[ignore = "requires actual Postgres/CREATE DATABASE; unfiltered native CI live lane"]
async fn existing_rows_are_checked_before_the_first_change_live() {
    let Some(dsn) = require_live_dsn_any(&[
        "UDB_LIVE_NATIVE_PG_DSN",
        "UDB_LIVE_AUTH_PG_DSN",
        "UDB_INTEGRATION_PG_DSN",
        "UDB_PG_DSN",
    ]) else {
        return;
    };
    let _lock = live_native_service_db_lock().lock().await;
    let administration = pool(&dsn).await;
    let database = format!("udb_row_check_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE \"{database}\""))
        .execute(&administration)
        .await
        .expect("create the row check database");
    let live_dsn = database_dsn(&dsn, &database);
    let live = pool(&live_dsn).await;
    let schema = format!("rows_{}", Uuid::new_v4().simple());
    let start = async |table: &str, email: &str, code: &str, added: &str, dry_run: bool| {
        let source = format!(
            r#"syntax = "proto3";
package startup.rows.live.v1;
message Owner {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "owners" schema_name: "{schema}" is_table: true audit_fields: false
  }};
  string owner_id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" primary_key:true not_null:true}}];
}}
message Pet {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "pets" schema_name: "{schema}" is_table: true audit_fields: false {table}
  }};
  string pet_id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" primary_key:true not_null:true}}];
  string owner_id = 2 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)"}}];
  string email = 3 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" {email}}}];
  string code = 4 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" {code}}}];
  {added}
}}
"#
        );
        let report = parse_proto_source(
            source.as_bytes(),
            "startup-rows-live.proto",
            &ParserConfig::default(),
        )
        .expect("parse the row check protos");
        let manifest = CatalogManifest::from_schemas(&report.schemas).expect("build the manifest");
        let mut config = UdbConfig::from_env();
        config.primary.direct_dsn = live_dsn.clone();
        config.migration.apply_on_start = true;
        config.migration.require_approval_plan = String::new();
        config.migration.skip_if_unchanged = false;
        let runtime = DataBrokerRuntime::from_config(config).await;
        run_startup_lifecycle(&runtime, &manifest, &report.schemas, false, dry_run).await
    };
    let key = format!(
        r#"foreign_keys: {{columns: "owner_id" references_schema: "{schema}" references_table: "owners" references_column: "owner_id"}}"#
    );
    let shape = async || -> Vec<String> {
        sqlx::query_scalar(
            "SELECT table_name || '.' || column_name FROM information_schema.columns \
             WHERE table_schema = $1 UNION ALL SELECT conname::text FROM pg_constraint k \
             JOIN pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = $1 ORDER BY 1",
        )
        .bind(&schema)
        .fetch_all(&live)
        .await
        .expect("read the shape")
    };
    let outcome = std::panic::AssertUnwindSafe(async {
        start("", "", "", "", false).await.expect("create the tables");
        for sql in [
            format!("INSERT INTO \"{schema}\".owners VALUES ('known')"),
            format!(
                "INSERT INTO \"{schema}\".pets (pet_id, owner_id, email, code) VALUES \
                 ('1', 'known', 'same-secret', 'x'), ('2', 'lost-secret', 'same-secret', 'y'), \
                 ('3', NULL, NULL, 'z')"
            ),
        ] {
            sqlx::query(&sql).execute(&live).await.expect("insert rows");
        }
        let before = shape().await;

        // Three rules the rows break, beside a column that could have been added.
        let bad_check = r#"check_constraint:"code <> 'z'""#;
        let extra = r#"string extra = 5 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT"}];"#;
        let refused = start(&key, "unique:true", bad_check, extra, false)
            .await
            .expect_err("the rows break three rules");
        let report: serde_json::Value = serde_json::from_str(&refused).expect("a JSON report");
        let error = report["errors"][0].as_str().expect("an error");
        for part in [
            "nothing was changed",
            "1 row(s) break foreign key",
            "2 row(s) break unique",
            "1 row(s) break check",
        ] {
            assert!(error.contains(part), "{part}: {error}");
        }
        assert!(!refused.contains("same-secret") && !refused.contains("lost-secret"), "a value was shown: {refused}");
        assert_eq!(report["applied_sql_artifacts"], 0);
        assert_eq!(shape().await, before, "a refused start changed the schema");

        // A dry run lists the same rows and does not fail.
        let preview = start(&key, "unique:true", bad_check, extra, true)
            .await
            .expect("a dry run reports");
        assert!(
            preview.warnings.iter().any(|w| w.contains("break foreign key")),
            "{:?}",
            preview.warnings
        );
        assert_eq!(shape().await, before);

        // The rows corrected, the same change applies. NULL owners and e-mails are allowed.
        for sql in [
            format!("UPDATE \"{schema}\".pets SET owner_id = 'known', email = 'other' WHERE pet_id = '2'"),
            format!("UPDATE \"{schema}\".pets SET code = 'w' WHERE pet_id = '3'"),
        ] {
            sqlx::query(&sql).execute(&live).await.expect("correct the rows");
        }
        start(&key, "unique:true", bad_check, extra, false)
            .await
            .expect("the corrected rows allow the change");
        assert_ne!(shape().await, before);

        // A defaulted and a backfilled column under new rules: the rows are judged
        // as they will be, not as they are.
        let later = r#"string extra = 5 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT"}];
  string kind = 6 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT" not_null:true default_value:"'pet'" check_constraint:"kind <> ''"}];
  string label = 7 [(udb.core.common.v1.pg_column) = {sql_type:"TEXT" not_null:true backfill_sql:"kind || pet_id" unique:true}];"#;
        start(&key, "unique:true", bad_check, later, false)
            .await
            .expect("future values satisfy the new rules");
    })
    .catch_unwind()
    .await;
    live.close().await;
    let _ = sqlx::query(&format!(
        "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
    ))
    .execute(&administration)
    .await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
