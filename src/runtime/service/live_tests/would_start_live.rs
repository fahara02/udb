//! `udb upgrade can-start`: the answer matches what the start does, and asking
//! changes nothing.

use super::owner_role_live::{count, run};
use super::support::{live_native_service_db_lock, live_pg_dsn, live_pg_pool};
use crate::ast::ProtoSchema;
use crate::generation::CatalogManifest;
use crate::lifecycle::run_startup_lifecycle;
use crate::migration::pg_target::PgTarget;
use crate::parser::{ParserConfig, parse_proto_source};
use crate::runtime::DataBrokerRuntime;
use crate::runtime::config::UdbConfig;
use crate::runtime::service::would_start;
use futures::FutureExt;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

fn protos(with_note: bool) -> (CatalogManifest, Vec<ProtoSchema>) {
    let note = if with_note {
        "\n  string note = 3 [(udb.core.common.v1.pg_column) = {sql_type:\"TEXT\"}];"
    } else {
        ""
    };
    let source = format!(
        r#"syntax = "proto3";
package would.start.live.v1;
message Item {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "items" schema_name: "would_start_app" is_table: true audit_fields: false
  }};
  string item_id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)" primary_key:true not_null:true}}];
  string name = 2 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)"}}];{note}
}}
"#
    );
    let report = parse_proto_source(
        source.as_bytes(),
        "would-start-live.proto",
        &ParserConfig::default(),
    )
    .expect("parse the protos");
    let manifest = CatalogManifest::from_schemas(&report.schemas).expect("build the manifest");
    (manifest, report.schemas)
}

fn config(dsn: &str) -> UdbConfig {
    let mut config = UdbConfig::from_env();
    config.primary.direct_dsn = dsn.to_string();
    config.migration.apply_on_start = true;
    config.migration.require_approval_plan = String::new();
    config.migration.skip_if_unchanged = false;
    config
}

async fn start(dsn: &str, with_note: bool) {
    let runtime = DataBrokerRuntime::from_config(config(dsn)).await;
    let (manifest, schemas) = protos(with_note);
    run_startup_lifecycle(&runtime, &manifest, &schemas, false, false)
        .await
        .expect("start");
}

#[tokio::test]
#[ignore = "requires actual Postgres/CREATE DATABASE; unfiltered native CI live lane"]
async fn live_can_start_answers_like_the_start_and_changes_nothing() {
    let _guard = live_native_service_db_lock().lock().await;
    // The rules a production start adds (an audit sink, TLS) have their own tests.
    let environment = std::env::var_os("UDB_ENV");
    // SAFETY: the live tests run one at a time under `live_native_service_db_lock`.
    unsafe { std::env::set_var("UDB_ENV", "development") };
    let server = live_pg_pool().await;
    let database = format!("udb_would_start_{}", Uuid::new_v4().simple());
    run(&server, &format!("CREATE DATABASE {database}")).await;
    let dsn = PgTarget::dsn_for(&live_pg_dsn(), &database);
    let live = PgPoolOptions::new()
        .max_connections(2)
        .connect(&dsn)
        .await
        .expect("connect");
    let ask = async |with_note: bool| {
        let (manifest, schemas) = protos(with_note);
        would_start(config(&dsn), manifest, schemas).await
    };
    let relations = "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'";
    let note = "SELECT count(*) FROM information_schema.columns \
                WHERE table_schema = 'would_start_app' AND column_name = 'note'";
    let ledger = "SELECT count(*) FROM public.proto_schema_versions";

    let outcome = std::panic::AssertUnwindSafe(async {
        let fresh = ask(false).await;
        assert!(fresh.starts, "{:?}", fresh.reasons);
        assert!(!fresh.pending.is_empty() && fresh.ledger_version.is_none());
        assert_eq!(count(&live, relations).await, 0, "asking created a table");

        start(&dsn, false).await;
        let upgrade = ask(true).await;
        assert!(upgrade.starts, "{:?}", upgrade.reasons);
        assert_eq!(
            upgrade.ledger_version.as_deref(),
            Some(env!("CARGO_PKG_VERSION"))
        );
        assert!(
            upgrade
                .pending
                .iter()
                .any(|change| change.object.ends_with("items.note")),
            "{:?}",
            upgrade.pending
        );
        assert_eq!(count(&live, note).await, 0, "asking added the column");

        start(&dsn, true).await;
        let recorded = count(&live, ledger).await;
        let downgrade = ask(false).await;
        assert!(!downgrade.starts);
        assert!(
            downgrade
                .reasons
                .iter()
                .any(|reason| reason.contains("protos are older")),
            "{:?}",
            downgrade.reasons
        );
        assert_eq!(count(&live, ledger).await, recorded);
        assert_eq!(count(&live, note).await, 1);
        assert!(ask(true).await.starts);
    })
    .catch_unwind()
    .await;
    // SAFETY: as above.
    unsafe {
        match environment {
            Some(value) => std::env::set_var("UDB_ENV", value),
            None => std::env::remove_var("UDB_ENV"),
        }
    }

    live.close().await;
    run(&server, &format!("DROP DATABASE {database} WITH (FORCE)")).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
