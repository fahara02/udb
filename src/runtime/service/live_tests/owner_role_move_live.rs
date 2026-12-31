//! Moving a live database off a superuser: the SQL of `docs/operations.md`
//! ("Moving a live database off a superuser"), read from the document and run on
//! a database a superuser broker created, after which the broker's startup path
//! runs as the ordinary role.

use super::owner_role_live::{count, run};
use super::support::{live_native_service_db_lock, live_pg_dsn, live_pg_pool};
use crate::generation::CatalogManifest;
use crate::lifecycle::run_startup_lifecycle;
use crate::migration::pg_target::PgTarget;
use crate::parser::{ParserConfig, parse_proto_source};
use crate::runtime::DataBrokerRuntime;
use crate::runtime::config::UdbConfig;
use futures::FutureExt;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

const OPERATIONS: &str = include_str!("../../../../docs/operations.md");

/// The `sql` block that follows `<!-- marker -->` in the operations document.
fn documented(marker: &str) -> String {
    let document = OPERATIONS.replace("\r\n", "\n");
    let after = document
        .split_once(&format!("<!-- {marker} -->\n```sql\n"))
        .unwrap_or_else(|| panic!("docs/operations.md has no sql block marked {marker}"))
        .1;
    after
        .split_once("\n```")
        .unwrap_or_else(|| panic!("the block {marker} is not closed"))
        .0
        .to_string()
}

fn replaced(sql: String, from: &str, to: &str) -> String {
    assert!(
        sql.contains(from),
        "the documented SQL no longer has {from:?}"
    );
    sql.replace(from, to)
}

async fn connect(dsn: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect(dsn)
        .await
        .expect("connect the role move database")
}

/// What `serve` does to the database on a start.
async fn start(dsn: &str, schema: &str, with_note: bool) -> Result<(), String> {
    let note = if with_note {
        "\n  string note = 3 [(udb.core.common.v1.pg_column) = {sql_type:\"TEXT\"}];"
    } else {
        ""
    };
    let source = format!(
        r#"syntax = "proto3";
package role.move.live.v1;
message Item {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "items" schema_name: "{schema}" is_table: true audit_fields: false
  }};
  int64 item_id = 1 [(udb.core.common.v1.pg_column) = {{sql_type:"BIGSERIAL" primary_key:true not_null:true}}];
  string name = 2 [(udb.core.common.v1.pg_column) = {{sql_type:"VARCHAR(80)"}}];{note}
}}
"#
    );
    let report = parse_proto_source(
        source.as_bytes(),
        "role-move-live.proto",
        &ParserConfig::default(),
    )
    .expect("parse the role move protos");
    let manifest = CatalogManifest::from_schemas(&report.schemas).expect("build the manifest");
    let mut config = UdbConfig::from_env();
    config.primary.direct_dsn = dsn.to_string();
    config.migration.apply_on_start = true;
    config.migration.require_approval_plan = String::new();
    config.migration.skip_if_unchanged = false;
    let runtime = DataBrokerRuntime::from_config(config).await;
    runtime
        .check_catalog_provenance()
        .await
        .map_err(|err| err.message().to_string())?;
    runtime
        .ensure_system_catalog()
        .await
        .map_err(|err| err.message().to_string())?;
    run_startup_lifecycle(&runtime, &manifest, &report.schemas, false, false).await?;
    runtime.establish_identity_pools().await?;
    runtime.ensure_postgres_canonical_store().await?;
    runtime
        .upgrade_and_validate_catalog_provenance()
        .await
        .map_err(|err| err.message().to_string())
}

#[tokio::test]
#[ignore = "requires live Postgres with CREATE ROLE and CREATE DATABASE; unfiltered native CI live lane"]
async fn live_documented_move_off_a_superuser_leaves_a_broker_that_starts() {
    let _guard = live_native_service_db_lock().lock().await;
    let server = live_pg_pool().await;
    let superuser: String = sqlx::query_scalar("SELECT current_user::text")
        .fetch_one(&server)
        .await
        .expect("read the live role");
    let suffix = Uuid::new_v4().simple().to_string();
    let database = format!("udb_move_db_{suffix}");
    let role = format!("udb_move_{suffix}");
    let password = Uuid::new_v4().simple().to_string();
    run(&server, &format!("CREATE DATABASE {database}")).await;
    let admin_dsn = PgTarget::dsn_for(&live_pg_dsn(), &database);
    let (scheme, rest) = admin_dsn.split_once("://").expect("live DSN has a scheme");
    let (_, address) = rest.rsplit_once('@').expect("live DSN names a user");
    let role_dsn = format!("{scheme}://{role}:{password}@{address}");
    let admin = connect(&admin_dsn).await;
    let schema = "role_move_app";

    let outcome = std::panic::AssertUnwindSafe(async {
        start(&admin_dsn, schema, false)
            .await
            .expect("the superuser broker creates the database");
        // Objects of every kind the move has to carry.
        run(
            &admin,
            "CREATE SCHEMA extra; \
             CREATE TYPE extra.mood AS ENUM ('calm'); \
             CREATE DOMAIN extra.positive AS int CHECK (VALUE > 0); \
             CREATE SEQUENCE extra.ticket; \
             CREATE TABLE extra.log (id serial PRIMARY KEY, m extra.mood) PARTITION BY RANGE (id); \
             CREATE TABLE extra.log_1 PARTITION OF extra.log FOR VALUES FROM (1) TO (100); \
             CREATE VIEW extra.moods AS SELECT m FROM extra.log; \
             CREATE MATERIALIZED VIEW extra.mood_count AS SELECT count(*) AS n FROM extra.log; \
             CREATE FUNCTION extra.twice(int) RETURNS int LANGUAGE sql AS 'SELECT $1 * 2'; \
             ALTER DEFAULT PRIVILEGES IN SCHEMA extra GRANT SELECT ON TABLES TO pg_monitor",
        )
        .await;

        let create = replaced(documented("owner-role-create"), "udb_broker", &role);
        run(&admin, &replaced(create, "<password>", &password)).await;
        let movement = documented("owner-role-move");
        run(&admin, &replaced(movement.clone(), "udb_broker", &role)).await;
        let check = replaced(
            documented("owner-role-check"),
            "'postgres'::regrole",
            &format!("'{superuser}'::regrole"),
        );
        let left: Vec<(String, String)> = sqlx::query_as(check.trim_end_matches(';'))
            .fetch_all(&admin)
            .await
            .expect("the documented check runs");
        assert!(left.is_empty(), "still owned by the superuser: {left:?}");
        assert_eq!(
            count(
                &admin,
                &format!(
                    "SELECT count(*) FROM pg_default_acl WHERE defaclrole = '{role}'::regrole"
                )
            )
            .await,
            1,
            "the default privileges were repeated for the new role"
        );

        for with_note in [false, false, true] {
            start(&role_dsn, schema, with_note)
                .await
                .expect("the broker starts, and migrates, as the ordinary role");
        }
        let owner = connect(&role_dsn).await;
        let filtered: bool = sqlx::query_scalar(
            "SELECT NOT (rolsuper OR rolbypassrls) FROM pg_roles WHERE rolname = current_user",
        )
        .fetch_one(&owner)
        .await
        .expect("read the role");
        assert!(filtered, "the broker ran as an ordinary role");
        run(
            &owner,
            "SELECT nextval('extra.ticket'); SELECT extra.twice(1)",
        )
        .await;
        owner.close().await;

        // The way back.
        let back = replaced(
            movement,
            "udb_move.old_owner = ''",
            &format!("udb_move.old_owner = '{role}'"),
        );
        let back = replaced(
            back,
            "udb_move.new_owner = 'udb_broker'",
            &format!("udb_move.new_owner = '{superuser}'"),
        );
        run(&admin, &back).await;
        assert_eq!(
            count(
                &admin,
                &format!("SELECT count(*) FROM pg_class WHERE relowner = '{role}'::regrole")
            )
            .await,
            0,
            "nothing stays with the ordinary role"
        );
        start(&admin_dsn, schema, true)
            .await
            .expect("the superuser broker starts again");
    })
    .catch_unwind()
    .await;

    admin.close().await;
    run(&server, &format!("DROP DATABASE {database} WITH (FORCE)")).await;
    run(&server, &format!("DROP ROLE IF EXISTS {role}")).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
