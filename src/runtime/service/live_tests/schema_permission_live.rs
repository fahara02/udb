//! `udb:schema:migrate:<project>`, proven on the served handlers and a live
//! Postgres: the holder takes its own project from a new schema to applied tables,
//! and gets no further than that.

use tonic::{Code, Request, Status};
use uuid::Uuid;

use super::catalog_authority_live::catalog_live_service;
use super::support::*;
use crate::proto::{
    CatalogVersionRequest, MigrationApplyRequest, MigrationPlanRequest, MigrationRunRequest,
    StageCatalogRequest,
};

/// A project catalog as the CLI builds it: one table, UDB's own tables merged in.
fn catalog(schema: &str, table: &str, status_default: &str) -> Vec<u8> {
    let source = format!(
        r#"syntax = "proto3";
package acme.permission.v1;
message Order {{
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
  string status = 3 [(udb.core.common.v1.pg_column) = {{sql_type:"TEXT" default_value:"{status_default}"}}];
}}
"#
    );
    let report = crate::parser::parse_proto_source(
        source.as_bytes(),
        "schema-permission-live.proto",
        &crate::parser::ParserConfig::default(),
    )
    .expect("the fixture parses");
    let manifest = crate::generation::CatalogManifest::from_schemas(&report.schemas)
        .expect("the fixture builds a manifest");
    let (manifest, _) = crate::runtime::native_catalog::merge_native(&manifest, &report.schemas);
    serde_json::to_vec(&manifest).expect("serialize manifest")
}

fn call<T>(message: T, project: &str, scope: &str) -> Request<T> {
    let mut request = Request::new(message);
    for (name, value) in [
        ("x-tenant-id", "acme"),
        ("x-project-id", project),
        ("x-purpose", "schema.permission.live"),
        ("x-scopes", scope),
    ] {
        request
            .metadata_mut()
            .insert(name, value.parse().expect("metadata"));
    }
    request
}

fn assert_refused<T: std::fmt::Debug>(result: Result<T, Status>, want: &str) {
    let refused = result.expect_err(want);
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    assert!(refused.message().contains(want), "{}", refused.message());
}

#[tokio::test]
#[ignore = "live: requires UDB_LIVE_NATIVE_PG_DSN"]
async fn live_the_schema_permission_changes_its_own_project_and_nothing_else() {
    let _guard = live_native_service_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_service_db(&pool).await;
    let service = catalog_live_service(&live_pg_dsn()).await;
    let id = Uuid::new_v4().simple().to_string();
    let (project, other) = (format!("shop-{id}"), format!("other-{id}"));
    let schema = format!("shop_{id}");
    let migrate = format!("udb:schema:migrate:{project}");
    let stage = |bytes: Vec<u8>, target: &str, scope: &str| {
        service.stage_catalog_inner(call(
            StageCatalogRequest {
                manifest_json: bytes,
                project_id: target.to_string(),
                reason: "schema permission".to_string(),
                idempotency_key: Uuid::new_v4().to_string(),
                ..Default::default()
            },
            &project,
            scope,
        ))
    };
    let plain = catalog(&schema, "orders", "'new'");

    // Neither a broad tenant scope nor another project's permission is enough.
    assert_refused(
        stage(plain.clone(), &project, "udb:*").await,
        "platform admin",
    );
    assert_refused(
        stage(
            plain.clone(),
            &project,
            &format!("udb:schema:migrate:{other}"),
        )
        .await,
        "udb:admin",
    );
    assert_refused(stage(plain.clone(), &other, &migrate).await, "udb:admin");

    // SQL with more reach than the project has stays with the platform admin.
    assert_refused(
        stage(
            catalog(&schema, "orders", "pg_read_file('/etc/hostname')"),
            &project,
            &migrate,
        )
        .await,
        "pg_read_file()",
    );
    // So does a table that is there already and in nobody's schema.
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&pool)
        .await
        .expect("create schema");
    sqlx::query(&format!(
        "CREATE TABLE {schema}.legacy (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL)"
    ))
    .execute(&pool)
    .await
    .expect("create the unmanaged table");
    assert_refused(
        stage(catalog(&schema, "legacy", "'new'"), &project, &migrate).await,
        "already exists",
    );

    // Its own table goes all the way.
    let staged = stage(plain, &project, &migrate)
        .await
        .expect("stage the project's own schema")
        .into_inner();
    service
        .activate_catalog_inner(call(
            CatalogVersionRequest {
                project_id: project.clone(),
                version: staged.catalog_id.clone(),
                reason: "schema permission".to_string(),
                idempotency_key: Uuid::new_v4().to_string(),
                ..Default::default()
            },
            &project,
            &migrate,
        ))
        .await
        .expect("activate the project's own schema");
    let run_id = service
        .plan_migration_inner(call(
            MigrationPlanRequest {
                project_id: project.clone(),
                ..Default::default()
            },
            &project,
            &migrate,
        ))
        .await
        .expect("plan the project's own migration")
        .into_inner()
        .run_id;
    let approve = |scope: String| {
        service.approve_migration_plan_inner(call(
            MigrationRunRequest {
                project_id: project.clone(),
                run_id: run_id.clone(),
                ..Default::default()
            },
            &project,
            &scope,
        ))
    };
    // Approving is a permission of its own.
    assert_refused(approve(migrate.clone()).await, "udb:admin");
    let approved = approve(format!("udb:schema:approve:{project}"))
        .await
        .expect("the approver approves");
    let token = approved
        .metadata()
        .get("x-udb-approval-token")
        .and_then(|value| value.to_str().ok())
        .expect("approval token")
        .to_string();
    service
        .apply_migration_inner(call(
            MigrationApplyRequest {
                project_id: project.clone(),
                run_id: run_id.clone(),
                approval_token: token,
                ..Default::default()
            },
            &project,
            &migrate,
        ))
        .await
        .expect("apply the project's own migration");
    let made: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("{schema}.orders"))
        .fetch_one(&pool)
        .await
        .expect("look for the table");
    assert!(made, "the migration made the project's table");
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .expect("clean up");
}
