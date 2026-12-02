use super::*;
use crate::generation::{ManifestColumn, ManifestExtension, ManifestIndex, ManifestTable};
use crate::planning::broker::RequestContext;
use serde_json::json;

fn live_pg_dsn() -> String {
    std::env::var("UDB_INTEGRATION_PG_DSN")
        .unwrap_or_else(|_| "postgres://udb:udb@127.0.0.1:55432/udb".to_string())
}

fn manifest(schema: &str, table: &str) -> CatalogManifest {
    CatalogManifest {
        tables: vec![ManifestTable {
            schema: schema.into(),
            table: table.into(),
            message_name: "Study".into(),
            columns: vec![
                ManifestColumn {
                    column_name: "tenant_id".into(),
                    sql_type: "TEXT".into(),
                    ..Default::default()
                },
                ManifestColumn {
                    field_name: "patientName".into(),
                    column_name: "patient_name".into(),
                    sql_type: "TEXT".into(),
                    ..Default::default()
                },
            ],
            extensions: vec![ManifestExtension {
                name: "pg_trgm".into(),
                schema: "public".into(),
                ..Default::default()
            }],
            indexes: vec![ManifestIndex {
                name: "patient_name_trgm".into(),
                columns: vec!["patient_name".into()],
                method: "GIN".into(),
                operator_class: "gin_trgm_ops".into(),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn request(pattern: &str) -> SelectPlanRequest {
    SelectPlanRequest {
        message_type: "Study".into(),
        limit: 10,
        context: RequestContext {
            tenant_id: "tenant-a".into(),
            purpose: "care".into(),
            scopes: vec!["udb:read".into()],
            ..Default::default()
        },
        filter: json!({"tenant_id":"tenant-a","patient_name":{"$ilike":pattern}}),
        ..Default::default()
    }
}

/// A declared trigram index admits a leading-wildcard search only once the live
/// database proves it; a declared-but-missing index, or a pattern the index
/// cannot use, admits nothing.
#[tokio::test]
#[ignore = "requires live Postgres with pg_trgm; set UDB_INTEGRATION_PG_DSN"]
async fn live_postgres_trigram_admission_requires_a_live_index() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&live_pg_dsn())
        .await
        .expect("connect live Postgres");
    let schema = format!("udb_trgm_{}", uuid::Uuid::new_v4().simple());
    for statement in [
        "CREATE EXTENSION IF NOT EXISTS pg_trgm".to_string(),
        format!("CREATE SCHEMA {schema}"),
        format!("CREATE TABLE {schema}.indexed (tenant_id TEXT, patient_name TEXT)"),
        format!("CREATE TABLE {schema}.bare (tenant_id TEXT, patient_name TEXT)"),
        format!(
            "CREATE INDEX patient_name_trgm ON {schema}.indexed USING GIN (patient_name gin_trgm_ops)"
        ),
    ] {
        sqlx::query(&statement)
            .execute(&pool)
            .await
            .unwrap_or_else(|err| panic!("{statement}: {err}"));
    }

    let indexed = manifest(&schema, "indexed");
    let admitted = admitted_columns(&pool, &indexed, &request("%Rahman%")).await;
    assert_eq!(admitted, BTreeSet::from(["patient_name".to_string()]));
    let plan = crate::planning::broker::build_select_query_plan_admitting(
        &indexed,
        &request("%Rahman%"),
        &admitted,
    );
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);

    // No usable trigram: nothing is admitted, the planner keeps refusing.
    assert!(
        admitted_columns(&pool, &indexed, &request("%Ra%"))
            .await
            .is_empty()
    );

    // Declared in the manifest but absent from the database: not admitted.
    let bare = manifest(&schema, "bare");
    assert!(
        admitted_columns(&pool, &bare, &request("%Rahman%"))
            .await
            .is_empty()
    );

    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .expect("drop the test schema");
}
