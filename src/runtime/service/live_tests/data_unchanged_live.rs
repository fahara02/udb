//! `skip_unchanged` over the real gRPC transport and SQL: a write whose values the
//! row already holds leaves the row, its revision and its version alone.

use serde_json::{Value, json};
use tonic::Code;
use uuid::Uuid;

use super::data_plane_live::{
    create_schema, dp_live_pg_dsn, dp_pool, dp_service, install_dp_security, record_status,
    serve_data_broker, teardown, widget_manifest, with_ctx,
};
use crate::proto::{DeleteRequest, Mutation, UpdateRequest, UpsertRequest};
use crate::runtime::executor_utils::json_to_struct;
use crate::runtime::system::ensure_system_catalog;

const MSG: &str = "acme.dp.v1.Widget";

fn upsert(record: Value) -> UpsertRequest {
    UpsertRequest {
        message_type: MSG.into(),
        record_json: serde_json::to_vec(&record).unwrap(),
        return_record: true,
        skip_unchanged: true,
        ..Default::default()
    }
}

fn update(filter: Value, changes: Value) -> UpdateRequest {
    UpdateRequest {
        message_type: MSG.into(),
        filter: json_to_struct(&filter),
        changes: json_to_struct(&changes),
        skip_unchanged: true,
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "requires live Postgres; runs in the CI native live step"]
async fn served_skip_unchanged_writes_only_a_row_that_differs_live() {
    let Some(dsn) = dp_live_pg_dsn() else {
        return;
    };
    let _guard = super::support::live_native_service_db_lock().lock().await;
    install_dp_security();
    let pool = dp_pool(&dsn).await;
    ensure_system_catalog(&pool).await.expect("system catalog");
    let schema = format!("unchanged_{}", Uuid::new_v4().simple());
    let tenant = Uuid::new_v4().to_string();
    let other_tenant = Uuid::new_v4().to_string();
    create_schema(&pool, &schema).await;
    sqlx::query(&format!(
        "CREATE TABLE \"{schema}\".widgets (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, \
         status TEXT, email TEXT, deleted_at TIMESTAMPTZ)"
    ))
    .execute(&pool)
    .await
    .expect("widgets");
    let mut manifest = widget_manifest(&schema, "widgets", "Widget", true);
    let mut email = manifest.tables[0].columns[2].clone();
    email.field_name = "email".into();
    email.column_name = "email".into();
    email.security.is_pii = true;
    manifest.tables[0].columns.push(email);
    let (mut client, shutdown, handle) = serve_data_broker(dp_service(&dsn, manifest).await).await;
    let id = Uuid::new_v4().to_string();
    // The transaction that wrote the row's present version: a write of any kind
    // gives a new one.
    let version = || {
        let sql = format!("SELECT xmin::text FROM \"{schema}\".widgets WHERE id = $1");
        let (pool, id) = (pool.clone(), id.clone());
        async move {
            sqlx::query_scalar::<_, String>(&sql)
                .bind(id)
                .fetch_one(&pool)
                .await
                .expect("row version")
        }
    };

    // A row that is not there yet is written.
    let made = client
        .upsert(with_ctx(upsert(json!({"id": id, "status": "A"})), &tenant))
        .await
        .expect("create")
        .into_inner();
    assert!(!made.unchanged && !made.revision.is_empty());
    let first = version().await;

    // The same values again: answered from the row, nothing written.
    let same = client
        .upsert(with_ctx(upsert(json!({"id": id, "status": "A"})), &tenant))
        .await
        .expect("same upsert")
        .into_inner();
    assert!(same.unchanged);
    assert_eq!(same.revision, made.revision);
    assert_eq!(record_status(&same.record_json).as_deref(), Some("A"));
    let mut patch = update(json!({"id": id}), json!({"status": "A"}));
    patch.require_affected = 1;
    let same = client
        .update(with_ctx(patch, &tenant))
        .await
        .expect("same update; the row counts as affected")
        .into_inner();
    assert!(same.unchanged && same.revision == made.revision);
    assert_eq!(version().await, first, "no new row version");

    // One value differs: an ordinary write.
    let keyed = UpdateRequest {
        idempotency_key: Uuid::new_v4().to_string(),
        ..update(json!({"id": id}), json!({"status": "B"}))
    };
    let changed = client
        .update(with_ctx(keyed.clone(), &tenant))
        .await
        .expect("a real change")
        .into_inner();
    assert!(!changed.unchanged && changed.revision != made.revision);
    let second = version().await;
    assert_ne!(second, first);
    // A retry repeats the first answer, although the row holds the values by now.
    let again = client
        .update(with_ctx(keyed, &tenant))
        .await
        .expect("keyed retry")
        .into_inner();
    assert!(again.was_duplicate && !again.unchanged);
    // And an unchanged answer is itself repeated.
    let keyed = UpdateRequest {
        idempotency_key: Uuid::new_v4().to_string(),
        ..update(json!({"id": id}), json!({"status": "B"}))
    };
    for duplicate in [false, true] {
        let answer = client
            .update(with_ctx(keyed.clone(), &tenant))
            .await
            .expect("keyed unchanged")
            .into_inner();
        assert!(answer.unchanged);
        assert_eq!(answer.was_duplicate, duplicate);
    }
    assert_eq!(version().await, second);

    // In a transaction, the comparison sees what the transaction wrote before.
    let tx = |changes: Value, commit: bool| Mutation {
        message_type: MSG.into(),
        operation: "update".into(),
        filter: json_to_struct(&json!({"id": id})),
        changes: json_to_struct(&changes),
        skip_unchanged: true,
        require_affected: 1,
        commit,
        ..Default::default()
    };
    let mut stream = client
        .begin_tx(with_ctx(
            futures::stream::iter(vec![
                tx(json!({"status": "B"}), false),
                tx(json!({"status": "C"}), false),
                tx(json!({"status": "C"}), true),
            ]),
            &tenant,
        ))
        .await
        .expect("transaction")
        .into_inner();
    let mut unchanged = Vec::new();
    while let Some(status) = stream.message().await.expect("transaction status") {
        if !status.mutation_id.is_empty() {
            unchanged.push(status.unchanged);
        }
    }
    assert_eq!(unchanged, [true, false, true]);

    // Whether a protected value is the same is something only its readers learn.
    let refused = client
        .update(with_ctx(
            update(json!({"id": id}), json!({"email": "a@example.org"})),
            &tenant,
        ))
        .await
        .expect_err("a protected column");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    // A filter with a further condition is refused, not judged.
    let refused = client
        .update(with_ctx(
            update(json!({"id": id, "status": "C"}), json!({"status": "C"})),
            &tenant,
        ))
        .await
        .expect_err("a further condition");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    // Another tenant's row is no row.
    let elsewhere = client
        .update(with_ctx(
            update(json!({"id": id}), json!({"status": "C"})),
            &other_tenant,
        ))
        .await
        .expect("no such row there")
        .into_inner();
    assert!(!elsewhere.unchanged && elsewhere.affected_rows == 0);

    // A deleted row comes back, although it holds the values sent.
    client
        .delete(with_ctx(
            DeleteRequest {
                message_type: MSG.into(),
                filter: json_to_struct(&json!({"id": id})),
                ..Default::default()
            },
            &tenant,
        ))
        .await
        .expect("soft delete");
    let back = client
        .upsert(with_ctx(upsert(json!({"id": id, "status": "C"})), &tenant))
        .await
        .expect("upsert over the deleted row")
        .into_inner();
    assert!(!back.unchanged, "a deleted row is not the same row");

    let _ = shutdown.send(());
    let _ = handle.await;
    teardown(&pool, &schema, &tenant).await;
    teardown(&pool, &schema, &other_tenant).await;
}
