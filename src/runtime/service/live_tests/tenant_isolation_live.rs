//! `udb db check-isolation`: the leaking tables are named, the isolated ones are
//! proven, and no row changes.

use super::owner_role_live::{OwnerDatabase, count, run};
use super::support::live_native_service_db_lock;
use crate::generation::CatalogManifest;
use crate::migration::tenant_isolation::{IsolationOptions, check_tenant_isolation};
use futures::FutureExt;

fn table(name: &str, security: &str) -> String {
    format!(
        "CREATE TABLE app.{name} (id serial PRIMARY KEY, tenant_id text NOT NULL); {security}; "
    )
}

fn forced(name: &str) -> String {
    format!(
        "ALTER TABLE app.{name} ENABLE ROW LEVEL SECURITY; \
         ALTER TABLE app.{name} FORCE ROW LEVEL SECURITY"
    )
}

#[tokio::test]
#[ignore = "requires live Postgres with CREATE ROLE and CREATE DATABASE; unfiltered native CI live lane"]
async fn live_isolation_check_names_every_leaking_table_and_changes_nothing() {
    let _guard = live_native_service_db_lock().lock().await;
    let db = OwnerDatabase::create().await;
    let own = "tenant_id = current_setting('app.current_tenant_id', true)";
    let admin = "current_setting('app.platform_admin', true) = 'true'";

    let outcome = std::panic::AssertUnwindSafe(async {
        let mut sql = "CREATE SCHEMA app; ".to_string();
        sql += &table(
            "good",
            &format!(
                "{}; CREATE POLICY p ON app.good USING ({own} OR {admin})",
                forced("good")
            ),
        );
        // No platform-admin clause: its tenants are found in the other tables.
        sql += &table(
            "strict",
            &format!(
                "{}; CREATE POLICY p ON app.strict USING ({own})",
                forced("strict")
            ),
        );
        sql += &table("open", "SELECT 1");
        // Enabled but not forced: the owner is not restricted.
        sql += &table(
            "unforced",
            &format!(
                "ALTER TABLE app.unforced ENABLE ROW LEVEL SECURITY; \
                 CREATE POLICY p ON app.unforced USING ({own})"
            ),
        );
        // Reads are scoped, deletes are not: only a delete without WHERE shows it.
        sql += &table(
            "blind",
            &format!(
                "{}; CREATE POLICY r ON app.blind FOR SELECT USING ({own} OR {admin}); \
                 CREATE POLICY d ON app.blind FOR DELETE USING (true)",
                forced("blind")
            ),
        );
        sql += &table(
            "empty",
            &format!(
                "{}; CREATE POLICY p ON app.empty USING ({own})",
                forced("empty")
            ),
        );
        run(&db.owner, &sql).await;
        let names = ["good", "strict", "open", "unforced", "blind"];
        for name in names {
            run(
                &db.admin,
                &format!("INSERT INTO app.{name} (tenant_id) VALUES ('tenant-a'), ('tenant-b')"),
            )
            .await;
        }

        let options = IsolationOptions {
            dsn: db.owner_dsn.clone(),
            ..IsolationOptions::default()
        };
        let report = check_tenant_isolation(&options, &CatalogManifest::default())
            .await
            .expect("the check runs");
        let leaking: Vec<(&str, Vec<&str>)> = report
            .leaks
            .iter()
            .map(|leak| {
                (
                    leak.table.as_str(),
                    leak.operations.iter().map(String::as_str).collect(),
                )
            })
            .collect();
        assert_eq!(
            leaking,
            [
                ("app.blind", vec!["delete without WHERE"]),
                ("app.open", vec!["read", "update", "delete"]),
                ("app.unforced", vec!["read", "update", "delete"]),
            ],
            "{report:?}"
        );
        for isolated in ["app.good", "app.strict"] {
            assert!(
                report.checked.iter().any(|name| name == isolated),
                "{report:?}"
            );
        }
        assert!(
            report.unchecked.iter().any(|t| t.table == "app.empty"),
            "{report:?}"
        );
        assert_eq!(report.exit_code(), 1);
        for name in names {
            let kept = format!(
                "SELECT count(*) FROM app.{name} WHERE tenant_id IN ('tenant-a', 'tenant-b')"
            );
            assert_eq!(count(&db.admin, &kept).await, 2, "{name} was changed");
        }

        let refused = check_tenant_isolation(
            &IsolationOptions {
                dsn: db.admin_dsn.clone(),
                ..IsolationOptions::default()
            },
            &CatalogManifest::default(),
        )
        .await
        .expect_err("a superuser is refused");
        assert!(refused.contains("no row security"), "{refused}");
    })
    .catch_unwind()
    .await;

    db.destroy().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
