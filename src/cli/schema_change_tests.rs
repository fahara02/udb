use super::*;

fn table_rows(table: &str, before: Option<i64>, after: Option<i64>) -> TableRows {
    TableRows {
        table: table.to_string(),
        rows_before: before,
        rows_after: after,
    }
}

#[test]
fn fewer_rows_fail_unless_the_change_removes_them() {
    let tables = [
        table_rows("billing.invoices", Some(3), Some(2)),
        table_rows("billing.grown", Some(3), Some(4)),
        table_rows("billing.new", None, Some(0)),
        table_rows("billing.gone", Some(1), None),
        table_rows("billing.dropped", Some(5), None),
    ];
    let removed = [("billing".to_string(), "dropped".to_string())];
    assert_eq!(
        dropped_rows(&tables, &removed),
        vec![
            "billing.invoices: 3 before, 2 after".to_string(),
            "billing.gone: 1 before, the table is gone".to_string()
        ]
    );
}

#[test]
fn a_new_table_needs_a_rule_of_a_service() {
    let new_tables = vec![
        (
            "acme.v1.Invoice".to_string(),
            "billing.invoices".to_string(),
        ),
        (
            "acme.v1.Payment".to_string(),
            "billing.payments".to_string(),
        ),
    ];
    let rule = |role: &str, resource: &str| AuthzPolicy {
        role: role.to_string(),
        resource: resource.to_string(),
        action: "Select".to_string(),
        enabled: true,
        ..Default::default()
    };
    // The owner's rule lets a person in, not a service.
    let owner = rule("organization_owner", "*");
    assert_eq!(
        tables_without_rules(&new_tables, std::slice::from_ref(&owner)),
        vec!["billing.invoices", "billing.payments"]
    );
    let covered = [owner, rule("billing_api", "acme.v1.Invoice")];
    assert_eq!(
        tables_without_rules(&new_tables, &covered),
        vec!["billing.payments"]
    );
    assert!(tables_without_rules(&new_tables, &[rule("svc", "acme.v1.*")]).is_empty());
    // `--policies` takes over what the file says about the new tables, DENY included,
    // and leaves its other rules alone.
    let deny = AuthzPolicy {
        effect: udb::AuthzEffect::Deny,
        ..rule("intern", "acme.v1.Payment")
    };
    let file = [
        rule("billing_api", "acme.v1.Invoice"),
        rule("billing_api", "acme.v1.Customer"),
        deny,
        rule("organization_owner", "*"),
    ];
    let roles: Vec<String> = rules_for_new_tables(&new_tables, &file)
        .into_iter()
        .map(|rule| rule.role)
        .collect();
    assert_eq!(roles, ["billing_api", "intern", "organization_owner"]);
    assert!(rules_for_new_tables(&[], &file).is_empty());
}

#[test]
fn the_first_missing_response_names_where_a_transition_stopped() {
    let dir = std::env::temp_dir().join(format!("udb-phase-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("mkdir");
    for (file, stopped) in [
        ("plan.json", Phase::Approve),
        ("approval.json", Phase::Apply),
        ("applied.json", Phase::Stage),
        ("staged.json", Phase::Activate),
    ] {
        std::fs::write(dir.join(file), "{}").expect("write");
        assert_eq!(Phase::stopped_in(&dir), stopped, "after {file}");
    }
    assert!(Phase::Apply.database_state("c1").contains("partly applied"));
    assert!(
        Phase::Activate
            .database_state("c1")
            .contains("still ACTIVE")
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_same_database_is_recognised_whatever_the_dsn_says() {
    let live = DatabaseIdentity {
        system_identifier: "71".to_string(),
        oid: 16384,
        name: "app".to_string(),
    };
    assert_eq!(
        DatabaseIdentity::decode(&live.encoded()),
        Some(live.clone())
    );
    let copy = DatabaseIdentity {
        oid: 20000,
        name: "app_copy".to_string(),
        ..live.clone()
    };
    let other_server = DatabaseIdentity {
        system_identifier: "72".to_string(),
        ..live.clone()
    };
    assert!(live.same_as(&live.clone()));
    assert!(!live.same_as(&copy));
    assert!(!live.same_as(&other_server));
}

#[test]
fn the_rehearsal_gets_no_backend_of_the_live_system() {
    let vars = [
        "PATH",
        "UDB_ENCRYPTION_KEY",
        "UDB_REDIS_URL",
        "REDIS_URL",
        "UDB_KAFKA_BROKERS",
        "UDB_QDRANT_URL",
        "UDB_MINIO_ENDPOINT",
        "UDB_PG_DSN",
        "UDB_PG_REPLICA_DSN",
        "UDB_NOTIFY_SIDECAR_URL",
        "UDB_CONFIG",
    ]
    .map(|name| (name.to_string(), "x".to_string()));
    let kept: Vec<String> = rehearsal_env(vars.into_iter())
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(kept, vec!["PATH", "UDB_ENCRYPTION_KEY"]);
}

#[test]
fn a_dsn_is_taken_apart_and_the_password_stays_out_of_arguments() {
    let target = PgTarget::parse("postgres://app:p%40ss@db.example:6432/app?sslmode=require")
        .expect("parse");
    assert_eq!(
        (target.host.as_str(), target.port.as_str()),
        ("db.example", "6432")
    );
    assert_eq!(
        (target.user.as_str(), target.password.as_str()),
        ("app", "p@ss")
    );
    assert_eq!(target.ssl, vec![("PGSSLMODE", "require".to_string())]);
    let command = target.command("pg_dump");
    assert!(
        command
            .get_args()
            .all(|argument| !argument.to_string_lossy().contains("p@ss"))
    );
    assert!(
        command
            .get_envs()
            .any(|(name, value)| name == "PGPASSWORD" && value.is_some())
    );
    assert_eq!(
        PgTarget::dsn_for("postgres://a:b@h:1/postgres?sslmode=require", "copy"),
        "postgres://a:b@h:1/copy?sslmode=require"
    );
    assert!(PgTarget::parse("host=h dbname=d").is_err());
}

#[test]
fn a_copy_needs_room_for_the_database_and_a_margin() {
    let needed = space_needed(10 << 30);
    assert_eq!(needed, (10u64 << 30) + (2 << 30) + (1 << 30));
    assert!(space_decision(Some(needed), needed, false).is_ok());
    assert!(space_decision(Some(needed - 1), needed, false).is_err());
    assert!(space_decision(Some(needed - 1), needed, true).is_err());
    let unread = space_decision(None, needed, false).expect_err("unknown space refuses");
    assert!(unread.contains("--copy-without-space-check"), "{unread}");
    assert!(space_decision(None, needed, true).is_ok());
}

#[test]
fn the_state_keeps_touched_tables_and_the_report_says_what_to_do() {
    let change = |kind, table: &str| ChangeOperation {
        kind,
        schema: "billing".to_string(),
        table: table.to_string(),
        ..Default::default()
    };
    let state = state_for(
        "base-1",
        &CatalogManifest::default(),
        &[
            change(ChangeKind::AddColumn, "invoices"),
            change(ChangeKind::DropTable, "old"),
        ],
    );
    assert_eq!(state.touched.len(), 2);
    assert_eq!(
        state.deletes_rows,
        vec![("billing".to_string(), "old".to_string())]
    );
    let mut report = Report {
        quiet: true,
        ..Report::default()
    };
    report.fail("apply", "boom", "partly applied", "udb schema change --yes");
    let summary = report.summary();
    assert!(summary.contains("Database: partly applied"), "{summary}");
    assert!(
        summary.contains("Next: udb schema change --yes"),
        "{summary}"
    );
    let options = SchemaChangeOptions {
        dsn: "postgres://u:secret@h/d".to_string(),
        yes: true,
        ..Default::default()
    };
    let command = command_line(&options, "billing", "t-1");
    assert_eq!(command, "udb schema change --project billing --tenant t-1");
}

// ── Live tests (PostgreSQL) ─────────────────────────────────────────────────

mod live {
    use super::super::*;

    const TENANT: &str = "7d0f5bb4-0000-4000-8000-000000000001";

    fn server_dsn() -> Option<String> {
        std::env::var("UDB_PG_DSN")
            .ok()
            .filter(|value| !value.trim().is_empty())
    }

    fn proto(extra: &str, note: &str) -> String {
        format!(
            r#"syntax = "proto3";
package acme.billing.v1;
import "udb/core/common/v1/db.proto";

message Invoice {{
  option (udb.core.common.v1.pg_table) = {{
    table_name: "invoices"
    schema_name: "billing"
    is_table: true
    migration_order: 1
  }};
  string invoice_id = 1 [(udb.core.common.v1.pg_column) = {{ column_name: "invoice_id" sql_type: "UUID" primary_key: true not_null: true default_value: "gen_random_uuid()" }}];
  string note = 2 [(udb.core.common.v1.pg_column) = {{ column_name: "note" sql_type: "TEXT" {note} }}];
  {extra}
}}
"#
        )
    }

    const MEMO: &str = r#"string memo = 3 [(udb.core.common.v1.pg_column) = { column_name: "memo" sql_type: "TEXT" }];"#;

    struct Parsed {
        schemas: Vec<udb::ProtoSchema>,
        manifest: CatalogManifest,
    }

    fn parse(text: &str) -> Parsed {
        let dir = std::env::temp_dir().join(format!("udb-sc-proto-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        std::fs::write(dir.join("invoice.proto"), text).expect("write proto");
        let (schemas, _) = parse_project_schemas(&dir, "").expect("parse");
        let manifest = effective_manifest(&schemas).expect("manifest");
        let _ = std::fs::remove_dir_all(dir);
        Parsed { schemas, manifest }
    }

    async fn create_database(server: &str, template: Option<&str>) -> String {
        let name = format!(
            "udb_sc_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        let admin = open(server).await.expect("admin connection");
        let statement = match template {
            Some(template) => {
                sqlx::query(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                     WHERE datname = $1 AND pid <> pg_backend_pid()",
                )
                .bind(template)
                .execute(&admin)
                .await
                .expect("free the template");
                format!("CREATE DATABASE \"{name}\" TEMPLATE \"{template}\"")
            }
            None => format!("CREATE DATABASE \"{name}\""),
        };
        sqlx::query(&statement)
            .execute(&admin)
            .await
            .expect("create database");
        admin.close().await;
        name
    }

    /// A fresh database serving `base`, as a running project has it.
    async fn project(server: &str, base: &Parsed) -> (String, DataBrokerRuntime) {
        let name = create_database(server, None).await;
        let dsn = PgTarget::dsn_for(server, &name);
        #[allow(unused_unsafe)]
        unsafe {
            std::env::set_var("UDB_ALLOW_DEGRADED_BACKENDS", "true");
        }
        let runtime = connect_runtime(&dsn).await.expect("connect");
        let schema_only = CatalogManifest::from_schemas(&base.schemas).expect("manifest");
        run_startup_lifecycle(&runtime, &schema_only, &base.schemas, false, false)
            .await
            .expect("first migration");
        runtime
            .bootstrap_project_catalog(
                "default",
                &serde_json::to_vec(&base.manifest).expect("encode"),
                "test",
                "test",
            )
            .await
            .expect("first catalog");
        (dsn, runtime)
    }

    async fn sql(dsn: &str, statement: &str) {
        let pool = open(dsn).await.expect("connect");
        sqlx::query(statement)
            .execute(&pool)
            .await
            .expect("statement");
        pool.close().await;
    }

    async fn has_column(dsn: &str, column: &str) -> bool {
        let pool = open(dsn).await.expect("connect");
        let found: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = \
             'billing' AND table_name = 'invoices' AND column_name = $1)",
        )
        .bind(column)
        .fetch_one(&pool)
        .await
        .expect("columns");
        pool.close().await;
        found
    }

    /// The transition in process; `stop_after_apply` fails before the activation.
    struct Interrupted<'a> {
        inner: CopyTransition<'a>,
        stop_after_apply: bool,
    }

    impl Transition for Interrupted<'_> {
        async fn plan(&mut self) -> Result<Planned, String> {
            self.inner.plan().await
        }

        async fn finish(&mut self, run_id: &str) -> Result<String, (Phase, String)> {
            if !self.stop_after_apply {
                return self.inner.finish(run_id).await;
            }
            let manifest = serde_json::to_vec(self.inner.manifest).expect("encode");
            self.inner
                .runtime
                .apply_reviewed_transition_on_copy(
                    &self.inner.project,
                    &self.inner.tenant,
                    REHEARSAL_ACTOR,
                    &manifest,
                    &format!("rehearsal:{}", self.inner.manifest.checksum_sha256),
                )
                .await
                .map_err(|err| (Phase::Apply, err.message().to_string()))?;
            Err((Phase::Activate, "interrupted by the test".to_string()))
        }
    }

    async fn run_change(
        runtime: &DataBrokerRuntime,
        dsn: &str,
        target: &Parsed,
        state_path: &Path,
        stop_after_apply: bool,
    ) -> (i32, Report) {
        let (active_id, active) = runtime
            .active_project_catalog_manifest("default")
            .await
            .expect("active")
            .expect("an ACTIVE catalog");
        let change = Change {
            runtime,
            dsn: dsn.to_string(),
            active_id,
            active: &active,
            target: &target.manifest,
            state_path: state_path.to_path_buf(),
            approved: true,
            older: None,
            accept_restore_only: false,
            policies: Vec::new(),
            command: "udb schema change".to_string(),
        };
        let mut transition = Interrupted {
            inner: CopyTransition {
                runtime,
                project: "default".to_string(),
                tenant: TENANT.to_string(),
                manifest: &target.manifest,
                operations: Vec::new(),
            },
            stop_after_apply,
        };
        let mut report = Report {
            tenant: TENANT.to_string(),
            quiet: true,
            ..Report::default()
        };
        let code = carry_out(&change, &mut transition, &mut report).await;
        (code, report)
    }

    fn invoices(report: &Report) -> (Option<i64>, Option<i64>) {
        let rows = report
            .tables
            .iter()
            .find(|rows| rows.table == "billing.invoices")
            .expect("the touched table is counted");
        (rows.rows_before, rows.rows_after)
    }

    fn temp_state() -> PathBuf {
        std::env::temp_dir().join(format!("udb-sc-state-{}.json", uuid::Uuid::new_v4()))
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL with CREATE DATABASE (UDB_PG_DSN)"]
    async fn a_change_is_applied_activated_and_verified() {
        let Some(server) = server_dsn() else { return };
        let base = parse(&proto("", ""));
        let (dsn, runtime) = project(&server, &base).await;
        sql(
            &dsn,
            "INSERT INTO billing.invoices (note) VALUES ('a'), ('b')",
        )
        .await;
        let target = parse(&proto(MEMO, ""));
        let (code, report) = run_change(&runtime, &dsn, &target, &temp_state(), false).await;
        assert_eq!(code, 0, "{:?}", report.steps);
        assert_eq!(invoices(&report), (Some(2), Some(2)));
        assert!(has_column(&dsn, "memo").await);
    }

    /// A message moved to another package is the same SQL. It must still become the
    /// ACTIVE catalog, change no table or row, and go back the same way.
    #[tokio::test]
    #[ignore = "requires live PostgreSQL with CREATE DATABASE (UDB_PG_DSN)"]
    async fn a_moved_message_is_activated_and_moved_back() {
        let Some(server) = server_dsn() else { return };
        let base = parse(&proto("", ""));
        let (dsn, runtime) = project(&server, &base).await;
        sql(&dsn, "INSERT INTO billing.invoices (note) VALUES ('a')").await;
        let moved =
            parse(&proto("", "").replace("package acme.billing.v1", "package acme.sales.v1"));
        assert_eq!(
            base.manifest.checksum_sha256,
            moved.manifest.checksum_sha256
        );
        // Back again last: a stage of the first catalog is not a replay of it.
        for target in [&moved, &base, &moved] {
            assert!(
                !runtime
                    .active_project_catalog_serves("default", &target.manifest)
                    .await
                    .expect("compare"),
                "the old names are served until the activation"
            );
            let (active_id, _) = runtime
                .active_project_catalog_schema_checksum("default")
                .await
                .expect("active")
                .expect("a catalog is ACTIVE");
            super::super::super::up::activate_same_tables(
                &runtime,
                "default",
                &active_id,
                &target.manifest,
            )
            .await
            .expect("activate");
            assert!(
                runtime
                    .active_project_catalog_serves("default", &target.manifest)
                    .await
                    .expect("compare")
            );
        }
        let pool = open(&dsn).await.expect("connect");
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM billing.invoices")
            .fetch_one(&pool)
            .await
            .expect("count");
        pool.close().await;
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL with CREATE DATABASE (UDB_PG_DSN)"]
    async fn rows_that_break_the_change_refuse_it_before_anything() {
        let Some(server) = server_dsn() else { return };
        let base = parse(&proto("", ""));
        let (dsn, runtime) = project(&server, &base).await;
        sql(&dsn, "INSERT INTO billing.invoices (note) VALUES (NULL)").await;
        let target = parse(&proto(MEMO, "not_null: true"));
        let (code, report) = run_change(&runtime, &dsn, &target, &temp_state(), false).await;
        assert_eq!(code, 1);
        assert_eq!(report.steps.last().expect("step").step, "existing-rows");
        assert!(report.database_state.starts_with("unchanged"));
        assert!(!has_column(&dsn, "memo").await);
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL with CREATE DATABASE (UDB_PG_DSN)"]
    async fn a_failure_between_apply_and_activate_is_continued() {
        let Some(server) = server_dsn() else { return };
        let base = parse(&proto("", ""));
        let (dsn, runtime) = project(&server, &base).await;
        sql(&dsn, "INSERT INTO billing.invoices (note) VALUES ('a')").await;
        let target = parse(&proto(MEMO, ""));
        let state = temp_state();
        let (code, report) = run_change(&runtime, &dsn, &target, &state, true).await;
        assert_eq!(code, 1);
        assert!(report.database_state.contains("still ACTIVE"));
        assert_eq!(report.next_command, "udb schema change --yes");
        let (code, report) = run_change(&runtime, &dsn, &target, &state, false).await;
        assert_eq!(code, 0, "{:?}", report.steps);
        assert_eq!(invoices(&report), (Some(1), Some(1)));
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL with CREATE DATABASE (UDB_PG_DSN)"]
    async fn a_rehearsal_leaves_the_live_database_untouched() {
        let Some(server) = server_dsn() else { return };
        let base = parse(&proto("", ""));
        let (dsn, runtime) = project(&server, &base).await;
        sql(&dsn, "INSERT INTO billing.invoices (note) VALUES ('a')").await;
        let live_catalog = runtime
            .active_project_catalog_schema_checksum("default")
            .await
            .expect("active");
        drop(runtime);
        let live = database_identity(&dsn).await.expect("identity");
        let copy_name = create_database(&server, Some(&live.name)).await;
        let copy_dsn = PgTarget::dsn_for(&server, &copy_name);
        #[allow(unused_unsafe)]
        unsafe {
            std::env::set_var(LIVE_IDENTITY_ENV, live.encoded());
        }
        assert!(
            prepare_rehearsal(&dsn).await.is_err(),
            "the live database is refused"
        );
        prepare_rehearsal(&copy_dsn)
            .await
            .expect("isolate the copy");
        let copy = connect_runtime(&copy_dsn).await.expect("connect the copy");
        let target = parse(&proto(MEMO, ""));
        let (code, report) = run_change(&copy, &copy_dsn, &target, &temp_state(), false).await;
        assert_eq!(code, 0, "{:?}", report.steps);
        assert!(has_column(&copy_dsn, "memo").await);
        assert!(!has_column(&dsn, "memo").await);
        let live_runtime = connect_runtime(&dsn).await.expect("reconnect");
        assert_eq!(
            live_runtime
                .active_project_catalog_schema_checksum("default")
                .await
                .expect("active"),
            live_catalog
        );
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL with CREATE DATABASE (UDB_PG_DSN)"]
    async fn removing_a_rule_takes_its_id() {
        let Some(server) = server_dsn() else { return };
        let base = parse(&proto("", ""));
        let (dsn, _runtime) = project(&server, &base).await;
        let rule = |action: &str| AuthzPolicy {
            tenant: TENANT.to_string(),
            role: "billing_api".to_string(),
            action: action.to_string(),
            resource: "acme.billing.v1.Invoice".to_string(),
            enabled: true,
            ..Default::default()
        };
        let apply = |declared: Vec<AuthzPolicy>, allowed_removals: Vec<String>| {
            let dsn = dsn.clone();
            async move {
                udb::runtime::service::reconcile_authz_policies_offline_with(
                    &dsn,
                    TENANT,
                    declared,
                    udb::runtime::service::PolicyReconcileOptions {
                        apply: true,
                        additive: false,
                        allowed_removals,
                    },
                    "test",
                )
                .await
            }
        };
        apply(vec![rule("Select"), rule("Upsert")], Vec::new())
            .await
            .expect("add");
        let refusal = apply(vec![rule("Select")], Vec::new())
            .await
            .expect_err("an unnamed removal is refused");
        assert!(
            refusal.contains("UDB_POLICY_REMOVAL_NOT_DECLARED"),
            "{refusal}"
        );
        assert!(refusal.contains("Upsert"), "{refusal}");
        let id = refusal
            .lines()
            .find(|line| line.contains("Upsert"))
            .and_then(|line| line.trim().split(':').next())
            .expect("the rule's id")
            .to_string();
        let removed = apply(vec![rule("Select")], vec![id])
            .await
            .expect("named removal");
        assert_eq!(removed.removed.len(), 1);
    }
}
