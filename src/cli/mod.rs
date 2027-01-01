//! CLI entry point internals (Phase H split of main.rs).
use std::env;
use std::fs;
use std::io::Write;
use std::panic;
use std::path::PathBuf;
use std::process;
use std::process::Command as ProcessCommand;
use std::sync::Once;

use serde::Serialize;
use serde_yaml::Value as YamlValue;
use udb::{
    AuthzPolicy, BackendCapabilityMatrixEntry, BackendProbeResult, BackendSyncTarget,
    CatalogManifest, DDL_ANALYTICS_EVENTS_DAILY, DEFAULT_LEDGER_SCHEMA, DataBrokerRuntime,
    DbOpsSyncConfig, DsnGenerationConfig, FsmState, LintReport, LintSeverity, MigrationOptions,
    MigrationPlanConfig, MultiPgConfig, ParserConfig, PgInstance, PolicyLintFinding,
    PostgresPrivilegeReport, ProtoCatalog, SqlGenerationConfig, StartupLifecycleReport,
    SystemCatalogConfig, SystemCatalogInspection, build_drift_report, build_migration_plan,
    default_system_catalog_ddl, generate_bootstrap_sql, generate_unified_dsn_catalog,
    init_observability, lint_catalog, lint_policies, parse_directory_report, run_startup_lifecycle,
    schema_checksum, serve, sync_all_backends, sync_db_ops,
};

mod args;
mod auth;
mod authz_cli;
mod backup_cli;
mod broker_connect;
mod catalog_transition;
mod code_scan;
mod db_cli;
mod dev_embedded;
mod doctor;
mod env_fill;
mod env_settings;
mod env_setup;
mod env_template;
mod evidence;
mod file_cli;
mod gen_calls;
mod gen_edge;
mod help;
mod identity_ops;
mod init;
mod init_prompt;
mod keygen;
mod messaging_fixture;
mod native_app;
pub(crate) mod native_lint;
mod ops_cli;
mod output;
mod plan_sign;
mod private_file;
mod proto_export;
mod proto_fmt;
mod rights_check;
mod saved_login;
mod scaffold;
mod schema_change;
mod sdk_gen;
mod self_cli;
mod up;
mod upgrade_cli;
mod vault_cli;
mod vault_ui;
pub(crate) use args::*;
pub(crate) use auth::*;
pub(crate) use authz_cli::*;
pub(crate) use doctor::*;
pub(crate) use env_setup::*;
pub(crate) use evidence::*;
pub(crate) use output::*;
pub(crate) use scaffold::*;

/// D.9: platform-appropriate smoke-test script filename. Extracted so the
/// Windows vs Unix choice is explicit and unit-tested (both scripts must ship).
fn smoke_script_filename() -> &'static str {
    if cfg!(windows) {
        "smoke_test.ps1"
    } else {
        "smoke_test.sh"
    }
}

#[cfg(test)]
mod platform_tests {
    use super::smoke_script_filename;
    use std::path::PathBuf;

    #[test]
    fn smoke_script_selected_per_platform_and_both_ship() {
        assert_eq!(
            smoke_script_filename(),
            if cfg!(windows) {
                "smoke_test.ps1"
            } else {
                "smoke_test.sh"
            }
        );
        // Windows support is explicit, not accidental: both scripts must exist.
        let scripts = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("scripts");
        assert!(
            scripts.join("smoke_test.ps1").is_file(),
            "Windows smoke script missing"
        );
        assert!(
            scripts.join("smoke_test.sh").is_file(),
            "Unix smoke script missing"
        );
    }
}
#[cfg(test)]
mod tests;

const DEFAULT_SERVE_THREAD_STACK_SIZE: usize = 64 * 1024 * 1024;

fn serve_thread_stack_size() -> usize {
    env::var("UDB_THREAD_STACK_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_SERVE_THREAD_STACK_SIZE)
}

fn install_serve_panic_hook() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            let thread = std::thread::current();
            let thread_name = thread.name().unwrap_or("unnamed");
            let payload = info
                .payload()
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
                .unwrap_or("<non-string panic payload>");
            let location = info
                .location()
                .map(|loc| format!("{}:{}:{}", loc.file(), loc.line(), loc.column()))
                .unwrap_or_else(|| "<unknown>".to_string());
            eprintln!(
                "udb serve panic: thread={thread_name} location={location} payload={payload}"
            );
            let _ = std::io::stderr().flush();
            previous(info);
        }));
    });
}

/// True when a panic message is the one std emits from `print!` / `println!` /
/// `eprintln!` (and friends) after the downstream reader closed the pipe — e.g.
/// `udb … | head`. std formats these as `failed printing to stdout: Broken pipe
/// (os error 32)` on Unix (EPIPE) and `… (os error 109)` on Windows
/// (ERROR_BROKEN_PIPE). We match both the textual kind and the raw errno so the
/// check holds regardless of locale-translated OS strings.
fn is_broken_pipe_panic_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("broken pipe")
        || lower.contains("os error 32") // EPIPE on Unix
        || lower.contains("os error 109") // ERROR_BROKEN_PIPE on Windows
}

/// Belt-and-suspenders cover for the ~98 raw `println!` / `print!` sites: when a
/// downstream reader closes the pipe early (`udb … | head`), the next write
/// panics on the IO error. Installed up front in `run()`, this hook turns that
/// specific panic into a clean, silent `exit(0)` instead of a backtrace. Other
/// panics are passed through to the previous hook unchanged. The structured
/// stdout path (`output::output_json`) handles BrokenPipe directly and never
/// reaches here.
fn install_broken_pipe_panic_hook() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            let payload = info
                .payload()
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str));
            if payload.is_some_and(is_broken_pipe_panic_message) {
                let _ = std::io::stderr().flush();
                process::exit(0);
            }
            previous(info);
        }));
    });
}

/// Install the process-level rustls `CryptoProvider` before any TLS config is
/// built. rustls 0.23 refuses to auto-select a provider when more than one
/// backend is linked, and UDB's graph pulls BOTH aws-lc-rs and ring transitively
/// (tonic tls, sqlx, reqwest, tiberius, google-cloud-storage). Without this, the
/// first `ServerTlsConfig`/rustls client on the serve path panics
/// ("Could not automatically determine the process-level CryptoProvider"),
/// making mandatory-TLS production mode unbootable. `install_default` returns
/// `Err` if a provider is already installed — that is benign, so we ignore it.
fn install_default_crypto_provider() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

fn admin_reset_sql(ledger_schema: &str) -> String {
    let ledger_schema = if ledger_schema.trim().is_empty() {
        DEFAULT_LEDGER_SCHEMA
    } else {
        ledger_schema.trim()
    };
    let escaped = ledger_schema.replace('"', "\"\"");
    format!(
        r#"
DO $$
DECLARE
    _schema TEXT;
    _dropped_schemas TEXT[] := '{{}}';
BEGIN
    FOR _schema IN
        SELECT nspname
        FROM pg_namespace
        WHERE nspname NOT IN ({ledger_literal}, 'information_schema')
          AND nspname NOT LIKE 'pg_%'
        ORDER BY nspname
    LOOP
        EXECUTE format('DROP SCHEMA IF EXISTS %I CASCADE', _schema);
        _dropped_schemas := _dropped_schemas || _schema;
        RAISE NOTICE 'dropped schema %', _schema;
    END LOOP;

    DROP TABLE IF EXISTS "{escaped}".migration_error_log      CASCADE;
    DROP TABLE IF EXISTS "{escaped}".migration_runtime_state  CASCADE;
    DROP TABLE IF EXISTS "{escaped}".schema_migrations        CASCADE;
    DROP TABLE IF EXISTS "{escaped}".proto_schema_versions    CASCADE;

    RAISE NOTICE 'dropped UDB ledger tables from schema {escaped}';
    RAISE NOTICE 'reset complete — dropped schemas: %',
        CASE WHEN array_length(_dropped_schemas, 1) IS NULL
             THEN '(none)'
             ELSE array_to_string(_dropped_schemas, ', ')
        END;
END;
$$;
"#,
        ledger_literal = sql_literal(ledger_schema),
    )
}

/// Raw-source scan for dense one-line field annotations that pack two or more
/// aggregate options (`(…) = { … }`) on a single physical line. UDB + buf
/// accept them, but editor protobuf language servers frequently misparse them
/// and then report spurious errors on later valid tokens. Emits `file:line`
/// formatting hints; recurses over `*.proto` files under `dir`.
fn scan_dense_aggregate_annotations(dir: &std::path::Path, out: &mut Vec<String>) {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return,
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            scan_dense_aggregate_annotations(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("proto") {
            if let Ok(content) = std::fs::read_to_string(&path) {
                for (idx, line) in content.lines().enumerate() {
                    let aggregates = line.matches("= {").count();
                    if aggregates >= 2 {
                        out.push(format!(
                            "{}:{}: field annotation packs {} aggregate options on one line; \
                             expand each `(udb…) = {{ … }}` onto its own line so protobuf \
                             language servers parse it correctly",
                            path.display(),
                            idx + 1,
                            aggregates
                        ));
                    }
                }
            }
        }
    }
}

/// Parse the project's protos the way every proto-reading command does,
/// printing the parser diagnostics and the manifest-input line to stderr.
/// Returns the custom schemas and their checksum.
pub(super) fn parse_project_schemas(
    proto_root: &std::path::Path,
    namespace: &str,
) -> Result<(Vec<udb::ProtoSchema>, String), String> {
    let config = ParserConfig::new(namespace);
    let parse_report =
        parse_directory_report(proto_root, &config).map_err(|err| err.to_string())?;
    for diagnostic in &parse_report.diagnostics {
        eprintln!("diagnostic: {diagnostic}");
    }
    let schemas = parse_report.schemas;
    let checksum = schema_checksum(&schemas)
        .map_err(|err| format!("failed to serialize schema checksum input: {err}"))?;

    // Echo the manifest input decision in a high-signal line so a
    // wrong invocation (e.g. an over-eager UDB_PROTO_NAMESPACE that filters out
    // every project proto) is obvious instead of silently producing a UDB-only
    // broker. The native schemas are merged later, at serve startup.
    eprintln!(
        "manifest input: proto root {} | namespace filter: {} | custom schemas discovered: {}",
        proto_root.display(),
        if namespace.trim().is_empty() {
            "none".to_string()
        } else {
            namespace.to_string()
        },
        schemas.len(),
    );
    if !namespace.trim().is_empty() && schemas.is_empty() {
        eprintln!(
            "WARNING: namespace filter '{namespace}' produced 0 non-UDB schemas; \
             remove UDB_PROTO_NAMESPACE or check that your proto packages match it"
        );
    }
    Ok((schemas, checksum))
}

/// The manifest `serve` stores in the ledger for these schemas: the app
/// schemas plus the embedded native `udb_*` schemas. Every command that stages,
/// exports or compares a catalog uses this one; an app-only manifest omits the
/// `udb_*` tables and disagrees with the running broker.
pub(super) fn effective_manifest(
    schemas: &[udb::ProtoSchema],
) -> Result<CatalogManifest, serde_json::Error> {
    let manifest = CatalogManifest::from_schemas(schemas)?;
    Ok(udb::runtime::native_catalog::merge_native(&manifest, schemas).0)
}

/// Parse the protos under `proto_root` and build the effective manifest
/// (`effective_manifest`), for commands that run before the shared parse.
pub(super) fn build_effective_manifest(
    proto_root: &std::path::Path,
    namespace: &str,
) -> Result<CatalogManifest, String> {
    let (schemas, _) = parse_project_schemas(proto_root, namespace)?;
    effective_manifest(&schemas).map_err(|err| format!("failed to build catalog manifest: {err}"))
}

/// The `(entity, schema.table)` pairs policy/entity coverage is checked over.
///
/// The broker's own `udb_*` tables are left out: native-RPC policy governs them.
pub(super) fn manifest_entities(manifest: &CatalogManifest) -> Vec<(String, String)> {
    manifest
        .tables
        .iter()
        .filter(|table| !table.schema.starts_with("udb_"))
        .map(|table| {
            (
                table.message_fqn(),
                format!("{}.{}", table.schema, table.table),
            )
        })
        .collect()
}

/// The `outbox_topic` of every event contract in the project's protos. The
/// manifest describes tables only, so this reads the sources.
fn declared_event_topics(dir: &std::path::Path) -> Vec<String> {
    fn visit(dir: &std::path::Path, out: &mut std::collections::BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "proto")
                && let Ok(source) = std::fs::read_to_string(&path)
            {
                out.extend(event_topics_in(&source));
            }
        }
    }
    let mut topics = std::collections::BTreeSet::new();
    visit(dir, &mut topics);
    // A vendored copy of UDB's own protos declares the broker's topics.
    topics
        .into_iter()
        .filter(|topic| !topic.starts_with("udb."))
        .collect()
}

/// `outbox_topic: "<topic>"` in one proto source, comments left out.
fn event_topics_in(source: &str) -> Vec<String> {
    let mut topics = Vec::new();
    // The source up to the string being read, without comments.
    let mut before = String::new();
    let mut rest = source;
    while let Some(next) = rest.chars().next() {
        if rest.starts_with("//") {
            rest = rest.find('\n').map_or("", |end| &rest[end..]);
        } else if rest.starts_with("/*") {
            rest = rest.find("*/").map_or("", |end| &rest[end + 2..]);
        } else if next == '"' || next == '\'' {
            let mut escaped = false;
            let body = &rest[1..];
            let end = body
                .find(|c: char| {
                    let closes = c == next && !escaped;
                    escaped = c == '\\' && !escaped;
                    closes
                })
                .unwrap_or(body.len());
            let named = before
                .trim_end()
                .strip_suffix(':')
                .map(str::trim_end)
                .and_then(|text| text.strip_suffix("outbox_topic"))
                .is_some_and(|text| !text.ends_with(|c: char| c.is_alphanumeric() || c == '_'));
            let topic = body[..end].trim();
            if named && !topic.is_empty() {
                topics.push(topic.to_string());
            }
            before.clear();
            rest = body.get(end + 1..).unwrap_or("");
        } else {
            before.push(next);
            rest = &rest[next.len_utf8()..];
        }
    }
    topics
}

/// What the policies leave unreachable: tables, tables no service role can
/// use, and event topics.
pub(super) fn policy_coverage(
    policies: &[AuthzPolicy],
    manifest: &CatalogManifest,
    proto_root: &std::path::Path,
    service_roles: &[String],
) -> Vec<udb::PolicyLintFinding> {
    let entities = manifest_entities(manifest);
    let cdc: Vec<String> = manifest
        .tables
        .iter()
        .filter(|table| !table.schema.starts_with("udb_"))
        .map(|table| table.cdc_topic.clone())
        .collect();
    let mut findings = udb::lint_policy_entity_coverage(policies, &entities);
    findings.extend(udb::lint_policy_service_role_coverage(
        policies,
        &entities,
        service_roles,
    ));
    findings.extend(udb::lint_policy_topic_coverage(
        policies,
        &declared_event_topics(proto_root),
        &cdc,
    ));
    findings
}

/// `udb serve` exits 78 when the schema refuses the start, so a supervisor can
/// leave it stopped; 1 for everything a restart may fix.
pub(super) fn serve_exit_code(err: &str) -> i32 {
    if err.contains(udb::lifecycle::SCHEMA_REFUSAL_MARKER) {
        udb::lifecycle::SCHEMA_REFUSAL_EXIT_CODE
    } else {
        1
    }
}

/// Apply the setting flags (`udb serve --cleanup-retention ...`) as environment
/// variables of this process, before any thread starts: a flag wins over
/// `.env` and the shell.
fn apply_setting_flags(args: &[String]) {
    for (key, value) in args::setting_flag_values(args) {
        #[allow(unused_unsafe)]
        unsafe {
            env::set_var(key, value);
        }
    }
}

/// `udb cleanup show|run`.
fn run_cleanup_command(command: args::CleanupCommand) -> i32 {
    let cleanup = udb::runtime::cleanup::CleanupSettings::from_env();
    let settings = || {
        serde_json::json!({
            "UDB_CLEANUP_ENABLED": cleanup.enabled,
            "UDB_CLEANUP_RECLAIM": cleanup
                .reclaim
                .clone()
                .map(|reclaim| reclaim.as_str().to_string())
                .unwrap_or_else(|err| err),
            "UDB_CDC_JOURNAL_RETENTION": env::var("UDB_CDC_JOURNAL_RETENTION")
                .unwrap_or_else(|_| "7d (default)".to_string()),
            "UDB_CLEANUP_INTERVAL": format!(
                "{}s",
                cleanup.interval.as_secs()
            ),
            "UDB_CLEANUP_BATCH": cleanup.batch,
            "UDB_CLEANUP_MAX_SIZE": cleanup.describe_max_size(),
            "UDB_CLEANUP_APP_RETENTION": if cleanup.app_retention { "declared" } else { "off" },
            "UDB_CLEANUP_SWEEP_INTERVAL": format!("{}s", cleanup.sweep_interval.as_secs()),
            "UDB_CLEANUP_KEEP_VERSIONS": cleanup.keep_versions,
            "UDB_CLEANUP_STATEMENT_TIMEOUT": env::var("UDB_CLEANUP_STATEMENT_TIMEOUT")
                .unwrap_or_else(|_| "0 (none)".to_string()),
            "UDB_CLEANUP_SWEEP_PAGES": env::var("UDB_CLEANUP_SWEEP_PAGES")
                .unwrap_or_else(|_| "4096 (default)".to_string()),
            "retention_errors": cleanup.retention_errors(),
            "UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW": format!(
                "{}s",
                udb::runtime::service::delegated_allow_audit_window().as_secs()
            ),
        })
    };
    match command {
        args::CleanupCommand::Show => match cleanup.describe() {
            Ok(tables) => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "tables": tables,
                        "settings": settings(),
                    }))
                    .unwrap_or_default()
                );
                0
            }
            Err(err) => {
                eprintln!("cleanup show: {err}");
                2
            }
        },
        args::CleanupCommand::Run { dsn, reclaim } => {
            let reclaim = match reclaim
                .as_deref()
                .map(udb::runtime::cleanup::Reclaim::parse)
            {
                Some(Err(err)) => {
                    eprintln!("cleanup run: {err}");
                    return 2;
                }
                Some(Ok(mode)) => Some(mode),
                None => None,
            };
            let cleanup = cleanup.clone();
            with_catalog_runtime("cleanup run", dsn.as_deref(), |rt| async move {
                // A manual run drains the whole backlog. Without --reclaim it
                // reclaims as configured, only where it deleted rows.
                let result = match reclaim {
                    Some(mode) => {
                        udb::runtime::cleanup::run_cleanup_with(&rt, &cleanup, mode, true, true)
                            .await
                    }
                    None => match cleanup.reclaim.clone() {
                        Ok(mode) => {
                            udb::runtime::cleanup::run_cleanup_with(
                                &rt, &cleanup, mode, true, false,
                            )
                            .await
                        }
                        Err(err) => Err(err),
                    },
                };
                match result {
                    Ok(changes) => {
                        println!("{}", serde_json::json!({"changes": changes}));
                        0
                    }
                    Err(err) => {
                        eprintln!("cleanup run: {err}");
                        1
                    }
                }
            })
        }
        args::CleanupCommand::PartitionAuditLog { dsn } => with_catalog_runtime(
            "cleanup partition-audit-log",
            dsn.as_deref(),
            |rt| async move {
                match udb::runtime::cleanup::partition_auth_audit_log(&rt).await {
                    Ok(report) => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&report).unwrap_or_default()
                        );
                        0
                    }
                    Err(err) => {
                        eprintln!("cleanup partition-audit-log: {err}");
                        1
                    }
                }
            },
        ),
    }
}

/// The text form of `udb catalog diff`: one line per operation, the counts, and
/// whether activating the catalog would be accepted.
fn render_catalog_diff(diff: &serde_json::Value) -> String {
    let text = |value: &serde_json::Value| value.as_str().unwrap_or_default().to_string();
    let catalog = |value: &serde_json::Value| {
        format!(
            "{} ({}, {})",
            text(&value["catalog_id"]),
            text(&value["version"]),
            text(&value["status"])
        )
    };
    let mut lines = vec![if diff["against"].is_null() {
        format!(
            "{} compared with nothing: project '{}' has no ACTIVE catalog",
            catalog(&diff["catalog"]),
            text(&diff["project"])
        )
    } else {
        format!(
            "{} compared with {}",
            catalog(&diff["catalog"]),
            catalog(&diff["against"])
        )
    }];
    for op in diff["operations"].as_array().into_iter().flatten() {
        let mut target = [&op["schema"], &op["table"], &op["column"]]
            .into_iter()
            .map(text)
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(".");
        if op["object_name"] != "" && op["object_name"] != op["table"] {
            target.push_str(&format!(" ({})", text(&op["object_name"])));
        }
        let note = if op["blocked_reason"] == "" {
            text(&op["reason"])
        } else {
            text(&op["blocked_reason"])
        };
        lines.push(format!(
            "  {:<7} {} {target} [{}] {note}",
            text(&op["action"]),
            text(&op["kind"]),
            text(&op["safety"])
        ));
    }
    let count = |key: &str| diff["operation_counts"][key].as_u64().unwrap_or_default();
    lines.push(format!(
        "{} operation(s): {} add, {} drop, {} alter; {} safe, {} need review, {} blocked, \
         {} can lose data",
        count("total"),
        count("add"),
        count("drop"),
        count("alter"),
        count("safe_auto"),
        count("requires_review"),
        count("blocked"),
        count("data_destructive")
    ));
    let activation = &diff["activation"];
    let level = text(&activation["compatibility_level"]);
    lines.push(if activation["accepted"] == true {
        format!("activation: accepted at compatibility level '{level}'")
    } else {
        format!(
            "activation: refused at compatibility level '{level}': {}",
            text(&activation["reason"])
        )
    });
    lines.join("\n")
}

/// Runs `body` against a runtime connected to the catalog store (`--dsn`, or
/// `UDB_PG_DSN`), for the `udb catalog` subcommands. Returns the exit code.
fn with_catalog_runtime<F, Fut>(label: &str, dsn: Option<&str>, body: F) -> i32
where
    F: FnOnce(DataBrokerRuntime) -> Fut,
    Fut: std::future::Future<Output = i32>,
{
    if let Some(dsn) = dsn.filter(|value| !value.trim().is_empty()) {
        #[allow(unused_unsafe)]
        unsafe {
            env::set_var("UDB_PG_DSN", dsn);
        }
    }
    let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
        eprintln!("failed to create tokio runtime: {err}");
        process::exit(1);
    });
    runtime.block_on(async {
        let rt = DataBrokerRuntime::from_env().await;
        if rt.pg_pool_clone().is_none() {
            // Say why: a DSN that is set but unreachable, refused or mistyped
            // used to read as "not configured" and hid the real cause.
            let reasons = rt
                .init_report()
                .warnings
                .iter()
                .filter(|warning| {
                    let lower = warning.to_ascii_lowercase();
                    lower.contains("postgres") || lower.contains("pg ") || lower.contains("primary")
                })
                .cloned()
                .collect::<Vec<_>>();
            let dsn_set = env::var("UDB_PG_DSN").is_ok_and(|value| !value.trim().is_empty());
            if dsn_set {
                eprintln!("{label}: PostgreSQL is configured (UDB_PG_DSN) but no connection was made.");
                if reasons.is_empty() {
                    eprintln!("  No startup reason was recorded; run with RUST_LOG=info to see the connection log.");
                }
                for reason in reasons {
                    eprintln!("  {reason}");
                }
                eprintln!(
                    "  Check the host and port, the password (percent-encode @ : / ? # % in a URL), \
                     and any .env file or UDB_PG_DSN_PRIMARY that overrides it."
                );
            } else {
                eprintln!("{label}: PostgreSQL is not configured. Pass --dsn <dsn> or set UDB_PG_DSN.");
            }
            return 1;
        }
        if let Err(message) = upgrade_cli::check_ledger_version(&rt, label).await {
            // Looking is harmless, and rolling back or stepping back is refused
            // like every other change: the newer release does those.
            const READS: [&str; 3] = ["catalog show-plan", "catalog diff", "catalog status"];
            if READS.contains(&label) || label.starts_with("cleanup") {
                eprintln!("{label}: warning: {message}");
            } else {
                eprintln!("{label}: refused, nothing changed: {message}");
                return 1;
            }
        }
        body(rt).await
    })
}

/// The commands a person uses with a sign-in. They read their own arguments.
fn run_signed_in_command(args: &[String]) -> Option<i32> {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    // The account and rights commands use the saved sign-in too. Those that work on
    // the database directly do not need it, so an ended one is only told.
    if matches!(words.first(), Some(&("auth" | "authz" | "identity")))
        && let Err(err) = tokio::runtime::Runtime::new()
            .map_err(|err| err.to_string())
            .and_then(|runtime| runtime.block_on(saved_login::activate()))
    {
        eprintln!("The saved sign-in is not used: {err}");
    }
    Some(match words.as_slice() {
        ["vault", ..] => vault_cli::run_vault_command(&args[1..]),
        ["file", ..] => file_cli::run_file_command(&args[1..]),
        ["backup", ..] => backup_cli::run_backup_command(&args[1..]),
        ["env", "list" | "push" | "pull", ..] => env_settings::run_env_command(&args[1..]),
        ["run", ..] => env_settings::run_run_command(&args[1..]),
        ["login", ..] => saved_login::run_login_command(&args[1..]),
        ["logout"] => vault_cli::run_to_exit("udb logout", saved_login::logout()),
        _ => return None,
    })
}

pub fn run() {
    // A downstream reader that closes the pipe early (`udb … | head`) makes the
    // next raw `println!` / `print!` panic on the write error (EPIPE / os error
    // 109). Install the hook FIRST — before help/version output or any other
    // stdout write — so that panic becomes a clean, silent exit rather than a
    // backtrace. See `output::output_json` for the structured-output path's
    // matching BrokenPipe handling.
    install_broken_pipe_panic_hook();
    // Load project root env file.
    //
    // Resolution order (first file found in cwd → parent chain wins):
    //   1. .env.<APP_ENV>   e.g. .env.local  or  .env.prod
    //   2. .env.local
    //   3. .env.prod
    //   4. .env             (dotenvy default — fallback)
    let mut args: Vec<String> = env::args().skip(1).collect();
    // What follows `--` in `udb run` belongs to the command it starts.
    let child = (args.first().map(String::as_str) == Some("run"))
        .then(|| args.iter().position(|arg| arg == "--"))
        .flatten()
        .map(|at| args.split_off(at))
        .unwrap_or_default();
    match broker_connect::take_tls_flags(&mut args) {
        // Before any thread starts, so a flag wins over `.env` and the shell.
        Ok(variables) => {
            for (key, value) in variables {
                #[allow(unused_unsafe)]
                unsafe {
                    env::set_var(key, value);
                }
            }
        }
        Err(message) => {
            eprintln!("{message}");
            process::exit(2);
        }
    }
    // Discoverability layer (stopgap before the full clap migration): answer
    // --help / -h / help [cmd] / no-args and --version BEFORE any heavy startup
    // side effects, so `udb` is explorable without reading source.
    help::handle_help_or_version(&args);
    load_project_dotenv();
    load_udb_config_overlay(&args);
    ensure_cli_correlation_id();
    // Phase 10: install the OTLP trace exporter (feature- and env-gated) BEFORE
    // the fmt subscriber so spans export when `otel` is compiled + enabled.
    // stdout carries a command's result (often JSON another program parses);
    // only the long-running `serve` writes its logs there.
    udb::runtime::observability::log_to_stderr(args.first().map(String::as_str) != Some("serve"));
    udb::runtime::otel::init_otel();
    init_observability();
    // Install the rustls CryptoProvider before ANY TLS config is built (serve
    // TLS, PG client TLS, OIDC, object-store clients). rustls 0.23 cannot
    // auto-select when both aws-lc-rs and ring are linked.
    install_default_crypto_provider();
    args.extend(child);
    if let Some(code) = run_signed_in_command(&args) {
        process::exit(code);
    }
    let (command, proto_root, namespace, serve_addr) = parse_args(&args);
    if let Command::InvalidUsage { message } = &command {
        eprintln!("{message}");
        process::exit(2);
    }
    if matches!(&command, Command::Serve) {
        if let Err(err) = udb::runtime::preflight::enforce_expected_version() {
            eprintln!("{err}");
            process::exit(1);
        }
    }
    let proto_root = resolve_existing_project_path(&proto_root);

    // Commands that do not need proto parsing — emit output and exit immediately.
    match command {
        Command::InvalidUsage { .. } => unreachable!("handled before path resolution"),
        Command::TrackerDdl => {
            let ledger_schema =
                env::var("UDB_LEDGER_SCHEMA").unwrap_or_else(|_| DEFAULT_LEDGER_SCHEMA.to_string());
            print!("{}", udb::all_tracker_ddl_sql_for_schema(&ledger_schema));
            process::exit(0);
        }
        Command::SystemDdl => {
            print!("{}", default_system_catalog_ddl());
            process::exit(0);
        }
        Command::StatusSchema => {
            print!("{}", DDL_ANALYTICS_EVENTS_DAILY);
            process::exit(0);
        }
        Command::FsmStates => {
            #[derive(Serialize)]
            struct StateInfo {
                state: String,
                transitions: Vec<String>,
            }
            let info: Vec<StateInfo> = FsmState::ALL
                .iter()
                .map(|s| StateInfo {
                    state: s.as_str().to_string(),
                    transitions: s
                        .valid_transitions()
                        .iter()
                        .map(|t| t.as_str().to_string())
                        .collect(),
                })
                .collect();
            output_json(&info, "FSM states");
            process::exit(0);
        }
        Command::ConfigSkeleton => {
            let opts = MigrationOptions::default();
            output_json(&opts, "MigrationOptions skeleton");
            process::exit(0);
        }
        Command::Doctor {
            output_mode,
            with_probes,
            enterprise,
            dsn,
            fix,
            consumer,
            key,
            entity,
            action,
        } => {
            if !dsn.is_empty() {
                // SAFETY: single-threaded here; the runtime starts below.
                unsafe {
                    env::set_var("UDB_PG_DSN", &dsn);
                }
            }
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            if consumer {
                let json = matches!(output_mode, DoctorOutputMode::Json);
                let exit_code =
                    runtime.block_on(doctor::run_consumer_doctor(&key, &entity, &action, json));
                process::exit(exit_code);
            }
            let report = runtime.block_on(run_doctor(
                with_probes,
                enterprise,
                fix,
                &proto_root,
                &namespace,
            ));
            let exit_code = doctor_status(&report).exit_code();
            match output_mode {
                DoctorOutputMode::Json => output_json(&report, "doctor report"),
                DoctorOutputMode::Human => print_doctor_human(&report),
            }
            process::exit(exit_code);
        }
        Command::Env {
            ref profile,
            ref out,
            force,
            ref dsn,
        } => {
            // Dispatched BEFORE proto parsing on purpose: an operator generating
            // an env file is bringing a deployment up and may not have a parseable
            // project yet. Requiring one would defeat the point of the command.
            let Some(parsed) = env_template::EnvProfile::parse(profile) else {
                eprintln!("udb env: unknown profile {profile:?} — expected `dev` or `enterprise`");
                process::exit(2);
            };
            process::exit(env_template::run(
                parsed,
                out.as_deref(),
                force,
                dsn.as_str(),
            ));
        }
        Command::EnvFill {
            ref file,
            ref keys_dir,
            ref profile,
            ref dsn,
            yes,
            check,
            dry_run,
        } => {
            // Like `udb env`, dispatched before proto parsing: filling a .env is
            // part of bringing a deployment up, before any project parses.
            let profile = match profile.as_deref() {
                None => None,
                Some(raw) => match env_template::EnvProfile::parse(raw) {
                    Some(parsed) => Some(parsed),
                    None => {
                        eprintln!(
                            "udb env fill: unknown profile {raw:?} — expected `dev` or `enterprise`"
                        );
                        process::exit(2);
                    }
                },
            };
            let mode = if check {
                env_fill::FillMode::Check
            } else if dry_run {
                env_fill::FillMode::DryRun
            } else {
                env_fill::FillMode::Apply { yes }
            };
            process::exit(env_fill::run(&env_fill::FillOptions {
                file: PathBuf::from(file),
                keys_dir: PathBuf::from(keys_dir),
                profile,
                dsn: dsn.clone(),
                mode,
            }));
        }
        Command::HealthCheck => {
            // Lightweight Docker HEALTHCHECK: connect to PG and verify system catalog.
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            let healthy = runtime.block_on(async {
                let rt = DataBrokerRuntime::from_env().await;
                if !rt.init_report().postgres_configured {
                    return false;
                }
                rt.inspect_system_catalog()
                    .await
                    .map(|r| r.ok)
                    .unwrap_or(false)
            });
            if healthy {
                println!("healthy");
                process::exit(0);
            } else {
                eprintln!("unhealthy: PostgreSQL system catalog check failed");
                process::exit(1);
            }
        }
        Command::InitProject => {
            emit_init_project_scaffold();
            process::exit(0);
        }
        Command::Init(args) => match init::run(&args) {
            Ok(code) => process::exit(code),
            Err(err) => {
                eprintln!("init failed: {err}");
                process::exit(1);
            }
        },
        Command::ProtoExport {
            out_dir,
            manage_buf_yaml,
            format_proto,
            confirmed,
        } => {
            process::exit(proto_export::run(
                &out_dir,
                manage_buf_yaml,
                format_proto,
                confirmed,
            ));
        }
        Command::ProtoFmt { root, check } => {
            process::exit(proto_fmt::run(&root, check));
        }
        Command::Sdk {
            action,
            lang,
            against,
            templates_dir,
            out_dir,
            selector,
        } => {
            process::exit(sdk_gen::run(
                action,
                &lang,
                &against,
                &templates_dir,
                &out_dir,
                &selector,
            ));
        }
        Command::Orm {
            action,
            lang,
            entity,
            templates_dir,
            out_dir,
        } => {
            // master-plan 10.5: ORM scaffold reuses the SDK generation machinery
            // (`sdk_gen::run_orm_scaffold` → the same FSM/template pipeline), so
            // there is no parallel generator. Matched exhaustively so new
            // `OrmAction` verbs must be wired here as the grammar grows.
            match action {
                OrmAction::Scaffold => process::exit(sdk_gen::run_orm_scaffold(
                    &lang,
                    &templates_dir,
                    &out_dir,
                    entity.as_deref(),
                )),
            }
        }
        Command::Native {
            action,
            services,
            out_dir,
            lang,
            framework,
            json,
            confirmed,
            baseline,
        } => {
            process::exit(run_native_contract(
                action,
                &services,
                &out_dir,
                lang.as_deref(),
                &framework,
                json,
                confirmed,
                &baseline,
            ));
        }
        Command::AppInit {
            lang,
            framework,
            services,
            tenant,
            project,
            auth,
            out_dir,
            package_manager,
            confirmed,
        } => {
            process::exit(native_app::run_app_init(native_app::AppInitArgs {
                lang,
                framework,
                services,
                tenant,
                project,
                auth,
                out_dir,
                package_manager,
                confirmed,
            }));
        }
        Command::Dev {
            action,
            service,
            confirmed,
            embedded,
        } => {
            if embedded {
                let options = dev_embedded::EmbeddedOptions::from_args(&args);
                process::exit(match action {
                    DevAction::Up => dev_embedded::dev_up_embedded(&options),
                    DevAction::Down => dev_embedded::dev_down_embedded(&options),
                    _ => {
                        eprintln!("dev --embedded supports `up` and `down`");
                        2
                    }
                });
            }
            process::exit(run_dev_sandbox(action, service.as_deref(), confirmed));
        }
        Command::CatalogTransition(command) => {
            process::exit(catalog_transition::run(command));
        }
        Command::CatalogActivate {
            project,
            catalog_id,
            dsn,
        } => {
            if project.trim().is_empty() || catalog_id.trim().is_empty() {
                eprintln!("catalog activate: --project <id> and --catalog-id <id> are required");
                process::exit(2);
            }
            let exit_code = with_catalog_runtime(
                "catalog activate",
                dsn.as_deref(),
                |rt| async move {
                    match rt
                        .activate_project_catalog(
                            &project,
                            &catalog_id,
                            "udb catalog activate",
                            "udb-cli",
                        )
                        .await
                    {
                        Ok(replayed) => {
                            println!(
                                "{}",
                                serde_json::json!({
                                    "project": project,
                                    "catalog_id": catalog_id,
                                    "active": true,
                                    "replayed": replayed,
                                })
                            );
                            eprintln!(
                                "catalog activate: {catalog_id} is now ACTIVE for project '{project}'; \
                                 running brokers reload it without a restart."
                            );
                            0
                        }
                        Err(err) => {
                            eprintln!("catalog activate: {err}");
                            1
                        }
                    }
                },
            );
            process::exit(exit_code);
        }
        Command::CatalogRollback {
            project,
            catalog_id,
            reason,
            reviewed_run,
            dsn,
        } => {
            if [&project, &catalog_id, &reason]
                .iter()
                .any(|value| value.trim().is_empty())
            {
                eprintln!(
                    "catalog rollback: --project <id>, --catalog-id <id> and --reason <text> are required"
                );
                process::exit(2);
            }
            let exit_code = with_catalog_runtime(
                "catalog rollback",
                dsn.as_deref(),
                |rt| async move {
                    match rt
                        .rollback_project_catalog(
                            &project,
                            &catalog_id,
                            &reason,
                            "udb-cli",
                            reviewed_run.as_deref(),
                        )
                        .await
                    {
                        Ok(()) => {
                            println!(
                                "{}",
                                serde_json::json!({
                                    "project": project,
                                    "catalog_id": catalog_id,
                                    "active": true,
                                })
                            );
                            eprintln!(
                                "catalog rollback: {catalog_id} is ACTIVE again for project '{project}'; \
                                 running brokers reload it without a restart. Tables were not changed."
                            );
                            0
                        }
                        Err(err) => {
                            eprintln!("catalog rollback: {}", err.message());
                            1
                        }
                    }
                },
            );
            process::exit(exit_code);
        }
        Command::CatalogShowPlan { run, dsn } => {
            if run.trim().is_empty() {
                eprintln!("catalog show-plan: --run <reviewed transition run id> is required");
                process::exit(2);
            }
            let exit_code =
                with_catalog_runtime("catalog show-plan", dsn.as_deref(), |rt| async move {
                    match rt.reviewed_transition_sql(&run).await {
                        Ok(sql) => {
                            print!("{sql}");
                            0
                        }
                        Err(err) => {
                            eprintln!("catalog show-plan: {}", err.message());
                            1
                        }
                    }
                });
            process::exit(exit_code);
        }
        Command::CatalogRestoreReceipts { run, dsn } => {
            if run.trim().is_empty() {
                eprintln!(
                    "catalog restore-receipts: --run <reviewed transition run id> is required"
                );
                process::exit(2);
            }
            let exit_code = with_catalog_runtime(
                "catalog restore-receipts",
                dsn.as_deref(),
                |rt| async move {
                    match rt.restore_reviewed_transition_receipts(&run).await {
                        Ok(restored) => {
                            println!(
                                "{}",
                                serde_json::json!({"run": run, "restored_receipts": restored})
                            );
                            0
                        }
                        Err(err) => {
                            eprintln!("catalog restore-receipts: {}", err.message());
                            1
                        }
                    }
                },
            );
            process::exit(exit_code);
        }
        Command::CatalogRebindTarget {
            run,
            actor,
            reason,
            dsn,
        } => {
            if run.trim().is_empty() || actor.trim().is_empty() || reason.trim().is_empty() {
                eprintln!(
                    "catalog rebind-target: --run <reviewed transition run id>, --actor <who> \
                     and --reason <why> are required"
                );
                process::exit(2);
            }
            let exit_code =
                with_catalog_runtime("catalog rebind-target", dsn.as_deref(), |rt| async move {
                    match rt
                        .rebind_reviewed_transition_target(&run, &actor, &reason)
                        .await
                    {
                        Ok(moved) => {
                            println!(
                                "{}",
                                serde_json::json!({
                                    "run": run,
                                    "rebound": moved.is_some(),
                                    "from_provenance_sha256": moved.as_ref().map(|m| m.0.clone()),
                                    "to_provenance_sha256": moved.as_ref().map(|m| m.1.clone()),
                                })
                            );
                            0
                        }
                        Err(err) => {
                            eprintln!("catalog rebind-target: {}", err.message());
                            1
                        }
                    }
                });
            process::exit(exit_code);
        }
        Command::CatalogDiff {
            project,
            catalog_id,
            against,
            json,
            dsn,
        } => {
            if project.trim().is_empty() || catalog_id.trim().is_empty() {
                eprintln!("catalog diff: --project <id> and --catalog-id <id> are required");
                process::exit(2);
            }
            let exit_code = with_catalog_runtime("catalog diff", dsn.as_deref(), |rt| async move {
                match rt
                    .diff_project_catalog(&project, &catalog_id, against.as_deref())
                    .await
                {
                    Ok(diff) => {
                        if json {
                            println!("{diff}");
                        } else {
                            println!("{}", render_catalog_diff(&diff));
                        }
                        0
                    }
                    Err(err) => {
                        eprintln!("catalog diff: {}", err.message());
                        1
                    }
                }
            });
            process::exit(exit_code);
        }
        Command::CatalogStatus { project, dsn } => {
            if project.trim().is_empty() {
                eprintln!("catalog status: --project <id> is required");
                process::exit(2);
            }
            let exit_code = with_catalog_runtime(
                "catalog status",
                dsn.as_deref(),
                |rt| async move {
                    match rt.active_project_catalog_summary(&project).await {
                        Ok(Some((catalog_id, version, checksum, entities))) => {
                            println!(
                                "{}",
                                serde_json::json!({
                                    "project": project,
                                    "active": true,
                                    "catalog_id": catalog_id,
                                    "version": version,
                                    "checksum_sha256": checksum,
                                    "entities": entities,
                                })
                            );
                            0
                        }
                        Ok(None) => {
                            println!(
                                "{}",
                                serde_json::json!({"project": project, "active": false})
                            );
                            eprintln!(
                                "catalog status: project '{project}' has no ACTIVE catalog, so services in it are refused. \
                             Run `udb up --project {project}` (or `udb catalog bootstrap --project {project}`)."
                            );
                            3
                        }
                        Err(err) => {
                            eprintln!("catalog status: {err}");
                            1
                        }
                    }
                },
            );
            process::exit(exit_code);
        }
        Command::Auth(auth_command) => {
            process::exit(run_auth_command(auth_command));
        }
        Command::Authz(authz_command) => {
            process::exit(run_authz_command(authz_command));
        }
        Command::Compliance(compliance_command) => {
            process::exit(run_compliance_command(compliance_command));
        }
        Command::Ops(ops_command) => {
            process::exit(ops_cli::run_ops_command(ops_command));
        }
        Command::Cleanup(retention_command) => {
            apply_setting_flags(&args);
            process::exit(run_cleanup_command(retention_command));
        }
        Command::SelfUpdate(self_command) => {
            process::exit(self_cli::run_self_command(self_command));
        }
        Command::GenCalls(plan) => match gen_calls::generate(std::path::Path::new("."), &plan) {
            Ok(report) => {
                println!("{}", report.join("\n"));
                print!("{}", gen_calls::next_steps(&plan));
                process::exit(0);
            }
            Err(err) => {
                eprintln!("udb gen calls: {err}");
                process::exit(2);
            }
        },
        Command::GenEdge {
            spec,
            package,
            message,
        } => {
            match gen_edge::parse_edge_spec(&spec)
                .and_then(|parsed| gen_edge::render_edge_proto(&parsed, &package, &message))
            {
                Ok(proto) => {
                    print!("{proto}");
                    process::exit(0);
                }
                Err(err) => {
                    eprintln!("udb gen edge: {err}");
                    process::exit(2);
                }
            }
        }
        Command::UpgradeStepBack {
            to,
            older_version,
            confirmed,
            dsn,
        } => {
            apply_setting_flags(&args);
            process::exit(upgrade_cli::run_step_back_command(
                to,
                older_version,
                confirmed,
                dsn,
            ));
        }
        Command::UpgradeCanStart { dsn, json } => {
            apply_setting_flags(&args);
            process::exit(upgrade_cli::run_can_start_command(
                &proto_root,
                &namespace,
                &dsn,
                json,
            ));
        }
        Command::Upgrade {
            check,
            from,
            to,
            repo,
            dsn,
        } => {
            process::exit(upgrade_cli::run_upgrade_command(check, from, to, repo, dsn));
        }
        Command::AdminReleaseLock => {
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            let exit_code = runtime.block_on(async {
                let rt = DataBrokerRuntime::from_env().await;
                let Some(pool) = rt.pg_pool_clone() else {
                    eprintln!("release-lock: PostgreSQL not configured");
                    return 1i32;
                };
                use udb::engine::PG_ADVISORY_LOCK_KEY;
                let classid = (PG_ADVISORY_LOCK_KEY >> 32) as i32;
                let objid = (PG_ADVISORY_LOCK_KEY & 0xFFFF_FFFF) as i32;
                match sqlx::query_scalar::<_, Option<bool>>(
                    "SELECT pg_terminate_backend(pid) FROM pg_locks \
                     WHERE locktype = 'advisory' AND classid = $1 AND objid = $2 AND granted = true"
                )
                .bind(classid)
                .bind(objid)
                .fetch_optional(&pool)
                .await {
                    Ok(Some(Some(true))) => {
                        eprintln!("release-lock: terminated backend holding advisory lock {:#x}", PG_ADVISORY_LOCK_KEY);
                        0
                    }
                    Ok(_) => {
                        eprintln!("release-lock: no backend found holding advisory lock {:#x} (already released?)", PG_ADVISORY_LOCK_KEY);
                        0
                    }
                    Err(err) => {
                        eprintln!("release-lock: failed to terminate backend: {err}");
                        1
                    }
                }
            });
            process::exit(exit_code);
        }
        Command::AdminVerifyAudit { limit } => {
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            let exit_code = runtime.block_on(async {
                let rt = DataBrokerRuntime::from_env().await;
                match rt.verify_admin_audit_log_chain(limit).await {
                    Ok(report) => {
                        let passed = report["passed"].as_bool().unwrap_or(false);
                        output_json(&report, "admin audit verification");
                        if passed { 0 } else { 2 }
                    }
                    Err(err) => {
                        eprintln!("admin verify-audit: failed — {err}");
                        1
                    }
                }
            });
            process::exit(exit_code);
        }
        Command::AdminResetDb { confirmed } => {
            if !confirmed {
                eprintln!(
                    "admin reset-db: destructive operation — pass --yes to confirm.\n\
                     This will drop all UDB-managed schemas and ledger tables."
                );
                process::exit(1);
            }

            // Drop all UDB-managed schemas and ledger tables.
            // Reads from pg_namespace directly — works even when the UDB ledger was
            // already dropped (previous partial reset, manual cleanup, etc.).
            // vision_db is a UDB-owned database; all non-system schemas are UDB schemas.
            let reset_sql = admin_reset_sql(
                &env::var("UDB_LEDGER_SCHEMA")
                    .unwrap_or_else(|_| DEFAULT_LEDGER_SCHEMA.to_string()),
            );
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            runtime.block_on(async {
                let rt = DataBrokerRuntime::from_env().await;
                match rt.execute_raw_sql(&reset_sql, "admin reset-db").await {
                    Ok(()) => {
                        eprintln!("admin reset-db: complete — all UDB-managed schemas and ledger tables dropped");
                        process::exit(0);
                    }
                    Err(err) => {
                        eprintln!("admin reset-db: failed — {err}");
                        process::exit(1);
                    }
                }
            });
        }
        Command::PolicyLint => {
            let (result, exit_code) = build_policy_lint_cli_result(load_authz_policies_for_lint());
            if let Some(error) = result.error.as_ref() {
                eprintln!("{error}");
            }
            output_json(&result, "policy lint result");
            process::exit(exit_code);
        }
        Command::FieldMaskPreview => {
            // FieldMaskPreview needs proto parsing — defer to below.
        }
        Command::ManifestExport => {
            // ManifestExport needs proto parsing — defer to below.
        }
        Command::SyncMigrations { .. } => {
            // SyncMigrations needs proto parsing — defer to below.
        }
        Command::PlanSign {
            ref plan,
            ref approver,
            ref role,
            ref reason,
            ref out,
        } => {
            if let Err(err) = plan_sign::run_sign(plan, approver, role, reason, out) {
                eprintln!("plan sign: {err}");
                process::exit(1);
            }
            process::exit(0);
        }
        Command::PlanSeal {
            ref plan,
            ref signatures,
            ref out,
        } => {
            if let Err(err) = plan_sign::run_seal(plan, signatures, out) {
                eprintln!("plan seal: {err}");
                process::exit(1);
            }
            process::exit(0);
        }
        Command::CompatMatrix => {
            output_json(&build_compat_matrix(), "compatibility matrix");
            process::exit(0);
        }
        Command::MessagingBenchFixture {
            ref tenant,
            ref subject,
            ref prefix,
            ref out,
        } => {
            process::exit(messaging_fixture::run(
                tenant,
                subject,
                prefix,
                out.as_deref(),
            ));
        }
        _ => {}
    }

    let (schemas, checksum) = match parse_project_schemas(&proto_root, &namespace) {
        Ok(parsed) => parsed,
        Err(err) => {
            eprintln!("{err}");
            process::exit(1);
        }
    };
    eprintln!("schemas: {}", schemas.len());
    eprintln!("checksum_sha256: {checksum}");

    match command {
        Command::CatalogBootstrap { project, dsn } => {
            if project.trim().is_empty() {
                eprintln!("catalog bootstrap: --project <id> is required");
                process::exit(2);
            }
            // Same merge `serve` performs, so the bootstrapped catalog describes
            // the `udb_*` native tables too — a catalog missing them would be
            // activated and then disagree with the running broker.
            let manifest = effective_manifest(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let manifest_json = serde_json::to_vec(&manifest)
                .unwrap_or_else(|err| fatal_json("failed to serialize catalog manifest", err));
            let exit_code = with_catalog_runtime(
                "catalog bootstrap",
                dsn.as_deref(),
                |rt| async move {
                    // An existing ACTIVE catalog is never replaced here: when it
                    // was built from other protos, the change goes through the
                    // reviewed transition, and saying "done" would hide that.
                    match rt.active_project_catalog_schema_checksum(&project).await {
                        Ok(Some((catalog_id, active_checksum)))
                            if active_checksum == manifest.checksum_sha256 =>
                        {
                            match rt.active_project_catalog_serves(&project, &manifest).await {
                                Ok(true) => {}
                                Ok(false) => {
                                    eprintln!(
                                        "catalog bootstrap: project '{project}' already has an ACTIVE \
                                         catalog ({catalog_id}) with the same tables, but your protos change \
                                         names, topics, scopes or privacy marks; bootstrap never replaces it. \
                                         Next: udb catalog stage --project {project}, then udb catalog activate \
                                         --project {project} --catalog-id <id> (or `udb up`, which does both)."
                                    );
                                    return 3;
                                }
                                Err(err) => {
                                    eprintln!("catalog bootstrap: {err}");
                                    return 1;
                                }
                            }
                            eprintln!(
                                "catalog bootstrap: project '{project}' unchanged; its ACTIVE catalog \
                                 ({catalog_id}) matches your protos."
                            );
                            return 0;
                        }
                        Ok(Some((catalog_id, _))) => {
                            let tenant = env::var("UDB_TENANT_ID")
                                .ok()
                                .filter(|value| !value.trim().is_empty())
                                .unwrap_or_else(|| "<tenant-uuid>".to_string());
                            eprintln!(
                                "catalog bootstrap: project '{project}' already has an ACTIVE catalog \
                                 ({catalog_id}), but it differs from your protos; bootstrap never replaces \
                                 it. Next: udb catalog transition status --project {project} --tenant {tenant} \
                                 (or `udb up --project {project} --tenant {tenant}`, which drives the \
                                 reviewed transition). Needs: UDB_AUTH_TOKEN and UDB_GRPC_TARGET."
                            );
                            return 3;
                        }
                        Ok(None) => {}
                        Err(err) => {
                            eprintln!("catalog bootstrap: {err}");
                            return 1;
                        }
                    }
                    match rt
                        .bootstrap_project_catalog(
                            &project,
                            &manifest_json,
                            "bootstrap catalog for an upgraded deployment",
                            "udb-cli",
                        )
                        .await
                    {
                        Ok(catalog_id) => {
                            eprintln!(
                                "catalog bootstrap: project '{project}' now has an ACTIVE catalog ({catalog_id}). \
                                 Services authenticating under this project can serve. Safe to re-run."
                            );
                            0
                        }
                        Err(err) => {
                            eprintln!("catalog bootstrap: {err}");
                            1
                        }
                    }
                },
            );
            process::exit(exit_code);
        }
        Command::CatalogStage {
            project,
            dsn,
            idempotency_key,
        } => {
            if project.trim().is_empty() {
                eprintln!("catalog stage: --project <id> is required");
                process::exit(2);
            }
            let manifest = effective_manifest(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let manifest_json = serde_json::to_vec(&manifest)
                .unwrap_or_else(|err| fatal_json("failed to serialize catalog manifest", err));
            let exit_code = with_catalog_runtime(
                "catalog stage",
                dsn.as_deref(),
                |rt| async move {
                    match rt
                        .stage_project_catalog_with_idempotency_key(
                            &project,
                            &manifest_json,
                            "udb catalog stage",
                            "udb-cli",
                            idempotency_key.as_deref(),
                        )
                        .await
                    {
                        Ok((catalog_id, version, replayed)) => {
                            // The stage is done; failing to describe it is only said.
                            let operation_counts = match rt
                                .diff_project_catalog(&project, &catalog_id, None)
                                .await
                            {
                                Ok(mut diff) => diff["operation_counts"].take(),
                                Err(err) => {
                                    eprintln!(
                                        "catalog stage: could not count what {catalog_id} changes: {}",
                                        err.message()
                                    );
                                    serde_json::Value::Null
                                }
                            };
                            println!(
                                "{}",
                                serde_json::json!({
                                    "project": project,
                                    "catalog_id": catalog_id,
                                    "version": version,
                                    "replayed": replayed,
                                    "operation_counts": operation_counts,
                                })
                            );
                            eprintln!(
                                "catalog stage: staged {catalog_id} ({version}) for project '{project}'. \
                             Activate it with `udb catalog activate --project {project} --catalog-id {catalog_id}`."
                            );
                            0
                        }
                        Err(err) => {
                            eprintln!("catalog stage: {err}");
                            1
                        }
                    }
                },
            );
            process::exit(exit_code);
        }
        Command::Catalog => output_json(&ProtoCatalog { schemas }, "catalog"),
        Command::Dsn => {
            let catalog = generate_unified_dsn_catalog(&schemas, &DsnGenerationConfig::default())
                .unwrap_or_else(|err| fatal_json("failed to build DSN catalog", err));
            output_json(&catalog, "DSN catalog");
        }
        Command::Sql => {
            let artifacts = generate_bootstrap_sql(&schemas, &SqlGenerationConfig::default())
                .unwrap_or_else(|err| fatal_json("failed to generate SQL artifacts", err));
            output_json(&artifacts, "SQL artifacts");
        }
        // Batched, idempotent rewrite of persisted enum values in a text column
        // to one stored form: the full proto value name (the default; what the
        // SDKs write and the generated CHECK allows when the column's enum_values
        // list full names), or with `--to short` the value without the enum's
        // common prefix. Dry-run prints the
        // per-form histogram; apply rewrites via ctid-batched UPDATEs so it is
        // resumable and safe to re-run (a re-run matches 0 rows).
        Command::MigrateEnumTokens {
            entity,
            column,
            dry_run,
            batch,
            to_short,
        } => {
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let table = manifest
                .tables
                .iter()
                .find(|t| {
                    t.message_name == entity
                        || format!("{}.{}", t.proto_package, t.message_name) == entity
                })
                .unwrap_or_else(|| {
                    eprintln!("migrate-enum-tokens: unknown entity '{entity}'");
                    process::exit(2);
                });
            let col = table
                .columns
                .iter()
                .find(|c| c.column_name == column || c.field_name == column)
                .unwrap_or_else(|| {
                    eprintln!("migrate-enum-tokens: unknown column '{column}' on {entity}");
                    process::exit(2);
                });
            if col.enum_values.is_empty() {
                eprintln!(
                    "migrate-enum-tokens: column '{}' has no enum tokens in the manifest",
                    col.column_name
                );
                process::exit(2);
            }
            let prefix = sdk_gen::enum_common_prefix(&col.enum_values);
            // (from, to) for every declared value whose two forms differ: a value
            // without the common prefix has one form and nothing to rewrite.
            let pairs: Vec<(String, String)> = col
                .enum_values
                .iter()
                .filter_map(|full| {
                    let short = full.strip_prefix(&prefix).unwrap_or(full).to_string();
                    if short == *full {
                        None
                    } else if to_short {
                        Some((full.clone(), short))
                    } else {
                        Some((short, full.clone()))
                    }
                })
                .collect();
            let target = if to_short {
                "short tokens"
            } else {
                "full names"
            };
            let relation = format!("\"{}\".\"{}\"", table.schema, table.table);
            let column_ident = format!("\"{}\"", col.column_name);
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            let exit_code = runtime.block_on(async {
                let rt = udb::runtime::DataBrokerRuntime::from_env().await;
                let Some(pool) = rt.pg_pool_clone() else {
                    eprintln!("migrate-enum-tokens: PostgreSQL not configured");
                    return 1i32;
                };
                // Histogram first, in both modes: operators see exactly what
                // conventions live in the data before anything rewrites.
                let hist_sql = format!(
                    "SELECT {column_ident}::text, COUNT(*) FROM {relation} \
                     WHERE {column_ident} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC"
                );
                let rows: Vec<(String, i64)> =
                    match sqlx::query_as(&hist_sql).fetch_all(&pool).await {
                        Ok(rows) => rows,
                        Err(err) => {
                            eprintln!("migrate-enum-tokens: histogram query failed: {err}");
                            return 1;
                        }
                    };
                let sources: std::collections::BTreeSet<&str> =
                    pairs.iter().map(|(from, _)| from.as_str()).collect();
                let targets: std::collections::BTreeSet<&str> =
                    pairs.iter().map(|(_, to)| to.as_str()).collect();
                let mut to_rewrite = 0i64;
                for (value, count) in &rows {
                    let class = if sources.contains(value.as_str()) {
                        to_rewrite += count;
                        "will rewrite"
                    } else if targets.contains(value.as_str())
                        || col.enum_values.iter().any(|declared| declared == value)
                    {
                        "target"
                    } else {
                        "UNKNOWN (left untouched — review manually)"
                    };
                    println!("{count:>10}  {value}  [{class}]");
                }
                if dry_run {
                    println!(
                        "dry-run: {to_rewrite} row(s) would be rewritten to {target} \
                         in {relation}.{column_ident}"
                    );
                    return 0;
                }
                let mut rewritten = 0i64;
                for (from, to) in &pairs {
                    loop {
                        let update_sql = format!(
                            "UPDATE {relation} SET {column_ident} = $1 \
                             WHERE ctid IN (SELECT ctid FROM {relation} \
                             WHERE {column_ident} = $2 LIMIT {batch})"
                        );
                        match sqlx::query(&update_sql)
                            .bind(to)
                            .bind(from)
                            .execute(&pool)
                            .await
                        {
                            Ok(result) => {
                                let n = result.rows_affected() as i64;
                                rewritten += n;
                                if n < batch {
                                    break;
                                }
                                println!("… {rewritten} rewritten so far ({from} -> {to})");
                            }
                            Err(err) => {
                                eprintln!(
                                    "migrate-enum-tokens: batch update failed for {from}: {err} \
                                     (safe to re-run; completed batches are durable)"
                                );
                                return 1;
                            }
                        }
                    }
                }
                println!(
                    "migrate-enum-tokens: {rewritten} row(s) rewritten to {target} in \
                     {relation}.{column_ident}; re-run with --dry-run to verify convergence"
                );
                0
            });
            process::exit(exit_code);
        }
        Command::Plan => {
            // Load prior manifest from --prior <path> or UDB_PRIOR_MANIFEST_PATH,
            // mirroring the Drift handler. Hardcoding None always emitted a
            // full-create diff, contradicting the documented --prior behaviour.
            let applied = AppliedSchema::from_args(&args);
            let prior = match &applied {
                Some(applied) => applied.manifest.clone(),
                None => load_prior_manifest_from_args(&args),
            };
            // Merge the embedded native `udb_*` schemas exactly as `serve` does
            // before it diffs/stores its manifest — otherwise the plan's "new"
            // manifest omits them and emits spurious DropTable/DropStore ops that
            // can never hash-match the serve-side diff (and thus the approval gate).
            let (_, effective_schemas) = udb::runtime::native_catalog::merge_native(
                &CatalogManifest::from_schemas(&schemas)
                    .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err)),
                &schemas,
            );
            let plan = build_migration_plan(
                prior.as_ref(),
                &effective_schemas,
                &MigrationPlanConfig::default(),
            )
            .unwrap_or_else(|err| fatal_json("failed to build migration plan", err));

            warn_new_entities_without_role_grants(&args, &plan);
            let rows = applied
                .as_ref()
                .map(|applied| applied.check_rows(&plan.manifest, &plan.changes));
            let rows_refuse = rows.as_ref().is_some_and(|rows| !rows.problems.is_empty());

            // `--emit-approval-plan <path>`: write the EXACT `ExportedPlan` that
            // `serve`'s approval gate consumes — built with `build_exported_plan`
            // over the SAME canonical change set, so it carries serve's
            // `operations_hash` (not the divergent MigrationPlan hash) and `blocked`
            // as an array (not the boolean `MigrationPlan.blocked`). The file is
            // accepted as-is; without it, approving a migration required a
            // deliberate failed startup to read serve's expected hash from the error.
            if let Some(out_path) = args
                .windows(2)
                .find(|w| w[0] == "--emit-approval-plan")
                .map(|w| w[1].clone())
            {
                if rows_refuse {
                    eprintln!("no approval plan written: the change cannot be applied yet");
                    process::exit(1);
                }
                let exported =
                    udb::control::plan_approval::build_exported_plan(&plan.manifest, &plan.changes);
                let json = serde_json::to_string_pretty(&exported)
                    .unwrap_or_else(|err| fatal_json("failed to serialize approval plan", err));
                if let Err(err) = std::fs::write(&out_path, format!("{json}\n")) {
                    eprintln!("failed to write approval plan to {out_path}: {err}");
                    process::exit(1);
                }
                eprintln!(
                    "wrote approval plan to {out_path} ({} auto, {} blocked op(s)) — \
                     point migration.require_approval_plan at it; with an approval signing key configured, \
                     run `udb plan sign` and `udb plan seal` on it first",
                    exported.auto_count, exported.blocked_count
                );
                process::exit(0);
            }

            output_json_with_rows(&plan, rows.as_ref(), "migration plan");
            if rows_refuse {
                process::exit(1);
            }
        }
        Command::Lint => {
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let mut report = lint_catalog(&manifest);
            // The manifest cannot show a message the parser dropped because
            // another one already declares its table.
            if let Ok(parsed) = parse_directory_report(&proto_root, &ParserConfig::new(&namespace))
            {
                udb::generation::lint::add_parser_findings(&mut report, &parsed.diagnostics);
            }
            // A proto tree with no entity has none to report.
            if let Ok(entities) = udb::runtime::sdk_manifest::entity_manifest_from_proto_dir(
                std::path::Path::new(&proto_root),
            ) {
                udb::generation::lint::add_enum_go_package_findings(&mut report, &entities);
            }
            let exit_code = if report.passed { 0 } else { 1 };
            // Style hint (raw-source pass): the manifest lint runs on the
            // compiled descriptor and cannot see physical line layout. Dense
            // field annotations that pack multiple aggregate options (e.g.
            // (…column) and (…storage)) on a single line are accepted by UDB +
            // buf but commonly misparsed by editor protobuf language servers.
            // Surface a non-fatal formatting hint with file:line.
            // Entity/policy coverage: a newly added entity has no ABAC rule, and
            // the first access is a runtime denial. Nothing between "added the
            // entity" and "someone tried to use it" says so, even though both
            // halves are known here. Only runs when a policy file is configured;
            // `udb policy lint` remains the policy-only entry point.
            if let Ok(policies) = load_authz_policies_for_lint() {
                for finding in policy_coverage(&policies, &manifest, &proto_root, &[]) {
                    eprintln!("lint[{}] {}", finding.category, finding.message);
                }
            }
            let mut dense_hints = Vec::new();
            scan_dense_aggregate_annotations(&proto_root, &mut dense_hints);
            // Copies of UDB's own protos (`udb proto export`) are not the reader's to
            // change.
            let own = std::path::Path::new(&proto_root).join("udb").join("core");
            let own = own.display().to_string();
            for hint in dense_hints.iter().filter(|hint| !hint.starts_with(&own)) {
                eprintln!("lint[style] {hint}");
            }
            let use_human = args.iter().any(|a| a == "--human")
                || env::var("UDB_LINT_HUMAN")
                    .map(|v| v == "1" || v == "true")
                    .unwrap_or(false);
            if use_human {
                print_lint_human(&report);
            } else {
                if !report.passed {
                    eprintln!(
                        "lint: {} error(s), {} warning(s) — migration blocked",
                        report.error_count, report.warning_count
                    );
                } else {
                    eprintln!(
                        "lint: passed ({} tables, {} stores, {} warning(s))",
                        report.table_count, report.store_count, report.warning_count
                    );
                }
                output_json(&report, "lint report");
            }
            process::exit(exit_code);
        }
        Command::Check {
            policies,
            code,
            identities,
            identity,
            purpose,
            role,
            subject,
            service_roles,
            methods,
            tables,
        } => {
            // The declared accounts' roles are service roles too.
            let mut service_roles = service_roles;
            if !identities.trim().is_empty() {
                service_roles.extend(ops_cli::declared_service_roles(&identities).unwrap_or_else(
                    |err| {
                        eprintln!("check --identities: {err}");
                        std::process::exit(1);
                    },
                ));
            }
            let manifest = effective_manifest(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let catalog = lint_catalog(&manifest);
            // Policies: --policies <json|yaml>, else UDB_ABAC_POLICY_FILE when set;
            // without either the policy sections are skipped, not failed.
            let loaded = if !policies.trim().is_empty() {
                Some(ops_cli::load_policy_file(policies.trim()))
            } else if env::var("UDB_ABAC_POLICY_FILE")
                .map(|value| !value.trim().is_empty())
                .unwrap_or(false)
            {
                Some(load_authz_policies_for_lint())
            } else {
                None
            };
            let mut passed = catalog.passed;
            let mut policy_section = serde_json::Value::Null;
            let mut coverage_section = serde_json::Value::Null;
            let loaded_policies: Option<Vec<AuthzPolicy>> = loaded
                .as_ref()
                .and_then(|result| result.as_ref().ok().cloned());
            // C2: every Go call is checked against the declared grant and its
            // effective request purpose, using the runtime's policy predicates.
            let mut code_section = serde_json::Value::Null;
            if !code.trim().is_empty() {
                let principal =
                    ops_cli::code_scan_principal(&identities, &identity, &role, &subject)
                        .unwrap_or_else(|err| {
                            eprintln!("check --code: {err}");
                            std::process::exit(1);
                        });
                let sites = code_scan::scan_go_tree(std::path::Path::new(code.trim()))
                    .unwrap_or_else(|err| {
                        eprintln!("check --code: {err}");
                        std::process::exit(1);
                    });
                let mut ungranted = Vec::new();
                for site in &sites {
                    let candidates: Vec<_> = manifest
                        .tables
                        .iter()
                        .filter(|table| table.message_name == site.entity)
                        .collect();
                    let table = (candidates.len() == 1).then(|| candidates[0]);
                    let message_type = table
                        .map(|table| table.message_fqn())
                        .unwrap_or_else(|| site.entity.clone());
                    let effective_purpose = site
                        .purpose
                        .as_deref()
                        .or_else(|| (!purpose.trim().is_empty()).then_some(purpose.trim()));
                    let allowed = table.is_some()
                        && !site.purpose_dynamic
                        && loaded_policies.as_ref().is_some_and(|policies| {
                            udb::runtime::authz::policies_allow_statically(
                                policies,
                                &principal,
                                &udb::runtime::authz::ResourceRef::message(&message_type),
                                &site.action,
                                effective_purpose,
                            )
                        });
                    if !allowed {
                        ungranted.push(serde_json::json!({
                            "file": site.file,
                            "line": site.line,
                            "method": site.method,
                            "action": site.action,
                            "message_type": message_type,
                            "identity": principal.service_identity,
                            "purpose": effective_purpose,
                            "reason": if table.is_none() { "entity_not_resolved_uniquely" } else if site.purpose_dynamic { "dynamic_request_purpose" } else { "no_static_grant" },
                        }));
                    }
                }
                if loaded_policies.is_none() {
                    eprintln!(
                        "check --code: no policies loaded (--policies or UDB_ABAC_POLICY_FILE); every call site is reported"
                    );
                }
                passed &= ungranted.is_empty();
                code_section = serde_json::json!({
                    "role": role,
                    "subject": subject,
                    "identity": principal.service_identity,
                    "account": principal.principal_id,
                    "tenant": principal.tenant_id,
                    "project": principal.project_id,
                    "scopes": principal.scopes,
                    "purpose": purpose,
                    "call_sites": sites.len(),
                    "ungranted": ungranted,
                });
            }
            let mut rights_section = serde_json::Value::Null;
            if !methods.is_empty() || !tables.is_empty() {
                let account = ops_cli::code_scan_principal(&identities, &identity, &role, &subject)
                    .unwrap_or_else(|err| {
                        eprintln!("check: {}", err.replace("--code", "--method and --table"));
                        process::exit(1);
                    });
                let messages: Vec<String> = manifest
                    .tables
                    .iter()
                    .map(|table| table.message_fqn())
                    .collect();
                let needs = rights_check::check(
                    &methods,
                    &tables,
                    &messages,
                    loaded_policies.as_deref().unwrap_or_default(),
                    &account,
                    &purpose,
                );
                passed &= rights_check::all_allowed(&needs);
                rights_section = serde_json::to_value(&needs).unwrap_or_default();
            }
            if let Some(loaded) = loaded {
                let coverage = loaded.as_ref().ok().map(|policies| {
                    policy_coverage(policies, &manifest, &proto_root, &service_roles)
                });
                let (result, _) = build_policy_lint_cli_result(loaded);
                passed &= result.passed;
                policy_section = serde_json::to_value(&result).unwrap_or_default();
                if let Some(coverage) = coverage {
                    passed &= !coverage.iter().any(|finding| finding.severity == "error");
                    coverage_section = serde_json::to_value(&coverage).unwrap_or_default();
                }
            }
            eprintln!(
                "check: {} ({} catalog error(s), {} warning(s){})",
                if passed { "passed" } else { "FAILED" },
                catalog.error_count,
                catalog.warning_count,
                if policy_section.is_null() {
                    "; no policy file, policy checks skipped"
                } else {
                    ""
                }
            );
            output_json(
                &serde_json::json!({
                    "passed": passed,
                    "catalog": catalog,
                    "policy": policy_section,
                    "coverage": coverage_section,
                    "code": code_section,
                    "rights": rights_section,
                }),
                "check report",
            );
            process::exit(if passed { 0 } else { 1 });
        }
        Command::Verify { live, dsn, json } => {
            if !live {
                eprintln!(
                    "udb verify currently supports only --live.\n\
                     For an offline proto-vs-prior-manifest comparison use `udb drift --prior <manifest>`."
                );
                process::exit(2);
            }
            // Same merge `serve` and `drift` do: without the embedded native
            // schemas the CLI manifest omits the `udb_*` tables and would report
            // them all as missing.
            let manifest = effective_manifest(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            if let Some(dsn) = dsn.as_deref().filter(|value| !value.trim().is_empty()) {
                #[allow(unused_unsafe)]
                unsafe {
                    env::set_var("UDB_PG_DSN", dsn);
                }
            }
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            let exit_code = runtime.block_on(async {
                let rt = DataBrokerRuntime::from_env().await;
                if rt.pg_pool_clone().is_none() {
                    eprintln!(
                        "verify --live: PostgreSQL is not configured. Pass --dsn <dsn> or set UDB_PG_DSN."
                    );
                    return 1i32;
                }
                // Read-only: this is exactly the comparison startup performs, run
                // BEFORE any apply, so the findings that would fail a boot are
                // visible while the database is still untouched.
                let mut drift = match rt.verify_postgres_manifest_drift(&manifest).await {
                    Ok(drift) => drift,
                    Err(err) => {
                        eprintln!("verify --live: could not read the live schema: {err}");
                        return 1i32;
                    }
                };
                let check_findings = match rt.verify_postgres_check_rules(&manifest).await {
                    Ok(findings) => findings,
                    Err(err) => {
                        eprintln!("verify --live: could not compare CHECK rules: {err}");
                        return 1i32;
                    }
                };
                // A rule the database holds but the protos never declared is reported,
                // and does not fail the run: it may be the operator's own.
                let undeclared_checks: Vec<_> = check_findings
                    .iter()
                    .filter(|finding| finding.kind == "check_undeclared")
                    .cloned()
                    .collect();
                drift.extend(
                    check_findings
                        .into_iter()
                        .filter(|finding| finding.kind != "check_undeclared"),
                );
                // Delivery health: outbox backlog, durable-consumer lag against
                // the journal, projection queue age.
                let delivery = match rt
                    .delivery_health(udb::runtime::DeliveryThresholds::default())
                    .await
                {
                    Ok(checks) => checks,
                    Err(err) => {
                        eprintln!("verify --live: could not read delivery health: {err}");
                        return 1i32;
                    }
                };
                let delivery_failed = delivery.iter().filter(|check| !check.passed).count();
                if !json {
                    for finding in &undeclared_checks {
                        eprintln!("verify --live: [{}] {}", finding.kind, finding.message);
                    }
                }
                if json {
                    #[derive(Serialize)]
                    struct Finding<'a> {
                        kind: &'a str,
                        schema: &'a str,
                        table: &'a str,
                        column: &'a str,
                        message: &'a str,
                    }
                    let findings: Vec<Finding<'_>> = drift
                        .iter()
                        .map(|d| Finding {
                            kind: &d.kind,
                            schema: &d.schema,
                            table: &d.table,
                            column: &d.column,
                            message: &d.message,
                        })
                        .collect();
                    println!(
                        "{}",
                        serde_json::json!({
                            "verified_tables": manifest.tables.len(),
                            "finding_count": findings.len(),
                            "findings": findings,
                            "undeclared_checks": undeclared_checks
                                .iter()
                                .map(|finding| finding.message.as_str())
                                .collect::<Vec<_>>(),
                            "delivery": delivery,
                            "delivery_failed": delivery_failed,
                        })
                    );
                } else if drift.is_empty() {
                    eprintln!(
                        "verify --live: OK — {} manifest table(s) match the live schema.",
                        manifest.tables.len()
                    );
                } else {
                    eprintln!(
                        "verify --live: {} finding(s) across {} manifest table(s):",
                        drift.len(),
                        manifest.tables.len()
                    );
                    for finding in &drift {
                        eprintln!("  [{}] {}", finding.kind, finding.message);
                    }
                    eprintln!(
                        "\nThese are what a startup verification would fail on. Reconcile the proto or the \
                         database before applying, or set UDB_MIGRATION_EMERGENCY_AUTO_ALTER=true to let \
                         startup feed them to the repair planner."
                    );
                }
                if !json {
                    for check in &delivery {
                        eprintln!(
                            "verify --live: [{}] {}: {}",
                            if check.passed { "ok" } else { "FAIL" },
                            check.check,
                            check.detail
                        );
                    }
                }
                if drift.is_empty() && delivery_failed == 0 {
                    0
                } else {
                    1
                }
            });
            process::exit(exit_code);
        }
        Command::Drift => {
            // Merge embedded native schemas so the drift diff matches serve's
            // (same reason as `plan`): the CLI's own manifest must include the
            // `udb_*` tables the ledger manifest carries.
            let manifest = effective_manifest(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            // Load prior manifest from --prior <path> or UDB_PRIOR_MANIFEST_PATH.
            let applied = AppliedSchema::from_args(&args);
            let prior = match &applied {
                Some(applied) => applied.manifest.clone(),
                None => load_prior_manifest_from_args(&args),
            };
            let report = build_drift_report(prior.as_ref(), &manifest);
            let rows = applied.as_ref().map(|applied| {
                let changes = udb::migration::plan::canonical_change_set(prior.as_ref(), &manifest);
                applied.check_rows(&manifest, &changes)
            });
            let rows_refuse = rows.as_ref().is_some_and(|rows| !rows.problems.is_empty());
            let exit_code = if report.blocked_count > 0 || rows_refuse {
                1
            } else {
                0
            };
            if prior.is_some() {
                eprintln!(
                    "drift (with prior manifest): {} auto-safe, {} requires-review, {} blocked",
                    report.auto_safe_count, report.requires_review_count, report.blocked_count
                );
            } else if report.blocked_count > 0 {
                eprintln!(
                    "drift: {} blocked operation(s) — migration cannot proceed automatically",
                    report.blocked_count
                );
            } else {
                eprintln!(
                    "drift: {} auto-safe, {} requires-review, {} blocked",
                    report.auto_safe_count, report.requires_review_count, report.blocked_count
                );
            }
            output_json_with_rows(&report, rows.as_ref(), "drift report");
            process::exit(exit_code);
        }
        Command::Serve => {
            apply_setting_flags(&args);
            install_serve_panic_hook();
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let addr = serve_addr.parse().unwrap_or_else(|err| {
                eprintln!("invalid serve address '{serve_addr}': {err}");
                process::exit(1);
            });
            // NOT "listening" yet: the gRPC socket binds only at the END of
            // serve() (after the full startup lifecycle, ~minutes against a remote
            // DB). Claiming "listening" here made port probes + clients treat the
            // broker as up ~2 min early and crash-loop. The
            // truthful "ready" line is logged by serve() once bootstrap completes.
            eprintln!("udb DataBroker starting (bootstrapping; gRPC {addr} not yet accepting)");
            let stack_size = serve_thread_stack_size();
            let serve_thread = std::thread::Builder::new()
                .name("udb-serve".to_string())
                .stack_size(stack_size)
                .spawn(move || {
                    let runtime = tokio::runtime::Builder::new_multi_thread()
                        .enable_all()
                        .thread_name("udb-runtime")
                        .thread_stack_size(stack_size)
                        .build()
                        .map_err(|err| format!("failed to create tokio runtime: {err}"))?;
                    runtime
                        .block_on(serve(manifest, schemas, addr))
                        .map_err(|err| format!("udb DataBroker stopped with error: {err}"))
                })
                .unwrap_or_else(|err| {
                    eprintln!("failed to spawn serve thread: {err}");
                    process::exit(1);
                });
            match serve_thread.join() {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    eprintln!("{err}");
                    process::exit(serve_exit_code(&err));
                }
                Err(_) => {
                    eprintln!("udb DataBroker serve thread panicked");
                    process::exit(1);
                }
            }
        }
        Command::AdminForceSync => {
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            eprintln!(
                "force-sync: manifest built ({} tables, {} stores)",
                manifest.tables.len(),
                manifest.stores.len()
            );
            let multi_pg = MultiPgConfig::from_env();
            let active = multi_pg.active();
            if active.is_empty() {
                eprintln!("force-sync: no active PostgreSQL instances configured");
                process::exit(1);
            }
            eprintln!(
                "force-sync: {} instance(s): {}",
                active.len(),
                multi_pg.active_summary()
            );
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            let mut all_ok = true;
            for instance in &active {
                run_force_sync_for_instance(instance, &manifest, &schemas, &runtime, &mut all_ok);
            }
            if !all_ok {
                process::exit(1);
            }
        }
        // GAP 8: Dry-run — generate SQL plan, print it, exit without executing anything.
        Command::AdminDryRun => {
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let multi_pg = MultiPgConfig::from_env();
            let active = multi_pg.active();
            if active.is_empty() {
                eprintln!("dry-run: no active PostgreSQL instances configured");
                process::exit(1);
            }
            eprintln!(
                "dry-run: {} instance(s): {}",
                active.len(),
                multi_pg.active_summary()
            );
            let runtime = tokio::runtime::Runtime::new().unwrap_or_else(|err| {
                eprintln!("failed to create tokio runtime: {err}");
                process::exit(1);
            });
            let mut all_ok = true;
            for instance in &active {
                run_dry_run_for_instance(instance, &manifest, &schemas, &runtime, &mut all_ok);
            }
            if !all_ok {
                process::exit(1);
            }
        }
        Command::Requirements { json } => {
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let env_set = |keys: &[&'static str]| {
                keys.iter()
                    .any(|k| env::var(k).map(|v| !v.trim().is_empty()).unwrap_or(false))
            };

            #[derive(Serialize)]
            struct RequirementStatus {
                backend: String,
                resource_kind: String,
                resource_name: String,
                owner: String,
                env_keys: Vec<String>,
                configured: bool,
                fatal: bool,
                suggested_fix: String,
            }

            let mut rows: Vec<RequirementStatus> = Vec::new();
            // Postgres is the mandatory base for every UDB broker.
            let pg_keys = ["UDB_PG_DSN", "DATABASE_URL"];
            let pg_configured = env_set(&pg_keys);
            rows.push(RequirementStatus {
                backend: "postgres".to_string(),
                resource_kind: "primary".to_string(),
                resource_name: "(all relational tables)".to_string(),
                owner: "*".to_string(),
                env_keys: pg_keys.iter().map(|s| s.to_string()).collect(),
                configured: pg_configured,
                fatal: true,
                suggested_fix: if pg_configured {
                    String::new()
                } else {
                    "set UDB_PG_DSN (or DATABASE_URL) to a direct/session Postgres endpoint"
                        .to_string()
                },
            });

            // Native StorageService bucket contract: `requirements` used to
            // validate only MANIFEST-declared buckets, so the storage service's
            // own default bucket could be missing while everything reported OK —
            // RegisterUpload then succeeded and the presigned PUT 404'd. Surface
            // the exact bucket the service will presign against.
            {
                let (object_backend, object_bucket) =
                    udb::runtime::service::storage_service_object_contract();
                let bucket_env_set = env_set(&["UDB_STORAGE_BUCKET"]);
                rows.push(RequirementStatus {
                    backend: object_backend.clone(),
                    resource_kind: "bucket (native StorageService)".to_string(),
                    resource_name: object_bucket.clone(),
                    owner: "native:storage".to_string(),
                    env_keys: vec![
                        "UDB_STORAGE_BUCKET".to_string(),
                        "UDB_STORAGE_OBJECT_BACKEND".to_string(),
                    ],
                    configured: bucket_env_set,
                    fatal: false,
                    suggested_fix: format!(
                        "ensure bucket '{object_bucket}' exists in the {object_backend} \
                         object store before uploads (presigned PUTs 404 otherwise){}",
                        if bucket_env_set {
                            ""
                        } else {
                            "; this is the built-in default — set UDB_STORAGE_BUCKET to override"
                        }
                    ),
                });
            }

            let mut unmet_fatal = if pg_configured { 0 } else { 1 };
            for r in udb::required_backends(&manifest) {
                let configured = env_set(&r.env_keys);
                if r.fatal && !configured {
                    unmet_fatal += 1;
                }
                let suggested_fix = if configured {
                    String::new()
                } else if r.env_keys.is_empty() {
                    format!("configure the {} backend", r.backend)
                } else {
                    format!("set {}", r.env_keys.join(" (or "))
                };
                rows.push(RequirementStatus {
                    backend: r.backend,
                    resource_kind: r.resource_kind,
                    resource_name: r.resource_name,
                    owner: r.owner,
                    env_keys: r.env_keys.iter().map(|s| s.to_string()).collect(),
                    configured,
                    fatal: r.fatal,
                    suggested_fix,
                });
            }

            if json {
                output_json(&rows, "requirements");
            } else {
                eprintln!(
                    "UDB runtime backend contract ({} requirement(s)):",
                    rows.len()
                );
                for row in &rows {
                    let status = if row.configured {
                        "OK"
                    } else if row.fatal {
                        "MISSING (fatal)"
                    } else {
                        "missing (degraded)"
                    };
                    eprintln!(
                        "  [{status}] {backend} {kind} '{name}' (owner {owner}) — env: {env}{fix}",
                        backend = row.backend,
                        kind = row.resource_kind,
                        name = row.resource_name,
                        owner = row.owner,
                        env = if row.env_keys.is_empty() {
                            "(none)".to_string()
                        } else {
                            row.env_keys.join(", ")
                        },
                        fix = if row.suggested_fix.is_empty() {
                            String::new()
                        } else {
                            format!(" — fix: {}", row.suggested_fix)
                        },
                    );
                }
                if unmet_fatal > 0 {
                    eprintln!(
                        "{unmet_fatal} required backend(s) are not configured — `udb serve` will fail until they are set"
                    );
                }
            }
            process::exit(if unmet_fatal > 0 { 1 } else { 0 });
        }
        Command::TrackerDdl
        | Command::InvalidUsage { .. }
        | Command::SystemDdl
        | Command::StatusSchema
        | Command::FsmStates
        | Command::ConfigSkeleton
        | Command::Doctor { .. }
        | Command::HealthCheck
        | Command::InitProject
        | Command::Init(_)
        | Command::Dev { .. }
        | Command::CatalogActivate { .. }
        | Command::CatalogRollback { .. }
        | Command::CatalogDiff { .. }
        | Command::CatalogStatus { .. }
        | Command::CatalogShowPlan { .. }
        | Command::CatalogRestoreReceipts { .. }
        | Command::CatalogRebindTarget { .. }
        | Command::CatalogTransition(_)
        | Command::Auth(_)
        | Command::Authz(_)
        | Command::Compliance(_)
        | Command::Ops(_)
        | Command::Cleanup(_)
        | Command::SelfUpdate(_)
        | Command::GenCalls(_)
        | Command::GenEdge { .. }
        | Command::Upgrade { .. }
        | Command::UpgradeStepBack { .. }
        | Command::UpgradeCanStart { .. }
        | Command::AdminReleaseLock
        | Command::AdminVerifyAudit { .. }
        | Command::AdminResetDb { .. }
        | Command::PolicyLint
        | Command::ProtoExport { .. }
        | Command::ProtoFmt { .. }
        | Command::Sdk { .. }
        | Command::Orm { .. }
        | Command::Native { .. }
        | Command::AppInit { .. }
        | Command::CompatMatrix
        | Command::PlanSign { .. }
        | Command::PlanSeal { .. }
        | Command::MessagingBenchFixture { .. }
        | Command::Env { .. }
        | Command::EnvFill { .. } => {
            // Already handled before proto parsing above; unreachable.
        }
        Command::Explain => {
            let message_type = schemas
                .first()
                .map(|s| s.message_name.as_str())
                .unwrap_or("(none)");
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            #[derive(Serialize)]
            struct ExplainReport<'a> {
                message_type: &'a str,
                table_count: usize,
                store_count: usize,
                tables: Vec<serde_json::Value>,
            }
            let tables: Vec<serde_json::Value> = manifest
                .tables
                .iter()
                .map(|t| {
                    serde_json::json!({
                        "schema": t.schema,
                        "table": t.table,
                        "message_type": t.message_name,
                        "columns": t.columns.iter().map(|c| serde_json::json!({
                            "name": c.column_name,
                            "type": c.sql_type,
                            "pii": c.security.is_pii,
                        })).collect::<Vec<_>>(),
                    })
                })
                .collect();
            let report = ExplainReport {
                message_type,
                table_count: manifest.tables.len(),
                store_count: manifest.stores.len(),
                tables,
            };
            output_json(&report, "explain report");
        }
        Command::ManifestExport => {
            // Export the SAME effective manifest serve stores in the ledger
            // (app schemas + embedded native `udb_*` schemas). A ledger-shaped
            // export is what feeds `udb plan --prior` and the approval workflow;
            // an app-only export diverges and produces phantom DropTable ops.
            let manifest = effective_manifest(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let path = env::var("UDB_MANIFEST_EXPORT_PATH")
                .unwrap_or_else(|_| "udb_catalog_manifest.json".to_string());
            let json = serde_json::to_string_pretty(&manifest)
                .unwrap_or_else(|err| fatal_json("failed to serialize manifest", err));
            // `-` streams to stdout: the container's working directory is not
            // writable by the runtime user, so a file default cannot be relied on.
            if path.trim() == "-" {
                println!("{json}");
                return;
            }
            fs::write(&path, json).unwrap_or_else(|err| {
                eprintln!(
                    "failed to write manifest to {path}: {err} (set UDB_MANIFEST_EXPORT_PATH to a writable path, or to `-` for stdout)"
                );
                process::exit(1);
            });
            eprintln!("manifest exported to {path}");
        }
        Command::FieldMaskPreview => {
            let manifest = CatalogManifest::from_schemas(&schemas)
                .unwrap_or_else(|err| fatal_json("failed to build catalog manifest", err));
            let target_scope = env::var("UDB_FIELD_MASK_SCOPE").unwrap_or_default();
            let scope_display = if target_scope.is_empty() {
                "(all)".to_string()
            } else {
                target_scope.clone()
            };
            #[derive(Serialize)]
            struct FieldMaskEntry<'a> {
                message_type: &'a str,
                column: &'a str,
                sql_type: &'a str,
                is_pii: bool,
                is_encrypted: bool,
                masked_for_scope: bool,
            }
            let entries: Vec<FieldMaskEntry<'_>> = manifest
                .tables
                .iter()
                .flat_map(|t| {
                    t.columns.iter().map(|c| {
                        let masked = c.security.is_pii || c.security.is_encrypted || c.encrypted;
                        let masked_for_scope = if target_scope.is_empty() {
                            masked
                        } else {
                            masked && target_scope != "udb:admin" && target_scope != "*"
                        };
                        FieldMaskEntry {
                            message_type: &t.message_name,
                            column: &c.column_name,
                            sql_type: &c.sql_type,
                            is_pii: c.security.is_pii,
                            is_encrypted: c.security.is_encrypted || c.encrypted,
                            masked_for_scope,
                        }
                    })
                })
                .collect();
            #[derive(Serialize)]
            struct FieldMaskReport<'a> {
                scope: &'a str,
                table_count: usize,
                column_count: usize,
                masked_count: usize,
                columns: Vec<FieldMaskEntry<'a>>,
            }
            let masked_count = entries.iter().filter(|e| e.masked_for_scope).count();
            let report = FieldMaskReport {
                scope: &scope_display,
                table_count: manifest.tables.len(),
                column_count: entries.len(),
                masked_count,
                columns: entries,
            };
            output_json(&report, "field mask preview");
        }
        Command::SyncMigrations {
            force_bootstrap,
            backend,
        } => {
            let mut cfg = DbOpsSyncConfig::from_env();
            if force_bootstrap {
                cfg.force_bootstrap = true;
            }
            // --backend flag overrides env var
            if let Some(ref b) = backend {
                cfg.backend =
                    BackendSyncTarget::from_token(b).unwrap_or(BackendSyncTarget::Postgres);
            }
            let is_multi = !matches!(cfg.backend, BackendSyncTarget::Postgres);
            if is_multi {
                match sync_all_backends(&schemas, &cfg) {
                    Ok(multi) => {
                        let all_clean = multi.backends.values().all(|r| r.clean);
                        let exit_code = if all_clean { 0 } else { 1 };
                        eprintln!(
                            "sync-migrations: {} backend(s) synced — clean={}",
                            multi.backends.len(),
                            all_clean
                        );
                        output_json(&multi, "sync-migrations multi-backend report");
                        process::exit(exit_code);
                    }
                    Err(err) => {
                        eprintln!("sync-migrations failed: {err}");
                        process::exit(1);
                    }
                }
            } else {
                match sync_db_ops(&schemas, &cfg) {
                    Ok(report) => {
                        let exit_code = if report.clean { 0 } else { 1 };
                        if report.clean {
                            eprintln!(
                                "sync-migrations: clean — {} file(s) verified, {} written",
                                report.verified, report.written
                            );
                        } else {
                            eprintln!(
                                "sync-migrations: {} stale file(s), {} no-header, \
                                 {} bootstrap artifact(s) written — review db_ops/bootstrap",
                                report.stale, report.no_header, report.bootstrap_written
                            );
                        }
                        output_json(&report, "sync-migrations report");
                        process::exit(exit_code);
                    }
                    Err(err) => {
                        eprintln!("sync-migrations failed: {err}");
                        process::exit(1);
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_native_contract(
    action: NativeAction,
    services: &[String],
    out_dir: &str,
    lang: Option<&str>,
    framework: &str,
    json: bool,
    _confirmed: bool,
    baseline: &str,
) -> i32 {
    // `contract-baseline` emits raw descriptor bytes and must not route through the
    // parsed-manifest path. It writes binary, so prefer a direct file write to the
    // `--baseline` path (robust on every platform); fall back to raw stdout when no
    // path is given (e.g. POSIX shell redirection).
    if matches!(action, NativeAction::ContractBaseline) {
        let bytes = udb::runtime::native_catalog::embedded_file_descriptor_set();
        if baseline.trim().is_empty() {
            use std::io::Write as _;
            if let Err(err) = std::io::stdout().write_all(bytes) {
                eprintln!("native contract-baseline: failed to write descriptor bytes: {err}");
                return 1;
            }
        } else if let Err(err) = fs::write(baseline, bytes) {
            eprintln!("native contract-baseline: failed to write '{baseline}': {err}");
            return 1;
        }
        return 0;
    }

    let manifest = match udb::runtime::descriptor_manifest::try_descriptor_contract_manifest() {
        Ok(manifest) => manifest,
        Err(err) => {
            eprintln!("native contract: {err}");
            return 1;
        }
    };
    match action {
        NativeAction::ContractBaseline => unreachable!("handled above"),
        NativeAction::ContractDiff => run_contract_diff(&manifest, baseline),
        NativeAction::Docs => {
            print!("{}", native_docs_markdown(&manifest));
            0
        }
        NativeAction::Manifest => {
            output_json(&native_manifest_json(&manifest), "native contract manifest");
            0
        }
        NativeAction::List => native_app::run_list(&manifest, json),
        NativeAction::Add => native_app::run_add(services, out_dir),
        NativeAction::Remove => native_app::run_remove(services, out_dir),
        NativeAction::Generate => native_app::run_generate(out_dir, lang, framework),
        NativeAction::Doctor => native_app::run_doctor(out_dir),
        NativeAction::Smoke => native_app::run_smoke(out_dir),
        NativeAction::Lint => {
            let findings = native_contract_findings(&manifest);
            if findings.is_empty() {
                println!("native contract lint passed");
                0
            } else {
                let has_error = findings.iter().any(|finding| {
                    finding.get("severity").and_then(|v| v.as_str()) == Some("error")
                });
                output_json(&findings, "native contract lint findings");
                if has_error { 1 } else { 0 }
            }
        }
    }
}

/// Phase 3 acceptance gate: diff the live descriptor contract against a committed
/// baseline `FileDescriptorSet` and fail (exit 1) on any contract-breaking change
/// — auth/db/sdk/event-breaking or removed surface. The baseline is a deliberate
/// reference (e.g. last release); intentional breaks bump
/// `NATIVE_CONTRACT_VERSION` and regenerate the baseline.
fn run_contract_diff(
    live: &udb::runtime::descriptor_manifest::DescriptorContractManifest,
    baseline: &str,
) -> i32 {
    if baseline.trim().is_empty() {
        eprintln!("native contract-diff: --baseline <path> is required");
        return 1;
    }
    let bytes = match fs::read(baseline) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!("native contract-diff: cannot read baseline '{baseline}': {err}");
            return 1;
        }
    };
    let old =
        match udb::runtime::descriptor_manifest::descriptor_contract_manifest_from_bytes(&bytes) {
            Ok(manifest) => manifest,
            Err(err) => {
                eprintln!("native contract-diff: baseline '{baseline}' failed to decode: {err}");
                return 1;
            }
        };
    let changes = udb::runtime::descriptor_diff::diff_manifests(&old, live);
    let summary = udb::runtime::descriptor_diff::summarize(&changes);
    output_json(&summary, "native contract diff");
    let breaking = [
        "auth_breaking",
        "db_breaking",
        "sdk_breaking",
        "event_breaking",
        "removed",
    ]
    .iter()
    .map(|key| summary.get(*key).and_then(|v| v.as_u64()).unwrap_or(0))
    .sum::<u64>();
    if breaking > 0 {
        eprintln!(
            "::error::native contract-diff: {breaking} contract-breaking change(s) vs baseline \
             '{baseline}'. If intentional, bump NATIVE_CONTRACT_VERSION and regenerate the \
             baseline (`udb native contract-baseline --baseline {baseline}`)."
        );
        1
    } else {
        0
    }
}

/// Render a Markdown native-service table from the descriptor manifest, so docs
/// are descriptor-generated (Phase 3 "docs and inventories") rather than
/// hand-maintained and drift-prone.
fn native_docs_markdown(
    manifest: &udb::runtime::descriptor_manifest::DescriptorContractManifest,
) -> String {
    let mut rows: Vec<(String, String)> = Vec::new();
    for service in &manifest.services {
        let Some(native) = service.native_service.as_ref() else {
            continue;
        };
        let deps = native_dependency_tokens(native);
        let deps = if deps.is_empty() {
            "—".to_string()
        } else {
            deps.join(", ")
        };
        let listeners = [
            ("control-plane", native.control_plane_listener_allowed),
            ("public", native.public_listener_allowed),
            ("peer", native.peer_listener_allowed),
        ]
        .into_iter()
        .filter(|(_, allowed)| *allowed)
        .map(|(name, _)| name)
        .collect::<Vec<_>>()
        .join(", ");
        let id = udb::runtime::service::native_registry::canonical_service_id(&native.service_id);
        rows.push((
            id.clone(),
            format!(
                "| `{}` | {} | {} | {} | {} | {} | {} |",
                id,
                native.display_name,
                native.category,
                if native.default_enabled { "yes" } else { "no" },
                deps,
                service.methods.len(),
                if listeners.is_empty() {
                    "—".to_string()
                } else {
                    listeners
                },
            ),
        ));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = String::new();
    out.push_str("# UDB Native Services\n\n");
    out.push_str(
        "<!-- Generated by `udb native docs` from the embedded descriptor. Do not edit by hand. -->\n\n",
    );
    out.push_str(&format!(
        "Contract version `{}` · {} native services.\n\n",
        udb::runtime::descriptor_diff::NATIVE_CONTRACT_VERSION,
        rows.len(),
    ));
    out.push_str(
        "| Service | Display name | Category | Default | Dependencies | RPCs | Listeners |\n",
    );
    out.push_str("| --- | --- | --- | --- | --- | --- | --- |\n");
    for (_, row) in &rows {
        out.push_str(row);
        out.push('\n');
    }
    out.push_str(&native_rpc_access_markdown(manifest));
    out
}

/// A credential type's short name, as the descriptor's `allowed_credential_types` holds it.
fn credential_type_label(value: i32) -> &'static str {
    match value {
        1 => "bearer JWT",
        2 => "session",
        3 => "API key",
        4 => "service account",
        5 => "mTLS",
        6 => "OIDC",
        7 => "SAML",
        8 => "WebAuthn",
        9 => "external JWT",
        _ => "unspecified",
    }
}

/// What each native RPC needs from its caller, generated from the descriptor so it
/// cannot drift: the scope that admits it, the credential types it accepts, and
/// whether the request must name a tenant. A missing scope is refused with
/// PERMISSION_DENIED naming the method and the scope.
fn native_rpc_access_markdown(
    manifest: &udb::runtime::descriptor_manifest::DescriptorContractManifest,
) -> String {
    let mut sections: Vec<(String, String)> = Vec::new();
    for service in &manifest.services {
        let Some(native) = service.native_service.as_ref() else {
            continue;
        };
        let id = udb::runtime::service::native_registry::canonical_service_id(&native.service_id);
        let mut section = format!("\n### `{id}` ({})\n\n", service.full_name());
        section.push_str("| RPC | Kind | Scope (any of) | Credentials | Tenant |\n");
        section.push_str("| --- | --- | --- | --- | --- |\n");
        for rpc in &service.methods {
            let security = rpc.endpoint_security.as_ref();
            let scopes = security
                .map(|s| {
                    s.scopes
                        .iter()
                        .map(|scope| format!("`{scope}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .filter(|text| !text.is_empty())
                .unwrap_or_else(|| "—".to_string());
            let credentials = security
                .map(|s| {
                    s.allowed_credential_types
                        .iter()
                        .map(|value| credential_type_label(*value))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .filter(|text| !text.is_empty())
                .unwrap_or_else(|| "any".to_string());
            let mode = security
                .map(|s| s.auth_mode_name())
                .unwrap_or("unspecified");
            let credentials = if security.is_some_and(|s| s.internal_grpc_only) {
                format!("{credentials} (internal only)")
            } else if mode.eq_ignore_ascii_case("public") || mode.ends_with("PUBLIC") {
                "none (public)".to_string()
            } else {
                credentials
            };
            section.push_str(&format!(
                "| `{}` | {} | {} | {} | {} |\n",
                rpc.method,
                udb::runtime::descriptor_manifest::operation_kind_name(rpc.operation_kind),
                scopes,
                credentials,
                if security.is_some_and(|s| s.tenant_required) {
                    "required"
                } else {
                    "—"
                },
            ));
        }
        sections.push((id, section));
    }
    sections.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = String::from(
        "\n## Calling a native RPC\n\n\
         Native services are served on the control-plane listener, not the DataBroker port: \
         `UDB_AUTH_GRPC_ADDR`, which defaults to loopback on the DataBroker port plus 10 \
         (50061 next to 50051). The DataBroker port answers `UNIMPLEMENTED` for them. \
         The WebRTC peer services also listen on the peer listener.\n\n\
         Each table lists the scope that admits an RPC; `udb:admin` (and, for authn, \
         authz and apikey, `udb:auth:admin`) admits every RPC. A token carries a person's \
         role scopes only when the role sets `token_scopes`. A missing scope is refused \
         with `PERMISSION_DENIED`, naming the method and the scope.\n",
    );
    for (_, section) in sections {
        out.push_str(&section);
    }
    out
}

/// Root schema version for the committed native-contract JSON
/// (`docs/generated/udb-native-contract.json`). Bump only on a breaking change
/// to the JSON shape so older consumers can detect incompatibility; `serde`
/// defaults let older artifacts (which lack this key) deserialize as `"0"`.
const NATIVE_CONTRACT_SCHEMA_VERSION: &str = "1";

/// Hex-encoded SHA-256 over the embedded `FileDescriptorSet` that feeds the
/// contract manifest. The descriptor bytes are a deterministic compile-time
/// artifact, so this hash is stable across runs of the same binary and lets a
/// consumer detect a stale contract JSON without re-decoding the descriptor.
fn embedded_descriptor_sha256() -> String {
    use sha2::{Digest, Sha256};
    let bytes = udb::runtime::native_catalog::embedded_file_descriptor_set();
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

fn native_manifest_json(
    manifest: &udb::runtime::descriptor_manifest::DescriptorContractManifest,
) -> serde_json::Value {
    let services: Vec<serde_json::Value> = manifest
        .services
        .iter()
        .map(|service| {
            let native = service.native_service.as_ref();
            let rpcs: Vec<serde_json::Value> = service
                .methods
                .iter()
                .map(|rpc| {
                    let security = rpc.endpoint_security.as_ref();
                    serde_json::json!({
                        "method": rpc.method,
                        "method_alias": rpc.sdk_surface.as_ref().map(|s| s.method_alias.clone()).unwrap_or_default(),
                        "rest_operation_id": rpc.sdk_surface.as_ref().map(|s| s.rest_operation_id.clone()).unwrap_or_default(),
                        "path": rpc.grpc_path(),
                        "kind": rpc.kind(),
                        "operation_kind": udb::runtime::descriptor_manifest::operation_kind_name(rpc.operation_kind),
                        "read_only": rpc.operation_kind == 1,
                        "input": rpc.input_type,
                        "output": rpc.output_type,
                        "auth_mode": security.map(|s| s.auth_mode_name()).unwrap_or("unspecified"),
                        "scopes": security.map(|s| s.scopes.clone()).unwrap_or_default(),
                        "roles": security.map(|s| s.roles.clone()).unwrap_or_default(),
                        "policy_ref": security.map(|s| s.policy_ref.clone()).unwrap_or_default(),
                        "tenant_required": security.map(|s| s.tenant_required).unwrap_or(false),
                        "tenant_field": security.map(|s| s.tenant_field.clone()).unwrap_or_default(),
                        "project_field": security.map(|s| s.project_field.clone()).unwrap_or_default(),
                        "endpoint_security": security.map(endpoint_security_json),
                        "event_contract": rpc.event_contract.as_ref().map(event_contract_json),
                        "emits": rpc.emits.iter().map(emitted_event_json).collect::<Vec<_>>(),
                        "sdk_surface": rpc.sdk_surface.as_ref().map(sdk_surface_json),
                        "dependency_contract": rpc.dependency_contract.as_ref().map(dependency_contract_json),
                        "precondition_contract": rpc.precondition_contract.as_ref().map(precondition_contract_json),
                        "readback_contract": rpc.readback_contract.as_ref().map(readback_contract_json),
                        "lifecycle_contract": rpc.lifecycle_contract.as_ref().map(lifecycle_contract_json),
                        "idempotency_contract": rpc.idempotency_contract.as_ref().map(idempotency_contract_json),
                        "error_contract": rpc.error_contract.as_ref().map(error_contract_json),
                        "http": rpc.http_rule.as_ref().map(|http| serde_json::json!({
                            "verb": http.verb,
                            "path": http.path,
                            "body": http.body,
                            "response_body": http.response_body,
                        })),
                    })
                })
                .collect();
            serde_json::json!({
                "service": service.full_name(),
                "file": service.file_path,
                "native_service": native.map(|n| serde_json::json!({
                    "service_id": n.service_id,
                    "logical_service_id": n.logical_service_id,
                    "proto_service_id": n.proto_service_id,
                    "display_name": n.display_name,
                    "category": n.category,
                    "default_enabled": n.default_enabled,
                    "dependencies": native_dependency_tokens(n),
                    "sdk_facade_name": n.sdk_facade_name,
                    "cli_scaffold_group": n.cli_scaffold_group,
                    "public_listener_allowed": n.public_listener_allowed,
                    "control_plane_listener_allowed": n.control_plane_listener_allowed,
                    "peer_listener_allowed": n.peer_listener_allowed,
                    "owns_background_workers": n.owns_background_workers,
                })),
                "sdk_surface": service.sdk_surface.as_ref().map(sdk_surface_json),
                "cli_scaffold": service.cli_scaffold.as_ref().map(cli_scaffold_json),
                "dependency_contract": service.dependency_contract.as_ref().map(dependency_contract_json),
                "rpc_count": rpcs.len(),
                "rpcs": rpcs,
            })
        })
        .collect();

    // Persisted "tables": messages carrying db_table_security, with their fields
    // and per-column security. This is the canonical DB-contract surface (the live
    // descriptor manifest drives drift checks; this JSON is the committed,
    // diffable projection of the same truth).
    let tables: Vec<serde_json::Value> = manifest
        .messages
        .iter()
        .filter(|m| m.db_table_security.is_some())
        .map(|message| {
            let fields: Vec<serde_json::Value> = message
                .fields
                .iter()
                .map(|field| {
                    serde_json::json!({
                        "name": field.name,
                        "number": field.number,
                        "type": field.type_name,
                        "column_security": field.db_column_security.as_ref().map(column_security_json),
                        "scalar_security": scalar_security_json(&field.scalar_security),
                    })
                })
                .collect();
            serde_json::json!({
                "message": message.full_name,
                "file": message.file_path,
                "table_security": message.db_table_security.as_ref().map(table_security_json),
                "field_count": fields.len(),
                "fields": fields,
            })
        })
        .collect();

    let messages: Vec<serde_json::Value> = manifest
        .messages
        .iter()
        .map(|message| {
            let fields: Vec<serde_json::Value> = message
                .fields
                .iter()
                .map(|field| {
                    serde_json::json!({
                        "name": field.name,
                        "number": field.number,
                        "type": field.type_name,
                        "column_security": field.db_column_security.as_ref().map(column_security_json),
                        "scalar_security": scalar_security_json(&field.scalar_security),
                    })
                })
                .collect();
            serde_json::json!({
                "message": message.full_name,
                "file": message.file_path,
                "sdk_surface": message.sdk_surface.as_ref().map(sdk_surface_json),
                "event_contract": message.event_contract.as_ref().map(event_contract_json),
                "dependency_contract": message.dependency_contract.as_ref().map(dependency_contract_json),
                "table_security": message.db_table_security.as_ref().map(table_security_json),
                "field_count": fields.len(),
                "fields": fields,
            })
        })
        .collect();

    // Event contracts declared anywhere (messages or RPCs), keyed by source so CDC
    // topic drift is reviewable from the committed contract.
    let mut events: Vec<serde_json::Value> = Vec::new();
    for message in &manifest.messages {
        if let Some(event) = message.event_contract.as_ref() {
            let mut value = event_contract_json(event);
            value["source"] = serde_json::json!(message.full_name);
            events.push(value);
        }
    }
    for service in &manifest.services {
        for rpc in &service.methods {
            if let Some(event) = rpc.event_contract.as_ref() {
                let mut value = event_contract_json(event);
                value["source"] = serde_json::json!(rpc.grpc_path());
                events.push(value);
            }
        }
    }
    events.sort_by(|a, b| {
        a["source"]
            .as_str()
            .unwrap_or_default()
            .cmp(b["source"].as_str().unwrap_or_default())
    });

    serde_json::json!({
        "schema_version": NATIVE_CONTRACT_SCHEMA_VERSION,
        "descriptor_sha256": embedded_descriptor_sha256(),
        "contract_version": udb::runtime::descriptor_diff::NATIVE_CONTRACT_VERSION,
        "udb_version": env!("CARGO_PKG_VERSION"),
        "protocol_version": udb::runtime::native_catalog::protocol_version(),
        "service_count": services.len(),
        "services": services,
        "message_count": messages.len(),
        "messages": messages,
        "table_count": tables.len(),
        "tables": tables,
        "event_count": events.len(),
        "events": events,
    })
}

fn dependency_contract_json(
    dependency: &udb::runtime::descriptor_manifest::DependencyContract,
) -> serde_json::Value {
    serde_json::json!({
        "required_native_services": dependency.required_native_services,
        "optional_native_services": dependency.optional_native_services,
        "required_backends": dependency.required_backends,
        "optional_backends": dependency.optional_backends,
        "required_features": dependency.required_features,
        "required_env": dependency.required_env,
        "degraded_when_missing": dependency.degraded_when_missing,
    })
}

fn precondition_contract_json(
    contract: &udb::runtime::descriptor_manifest::MethodPreconditionContract,
) -> serde_json::Value {
    serde_json::json!({
        "required_resources": contract.required_resources,
        "required_prior_result_fields": contract.required_prior_result_fields,
        "required_source_states": contract.required_source_states,
        "missing_code": contract.missing_code,
        "wrong_state_code": contract.wrong_state_code,
    })
}

fn readback_contract_json(
    contract: &udb::runtime::descriptor_manifest::ReadAfterWriteContract,
) -> serde_json::Value {
    serde_json::json!({
        "returned_id_field": contract.returned_id_field,
        "readback_rpc": contract.readback_rpc,
        "readback_request_field": contract.readback_request_field,
        "requires_read_fence": contract.requires_read_fence,
        "requires_primary_read": contract.requires_primary_read,
        "no_readback_reason": contract.no_readback_reason,
    })
}

fn lifecycle_contract_json(
    contract: &udb::runtime::descriptor_manifest::LifecycleContract,
) -> serde_json::Value {
    serde_json::json!({
        "entity": contract.entity,
        "legal_source_states": contract.legal_source_states,
        "target_state": contract.target_state,
        "terminal_states": contract.terminal_states,
        "input_consumed": contract.input_consumed,
        "destructive": contract.destructive,
    })
}

fn idempotency_contract_json(
    contract: &udb::runtime::descriptor_manifest::IdempotencyContract,
) -> serde_json::Value {
    serde_json::json!({
        "request_key_field": contract.request_key_field,
        "server_generated_key": contract.server_generated_key,
        "duplicate_response_field": contract.duplicate_response_field,
        "replay_safe": contract.replay_safe,
    })
}

fn error_contract_json(
    contract: &udb::runtime::descriptor_manifest::ErrorContract,
) -> serde_json::Value {
    serde_json::json!({
        "cases": contract.cases.iter().map(error_case_json).collect::<Vec<_>>(),
    })
}

fn error_case_json(case: &udb::runtime::descriptor_manifest::ErrorCase) -> serde_json::Value {
    serde_json::json!({
        "canonical_code": case.canonical_code,
        "grpc_status": case.grpc_status,
        "retryable": case.retryable,
        "details_type": case.details_type,
    })
}

fn endpoint_security_json(
    security: &udb::runtime::descriptor_manifest::EndpointSecurityContract,
) -> serde_json::Value {
    serde_json::json!({
        "auth_mode": security.auth_mode_name(),
        "roles": security.roles,
        "scopes": security.scopes,
        "policy_ref": security.policy_ref,
        "tenant_required": security.tenant_required,
        "csrf_required": security.csrf_required,
        "internal_grpc_only": security.internal_grpc_only,
        "required_assurance_level": security.required_assurance_level,
        "allowed_credential_types": security.allowed_credential_types,
        "rate_limit_policy_ref": security.rate_limit_policy_ref,
        "abuse_policy_ref": security.abuse_policy_ref,
        "audit_event_type": security.audit_event_type,
        "decision_resource": security.decision_resource,
        "owner_field": security.owner_field,
        "tenant_field": security.tenant_field,
        "project_field": security.project_field,
        "idempotency_required": security.idempotency_required,
        "request_context_required": security.request_context_required,
    })
}

fn event_contract_json(
    event: &udb::runtime::descriptor_manifest::EventContract,
) -> serde_json::Value {
    serde_json::json!({
        "event_type": event.event_type,
        "outbox_topic": event.outbox_topic,
        "partition_key_field": event.partition_key_field,
        "payload_redaction_profile": event.payload_redaction_profile,
        "delivery_guarantee": event.delivery_guarantee,
        "replay_compatibility": event.replay_compatibility,
    })
}

fn emitted_event_json(emit: &udb::runtime::descriptor_manifest::EmittedEvent) -> serde_json::Value {
    serde_json::json!({
        "topic": emit.topic,
        "partition_key_field": emit.partition_key_field,
        "delivery_guarantee": emit.delivery_guarantee,
        "payload_redaction_profile": emit.payload_redaction_profile,
        "conditional": emit.conditional,
    })
}

fn sdk_surface_json(
    surface: &udb::runtime::descriptor_manifest::SdkSurfaceContract,
) -> serde_json::Value {
    serde_json::json!({
        "include_in_facade": surface.include_in_facade,
        "method_alias": surface.method_alias,
        "rest_operation_id": surface.rest_operation_id,
        "required_credential_provider": surface.required_credential_provider,
        "streaming_helper_type": surface.streaming_helper_type,
        "default_deadline_ms": surface.default_deadline_ms,
        "default_max_attempts": surface.default_max_attempts,
        "browser_safe": surface.browser_safe,
        "server_only": surface.server_only,
        "boilerplate_recipe_tags": surface.boilerplate_recipe_tags,
        "generate_minimal_example": surface.generate_minimal_example,
    })
}

fn cli_scaffold_json(
    scaffold: &udb::runtime::descriptor_manifest::CliScaffoldContract,
) -> serde_json::Value {
    serde_json::json!({
        "scaffold_package": scaffold.scaffold_package,
        "import_path": scaffold.import_path,
        "required_env": scaffold.required_env,
        "generated_files": scaffold.generated_files,
        "route_name": scaffold.route_name,
        "middleware_name": scaffold.middleware_name,
        "required_native_services": scaffold.required_native_services,
        "optional_native_services": scaffold.optional_native_services,
        "secret_placeholders": scaffold.secret_placeholders,
        "post_generation_commands": scaffold.post_generation_commands,
        "smoke_test_command": scaffold.smoke_test_command,
    })
}

fn table_security_json(
    table: &udb::runtime::descriptor_manifest::DbTableSecurityContract,
) -> serde_json::Value {
    serde_json::json!({
        "tenant_isolation_mode": table.tenant_isolation_mode,
        "project_isolation_mode": table.project_isolation_mode,
        "tenant_column": table.tenant_column,
        "project_column": table.project_column,
        "rls_policy_template": table.rls_policy_template,
        "soft_delete_mode": table.soft_delete_mode,
        "retention_class": table.retention_class,
        "retention_days": table.retention_days,
        "audit_mode": table.audit_mode,
        "encryption_profile": table.encryption_profile,
        "pii_profile": table.pii_profile,
        "break_glass_visible": table.break_glass_visible,
        "export_eligible": table.export_eligible,
        "data_residency_policy_ref": table.data_residency_policy_ref,
    })
}

fn column_security_json(
    column: &udb::runtime::descriptor_manifest::DbColumnSecurityContract,
) -> serde_json::Value {
    serde_json::json!({
        "secret_classification": column.secret_classification,
        "output_view": column.output_view,
        "redaction_strategy": column.redaction_strategy,
        "tokenization_strategy": column.tokenization_strategy,
        "hashing_strategy": column.hashing_strategy,
        "hashing_algorithm": column.hashing_algorithm,
        "encryption_key_class": column.encryption_key_class,
        "searchable_encrypted": column.searchable_encrypted,
        "uniqueness_scope": column.uniqueness_scope,
        "owner_field": column.owner_field,
        "tenant_field": column.tenant_field,
        "project_field": column.project_field,
    })
}

fn scalar_security_json(
    scalar: &udb::runtime::descriptor_manifest::ScalarFieldSecurity,
) -> serde_json::Value {
    serde_json::json!({
        "pii": scalar.pii,
        "encrypted_security": scalar.encrypted_security,
        "log_masked": scalar.log_masked,
        "log_redacted": scalar.log_redacted,
        "sensitive": scalar.sensitive,
        "requires_consent": scalar.requires_consent,
        "data_purpose": scalar.data_purpose,
        "retention_days": scalar.retention_days,
        "tokenized": scalar.tokenized,
        "security_classification": scalar.security_classification,
        "data_category": scalar.data_category,
    })
}

pub(crate) fn native_dependency_tokens(
    native: &udb::runtime::descriptor_manifest::NativeServiceContract,
) -> Vec<&'static str> {
    let mut deps = Vec::new();
    if native.requires_postgres {
        deps.push("postgres");
    }
    if native.requires_redis {
        deps.push("redis");
    }
    if native.requires_object_store {
        deps.push("object_store");
    }
    if native.requires_kafka {
        deps.push("kafka");
    }
    deps
}

fn native_contract_findings(
    manifest: &udb::runtime::descriptor_manifest::DescriptorContractManifest,
) -> Vec<serde_json::Value> {
    let mut findings = Vec::new();
    for service in &manifest.services {
        let requires_endpoint_security =
            service.package.starts_with("udb.core.") && service.package.contains(".services.");
        if service.package.starts_with("udb.core.") && service.native_service.is_none() {
            findings.push(serde_json::json!({
                "severity": "error",
                "kind": "native_service_missing",
                "service": service.full_name(),
            }));
        }
        if service.native_service.is_some() {
            if service.sdk_surface.is_none() {
                findings.push(serde_json::json!({
                    "severity": "warning",
                    "kind": "service_sdk_surface_missing",
                    "service": service.full_name(),
                }));
            }
            if service.cli_scaffold.is_none() {
                findings.push(serde_json::json!({
                    "severity": "warning",
                    "kind": "service_cli_scaffold_missing",
                    "service": service.full_name(),
                }));
            }
            if service.dependency_contract.is_none() {
                findings.push(serde_json::json!({
                    "severity": "warning",
                    "kind": "service_dependency_contract_missing",
                    "service": service.full_name(),
                }));
            }
        }
        for rpc in &service.methods {
            let Some(security) = rpc.endpoint_security.as_ref() else {
                if requires_endpoint_security {
                    findings.push(serde_json::json!({
                        "severity": "error",
                        "kind": "endpoint_security_missing",
                        "rpc": rpc.grpc_path(),
                    }));
                }
                continue;
            };
            if security.auth_mode_name() != "public"
                && security.scopes.is_empty()
                && security.roles.is_empty()
                && security.policy_ref.trim().is_empty()
            {
                findings.push(serde_json::json!({
                    "severity": "error",
                    "kind": "non_public_rpc_without_policy",
                    "rpc": rpc.grpc_path(),
                }));
            }
            if service.native_service.is_some() {
                if rpc.sdk_surface.is_none() {
                    findings.push(serde_json::json!({
                        "severity": "warning",
                        "kind": "method_sdk_surface_missing",
                        "rpc": rpc.grpc_path(),
                    }));
                }
                if rpc.cli_scaffold.is_none() {
                    findings.push(serde_json::json!({
                        "severity": "warning",
                        "kind": "method_cli_scaffold_missing",
                        "rpc": rpc.grpc_path(),
                    }));
                }
                if rpc.event_contract.is_none()
                    && !rpc.method.starts_with("Get")
                    && !rpc.method.starts_with("List")
                    && !rpc.method.starts_with("Check")
                    && !rpc.method.starts_with("Validate")
                    && !rpc.method.starts_with("Introspect")
                {
                    findings.push(serde_json::json!({
                        "severity": "warning",
                        "kind": "method_event_contract_missing",
                        "rpc": rpc.grpc_path(),
                    }));
                }
                if rpc.dependency_contract.is_none() {
                    findings.push(serde_json::json!({
                        "severity": "warning",
                        "kind": "method_dependency_contract_missing",
                        "rpc": rpc.grpc_path(),
                    }));
                }
                if matches!(rpc.operation_kind, 2 | 3) && rpc.lifecycle_contract.is_none() {
                    findings.push(serde_json::json!({
                        "severity": "warning",
                        "kind": "method_lifecycle_contract_missing",
                        "rpc": rpc.grpc_path(),
                    }));
                }
            }
        }
    }
    for message in &manifest.messages {
        let is_entity = message.file_path.contains("/entity/")
            || message.file_path.contains("\\entity\\")
            || message.file_path.contains("/entities/")
            || message.file_path.contains("\\entities\\");
        if is_entity && message.db_table_security.is_none() {
            findings.push(serde_json::json!({
                "severity": "warning",
                "kind": "db_table_security_missing",
                "message": message.full_name,
                "file": message.file_path,
            }));
        }
        let is_event =
            message.file_path.contains("/events/") || message.file_path.contains("\\events\\");
        if is_event && message.event_contract.is_none() {
            findings.push(serde_json::json!({
                "severity": "warning",
                "kind": "message_event_contract_missing",
                "message": message.full_name,
                "file": message.file_path,
            }));
        }
    }
    // F5/F13: append the enterprise descriptor lints (public-RPC abuse-policy ref,
    // tenant_required tenant source, tenant-scoped table RLS gap, scalar-option
    // loss, SDK RPC-count drift) from the dedicated lint module.
    findings.extend(native_lint::descriptor_lint_findings(manifest));
    findings
}

fn ensure_cli_correlation_id() -> String {
    if let Ok(existing) = env::var("UDB_CORRELATION_ID")
        && !existing.trim().is_empty()
    {
        return existing;
    }
    let generated = uuid::Uuid::new_v4().to_string();
    // This CLI helper runs during command startup, before UDB spawns worker
    // threads that read process environment. Keep the mutation here so callers
    // that still consult UDB_CORRELATION_ID see the generated id consistently.
    unsafe {
        env::set_var("UDB_CORRELATION_ID", &generated);
    }
    generated
}

#[derive(Serialize)]
struct PolicyLintCliResult {
    policy_count: usize,
    finding_count: usize,
    passed: bool,
    findings: Vec<PolicyLintFinding>,
    error: Option<String>,
}

fn build_policy_lint_cli_result(
    policies: Result<Vec<AuthzPolicy>, String>,
) -> (PolicyLintCliResult, i32) {
    match policies {
        Ok(policies) => {
            let findings = lint_policies(&policies);
            let has_errors = findings.iter().any(|finding| finding.severity == "error");
            (
                PolicyLintCliResult {
                    policy_count: policies.len(),
                    finding_count: findings.len(),
                    passed: !has_errors,
                    findings,
                    error: None,
                },
                if has_errors { 1 } else { 0 },
            )
        }
        Err(error) => (
            PolicyLintCliResult {
                policy_count: 0,
                finding_count: 0,
                passed: false,
                findings: Vec::new(),
                error: Some(error),
            },
            1,
        ),
    }
}

fn find_existing_project_file(components: &[&str]) -> Option<PathBuf> {
    let mut relative = PathBuf::new();
    for component in components {
        relative.push(component);
    }
    find_existing_relative_path_from(env::current_dir().ok()?, &[relative])
}

fn find_existing_relative_path_from(start: PathBuf, candidates: &[PathBuf]) -> Option<PathBuf> {
    let mut dir = start;
    loop {
        for relative in candidates {
            let path = dir.join(relative);
            if path.is_file() {
                return Some(path);
            }
        }
        match dir.parent() {
            Some(parent) => dir = parent.to_path_buf(),
            None => return None,
        }
    }
}

fn run_dev_sandbox(action: DevAction, service: Option<&str>, confirmed: bool) -> i32 {
    let compose_file = match find_existing_project_file(&["docker-compose.playground.yml"]) {
        Some(path) => path,
        None => {
            eprintln!(
                "dev: docker-compose.playground.yml not found in the current directory or any parent; run from inside a UDB checkout"
            );
            return 1;
        }
    };

    let run_compose = |args: &[&str]| -> Result<(), i32> {
        let status = ProcessCommand::new("docker")
            .arg("compose")
            .arg("-f")
            .arg(&compose_file)
            .args(args)
            .status()
            .map_err(|err| {
                eprintln!("dev: failed to execute docker compose: {err}");
                1
            })?;
        if status.success() {
            Ok(())
        } else {
            eprintln!("dev: docker compose exited with {status}");
            Err(status.code().unwrap_or(1))
        }
    };

    match action {
        DevAction::Up => {
            if let Err(code) = run_compose(&["up", "-d", "--build"]) {
                return code;
            }
            let _ = run_compose(&["ps"]);
            eprintln!("dev: UDB playground is starting");
            eprintln!("dev: gRPC localhost:50051, metrics localhost:50052");
            0
        }
        DevAction::Down => run_compose(&["down"]).err().unwrap_or(0),
        DevAction::Logs => {
            let service = service.unwrap_or("udb");
            run_compose(&["logs", "-f", service]).err().unwrap_or(0)
        }
        DevAction::Status => run_compose(&["ps"]).err().unwrap_or(0),
        DevAction::Reset => {
            if !confirmed {
                eprintln!("dev reset: destructive operation - pass --yes to remove volumes");
                return 1;
            }
            if let Err(code) = run_compose(&["down", "-v"]) {
                return code;
            }
            run_compose(&["up", "-d", "--build"]).err().unwrap_or(0)
        }
        DevAction::Smoke => {
            let script = match find_existing_project_file(&["scripts", smoke_script_filename()]) {
                Some(path) => path,
                None => {
                    eprintln!(
                        "dev smoke: {} not found under scripts/ in the current directory or any parent; run from inside a UDB checkout",
                        smoke_script_filename()
                    );
                    return 1;
                }
            };
            let status = if cfg!(windows) {
                ProcessCommand::new("powershell")
                    .arg("-ExecutionPolicy")
                    .arg("Bypass")
                    .arg("-File")
                    .arg(&script)
                    .status()
            } else {
                ProcessCommand::new("bash").arg(&script).status()
            };
            match status {
                Ok(status) if status.success() => 0,
                Ok(status) => status.code().unwrap_or(1),
                Err(err) => {
                    eprintln!("dev smoke: failed to execute {}: {err}", script.display());
                    1
                }
            }
        }
    }
}
