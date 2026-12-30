//! main.rs split — output (Phase H).
use super::*;
use std::collections::HashSet;
use std::sync::OnceLock;

pub(crate) fn output_json<T: Serialize>(value: &T, label: &str) {
    let mut value = match serde_json::to_value(value) {
        Ok(value) => value,
        Err(err) => {
            eprintln!("failed to serialize {label} JSON: {err}");
            process::exit(1);
        }
    };
    redact_sensitive_json(&mut value);
    // #216: stream the pretty JSON straight into a buffered stdout handle
    // instead of building a throwaway `String` per call.
    let stdout = std::io::stdout();
    if let Err(err) = write_json_value(stdout.lock(), &value) {
        // A downstream reader that closed the pipe early (`udb … | head`)
        // surfaces as BrokenPipe (EPIPE / os error 109). That is the normal
        // end of a consumer, not a failure: exit cleanly and silently instead
        // of the old exit(1)+stderr, which printed a spurious error line. The
        // matching cover for the many raw `println!` sites is the panic hook
        // in mod.rs (`install_broken_pipe_panic_hook`).
        if err.kind() == std::io::ErrorKind::BrokenPipe {
            process::exit(0);
        }
        eprintln!("failed to write {label} JSON to stdout: {err}");
        process::exit(1);
    }
}

/// Stream pretty JSON to `writer` through a buffered handle, recovering the
/// underlying `io::ErrorKind` (notably `BrokenPipe`) on failure.
///
/// `serde_json::to_writer_pretty` returns a `serde_json::Error`; converting it
/// with `io::Error::from` preserves the original `io::ErrorKind` when the
/// failure was an IO error (e.g. a closed pipe), so `output_json` can
/// special-case `BrokenPipe`. Kept separate from `output_json` so it is
/// unit-testable against an early-closing writer without terminating the test
/// process via `process::exit`.
fn write_json_value<W: std::io::Write>(
    writer: W,
    value: &serde_json::Value,
) -> std::io::Result<()> {
    use std::io::Write;
    let mut writer = std::io::BufWriter::new(writer);
    serde_json::to_writer_pretty(&mut writer, value).map_err(std::io::Error::from)?;
    writeln!(writer)?;
    writer.flush()
}

pub(crate) fn redact_sensitive_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            // A one-time key reveal (UDB_SHOW_SECRET=1) stamps `secret_revealed:
            // true` on the result object. In that case the one-time secret in
            // the SAME object must pass through — otherwise the "store this key
            // now" note prints but the key itself is redacted and unrecoverable.
            let revealed = map
                .get("secret_revealed")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            for (key, child) in map.iter_mut() {
                if is_sensitive_output_key(key) && !(revealed && is_revealable_secret_key(key)) {
                    *child = serde_json::Value::String("[REDACTED]".to_string());
                } else {
                    redact_sensitive_json(child);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                redact_sensitive_json(item);
            }
        }
        _ => {}
    }
}

fn is_sensitive_output_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase();
    if descriptor_sensitive_output_keys().contains(normalized.as_str()) {
        return true;
    }
    matches!(
        normalized.as_str(),
        "token"
            | "access_token"
            | "refresh_token"
            | "bearer_token"
            | "session_id"
            | "session_token"
            | "csrf_token"
            | "plain_key"
            | "api_key"
            // NOTE: `key_id` / `key_prefix` are public identifiers used in REST
            // paths and the admin UI, and `key` is the generic identifier field
            // of an api-key create result — redacting them made the create
            // output unusable for later get/delete/patch. The actual secret is
            // `plain_key` / `key_hash`, which remain redacted.
            | "key_hash"
            | "secret"
            | "totp_secret"
            | "totp_qr_uri"
            | "otp_id"
            | "mfa_otp_id"
            | "operation_id"
    )
}

fn descriptor_sensitive_output_keys() -> &'static HashSet<String> {
    static KEYS: OnceLock<HashSet<String>> = OnceLock::new();
    KEYS.get_or_init(|| {
        let manifest = udb::runtime::descriptor_manifest::descriptor_contract_manifest_static();
        manifest
            .messages
            .iter()
            .flat_map(|message| &message.fields)
            .filter(|field| {
                let scalar = &field.scalar_security;
                let column = field.db_column_security.as_ref();
                scalar.sensitive
                    || scalar.encrypted_security
                    || scalar.log_redacted
                    || column.is_some_and(|security| {
                        matches!(security.output_view, 1 | 6)
                            || matches!(security.redaction_strategy, 3 | 4)
                    })
            })
            .map(|field| field.name.to_ascii_lowercase())
            .collect()
    })
}

/// Keys whose value is a one-time secret that the user explicitly asked to
/// reveal (via `secret_revealed: true`). Only these are exempt from redaction
/// on a reveal — long-lived secrets (`key_hash`, `token`, …) stay redacted.
fn is_revealable_secret_key(key: &str) -> bool {
    matches!(key.to_ascii_lowercase().as_str(), "plain_key" | "api_key")
}

pub(crate) fn print_startup_lifecycle_human(report: &StartupLifecycleReport) {
    let command = if report.dry_run {
        "dry-run"
    } else if report.force_sync {
        "force-sync"
    } else {
        "startup"
    };
    let outcome = if report.completed && report.errors.is_empty() {
        "completed"
    } else if report.errors.is_empty() {
        "stopped"
    } else {
        "failed"
    };

    print_report_log_line(
        "INFO",
        &format!(
            "UDB {command} {outcome} run_id={} state={}",
            report.run_id, report.state
        ),
    );
    print_report_log_line(
        "INFO",
        &format!(
            "summary applied_sql_artifacts={} verified_tables={} verified_vector_collections={} verified_object_buckets={}",
            report.applied_sql_artifacts,
            report.verified_tables,
            report.verified_vector_collections,
            report.verified_object_buckets
        ),
    );

    for step in &report.steps {
        if let Some((phase, message)) = step.split_once(": ") {
            print_report_log_line("INFO", &format!("{phase:<19} {message}"));
        } else {
            print_report_log_line("INFO", step);
        }
    }

    if !report.dry_run_plan.is_empty() {
        print_report_log_line(
            "INFO",
            &format!("dry_run_plan {} SQL artifact(s)", report.dry_run_plan.len()),
        );
    }
    for warning in &report.warnings {
        print_report_log_line("WARN", warning);
    }
    for error in &report.errors {
        print_report_log_line("ERROR", error);
    }
}

pub(crate) fn print_report_log_line(level: &str, message: &str) {
    let time = chrono::Local::now().format("%H:%M");
    let level = match level {
        "WARN" => "WARN ",
        "ERROR" => "ERROR",
        _ => "INFO ",
    };
    let colors = env::var("NO_COLOR").is_err()
        && env::var("UDB_NO_COLOR")
            .map(|value| !matches!(value.as_str(), "1" | "true"))
            .unwrap_or(true);

    if colors {
        const RESET: &str = "\x1b[0m";
        const BOLD: &str = "\x1b[1m";
        const DIM: &str = "\x1b[2m";
        const GREEN: &str = "\x1b[32m";
        const YELLOW: &str = "\x1b[33m";
        const RED: &str = "\x1b[91m";

        let color = match level {
            "WARN " => YELLOW,
            "ERROR" => RED,
            _ => GREEN,
        };
        eprintln!("{DIM}{time}{RESET} {BOLD}{color}{level}{RESET} {message}");
    } else {
        eprintln!("{time} {level} {message}");
    }
}

pub(crate) fn env_truthy(name: &str) -> bool {
    env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

pub(crate) fn fatal_json<T>(label: &str, err: serde_json::Error) -> T {
    eprintln!("{label}: {err}");
    process::exit(1);
}

/// Load a prior `CatalogManifest` for drift comparison.
///
/// Checks (in order):
/// 1. `--prior <path>` CLI flag in `args`
/// 2. `UDB_PRIOR_MANIFEST_PATH` env-var
///
/// Returns `None` only when NEITHER is set. If a prior was explicitly requested
/// but cannot be read or parsed, this exits non-zero rather than continuing.
///
/// It used to warn and continue "without diff", which is a fail-open: with no
/// prior, every table diffs as new, so a tree with zero real changes reported
/// ~100 auto-safe operations and `has_drift: true`. The warning went to stderr
/// while the JSON said 100 changes, so a pipeline reading the exit code or the
/// report never saw it. The most common cause is passing the output of
/// `udb catalog` (a ProtoCatalog) where a CatalogManifest is required.
/// `udb plan`: warn (stderr) for every role that has grants on existing
/// entities but none on an entity this plan creates, with the exact entry to
/// add. Policies come from `--policies <file>`, else `UDB_ABAC_POLICY_FILE`;
/// without either nothing is checked. Never fails the plan.
pub(crate) fn warn_new_entities_without_role_grants(
    args: &[String],
    plan: &udb::migration::plan::MigrationPlan,
) {
    let flag = |name: &str| {
        args.windows(2)
            .find(|w| w[0] == name)
            .map(|w| w[1].trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let Some(file) = flag("--policies").or_else(|| {
        env::var("UDB_ABAC_POLICY_FILE")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    }) else {
        return;
    };
    let policies = match super::ops_cli::load_policy_file(&file) {
        Ok(policies) => policies,
        Err(err) => {
            eprintln!("warning[policy_grant] could not read {file} to check new entities: {err}");
            return;
        }
    };
    let new_entities: Vec<(String, String)> = plan
        .changes
        .iter()
        .filter(|change| change.kind == udb::migration::diff::ChangeKind::CreateTable)
        .filter_map(|change| {
            plan.manifest
                .tables
                .iter()
                .find(|table| table.schema == change.schema && table.table == change.table)
                .map(|table| {
                    (
                        table.message_fqn(),
                        format!("{}.{}", table.schema, table.table),
                    )
                })
        })
        // The broker's own `udb_*` tables are governed by native-RPC policy.
        .filter(|(_, schema_table)| !schema_table.starts_with("udb_"))
        .collect();
    let tenant = flag("--tenant")
        .or_else(|| env::var("UDB_TENANT_ID").ok())
        .unwrap_or_default();
    for missing in
        udb::runtime::authz::missing_role_grants_for_new_entities(&policies, &new_entities)
    {
        eprintln!("warning[policy_grant] {}", missing.message(&file, &tenant));
    }
}

/// What the database of `--dsn` was last given, and what its rows say about the change.
pub(crate) struct AppliedSchema {
    pub(crate) manifest: Option<CatalogManifest>,
    runtime: tokio::runtime::Runtime,
    broker: DataBrokerRuntime,
}

impl AppliedSchema {
    /// `None` without `--dsn`. Exits when the database cannot be read: a plan against
    /// nothing would call every table new.
    pub(crate) fn from_args(args: &[String]) -> Option<Self> {
        let value = |flag: &str| {
            args.windows(2)
                .find(|w| w[0] == flag)
                .map(|w| w[1].trim().to_string())
        };
        let dsn = value("--dsn").filter(|dsn| !dsn.is_empty())?;
        let stop = |message: String| -> ! {
            eprintln!("error: {message}");
            std::process::exit(1);
        };
        if value("--prior").is_some() {
            stop("give either --prior or --dsn: both name the schema to compare with".to_string());
        }
        #[allow(unused_unsafe)]
        unsafe {
            env::set_var("UDB_PG_DSN", dsn);
        }
        let runtime = tokio::runtime::Runtime::new()
            .unwrap_or_else(|err| stop(format!("failed to create tokio runtime: {err}")));
        let loaded = runtime.block_on(async {
            let broker = DataBrokerRuntime::from_env().await;
            if broker.pg_pool_clone().is_none() {
                return Err("could not connect to the database of --dsn".to_string());
            }
            super::upgrade_cli::check_ledger_version(&broker, "plan").await?;
            let checksum = broker
                .load_last_manifest_checksum_if_exists()
                .await
                .map_err(|err| err.message().to_string())?;
            let manifest = match checksum {
                None => None,
                Some(checksum) => broker
                    .load_manifest_by_checksum(&checksum)
                    .await
                    .map_err(|err| err.message().to_string())?,
            };
            Ok((broker, manifest))
        });
        match loaded {
            Err(err) => stop(err),
            Ok((broker, manifest)) => {
                match &manifest {
                    Some(manifest) => eprintln!(
                        "compared with the schema last applied to this database (checksum {})",
                        manifest.checksum_sha256
                    ),
                    None => eprintln!("UDB has applied no schema to this database yet"),
                }
                Some(Self {
                    manifest,
                    runtime,
                    broker,
                })
            }
        }
    }

    /// Whether the rows the database holds allow `changes`. Read only.
    pub(crate) fn check_rows(
        &self,
        target: &CatalogManifest,
        changes: &[udb::migration::diff::ChangeOperation],
    ) -> udb::migration::row_check::RowCheckReport {
        let checked = self.runtime.block_on(async {
            let pool = self
                .broker
                .pg_pool_clone()
                .ok_or("no database connection")?;
            let mut connection = pool.acquire().await.map_err(|err| err.to_string())?;
            udb::migration::row_check::check_existing_rows(
                &mut connection,
                target,
                changes,
                udb::migration::row_check::OwnSql::MayRunFirst,
            )
            .await
            .map_err(|err| err.to_string())
        });
        let report = checked.unwrap_or_else(|err: String| {
            eprintln!("error: the existing rows could not be checked: {err}");
            std::process::exit(1);
        });
        for note in &report.notes {
            eprintln!("note: {note}");
        }
        match report.refusal() {
            Some(refusal) => eprintln!("error: {refusal}"),
            None => eprintln!(
                "existing rows: {} rule(s) checked, none broken",
                report.checked
            ),
        }
        report
    }
}

/// Print `report` with the row check of the live database added to it.
pub(crate) fn output_json_with_rows(
    report: &impl serde::Serialize,
    rows: Option<&udb::migration::row_check::RowCheckReport>,
    label: &str,
) {
    let mut value = serde_json::to_value(report)
        .unwrap_or_else(|err| fatal_json(&format!("failed to serialize {label}"), err));
    if let (Some(rows), Some(object)) = (rows, value.as_object_mut()) {
        object.insert("existing_rows".to_string(), serde_json::json!(rows));
    }
    output_json(&value, label);
}

pub(crate) fn load_prior_manifest_from_args(args: &[String]) -> Option<CatalogManifest> {
    let path = args
        .windows(2)
        .find(|w| w[0] == "--prior")
        .map(|w| w[1].clone())
        .or_else(|| {
            env::var("UDB_PRIOR_MANIFEST_PATH")
                .ok()
                .filter(|v| !v.is_empty())
        })?;
    match fs::read_to_string(&path) {
        Ok(content) => match serde_json::from_str::<CatalogManifest>(&content) {
            Ok(manifest) => {
                eprintln!("loaded prior manifest from {path}");
                Some(manifest)
            }
            Err(err) => {
                eprintln!(
                    "error: '{path}' is not a catalog manifest: {err}
                     
                     A prior manifest was requested, so continuing without one would be worse than 
                     stopping: with no prior every table diffs as NEW, and a tree with no real 
                     changes reports a large auto-safe count with has_drift=true.
                     
                     If this file came from `udb catalog`, that is the wrong command — it prints the 
                     parsed proto catalog, not a manifest. Produce a prior with:
                     
                       UDB_MANIFEST_EXPORT_PATH={path} udb manifest-export <proto-root>
"
                );
                std::process::exit(1);
            }
        },
        Err(err) => {
            eprintln!(
                "error: could not read prior manifest '{path}': {err}
                 A prior was requested, so this stops rather than silently diffing against nothing."
            );
            std::process::exit(1);
        }
    }
}

/// Load authorization (Casbin `AuthzPolicy`) rules from `UDB_ABAC_POLICY_FILE`
/// (a JSON array of AuthzPolicy objects). Returns an empty Vec only when the
/// env-var is unset.
pub(crate) fn load_authz_policies_for_lint() -> Result<Vec<AuthzPolicy>, String> {
    let path = match env::var("UDB_ABAC_POLICY_FILE") {
        Ok(p) if !p.is_empty() => p,
        _ => {
            eprintln!("UDB_ABAC_POLICY_FILE is not set; linting against empty policy set");
            return Ok(Vec::new());
        }
    };
    load_authz_policies_from_file(&path)
}

pub(crate) fn load_authz_policies_from_file(path: &str) -> Result<Vec<AuthzPolicy>, String> {
    let content = fs::read_to_string(path)
        .map_err(|err| format!("failed to read authorization policy file '{path}': {err}"))?;
    let policies = serde_json::from_str::<Vec<AuthzPolicy>>(&content)
        .map_err(|err| format!("failed to parse authorization policy file '{path}': {err}"))?;
    eprintln!("loaded {} policies from {path}", policies.len());
    Ok(policies)
}

/// Escape and quote a string as a PostgreSQL string literal (single-quoted, escaping `'`).
pub(crate) fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

// ── Compatibility matrix ──────────────────────────────────────────────────────

#[cfg(test)]
mod broken_pipe_tests {
    use super::write_json_value;
    use std::io::{Error, ErrorKind, Write};

    /// A writer that emulates a downstream reader which closed the pipe early
    /// (`udb … | head`): every write and flush fails with `BrokenPipe` — the
    /// same kind std maps EPIPE (os error 32, Unix) and ERROR_BROKEN_PIPE (os
    /// error 109, Windows) to. Deterministic and identical on both platforms.
    struct BrokenPipeWriter;

    impl Write for BrokenPipeWriter {
        fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
            Err(Error::from(ErrorKind::BrokenPipe))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(Error::from(ErrorKind::BrokenPipe))
        }
    }

    #[test]
    fn small_output_surfaces_broken_pipe_from_flush() {
        // Small payload stays in the buffer until flush; the broken pipe
        // surfaces there. `output_json` maps this kind to a clean exit(0)
        // rather than panicking or printing to stderr.
        let value = serde_json::json!({ "ok": true, "label": "small" });
        let err = write_json_value(BrokenPipeWriter, &value)
            .expect_err("write to a closed pipe must return an error, not panic");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
    }

    #[test]
    fn large_output_surfaces_broken_pipe_mid_serialization() {
        // A large payload overflows the internal BufWriter, forcing a real
        // write mid-serialization — so the broken pipe surfaces from
        // `to_writer_pretty` (the `serde_json::Error` -> `io::Error::from`
        // branch), proving that path is recovered too, not just the final
        // flush. This is the "large-output against an early-closing reader"
        // case that used to blow up with a backtrace.
        let rows: Vec<String> = (0..4000).map(|i| format!("row-{i:010}")).collect();
        let value = serde_json::to_value(&rows).expect("serialize rows");
        let err = write_json_value(BrokenPipeWriter, &value)
            .expect_err("write to a closed pipe must return an error, not panic");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
    }
}
