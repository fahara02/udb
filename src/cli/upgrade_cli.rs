//! `udb upgrade --check --from X --to Y [--repo <dir>] [--dsn <dsn>]`: list the
//! caller-visible breaking changes between two versions and find the ones that
//! touch this project. Each `### Breaking for callers` entry in CHANGELOG.md
//! (embedded in the binary) carries detectors and a fix:
//!
//! ```text
//! - **Upsert no longer fills missing columns.** …
//!   - detect: code: .Upsert(
//!   - detect: sql: SELECT COUNT(*) FROM app.orders WHERE status IS NULL
//!   - detect: file: .udb/native-services.json
//!   - detect: env: UDB_SOME_SETTING
//!   - fix: send whole rows to Upsert, or use Update for partial changes.
//! ```
//!
//! `code` is a literal substring searched in the repo's source files; `sql` is a
//! read-only probe whose first column counts affected rows; `file` is a relative
//! path found anywhere under the repo; `env` is a variable set in this process's
//! environment or assigned in a `.env*` file under the repo.

use super::*;
use std::collections::{BTreeMap, BTreeSet};

const CHANGELOG: &str = include_str!("../../CHANGELOG.md");

/// Directories never searched for code detectors.
const SKIP_DIRS: &[&str] = &[
    ".git",
    "node_modules",
    "target",
    "vendor",
    "dist",
    "build",
    ".venv",
    "__pycache__",
];

/// Source file extensions searched for code detectors.
const SOURCE_EXTENSIONS: &[&str] = &[
    "go", "rs", "ts", "tsx", "js", "mjs", "py", "php", "java", "cs", "kt", "proto", "sql", "yaml",
    "yml", "json", "toml", "sh", "bash", "ps1", "cmd", "bat",
];

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) enum Detector {
    Code(String),
    Sql(String),
    File(String),
    Env(String),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct BreakingEntry {
    pub(crate) version: String,
    pub(crate) summary: String,
    pub(crate) detectors: Vec<Detector>,
    pub(crate) fix: String,
}

fn parse_version(text: &str) -> Option<(u64, u64, u64)> {
    let mut parts = text.trim().trim_start_matches('v').split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts
        .next()?
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()?;
    Some((major, minor, patch))
}

fn strip_ticks(text: &str) -> String {
    let text = text.trim();
    text.strip_prefix('`')
        .and_then(|inner| inner.strip_suffix('`'))
        .unwrap_or(text)
        .to_string()
}

/// Every breaking-for-callers entry of every release in `changelog`.
pub(crate) fn parse_breaking_entries(changelog: &str) -> Vec<BreakingEntry> {
    let mut entries = Vec::new();
    let mut version = String::new();
    let mut in_breaking = false;
    let mut current: Option<BreakingEntry> = None;
    for line in changelog.lines() {
        if let Some(heading) = line.strip_prefix("## ") {
            entries.extend(current.take());
            in_breaking = false;
            version = heading
                .trim_start_matches('[')
                .split(|c| c == ']' || c == ' ')
                .next()
                .unwrap_or_default()
                .to_string();
            continue;
        }
        if let Some(sub) = line.strip_prefix("### ") {
            entries.extend(current.take());
            in_breaking = sub.trim().eq_ignore_ascii_case("Breaking for callers");
            continue;
        }
        if !in_breaking {
            continue;
        }
        if let Some(item) = line.strip_prefix("- ") {
            entries.extend(current.take());
            current = Some(BreakingEntry {
                version: version.clone(),
                summary: item.trim().to_string(),
                detectors: Vec::new(),
                fix: String::new(),
            });
            continue;
        }
        let Some(entry) = current.as_mut() else {
            continue;
        };
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("- detect:") {
            let rest = rest.trim();
            if let Some(pattern) = rest.strip_prefix("code:") {
                entry.detectors.push(Detector::Code(strip_ticks(pattern)));
            } else if let Some(query) = rest.strip_prefix("sql:") {
                entry.detectors.push(Detector::Sql(strip_ticks(query)));
            } else if let Some(path) = rest.strip_prefix("file:") {
                entry.detectors.push(Detector::File(strip_ticks(path)));
            } else if let Some(name) = rest.strip_prefix("env:") {
                entry.detectors.push(Detector::Env(strip_ticks(name)));
            }
        } else if let Some(fix) = trimmed.strip_prefix("- fix:") {
            entry.fix = fix.trim().to_string();
        } else if !trimmed.is_empty() && entry.detectors.is_empty() && entry.fix.is_empty() {
            entry.summary.push(' ');
            entry.summary.push_str(trimmed);
        }
    }
    entries.extend(current.take());
    entries
        .into_iter()
        .filter(|entry| {
            !entry.summary.eq_ignore_ascii_case("none.")
                && !entry.summary.eq_ignore_ascii_case("none")
        })
        .collect()
}

/// Entries released after `from` up to and including `to`.
pub(crate) fn entries_between(
    entries: &[BreakingEntry],
    from: &str,
    to: &str,
) -> Result<Vec<BreakingEntry>, String> {
    let from = parse_version(from).ok_or_else(|| format!("--from '{from}' is not a version"))?;
    let to = parse_version(to).ok_or_else(|| format!("--to '{to}' is not a version"))?;
    Ok(entries
        .iter()
        .filter(|entry| {
            parse_version(&entry.version).is_some_and(|version| version > from && version <= to)
        })
        .cloned()
        .collect())
}

/// What one walk of the repo found, per detector text.
#[derive(Debug, Default)]
struct RepoHits {
    code: BTreeMap<String, Vec<String>>,
    files: BTreeMap<String, Vec<String>>,
    env: BTreeMap<String, Vec<String>>,
}

/// The literals a `code:` detector stands for: `A|b_c` is either name. Anything
/// else containing `|` is searched as written.
fn code_alternatives(needle: &str) -> Vec<&str> {
    let parts: Vec<&str> = needle.split('|').collect();
    let names = parts.iter().all(|part| {
        !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    });
    if names { parts } else { vec![needle] }
}

/// Every detector of every entry, answered by ONE walk of `root`: each file is
/// listed and read at most once however many releases are in the window.
///
/// `code` is searched in source files, `files` are relative paths found anywhere
/// under `root`, and `env` names are looked up in this process's environment and
/// in `.env*` assignments (`NAME=…` or `export NAME=…`).
fn scan_repo(
    root: &std::path::Path,
    code: &BTreeSet<String>,
    files: &BTreeSet<String>,
    env_names: &BTreeSet<String>,
    limit: usize,
) -> RepoHits {
    let mut hits = RepoHits::default();
    for needle in code {
        hits.code.insert(needle.clone(), Vec::new());
    }
    for suffix in files {
        hits.files.insert(suffix.clone(), Vec::new());
    }
    for name in env_names {
        let found = hits.env.entry(name.clone()).or_default();
        if env::var(name).is_ok_and(|value| !value.trim().is_empty()) {
            found.push(format!("set in this process's environment ({name})"));
        }
    }
    if !hits.code.is_empty() || !hits.files.is_empty() || !hits.env.is_empty() {
        walk_repo(root, &mut hits, limit);
    }
    hits
}

fn walk_repo(dir: &std::path::Path, hits: &mut RepoHits, limit: usize) {
    let Ok(read) = fs::read_dir(dir) else {
        return;
    };
    for item in read.flatten() {
        let path = item.path();
        let name = item.file_name().to_string_lossy().to_string();
        if path.is_dir() {
            if !SKIP_DIRS.contains(&name.as_str()) {
                walk_repo(&path, hits, limit);
            }
            continue;
        }
        match_path(&path, &mut hits.files, limit);
        let searchable = path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| SOURCE_EXTENSIONS.contains(&ext));
        let code_wanted = searchable && hits.code.values().any(|found| found.len() < limit);
        let env_wanted =
            name.starts_with(".env") && hits.env.values().any(|found| found.len() < limit);
        if !code_wanted && !env_wanted {
            continue;
        }
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        if code_wanted {
            match_code(&path, &text, &mut hits.code, limit);
        }
        if env_wanted {
            match_env(&path, &text, &mut hits.env, limit);
        }
    }
}

fn match_path(path: &std::path::Path, files: &mut BTreeMap<String, Vec<String>>, limit: usize) {
    if files.is_empty() {
        return;
    }
    let parts: Vec<String> = path
        .components()
        .map(|part| part.as_os_str().to_string_lossy().to_string())
        .collect();
    for (suffix, found) in files.iter_mut() {
        let suffix: Vec<&str> = suffix
            .split(['/', '\\'])
            .filter(|part| !part.is_empty())
            .collect();
        if found.len() < limit
            && !suffix.is_empty()
            && parts.len() >= suffix.len()
            && parts[parts.len() - suffix.len()..]
                .iter()
                .zip(&suffix)
                .all(|(have, want)| have == want)
        {
            found.push(path.display().to_string());
        }
    }
}

fn match_code(
    path: &std::path::Path,
    text: &str,
    code: &mut BTreeMap<String, Vec<String>>,
    limit: usize,
) {
    for (needle, found) in code.iter_mut() {
        let literals = code_alternatives(needle);
        // Most files hold none of them: skip the line pass.
        if found.len() >= limit || !literals.iter().any(|literal| text.contains(literal)) {
            continue;
        }
        for (number, line) in text.lines().enumerate() {
            if literals.iter().any(|literal| line.contains(literal)) {
                found.push(format!("{}:{}", path.display(), number + 1));
                if found.len() >= limit {
                    break;
                }
            }
        }
    }
}

/// The hits of one breaking change in one file.
#[derive(Debug, PartialEq, Eq, serde::Serialize)]
struct FileHits {
    file: String,
    lines: Vec<usize>,
    /// The detectors that matched in it, as `code `X`` or `env `Y``.
    detectors: Vec<String>,
}

/// `hits` are (detector label, `path:line` or a plain sentence). One finding per
/// detector and file, its line numbers together; a hit with no line number is
/// kept as it is. The second value groups the same hits by file.
fn group_hits(hits: &[(String, String)]) -> (Vec<String>, Vec<FileHits>) {
    let mut found: Vec<(&str, &str, Vec<usize>)> = Vec::new();
    for (label, hit) in hits {
        let (place, line) = match hit
            .rsplit_once(':')
            .and_then(|(path, line)| Some((path, line.parse::<usize>().ok()?)))
        {
            Some((path, line)) => (path, Some(line)),
            None => (hit.as_str(), None),
        };
        let index = match found
            .iter()
            .position(|(have, at, _)| have == label && *at == place)
        {
            Some(index) => index,
            None => {
                found.push((label, place, Vec::new()));
                found.len() - 1
            }
        };
        found[index].2.extend(line);
    }
    let mut findings = Vec::new();
    let mut files: BTreeMap<&str, (BTreeSet<usize>, BTreeSet<&str>)> = BTreeMap::new();
    for (label, place, lines) in found {
        let numbers: Vec<String> = lines.iter().map(usize::to_string).collect();
        // An `env` hit from this process's environment names no file.
        let sentence = lines.is_empty() && place.starts_with("set in ");
        let joint = if sentence { "" } else { "at " };
        if numbers.is_empty() {
            findings.push(format!("{label} {joint}{place}"));
        } else {
            findings.push(format!("{label} at {place}:{}", numbers.join(",")));
        }
        if !sentence {
            let entry = files.entry(place).or_default();
            entry.0.extend(lines);
            entry.1.insert(label);
        }
    }
    let files = files
        .into_iter()
        .map(|(file, (lines, detectors))| FileHits {
            file: file.to_string(),
            lines: lines.into_iter().collect(),
            detectors: detectors.into_iter().map(str::to_string).collect(),
        })
        .collect();
    (findings, files)
}

fn match_env(
    path: &std::path::Path,
    text: &str,
    names: &mut BTreeMap<String, Vec<String>>,
    limit: usize,
) {
    for (name, found) in names.iter_mut() {
        if found.len() >= limit || !text.contains(name.as_str()) {
            continue;
        }
        for (number, line) in text.lines().enumerate() {
            let line = line.trim_start();
            let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
            if line
                .strip_prefix(name.as_str())
                .is_some_and(|rest| rest.trim_start().starts_with('='))
            {
                found.push(format!("{}:{}", path.display(), number + 1));
            }
        }
    }
}

/// `udb lint` warning kinds added after the first release: `(since, kind, what
/// it reports)`. A gate that fails on warnings can turn red on an upgrade even
/// though the protos did not change. A test keeps every warning kind of the
/// linter in this list or in [`FIRST_LINT_WARNINGS`].
const NEW_LINT_WARNINGS: &[(&str, &str, &str)] = &[
    (
        "0.5.29",
        "projection_option_unknown",
        "a projection option the runtime never reads",
    ),
    (
        "0.5.29",
        "projection_option_column_sensitive",
        "a projection that copies a PII column into another store",
    ),
    (
        "0.6.21",
        "option_not_enforced",
        "a proto option that is stored but changes nothing at run time",
    ),
    (
        "0.6.34",
        "enum_go_package_unknown",
        "an enum of another proto package with no go_package",
    ),
];

/// Warning kinds the linter had from the start.
#[cfg(test)]
const FIRST_LINT_WARNINGS: &[&str] = &[
    "manifest_warning",
    "table_shape_warning",
    "rls_enabled_no_policies",
    "soft_delete_column_missing",
    "security_classification_without_rls",
    "encryption_required_no_encrypted_columns",
    "pii_not_masked_in_logs",
    "blind_index_without_encryption",
    "duplicate_store_resource",
    "unsupported_projection_consistency_model",
    "is_jsonb_type_mismatch",
    "jsonb_missing_is_jsonb",
    "tsvector_source_without_is_tsvector",
];

/// Lint warning kinds added after `from` up to and including `to`.
fn lint_warnings_between(from: &str, to: &str) -> Vec<serde_json::Value> {
    let (Some(from), Some(to)) = (parse_version(from), parse_version(to)) else {
        return Vec::new();
    };
    NEW_LINT_WARNINGS
        .iter()
        .filter(|(since, _, _)| {
            parse_version(since).is_some_and(|version| version > from && version <= to)
        })
        .map(|(since, kind, reports)| {
            serde_json::json!({"since": since, "kind": kind, "reports": reports})
        })
        .collect()
}

pub(crate) fn run_upgrade_command(
    check: bool,
    from: String,
    to: String,
    repo: String,
    dsn: String,
) -> i32 {
    if !check {
        eprintln!("udb upgrade: only --check is supported (it reports, it changes nothing)");
        return 2;
    }
    let to = if to.trim().is_empty() {
        env!("CARGO_PKG_VERSION").to_string()
    } else {
        to
    };
    if from.trim().is_empty() {
        eprintln!("udb upgrade --check: pass --from <the version you run now>");
        return 2;
    }
    let entries = match entries_between(&parse_breaking_entries(CHANGELOG), &from, &to) {
        Ok(entries) => entries,
        Err(err) => {
            eprintln!("udb upgrade --check: {err}");
            return 2;
        }
    };
    let repo = if repo.trim().is_empty() {
        ".".to_string()
    } else {
        repo
    };
    let dsn = if dsn.trim().is_empty() {
        env::var("UDB_PG_DSN")
            .or_else(|_| env::var("DATABASE_URL"))
            .unwrap_or_default()
    } else {
        dsn
    };
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("udb upgrade --check: failed to create tokio runtime: {err}");
            return 1;
        }
    };
    let pool = if dsn.trim().is_empty() {
        None
    } else {
        runtime.block_on(async {
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(std::time::Duration::from_secs(10))
                .connect(&dsn)
                .await
                .map_err(|err| {
                    eprintln!("udb upgrade --check: SQL probes skipped, cannot connect: {err}")
                })
                .ok()
        })
    };
    let mut needles = BTreeSet::new();
    let mut suffixes = BTreeSet::new();
    let mut env_names = BTreeSet::new();
    for detector in entries.iter().flat_map(|entry| &entry.detectors) {
        match detector {
            Detector::Code(needle) => needles.insert(needle.clone()),
            Detector::File(suffix) => suffixes.insert(suffix.clone()),
            Detector::Env(name) => env_names.insert(name.clone()),
            Detector::Sql(_) => false,
        };
    }
    let found = scan_repo(
        std::path::Path::new(&repo),
        &needles,
        &suffixes,
        &env_names,
        50,
    );
    let mut affected = 0usize;
    let mut report = Vec::new();
    for entry in &entries {
        let mut hits = Vec::new();
        let mut probed = Vec::new();
        let mut unchecked = Vec::new();
        for detector in &entry.detectors {
            match detector {
                Detector::Code(needle) => hits.extend(
                    found.code[needle]
                        .iter()
                        .map(|hit| (format!("code `{needle}`"), hit.clone())),
                ),
                Detector::File(suffix) => hits.extend(
                    found.files[suffix]
                        .iter()
                        .map(|hit| (format!("file `{suffix}`"), hit.clone())),
                ),
                Detector::Env(name) => hits.extend(
                    found.env[name]
                        .iter()
                        .map(|hit| (format!("env `{name}`"), hit.clone())),
                ),
                Detector::Sql(query) => match pool.as_ref() {
                    None => unchecked.push(format!("sql probe needs --dsn: {query}")),
                    Some(pool) => {
                        // Read-only: every probe runs in a transaction that is
                        // rolled back, under a read-only setting.
                        let count = runtime.block_on(async {
                            let mut tx = pool.begin().await?;
                            sqlx::query("SET TRANSACTION READ ONLY")
                                .execute(&mut *tx)
                                .await?;
                            let count: i64 = sqlx::query_scalar(query).fetch_one(&mut *tx).await?;
                            tx.rollback().await?;
                            Ok::<i64, sqlx::Error>(count)
                        });
                        match count {
                            Ok(0) => {}
                            Ok(count) => {
                                probed.push(format!("sql probe matched {count} row(s): {query}"))
                            }
                            Err(err) => {
                                unchecked.push(format!("sql probe failed ({err}): {query}"))
                            }
                        }
                    }
                },
            }
        }
        let (mut findings, files) = group_hits(&hits);
        findings.extend(probed);
        let hit = !findings.is_empty();
        if hit {
            affected += 1;
        }
        report.push(serde_json::json!({
            "version": entry.version,
            "change": entry.summary,
            "affects_you": hit,
            "findings": findings,
            "files": files,
            "not_checked": unchecked,
            "fix": entry.fix,
        }));
    }
    eprintln!(
        "upgrade --check {from} -> {to}: {} breaking change(s), {affected} affect this project",
        entries.len()
    );
    let lint_warnings = lint_warnings_between(&from, &to);
    if !lint_warnings.is_empty() {
        eprintln!(
            "upgrade --check: {} lint warning kind(s) are new in this range; run `udb lint` \
             with the new version before a gate that fails on warnings does",
            lint_warnings.len()
        );
    }
    output_json(
        &serde_json::json!({
            "from": from,
            "to": to,
            "breaking_changes": entries.len(),
            "affected": affected,
            "changes": report,
            "new_lint_warnings": lint_warnings,
        }),
        "upgrade check",
    );
    if affected > 0 { 1 } else { 0 }
}

/// How this `udb` (`own`) relates to the release that last started on the database.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LedgerVersion {
    /// The same, or not recorded.
    Fits,
    /// This one is newer: normal before an upgrade.
    Newer(String),
    /// This one is older: it reads what the newer release added as changes to undo.
    Older(String),
}

fn compare_ledger_version(own: &str, recorded: Option<&str>) -> LedgerVersion {
    let Some(recorded) = recorded else {
        return LedgerVersion::Fits;
    };
    match (parse_version(own), parse_version(recorded)) {
        (Some(mine), Some(theirs)) if mine < theirs => LedgerVersion::Older(format!(
            "this udb is {own}, but the broker on this database is {recorded}. An older udb reads \
             what the newer release added as changes to undo, so its plans are wrong. Use udb \
             {recorded}"
        )),
        (Some(mine), Some(theirs)) if mine > theirs => LedgerVersion::Newer(format!(
            "this udb is {own}, but the broker on this database is still {recorded}: what is \
             planned here includes the changes of the upgrade itself"
        )),
        _ => LedgerVersion::Fits,
    }
}

/// Refuse a command that plans or changes a schema when a newer release runs on the
/// database; say so when an older one does. `label` starts the messages.
pub(crate) async fn check_ledger_version(
    runtime: &udb::DataBrokerRuntime,
    label: &str,
) -> Result<(), String> {
    let recorded = match runtime.ledger_broker_version().await {
        Ok(recorded) => recorded,
        // The command itself reports a database it cannot read.
        Err(_) => return Ok(()),
    };
    match compare_ledger_version(env!("CARGO_PKG_VERSION"), recorded.as_deref()) {
        LedgerVersion::Fits => Ok(()),
        LedgerVersion::Newer(message) => {
            eprintln!("{label}: note: {message}");
            Ok(())
        }
        LedgerVersion::Older(message) => Err(message),
    }
}

/// The readable form of `udb upgrade can-start`.
pub(crate) fn render_start_check(check: &udb::runtime::service::StartCheck) -> String {
    let own = env!("CARGO_PKG_VERSION");
    let mut out = String::new();
    match compare_ledger_version(own, check.ledger_version.as_deref()) {
        LedgerVersion::Fits => out.push_str(&format!(
            "ledger version: {}\n",
            check.ledger_version.as_deref().unwrap_or("not recorded")
        )),
        LedgerVersion::Newer(_) => out.push_str(&format!(
            "ledger version: {} (this is the upgrade to {own})\n",
            check.ledger_version.as_deref().unwrap_or_default()
        )),
        LedgerVersion::Older(_) => out.push_str(&format!(
            "ledger version: {} is newer than this {own}\n",
            check.ledger_version.as_deref().unwrap_or_default()
        )),
    }
    out.push_str(&format!("pending changes: {}\n", check.pending.len()));
    for change in &check.pending {
        out.push_str(&format!(
            "  [{}] {} {}",
            change.safety, change.kind, change.object
        ));
        if !change.reason.is_empty() {
            out.push_str(&format!(": {}", change.reason));
        }
        out.push('\n');
    }
    for warning in &check.warnings {
        out.push_str(&format!("warning: {warning}\n"));
    }
    for reason in &check.reasons {
        out.push_str(&format!("refused: {reason}\n"));
    }
    for item in &check.not_checked {
        out.push_str(&format!("not checked: {item}\n"));
    }
    out.push_str(&format!(
        "udb {own} {} on this database. Nothing was changed.",
        if check.starts {
            "would start"
        } else {
            "would NOT start"
        }
    ));
    out
}

/// `udb upgrade can-start`: exit 0 would start, 1 would refuse.
pub(crate) fn run_can_start_command(
    proto_root: &std::path::Path,
    namespace: &str,
    dsn: &str,
    json: bool,
) -> i32 {
    if !dsn.trim().is_empty() {
        #[allow(unused_unsafe)]
        unsafe {
            env::set_var("UDB_PG_DSN", dsn);
        }
    }
    // Parsed and built as `udb serve` does; the start adds the native tables.
    let (schemas, manifest) =
        match parse_project_schemas(proto_root, namespace).and_then(|(schemas, _)| {
            CatalogManifest::from_schemas(&schemas)
                .map(|manifest| (schemas, manifest))
                .map_err(|err| format!("failed to build catalog manifest: {err}"))
        }) {
            Ok(parsed) => parsed,
            Err(err) => {
                eprintln!("upgrade can-start: refused: {err}");
                return 1;
            }
        };
    // The same stack as `serve`: the lifecycle is deep.
    let stack_size = serve_thread_stack_size();
    let checking = std::thread::Builder::new()
        .name("udb-can-start".to_string())
        .stack_size(stack_size)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_stack_size(stack_size)
                .build()
                .map_err(|err| format!("failed to create tokio runtime: {err}"))?;
            Ok::<_, String>(runtime.block_on(udb::runtime::service::would_start(
                udb::runtime::config::UdbConfig::from_merged_env(),
                manifest,
                schemas,
            )))
        })
        .map_err(|err| format!("failed to spawn the check thread: {err}"))
        .and_then(|thread| {
            thread
                .join()
                .unwrap_or_else(|_| Err("the check panicked".to_string()))
        });
    let check = match checking {
        Ok(check) => check,
        Err(err) => {
            eprintln!("upgrade can-start: {err}");
            return 1;
        }
    };
    if json {
        output_json(&check, "start check");
    } else {
        println!("{}", render_start_check(&check));
    }
    i32::from(!check.starts)
}

/// Whether the broker to go back to derives stored reviewed plans anew at its start: every
/// release before 0.6.32, and one that was not named.
fn rederives_reviewed_plans(older_version: &str) -> Result<bool, String> {
    if older_version.trim().is_empty() {
        return Ok(true);
    }
    parse_version(older_version)
        .map(|version| version < (0, 6, 32))
        .ok_or_else(|| format!("--older-version '{older_version}' is not a version"))
}

/// What applying `target` through a reviewed transition does to the broker on the
/// recorded schema. `None`: nothing was recorded yet (a first install), or the schema
/// stays the same.
pub(crate) async fn older_broker_impact(
    runtime: &udb::DataBrokerRuntime,
    target: &CatalogManifest,
) -> Result<Option<udb::migration::step_back::OlderBrokerImpact>, String> {
    let message = |err: tonic::Status| {
        format!(
            "could not read the recorded schema to tell whether an older broker still starts: {}",
            err.message()
        )
    };
    let Some((checksum, _, _, version)) = runtime
        .list_recorded_manifests(1)
        .await
        .map_err(message)?
        .into_iter()
        .next()
    else {
        return Ok(None);
    };
    let recorded = runtime
        .load_manifest_by_checksum(&checksum)
        .await
        .map_err(message)?
        .ok_or_else(|| format!("the recorded schema {checksum} is gone"))?;
    let rederives = rederives_reviewed_plans(&version)?;
    Ok(udb::migration::step_back::older_broker_impact(
        &version, &recorded, target, rederives,
    ))
}

/// The flag that accepts a change only a backup restore can undo.
pub(crate) const ACCEPT_RESTORE_ONLY: &str = "--accept-restore-only";

/// `udb upgrade step-back`: exit 0 done or safe to do, 3 refused, 1 failed.
pub(crate) fn run_step_back_command(
    to: String,
    older_version: String,
    confirmed: bool,
    dsn: String,
) -> i32 {
    let rederives_plans = match rederives_reviewed_plans(&older_version) {
        Ok(answer) => answer,
        Err(err) => {
            eprintln!("upgrade step-back: {err}");
            return 1;
        }
    };
    with_catalog_runtime("upgrade step-back", Some(&dsn), |rt| async move {
        let report = match udb::migration::step_back::step_back(
            &rt,
            &to,
            confirmed,
            rederives_plans,
        )
        .await
        {
            Ok(report) => report,
            Err(err) => {
                eprintln!("upgrade step-back: {err}");
                return 1;
            }
        };
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_default()
        );
        if !report.blockers.is_empty() {
            eprintln!(
                "upgrade step-back: refused, nothing changed: an older broker could not start on \
                 or work with this database (see \"blockers\"). Restore a backup to go back."
            );
            3
        } else if report.applied {
            eprintln!("upgrade step-back: done. Start the older broker now.");
            0
        } else {
            eprintln!(
                "upgrade step-back: safe, nothing changed yet. Stop every newer broker, then \
                 repeat with --yes."
            );
            0
        }
    })
}

#[cfg(test)]
mod upgrade_cli_tests {
    use super::{
        BTreeSet, CHANGELOG, Detector, FIRST_LINT_WARNINGS, NEW_LINT_WARNINGS, entries_between,
        lint_warnings_between, parse_breaking_entries, scan_repo,
    };

    fn set(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    const SAMPLE: &str = "# Changelog\n\n## [0.5.30] - 2026-10-09\n\n### Breaking for callers\n\n- None.\n\n## [0.5.29] - 2026-10-08\n\n### Added\n\n- something\n\n### Breaking for callers\n\n- **Upsert no longer fills missing columns.**\n  Partial rows fail.\n  - detect: code: `.Upsert(`\n  - detect: sql: SELECT 0\n  - fix: send whole rows, or use Update.\n\n## [0.5.28] - 2026-10-07\n\n### Breaking for callers\n\n- **old change**\n  - fix: nothing\n";

    #[test]
    fn parses_entries_with_detectors_and_skips_none() {
        let entries = parse_breaking_entries(SAMPLE);
        assert_eq!(entries.len(), 2);
        let first = &entries[0];
        assert_eq!(first.version, "0.5.29");
        assert!(first.summary.contains("Partial rows fail."));
        assert_eq!(
            first.detectors,
            vec![
                Detector::Code(".Upsert(".into()),
                Detector::Sql("SELECT 0".into())
            ]
        );
        assert_eq!(first.fix, "send whole rows, or use Update.");
    }

    #[test]
    fn hits_of_one_change_are_grouped_by_file() {
        let hit = |label: &str, at: &str| (label.to_string(), at.to_string());
        let (findings, files) = super::group_hits(&[
            hit("code `A`", r"C:\app\a.go:3"),
            hit("code `A`", r"C:\app\a.go:9"),
            hit("code `B`", r"C:\app\a.go:4"),
            hit("code `A`", "b.go:1"),
            hit("env `X`", "set in this process's environment (X)"),
        ]);
        assert_eq!(
            findings,
            [
                r"code `A` at C:\app\a.go:3,9",
                r"code `B` at C:\app\a.go:4",
                "code `A` at b.go:1",
                "env `X` set in this process's environment (X)",
            ]
        );
        assert_eq!(files.len(), 2, "no file for the environment: {files:?}");
        let a = files.iter().find(|f| f.file.ends_with("a.go"));
        assert_eq!(a.map(|f| f.lines.clone()), Some(vec![3, 4, 9]));
        assert_eq!(super::group_hits(&[]).0, Vec::<String>::new());
    }

    #[test]
    fn an_older_udb_is_told_from_a_newer_one() {
        use super::{LedgerVersion, compare_ledger_version};
        assert_eq!(compare_ledger_version("0.6.33", None), LedgerVersion::Fits);
        assert_eq!(
            compare_ledger_version("0.6.33", Some("0.6.33")),
            LedgerVersion::Fits
        );
        assert!(matches!(
            compare_ledger_version("0.6.33", Some("0.6.34")),
            LedgerVersion::Older(message) if message.contains("0.6.33") && message.contains("0.6.34")
        ));
        assert!(matches!(
            compare_ledger_version("0.10.0", Some("0.6.34")),
            LedgerVersion::Newer(_)
        ));
    }

    #[test]
    fn only_a_named_newer_release_leaves_reviewed_plans_alone() {
        for (version, rederives) in [("", true), ("0.6.30", true), ("v0.6.32", false)] {
            assert_eq!(super::rederives_reviewed_plans(version), Ok(rederives));
        }
        assert!(super::rederives_reviewed_plans("latest").is_err());
    }

    #[test]
    fn selects_the_version_window() {
        let entries = parse_breaking_entries(SAMPLE);
        let window = entries_between(&entries, "0.5.28", "0.5.30").unwrap();
        assert_eq!(window.len(), 1);
        assert_eq!(window[0].version, "0.5.29");
        assert!(
            entries_between(&entries, "0.5.29", "0.5.30")
                .unwrap()
                .is_empty()
        );
        assert!(entries_between(&entries, "x", "0.5.30").is_err());
    }

    #[test]
    fn parses_file_and_env_detectors() {
        let sample = "## [0.6.0] - Unreleased\n\n### Breaking for callers\n\n- **moved**\n  - detect: file: `.udb/native-services.json`\n  - detect: env: `UDB_X`\n  - fix: move it.\n";
        let entries = parse_breaking_entries(sample);
        assert_eq!(
            entries[0].detectors,
            vec![
                Detector::File(".udb/native-services.json".into()),
                Detector::Env("UDB_X".into())
            ]
        );
    }

    #[test]
    fn file_and_env_detectors_find_nested_hits() {
        let root = std::env::temp_dir().join(format!("udb-upgrade-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join("apps/web/.udb")).expect("mkdir");
        std::fs::write(root.join("apps/web/.udb/native-services.json"), "{}").expect("write");
        std::fs::write(
            root.join("apps/web/.env.production"),
            "A=1\nexport UDB_UPGRADE_TEST_FLAG=true\n",
        )
        .expect("write env");
        let suffix = ".udb/native-services.json";
        let flag = "UDB_UPGRADE_TEST_FLAG";
        let found = scan_repo(
            &root,
            &set(&[]),
            &set(&[suffix]),
            &set(&[flag, "UDB_UPGRADE_TEST"]),
            10,
        );
        assert_eq!(found.files[suffix].len(), 1, "{found:?}");
        assert_eq!(found.env[flag].len(), 1, "{found:?}");
        assert!(found.env[flag][0].ends_with(":2"), "{found:?}");
        assert!(
            found.env["UDB_UPGRADE_TEST"].is_empty(),
            "a prefix of another name is not a hit: {found:?}"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn one_walk_answers_every_code_detector() {
        let root = std::env::temp_dir().join(format!("udb-upgrade-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join("svc")).expect("mkdir");
        std::fs::create_dir_all(root.join("vendor")).expect("mkdir");
        std::fs::write(
            root.join("svc/a.go"),
            "x.ListSessions()\ny.list_sessions()\nz || w\nListSessions\n",
        )
        .expect("write");
        std::fs::write(root.join("vendor/b.go"), "ListSessions\n").expect("write");
        std::fs::write(root.join("notes.txt"), "ListSessions\n").expect("write");
        let either = "ListSessions|list_sessions";
        let found = scan_repo(
            &root,
            &set(&[either, "z || w", "ListSessions", "Absent"]),
            &set(&[]),
            &set(&[]),
            2,
        );
        assert_eq!(found.code[either].len(), 2, "capped: {found:?}");
        assert_eq!(found.code["z || w"].len(), 1, "{found:?}");
        assert_eq!(found.code["ListSessions"].len(), 2, "{found:?}");
        assert!(found.code["ListSessions"][1].ends_with(":4"), "{found:?}");
        assert!(found.code["Absent"].is_empty(), "{found:?}");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn lists_lint_warnings_new_in_the_window() {
        let new = lint_warnings_between("0.6.20", "0.6.21");
        assert_eq!(new.len(), 1);
        assert_eq!(new[0]["kind"], "option_not_enforced");
        assert!(lint_warnings_between("0.6.21", "0.6.31").is_empty());
    }

    /// A new warning kind must say which release introduced it.
    #[test]
    fn every_lint_warning_kind_has_a_release() {
        let linter = include_str!("../generation/lint.rs").replace("\r\n", "\n");
        let linter = linter.split("#[cfg(test)]").next().unwrap_or_default();
        let kinds: Vec<&str> = linter
            .split("LintSeverity::Warning,")
            .skip(1)
            // `kind: <expr>,` in a struct literal, or the literal alone.
            // A conditional severity has no kind right after it.
            .filter_map(|item| {
                let item = item.trim_start();
                let item = item.strip_prefix("kind: ").unwrap_or(item);
                if item.starts_with("OPTION_NOT_ENFORCED_KIND") {
                    Some(udb::generation::lint::OPTION_NOT_ENFORCED_KIND)
                } else {
                    item.strip_prefix('"')
                        .and_then(|rest| rest.split('"').next())
                }
            })
            .collect();
        assert!(kinds.len() >= 16, "{kinds:?}");
        for kind in kinds {
            assert!(
                FIRST_LINT_WARNINGS.contains(&kind)
                    || NEW_LINT_WARNINGS.iter().any(|(_, new, _)| *new == kind),
                "add `{kind}` to NEW_LINT_WARNINGS with the release it ships in"
            );
        }
    }

    /// Every 0.6.0 removal ships a breaking entry with a fix; the detectable
    /// ones carry a detector.
    #[test]
    fn the_0_6_0_removals_carry_fixes_and_detectors() {
        let entries = entries_between(&parse_breaking_entries(CHANGELOG), "0.5.99", "0.6.0")
            .expect("version window");
        assert!(entries.len() >= 9, "{}", entries.len());
        assert!(entries.iter().all(|entry| !entry.fix.is_empty()));
        let detectors: Vec<&Detector> = entries.iter().flat_map(|e| &e.detectors).collect();
        for expected in [
            Detector::Code("RawAPIKey".into()),
            Detector::File(".udb/native-services.json".into()),
            Detector::Env("UDB_ALLOW_LEGACY_PUT_POLICY".into()),
            Detector::Code("authz seed".into()),
            Detector::Code("policy-seed".into()),
            Detector::Code("\"from_label\"".into()),
        ] {
            assert!(detectors.contains(&&expected), "missing {expected:?}");
        }
    }
}
