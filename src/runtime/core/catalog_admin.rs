//! Continuation `impl DataBrokerRuntime` block (Phase F split of core.rs).
use super::*;

enum MigrationApplyOutcome {
    Applied,
    Verified,
}

type CatalogRecordRow = (
    Uuid,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    i64,
);

pub(super) fn migration_approval_tokens_match(provided: &str, stored: &str) -> bool {
    !provided.trim().is_empty()
        && !stored.trim().is_empty()
        && crate::runtime::authn::constant_time_eq(provided.trim(), stored.trim())
}

/// Migration resource operations are executed through the backend's native
/// `ResourceAdminExecutor`. Keep planning and apply validation on the same V2
/// capability truth so logical-only stores (notably Redis key namespaces) never
/// produce an operation that their executor deliberately rejects.
fn migration_has_native_resource_lifecycle(kind: &crate::backend::BackendKind) -> bool {
    kind.capabilities_v2().lifecycle.is_native_executor()
}

pub(super) fn catalog_admin_invalid_field(
    field: impl Into<String>,
    description: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::invalid_argument_fields(
        message,
        [(field.into(), description.into())],
    )
}

fn catalog_admin_policy_status(
    operation: &'static str,
    policy_decision_id: &'static str,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::policy_status(operation, policy_decision_id, message)
}

fn catalog_admin_policy_not_found_status(
    operation: &'static str,
    policy_decision_id: &'static str,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::NotFound,
        operation,
        policy_decision_id,
        message,
    )
}

pub(super) fn catalog_admin_schema_status(
    operation: &'static str,
    schema_code: &'static str,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::schema_status(
        tonic::Code::FailedPrecondition,
        "catalog",
        operation,
        schema_code,
        message,
    )
}

fn catalog_admin_not_found_status(
    operation: &'static str,
    schema_code: &'static str,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::schema_status(
        tonic::Code::NotFound,
        "catalog",
        operation,
        schema_code,
        message,
    )
}

fn migration_run_not_found_status(operation: &'static str) -> tonic::Status {
    catalog_admin_not_found_status(
        operation,
        "migration_run_not_found",
        "migration run not found",
    )
}

fn dlq_event_not_found_status(
    operation: &'static str,
    message: impl Into<String>,
) -> tonic::Status {
    catalog_admin_not_found_status(operation, "dlq_event_not_found", message)
}

fn dlq_event_not_found_or_not_replayable_status() -> tonic::Status {
    catalog_admin_not_found_status(
        "replay_dlq_event",
        "dlq_event_not_found_or_not_replayable",
        "DLQ event not found or not replayable",
    )
}

fn catalog_admin_capability_status(
    operation: &'static str,
    capability_required: &'static str,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::capability_status(
        "catalog_admin",
        operation,
        capability_required,
        message,
    )
}

pub(super) fn catalog_admin_internal_status(
    operation: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::internal_status("catalog_admin", operation, message)
}

/// A CDC slot exists but is not controlled by the caller's tenant/project, or
/// is not registered at all.
///
/// A replication slot is keyed by name alone, while the control row records the
/// tenant/project that owns it. Pause and resume are ownership-guarded, so a
/// caller aiming at someone else's slot changes nothing — and must be told so
/// rather than handed a success it can act on.
fn cdc_slot_not_controllable_status(operation: &'static str, slot_name: &str) -> tonic::Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::NotFound,
        format!("catalog_admin.{operation}"),
        "cdc_slot_not_controllable",
        format!(
            "CDC slot '{slot_name}' is not registered for this tenant/project, so the control had no effect"
        ),
    )
}

fn catalog_idempotency_required_status(operation: &'static str) -> tonic::Status {
    catalog_admin_invalid_field(
        "idempotency_key",
        "must be non-empty for durable catalog mutations",
        format!("{operation} idempotency_key is required"),
    )
}

fn catalog_idempotency_conflict_status(operation: &'static str) -> tonic::Status {
    catalog_admin_schema_status(
        operation,
        "catalog_idempotency_conflict",
        "idempotency_key was already used with a different catalog request",
    )
}

pub(super) fn catalog_request_fingerprint(parts: &[&[u8]]) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    format!("{:x}", hasher.finalize())
}

/// The request fingerprint an unreviewed `StageCatalog` stores beside its
/// idempotency key. A replay under the same key must reproduce it exactly, so
/// every input that makes two stage requests different is covered here.
pub(super) fn stage_catalog_request_fingerprint(
    project_id: &str,
    version: &str,
    request_sha256: &str,
    manifest_integrity_sha256: &str,
    compatibility_level: &str,
    reason: &str,
    actor: &str,
) -> String {
    catalog_request_fingerprint(&[
        b"STAGE",
        project_id.as_bytes(),
        version.as_bytes(),
        request_sha256.as_bytes(),
        manifest_integrity_sha256.as_bytes(),
        compatibility_level.as_bytes(),
        reason.as_bytes(),
        actor.as_bytes(),
    ])
}

/// The idempotency key `udb catalog stage` derives when the operator gives
/// none. It is built from the same full request fingerprint the stage stores,
/// so an identical retry replays the earlier stage and a request that differs
/// in any fingerprinted input (manifest bytes, integrity digest, compatibility
/// level, reason, actor) gets a fresh key instead of an idempotency conflict.
pub(super) fn cli_stage_idempotency_key(
    project_id: &str,
    version: &str,
    manifest_json: &[u8],
    compatibility_level: &str,
    reason: &str,
    actor: &str,
) -> Result<String, tonic::Status> {
    use sha2::{Digest, Sha256};

    let project_id = canonical_catalog_project_id(project_id)?;
    let version = version.trim();
    let manifest_value = parse_catalog_manifest_json(manifest_json)?;
    let manifest: CatalogManifest = serde_json::from_value(manifest_value).map_err(|err| {
        catalog_admin_invalid_field(
            "manifest_json",
            "must decode as a CatalogManifest",
            format!("manifest_json is not a CatalogManifest: {err}"),
        )
    })?;
    let request_sha256 = format!("{:x}", Sha256::digest(manifest_json));
    let manifest_integrity_sha256 =
        catalog_manifest_integrity_sha256("stage_catalog", &project_id, &manifest)?;
    let compatibility_level = compatibility_level.trim().to_ascii_lowercase();
    let fingerprint = stage_catalog_request_fingerprint(
        &project_id,
        version,
        &request_sha256,
        &manifest_integrity_sha256,
        &compatibility_level,
        reason,
        actor,
    );
    Ok(format!(
        "cli-stage:{project_id}:{version}:{}",
        &fingerprint[..32]
    ))
}

pub(super) fn canonical_catalog_project_id(project_id: &str) -> Result<String, tonic::Status> {
    let project_id = project_id.trim();
    if project_id.is_empty() {
        return Err(catalog_admin_invalid_field(
            "project_id",
            "must identify an explicit canonical project",
            "catalog project_id is required",
        ));
    }
    Ok(project_id.to_string())
}

pub(super) fn catalog_manifest_integrity_sha256(
    operation: &'static str,
    project_id: &str,
    manifest: &CatalogManifest,
) -> Result<String, tonic::Status> {
    use sha2::{Digest, Sha256};

    let canonical = serde_json::to_vec(manifest).map_err(|err| {
        catalog_admin_internal_status(
            operation,
            format!(
                "catalog manifest canonical serialization failed for project '{project_id}': {err}"
            ),
        )
    })?;
    Ok(format!("{:x}", Sha256::digest(canonical)))
}

fn validated_catalog_manifest(
    operation: &'static str,
    project_id: &str,
    manifest_json: &str,
    manifest_integrity_sha256: &str,
    schema_checksum_sha256: &str,
    checksum_kind: &str,
    validation_checksum_sha256: &str,
    compatibility_evidence_sha256: &str,
) -> Result<CatalogManifest, tonic::Status> {
    let value: serde_json::Value = serde_json::from_str(manifest_json).map_err(|err| {
        catalog_admin_internal_status(
            operation,
            format!("catalog manifest JSON parse failed for project '{project_id}': {err}"),
        )
    })?;
    let manifest: CatalogManifest = serde_json::from_value(value.clone()).map_err(|err| {
        catalog_admin_internal_status(
            operation,
            format!("catalog manifest decode failed for project '{project_id}': {err}"),
        )
    })?;
    let integrity = catalog_manifest_integrity_sha256(operation, project_id, &manifest)?;
    let computed_schema_checksum = crate::generation::manifest::catalog_checksum_sha256(&manifest)
        .map_err(|err| {
            catalog_admin_internal_status(
                operation,
                format!("catalog semantic checksum failed for project '{project_id}': {err}"),
            )
        })?;
    if checksum_kind != "raw_request_sha256_v1"
        || compatibility_evidence_sha256.trim().is_empty()
        || manifest_integrity_sha256 != integrity
        || validation_checksum_sha256 != integrity
        || schema_checksum_sha256 != computed_schema_checksum
        || manifest.checksum_sha256.trim() != computed_schema_checksum
    {
        return Err(catalog_admin_schema_status(
            operation,
            "catalog_provenance_invalid",
            format!("catalog checksum/validation provenance is invalid for project '{project_id}'"),
        ));
    }
    Ok(manifest)
}

/// Whether this catalog was made ACTIVE with exactly this evidence.
async fn catalog_evidence_was_activated(
    conn: &mut sqlx::PgConnection,
    project_id: &str,
    catalog_id: Uuid,
    checksum_sha256: &str,
    evidence: &str,
) -> Result<bool, tonic::Status> {
    let config = crate::runtime::system::SystemCatalogConfig::default();
    sqlx::query_scalar(&format!(
        "SELECT EXISTS (SELECT 1 FROM {log} WHERE project_id = $1 AND catalog_id = $2
                    AND checksum_sha256 = $3 AND compatibility_evidence_sha256 = $4
                    AND action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD') AND result = 'ok')
             OR EXISTS (SELECT 1 FROM {binding} WHERE project_id = $1
                    AND active_catalog_id = $2 AND active_checksum_sha256 = $3
                    AND compatibility_evidence_sha256 = $4)",
        log = config.catalog_reload_log_relation(),
        binding = config.project_catalog_bindings_relation(),
    ))
    .bind(project_id)
    .bind(catalog_id)
    .bind(checksum_sha256)
    .bind(evidence)
    .fetch_one(conn)
    .await
    .map_err(|err| {
        catalog_admin_internal_status(
            "catalog_provenance_receipt",
            format!("catalog activation receipt lookup failed: {err}"),
        )
    })
}

fn catalog_semver(version: &str) -> Option<(u64, u64, u64)> {
    let cleaned = version.trim().strip_prefix('v').unwrap_or(version.trim());
    let mut parts = cleaned.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next().unwrap_or("0").parse().ok()?;
    let patch = parts
        .next()
        .unwrap_or("0")
        .split(|ch: char| !ch.is_ascii_digit())
        .next()
        .unwrap_or("0")
        .parse()
        .ok()?;
    Some((major, minor, patch))
}

pub(super) fn catalog_transition_is_compatible(level: &str, from: &str, to: &str) -> bool {
    if from.trim().is_empty() {
        return true;
    }
    match level {
        "none" => true,
        "exact" => from.trim() == to.trim(),
        "backward" => match (catalog_semver(from), catalog_semver(to)) {
            (Some(from), Some(to)) => from.0 == to.0 && to >= from,
            _ => from.trim() == to.trim(),
        },
        _ => false,
    }
}

/// Inputs for explaining why a candidate catalog is not compatible with the
/// project's ACTIVE catalog.
pub(super) struct CatalogIncompatibility<'a> {
    pub(super) level: &'a str,
    /// Empty when the caller does not know it; the hint then shows `<project>`.
    pub(super) project_id: &'a str,
    pub(super) from_version: &'a str,
    pub(super) from_integrity: &'a str,
    pub(super) from_manifest: Option<&'a CatalogManifest>,
    pub(super) to_version: &'a str,
    pub(super) to_manifest: &'a CatalogManifest,
    /// The manifest last applied to the live database (the migration ledger),
    /// when known. With it the refusal separates drift that is already in the
    /// live schema (the ACTIVE catalog is stale) from the candidate's own changes.
    pub(super) live_manifest: Option<&'a CatalogManifest>,
}

/// The ops of `from → to` that keep a transition from being backward
/// compatible: review-required or blocked, hint warnings excluded (the same
/// set the drift report counts).
fn non_auto_changes(
    from: &CatalogManifest,
    to: &CatalogManifest,
) -> Vec<crate::migration::diff::ChangeOperation> {
    use crate::migration::diff::{ChangeKind, ChangeSafety};
    crate::migration::diff::diff_manifests(Some(from), to)
        .into_iter()
        .filter(|change| {
            change.kind != ChangeKind::HintWarning
                && matches!(
                    change.safety,
                    ChangeSafety::RequiresReview | ChangeSafety::Blocked
                )
        })
        .collect()
}

/// True when two manifests differ at most in where their protos were read from.
/// Catalogs stored by earlier releases recorded the path with the proto root in
/// it, and their integrity digest covers that path.
fn same_catalog_apart_from_source_paths(a: &CatalogManifest, b: &CatalogManifest) -> bool {
    let without_paths = |manifest: &CatalogManifest| {
        let mut manifest = manifest.clone();
        for table in &mut manifest.tables {
            table.source_file.clear();
        }
        manifest
    };
    without_paths(a) == without_paths(b)
}

/// Whether an operation adds, drops or alters something (`warning` for a
/// migration hint, `error` for a catalog that does not validate).
fn change_action(kind: &crate::migration::diff::ChangeKind) -> &'static str {
    use crate::migration::diff::ChangeKind;
    match kind {
        ChangeKind::HintWarning => "warning",
        ChangeKind::ValidationError => "error",
        // These change a column that stays.
        ChangeKind::DropDefault | ChangeKind::DropNotNull => "alter",
        other => {
            let name = format!("{other:?}");
            if name.starts_with("Add") || name.starts_with("Create") {
                "add"
            } else if name.starts_with("Drop") {
                "drop"
            } else {
                "alter"
            }
        }
    }
}

/// The operation counts `udb catalog diff` and `udb catalog stage` print. Hint
/// warnings are counted apart: they change nothing.
fn catalog_operation_counts(
    changes: &[crate::migration::diff::ChangeOperation],
) -> serde_json::Value {
    use crate::migration::diff::{ChangeKind, ChangeSafety};
    let operations: Vec<_> = changes
        .iter()
        .filter(|change| change.kind != ChangeKind::HintWarning)
        .collect();
    let action = |wanted: &str| {
        operations
            .iter()
            .filter(|change| change_action(&change.kind) == wanted)
            .count()
    };
    let safety = |wanted: ChangeSafety| {
        operations
            .iter()
            .filter(|change| change.safety == wanted)
            .count()
    };
    serde_json::json!({
        "total": operations.len(),
        "add": action("add"),
        "drop": action("drop"),
        "alter": action("alter"),
        "safe_auto": safety(ChangeSafety::SafeAuto),
        "requires_review": safety(ChangeSafety::RequiresReview),
        "blocked": safety(ChangeSafety::Blocked),
        "data_destructive": operations.iter().filter(|change| change.data_destructive).count(),
        "hint_warnings": changes.len() - operations.len(),
    })
}

fn catalog_operation_json(change: &crate::migration::diff::ChangeOperation) -> serde_json::Value {
    serde_json::json!({
        "action": change_action(&change.kind),
        "kind": format!("{:?}", change.kind),
        "schema": change.schema,
        "table": change.table,
        "column": change.column,
        "object_name": change.object_name,
        "safety": format!("{:?}", change.safety),
        "data_destructive": change.data_destructive,
        "reason": change.reason,
        "blocked_reason": change.blocked_reason,
    })
}

fn change_identity(change: &crate::migration::diff::ChangeOperation) -> String {
    format!(
        "{:?} {}.{}{}{}",
        change.kind,
        change.schema,
        change.table,
        if change.column.is_empty() {
            String::new()
        } else {
            format!(".{}", change.column)
        },
        if change.object_name.is_empty() {
            String::new()
        } else {
            format!(" ({})", change.object_name)
        },
    )
}

fn change_list(changes: &[&crate::migration::diff::ChangeOperation]) -> String {
    const SHOWN: usize = 8;
    let mut out = changes
        .iter()
        .take(SHOWN)
        .map(|change| {
            let mut line = change_identity(change);
            if !change.blocked_reason.is_empty() {
                line.push_str(&format!(" [{}]", change.blocked_reason));
            }
            line
        })
        .collect::<Vec<_>>()
        .join("; ");
    if changes.len() > SHOWN {
        out.push_str(&format!("; and {} more", changes.len() - SHOWN));
    }
    out
}

/// The refusal for a catalog that is not `level`-compatible with the ACTIVE
/// one. It names the ACTIVE catalog, lists the ops that need review, and —
/// when the live schema is known — says which of them the live database
/// already has (the ACTIVE catalog is behind it) versus which the candidate
/// adds, with the command for each.
pub(super) fn catalog_incompatible_status(
    operation: &'static str,
    input: &CatalogIncompatibility<'_>,
) -> tonic::Status {
    let project = if input.project_id.trim().is_empty() {
        "<project>"
    } else {
        input.project_id.trim()
    };
    let integrity: String = input.from_integrity.chars().take(16).collect();
    let active = format!(
        "the ACTIVE catalog (version {}, integrity {integrity}…)",
        input.from_version
    );
    let status_hint = format!(
        "`udb catalog transition status --project {project}` prints the ACTIVE catalog id, its \
         manifest integrity and the next command"
    );
    let mut message = format!(
        "candidate catalog version {} is not {}-compatible with {active}",
        input.to_version, input.level
    );
    if input.level == "backward"
        && !catalog_transition_is_compatible(input.level, input.from_version, input.to_version)
    {
        message.push_str(&format!(
            ": a backward-compatible version must keep the major version and not go below {}",
            input.from_version
        ));
    }
    if let Some(from) = input.from_manifest {
        let all_changes = non_auto_changes(from, input.to_manifest);
        let adopted: std::collections::BTreeSet<String> = input
            .live_manifest
            .and_then(|live| adopted_native_changes(operation, from, input.to_manifest, live).ok())
            .unwrap_or_default()
            .iter()
            .map(change_identity)
            .collect();
        if !adopted.is_empty() {
            message.push_str(&format!(
                ". {} op(s) on UDB's built-in tables are already applied by the broker and \
                 are adopted, not reviewed",
                adopted.len()
            ));
        }
        let changes: Vec<crate::migration::diff::ChangeOperation> = all_changes
            .into_iter()
            .filter(|change| !adopted.contains(&change_identity(change)))
            .collect();
        if !changes.is_empty() {
            let behind: Vec<&crate::migration::diff::ChangeOperation> = match input.live_manifest {
                Some(live) => {
                    let in_live: std::collections::BTreeSet<String> = non_auto_changes(from, live)
                        .iter()
                        .map(change_identity)
                        .collect();
                    changes
                        .iter()
                        .filter(|change| in_live.contains(&change_identity(change)))
                        .collect()
                }
                None => Vec::new(),
            };
            let own: Vec<&crate::migration::diff::ChangeOperation> = changes
                .iter()
                .filter(|change| !behind.iter().any(|b| std::ptr::eq(*b, *change)))
                .collect();
            if !behind.is_empty() {
                message.push_str(&format!(
                    ". {active} is behind the live database schema by {} op(s) the database \
                     already has: {}. Advance the ACTIVE catalog first: `udb schema change --project \
                     {project}` carries the reviewed transition through; {status_hint}",
                    behind.len(),
                    change_list(&behind)
                ));
            }
            if !own.is_empty() {
                message.push_str(&format!(
                    ". {} {} op(s) need review or are blocked: {}. Approve them through \
                     `udb catalog transition plan --project {project} ...` then `approve`; \
                     {status_hint}",
                    if behind.is_empty() && input.live_manifest.is_some() {
                        "The candidate's own changes:"
                    } else if input.live_manifest.is_some() {
                        "Separately, the candidate's own changes:"
                    } else {
                        "Changes from the ACTIVE catalog:"
                    },
                    own.len(),
                    change_list(&own)
                ));
                if input.live_manifest.is_none() {
                    message.push_str(
                        ". If you did not make these changes, the ACTIVE catalog is stale \
                         relative to the live schema: advance it before staging your change",
                    );
                }
            }
        }
    }
    catalog_admin_schema_status(operation, "catalog_transition_incompatible", message)
}

/// The review-required or blocked ops of `from → to` that UDB itself already
/// applied: each is on a table UDB embeds (its identity is a native-service
/// table), the live database (the migration ledger) already carries the
/// identical change, and the live table no longer differs from the candidate
/// at that object. The broker migrates its own tables at startup from the
/// ledger, so a project's ACTIVE catalog recorded by an older UDB lags them;
/// these ops are adopted rather than re-reviewed. Nothing is applied for them.
///
/// Refuses loudly when an adopted op would leave a row-level-security table
/// that had policies with no policy at all: tenant isolation is never relaxed
/// by adoption.
pub(super) fn adopted_native_changes(
    operation: &'static str,
    from: &CatalogManifest,
    to: &CatalogManifest,
    live: &CatalogManifest,
) -> Result<Vec<crate::migration::diff::ChangeOperation>, tonic::Status> {
    use crate::migration::diff::ChangeKind;
    let native = crate::runtime::native_catalog::native_manifest();
    let is_native = |table: &crate::generation::manifest::ManifestTable| {
        native.tables.iter().any(|embedded| {
            embedded.proto_package == table.proto_package
                && embedded.message_name == table.message_name
                && embedded.schema == table.schema
                && embedded.table == table.table
        })
    };
    let in_live: std::collections::BTreeSet<String> = non_auto_changes(from, live)
        .iter()
        .map(change_identity)
        .collect();
    let live_to_candidate = crate::migration::diff::diff_manifests(Some(live), to);
    let mut adopted = Vec::new();
    for change in non_auto_changes(from, to) {
        let Some(table) = to
            .table(&change.schema, &change.table)
            .or_else(|| from.table(&change.schema, &change.table))
        else {
            continue;
        };
        if !is_native(table) || !in_live.contains(&change_identity(&change)) {
            continue;
        }
        let still_differs = live_to_candidate.iter().any(|other| {
            other.kind != ChangeKind::HintWarning
                && other.schema == change.schema
                && other.table == change.table
                && other.column == change.column
                && other.object_name == change.object_name
        });
        if still_differs {
            continue;
        }
        let had_isolation = from
            .table(&change.schema, &change.table)
            .is_some_and(|old| old.enable_rls && !old.rls_policies.is_empty());
        let keeps_isolation = to
            .table(&change.schema, &change.table)
            .is_some_and(|new| new.enable_rls && !new.rls_policies.is_empty());
        if had_isolation && !keeps_isolation {
            return Err(catalog_admin_schema_status(
                operation,
                "native_policy_drop_leaves_no_isolation",
                format!(
                    "{} would leave {}.{} with row-level security off or no policy; UDB \
                     refuses to adopt a built-in change that removes tenant isolation. Report \
                     this to the UDB maintainers with the candidate manifest",
                    change_identity(&change),
                    change.schema,
                    change.table
                ),
            ));
        }
        adopted.push(change);
    }
    Ok(adopted)
}

#[allow(clippy::too_many_arguments)]
/// Evidence of a transition that adopted nothing: the exact two catalogs.
fn plain_compatibility_evidence(
    level: &str,
    from_version: &str,
    from_integrity: &str,
    to_version: &str,
    to_integrity: &str,
) -> String {
    catalog_request_fingerprint(&[
        b"CATALOG_COMPATIBILITY_V1",
        level.as_bytes(),
        from_version.as_bytes(),
        from_integrity.as_bytes(),
        to_version.as_bytes(),
        to_integrity.as_bytes(),
    ])
}

pub(super) fn catalog_compatibility_evidence(
    operation: &'static str,
    level: &str,
    from_version: &str,
    from_integrity: &str,
    from_manifest: Option<&CatalogManifest>,
    to_version: &str,
    to_integrity: &str,
    to_manifest: &CatalogManifest,
    live_manifest: Option<&CatalogManifest>,
) -> Result<String, tonic::Status> {
    let mut adopted: Vec<String> = Vec::new();
    let allowed = match from_manifest {
        None => true,
        Some(from_manifest) => match level {
            "none" => true,
            "exact" => {
                from_integrity == to_integrity
                    || same_catalog_apart_from_source_paths(from_manifest, to_manifest)
            }
            "backward" => {
                if let Some(live) = live_manifest {
                    adopted = adopted_native_changes(operation, from_manifest, to_manifest, live)?
                        .iter()
                        .map(change_identity)
                        .collect();
                    adopted.sort();
                    adopted.dedup();
                }
                let report =
                    crate::generation::build_drift_report(Some(from_manifest), to_manifest);
                let critical = report
                    .items
                    .iter()
                    .filter(|item| {
                        item.severity == crate::generation::drift_report::DriftSeverity::Critical
                    })
                    .count();
                let adopted_critical = non_auto_changes(from_manifest, to_manifest)
                    .iter()
                    .filter(|change| adopted.contains(&change_identity(change)))
                    .filter(|change| {
                        report.items.iter().any(|item| {
                            item.severity
                                == crate::generation::drift_report::DriftSeverity::Critical
                                && !item.fingerprint.is_empty()
                                && item.fingerprint == change.fingerprint
                        })
                    })
                    .count();
                let remaining = non_auto_changes(from_manifest, to_manifest)
                    .iter()
                    .filter(|change| !adopted.contains(&change_identity(change)))
                    .count();
                catalog_transition_is_compatible(level, from_version, to_version)
                    && critical == adopted_critical
                    && remaining == 0
            }
            _ => false,
        },
    };
    if !allowed {
        return Err(catalog_incompatible_status(
            operation,
            &CatalogIncompatibility {
                level,
                project_id: "",
                from_version,
                from_integrity,
                from_manifest,
                to_version,
                to_manifest,
                live_manifest,
            },
        ));
    }
    if adopted.is_empty() {
        return Ok(plain_compatibility_evidence(
            level,
            from_version,
            from_integrity,
            to_version,
            to_integrity,
        ));
    }
    // Adoption is part of the evidence: a later recheck that adopts a
    // different set (the ledger moved) no longer matches and must re-stage.
    let adopted_set = adopted.join("\n");
    Ok(catalog_request_fingerprint(&[
        b"CATALOG_COMPATIBILITY_V2_ADOPTED_NATIVE",
        level.as_bytes(),
        from_version.as_bytes(),
        from_integrity.as_bytes(),
        to_version.as_bytes(),
        to_integrity.as_bytes(),
        adopted_set.as_bytes(),
    ]))
}

/// Whether the project can return from the ACTIVE catalog to one that was ACTIVE
/// before. A rollback runs no DDL, so the tables stay as the ACTIVE catalog
/// left them. What matters is that the ACTIVE catalog kept everything the
/// earlier one serves: the step from the earlier catalog to the ACTIVE one must
/// be backward compatible, the check its activation passed. Judged the other
/// way round, every added table would read as a drop. The other direction is
/// accepted too, so an operator can leave a catalog that was activated with
/// tables missing by mistake.
#[allow(clippy::too_many_arguments)]
fn require_rollback_compatible(
    operation: &'static str,
    level: &str,
    active_version: &str,
    active_integrity: &str,
    active_manifest: Option<&CatalogManifest>,
    target_version: &str,
    target_integrity: &str,
    target_manifest: &CatalogManifest,
    live_manifest: Option<&CatalogManifest>,
) -> Result<(), tonic::Status> {
    if level == "backward"
        && let Some(active) = active_manifest
        && catalog_compatibility_evidence(
            operation,
            level,
            target_version,
            target_integrity,
            Some(target_manifest),
            active_version,
            active_integrity,
            active,
            None,
        )
        .is_ok()
    {
        return Ok(());
    }
    catalog_compatibility_evidence(
        operation,
        level,
        active_version,
        active_integrity,
        active_manifest,
        target_version,
        target_integrity,
        target_manifest,
        live_manifest,
    )
    .map(|_| ())
}

fn migration_approval_token_required_status() -> tonic::Status {
    catalog_admin_policy_status(
        "apply_migration",
        "approval_token_required",
        "approval_token is required",
    )
}

fn migration_apply_state_not_approved_status() -> tonic::Status {
    catalog_admin_policy_status(
        "apply_migration",
        "migration_run_not_approved",
        "migration run must be approved before apply and not be terminal",
    )
}

fn migration_apply_token_mismatch_status() -> tonic::Status {
    catalog_admin_policy_status(
        "apply_migration",
        "approval_token_mismatch",
        "approval_token is missing or does not match the approved token",
    )
}

fn migration_approve_not_preflight_status() -> tonic::Status {
    catalog_admin_policy_status(
        "approve_migration_plan",
        "migration_run_not_preflight",
        "migration run not found, not in PREFLIGHT, or already approved",
    )
}

fn migration_apply_preflight_status(errors: &[String]) -> tonic::Status {
    catalog_admin_schema_status(
        "apply_migration",
        "migration_apply_preflight_failed",
        format!("apply_migration preflight failed: {}", errors.join("; ")),
    )
}

fn migration_apply_state_changed_status() -> tonic::Status {
    catalog_admin_policy_status(
        "apply_migration",
        "migration_approval_state_changed",
        "migration run approval state changed before apply",
    )
}

fn migration_authority_status(
    schema_code: &'static str,
    message: impl Into<String>,
) -> tonic::Status {
    catalog_admin_schema_status("apply_migration", schema_code, message)
}

fn migration_apply_phase_refused_status(error: impl Into<String>) -> tonic::Status {
    catalog_admin_policy_status("apply_migration", "migration_phase_refused", error)
}

fn dlq_missing_topic_status() -> tonic::Status {
    catalog_admin_schema_status(
        "replay_dlq_event",
        "dlq_event_missing_topic",
        "DLQ event has no topic and cannot be replayed",
    )
}

fn system_store_unregistered_status() -> tonic::Status {
    catalog_admin_capability_status(
        "system_store",
        "canonical_system_store",
        "no canonical store is registered; saga/audit admin requires a provisioned \
         Postgres / MySQL / SQLite system store (udb_system)",
    )
}

fn parse_catalog_manifest_json(manifest_json: &[u8]) -> Result<serde_json::Value, tonic::Status> {
    let manifest_json_str = std::str::from_utf8(manifest_json).map_err(|_| {
        catalog_admin_invalid_field(
            "manifest_json",
            "must be valid UTF-8",
            "manifest_json is not valid UTF-8",
        )
    })?;
    serde_json::from_str(manifest_json_str).map_err(|err| {
        catalog_admin_invalid_field(
            "manifest_json",
            "must be valid JSON",
            format!("manifest_json parse error: {err}"),
        )
    })
}

pub(super) fn validate_approval_token_for_plan(approval_token: &str) -> Result<(), tonic::Status> {
    if approval_token.trim().is_empty() {
        return Err(catalog_admin_invalid_field(
            "approval_token",
            "must be non-empty",
            "approval_token must not be empty",
        ));
    }
    Ok(())
}

fn parse_catalog_id(field: &'static str, catalog_id: &str) -> Result<Uuid, tonic::Status> {
    catalog_id.trim().parse().map_err(|_| {
        catalog_admin_invalid_field(
            field,
            "must be a catalog UUID",
            format!("{field} must be a catalog UUID"),
        )
    })
}

pub(super) fn parse_migration_run_id(run_id: &str) -> Result<Uuid, tonic::Status> {
    run_id.parse().map_err(|_| {
        catalog_admin_invalid_field("run_id", "must be a UUID", "run_id must be a UUID")
    })
}

const ALLOWED_DLQ_STATUSES: &[&str] = &["OPEN", "REPLAYED", "DISMISSED", "QUARANTINED", "RETRYING"];

fn parse_dlq_status_filter(status_filter: &str) -> Result<String, tonic::Status> {
    let status_filter = status_filter.trim().to_ascii_uppercase();
    if !status_filter.is_empty() && !ALLOWED_DLQ_STATUSES.contains(&status_filter.as_str()) {
        return Err(catalog_admin_invalid_field(
            "status_filter",
            format!("must be one of {}", ALLOWED_DLQ_STATUSES.join(", ")),
            format!(
                "invalid status_filter '{status_filter}'; must be one of {:?}",
                ALLOWED_DLQ_STATUSES
            ),
        ));
    }
    Ok(status_filter)
}

fn parse_dlq_id(dlq_id: &str) -> Result<Uuid, tonic::Status> {
    dlq_id.parse().map_err(|_| {
        catalog_admin_invalid_field("dlq_id", "must be a UUID", "dlq_id must be a UUID")
    })
}

/// Fast-fail guard shared by `apply_migration` (before any ledger access) and
/// [`validate_migration_apply_state_and_token`]: an empty approval token can
/// never apply a migration.
fn require_migration_approval_token(approval_token: &str) -> Result<(), tonic::Status> {
    if approval_token.trim().is_empty() {
        return Err(migration_approval_token_required_status());
    }
    Ok(())
}

/// Pure state+token validation gate for `DataBrokerRuntime::apply_migration`:
/// the run must be in a non-terminal approved state (`APPROVED`, or
/// `APPLYING`/`VERIFYING` when resuming a partially-applied run) and the
/// caller-provided approval token must match the stored token
/// (constant-time). Extracted from `apply_migration` so its reject paths are
/// unit-testable without a live PostgreSQL ledger; `apply_migration` is the
/// only serving-path caller.
fn validate_migration_apply_state_and_token(
    state: &str,
    provided_token: &str,
    stored_token: &str,
) -> Result<(), tonic::Status> {
    require_migration_approval_token(provided_token)?;
    if !matches!(state, "APPROVED" | "APPLYING" | "VERIFYING") {
        return Err(migration_apply_state_not_approved_status());
    }
    if !migration_approval_tokens_match(provided_token, stored_token) {
        return Err(migration_apply_token_mismatch_status());
    }
    Ok(())
}

fn migration_payload_has_executable_sql(content: &str) -> bool {
    content.lines().any(|line| {
        let trimmed = line.trim_start();
        !trimmed.is_empty() && !trimmed.starts_with("--")
    })
}

fn migration_resource_name(payload: &serde_json::Value) -> String {
    payload
        .get("resource_name")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .trim()
        .to_string()
}

fn migration_resource_spec_json(payload: &serde_json::Value) -> String {
    payload
        .get("spec")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}))
        .to_string()
}

pub(super) async fn ensure_migration_payload_json_column(
    pool: &sqlx::PgPool,
    ledger_rel: &str,
) -> Result<(), tonic::Status> {
    let alter = format!(
        "ALTER TABLE {ledger_rel}
         ADD COLUMN IF NOT EXISTS payload_json JSONB NOT NULL DEFAULT '{{}}'::JSONB"
    );
    sqlx::query(&alter).execute(pool).await.map_err(|err| {
        catalog_admin_internal_status(
            "migration_audit_payload_json_upgrade",
            format!("migration audit payload_json upgrade failed: {err}"),
        )
    })?;

    // One-time backfill of the legacy `rollback_json` column into the renamed
    // `payload_json`. Only ledgers created by an OLD schema have `rollback_json`;
    // a table created by the current DDL never does, so an unconditional UPDATE
    // referencing it fails with `column "rollback_json" does not exist` and
    // aborts PlanMigration (which in turn blocks Apply/Status/Approve). Guard the
    // UPDATE on the column's existence (pg_attribute) so it is a no-op when there
    // is nothing to migrate. Mirrors the canonical-store backfill in
    // postgres_migration_audit.rs.
    let backfill = format!(
        "DO $$
         BEGIN
           IF EXISTS (
             SELECT 1 FROM pg_attribute
             WHERE attrelid = to_regclass('{ledger_rel}')
               AND attname = 'rollback_json'
               AND NOT attisdropped
           ) THEN
             UPDATE {ledger_rel}
             SET payload_json = rollback_json
             WHERE payload_json = '{{}}'::JSONB
               AND rollback_json IS NOT NULL
               AND rollback_json <> '{{}}'::JSONB;
           END IF;
         END $$;"
    );
    sqlx::query(&backfill).execute(pool).await.map_err(|err| {
        catalog_admin_internal_status(
            "migration_audit_payload_json_backfill",
            format!("migration audit payload_json backfill failed: {err}"),
        )
    })?;
    Ok(())
}

pub(super) async fn ensure_migration_run_provenance_columns(
    pool: &sqlx::PgPool,
    runs_rel: &str,
) -> Result<(), tonic::Status> {
    for ddl in [
        format!("ALTER TABLE {runs_rel} ADD COLUMN IF NOT EXISTS catalog_id UUID"),
        format!(
            "ALTER TABLE {runs_rel} ADD COLUMN IF NOT EXISTS catalog_checksum_sha256 TEXT NOT NULL DEFAULT ''"
        ),
        format!(
            "ALTER TABLE {runs_rel} ADD COLUMN IF NOT EXISTS target_backend TEXT NOT NULL DEFAULT ''"
        ),
        format!(
            "ALTER TABLE {runs_rel} ADD COLUMN IF NOT EXISTS target_instance TEXT NOT NULL DEFAULT ''"
        ),
        format!(
            "ALTER TABLE {runs_rel} ADD COLUMN IF NOT EXISTS target_provenance_sha256 TEXT NOT NULL DEFAULT ''"
        ),
    ] {
        sqlx::query(&ddl).execute(pool).await.map_err(|err| {
            catalog_admin_internal_status(
                "migration_authority_provenance_upgrade",
                format!("migration authority provenance upgrade failed: {err}"),
            )
        })?;
    }
    Ok(())
}

pub(super) async fn ensure_migration_runs_approved_state(
    pool: &sqlx::PgPool,
    runs_rel: &str,
    runs_table: &str,
) -> Result<(), tonic::Status> {
    let auto_constraint = qi_runtime(&format!("{runs_table}_state_check"));
    let named_constraint = qi_runtime(&format!("chk_{runs_table}_state"));
    for ddl in [
        format!("ALTER TABLE {runs_rel} DROP CONSTRAINT IF EXISTS {auto_constraint}"),
        format!("ALTER TABLE {runs_rel} DROP CONSTRAINT IF EXISTS {named_constraint}"),
        format!(
            "ALTER TABLE {runs_rel} ADD CONSTRAINT {named_constraint}
             CHECK (state IN ('DRY_RUN','PREFLIGHT','APPROVED','APPLYING','VERIFYING','COMPLETED','ERROR','DEAD_LETTER'))"
        ),
    ] {
        sqlx::query(&ddl).execute(pool).await.map_err(|err| {
            catalog_admin_internal_status(
                "migration_audit_approved_state_upgrade",
                format!("migration audit approved-state upgrade failed: {err}"),
            )
        })?;
    }
    Ok(())
}

fn postgres_create_table_payload(
    table: &ManifestTable,
    manifest_checksum: &str,
) -> serde_json::Value {
    let content = crate::generation::sql::render_bootstrap_table(
        table,
        manifest_checksum,
        &crate::generation::SqlGenerationConfig::default(),
    );
    serde_json::json!({
        "action": "create_table",
        "schema": table.schema,
        "table": table.table,
        "checksum": table.checksum_sha256,
        "content": content,
    })
}

pub(super) fn migration_phase_ledger_relation(
    config: &crate::runtime::system::SystemCatalogConfig,
) -> String {
    format!(
        "{}.{}",
        qi_runtime(&config.cdc.system_schema),
        qi_runtime("udb_migration_phase_ledger")
    )
}

fn migration_artifact_payload(
    artifact: &GeneratedArtifact,
) -> Result<(i64, String, String, String, serde_json::Value), crate::migration::ApplyError> {
    let wrapper: serde_json::Value = serde_json::from_str(&artifact.content).map_err(|err| {
        crate::migration::ApplyError::BackendRejected {
            backend: "catalog_admin".to_string(),
            message: format!("invalid migration artifact payload: {err}"),
        }
    })?;
    let op_id = wrapper
        .get("op_id")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| crate::migration::ApplyError::BackendRejected {
            backend: "catalog_admin".to_string(),
            message: "migration artifact missing op_id".to_string(),
        })?;
    let backend = wrapper
        .get("backend")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let resource_uri = wrapper
        .get("resource_uri")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let operation_kind = wrapper
        .get("operation_kind")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let payload = wrapper
        .get("payload")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    Ok((op_id, backend, resource_uri, operation_kind, payload))
}

type CatalogAuthorityConnection<'a> = Arc<tokio::sync::Mutex<&'a mut sqlx::PgConnection>>;
const CATALOG_AUTHORITY_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

async fn release_catalog_apply_authority(
    mut connection: sqlx::pool::PoolConnection<sqlx::Postgres>,
    project: &str,
) -> Result<(), tonic::Status> {
    let released: bool =
        sqlx::query_scalar("SELECT pg_advisory_unlock(hashtextextended($1, 534154))")
            .bind(project)
            .fetch_one(&mut *connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("apply_migration_authority_unlock", err.to_string())
            })?;
    if !released {
        return Err(catalog_admin_internal_status(
            "apply_migration_authority_unlock",
            "owned project session lock disappeared",
        ));
    }
    tokio::time::timeout(CATALOG_AUTHORITY_CLOSE_TIMEOUT, connection.close())
        .await
        .map_err(|_| {
            catalog_admin_internal_status(
                "apply_migration_authority_close",
                "bounded connection close timed out",
            )
        })?
        .map_err(|err| {
            catalog_admin_internal_status("apply_migration_authority_close", err.to_string())
        })
}

struct CatalogMigrationApplyTarget<'a> {
    runtime: &'a DataBrokerRuntime,
    pool: &'a PgPool,
    shared_target_connection: Option<CatalogAuthorityConnection<'a>>,
}

impl crate::migration::ApplyTarget for CatalogMigrationApplyTarget<'_> {
    fn backend_name(&self) -> &'static str {
        "catalog_admin"
    }

    fn apply_artifact<'a>(
        &'a self,
        artifact: &'a GeneratedArtifact,
    ) -> crate::migration::ApplyFuture<'a, ()> {
        Box::pin(async move {
            let (op_id, backend, resource_uri, operation_kind, payload) =
                migration_artifact_payload(artifact)?;
            if let Some(connection) = &self.shared_target_connection {
                let mut connection = connection.lock().await;
                return self
                    .runtime
                    .execute_migration_apply_op_on_connection(
                        &mut **connection,
                        op_id,
                        &backend,
                        &resource_uri,
                        &operation_kind,
                        &payload,
                    )
                    .await
                    .map(|_| ())
                    .map_err(|message| crate::migration::ApplyError::BackendRejected {
                        backend,
                        message,
                    });
            }
            self.runtime
                .execute_migration_apply_op(
                    self.pool,
                    op_id,
                    &backend,
                    &resource_uri,
                    &operation_kind,
                    &payload,
                )
                .await
                .map(|_| ())
                .map_err(|message| crate::migration::ApplyError::BackendRejected {
                    backend,
                    message,
                })
        })
    }

    fn verify_applied<'a>(
        &'a self,
        artifact: &'a GeneratedArtifact,
    ) -> crate::migration::ApplyFuture<'a, bool> {
        Box::pin(async move {
            let (_op_id, backend, _resource_uri, operation_kind, payload) =
                migration_artifact_payload(artifact)?;
            match (backend.as_str(), operation_kind.as_str()) {
                ("postgres", "create_table" | "verify_table") => {
                    let schema = payload
                        .get("schema")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default();
                    let table = payload
                        .get("table")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default();
                    let query = sqlx::query_scalar(
                        "SELECT EXISTS (
                             SELECT 1 FROM information_schema.tables
                             WHERE table_schema = $1 AND table_name = $2
                         )",
                    )
                    .bind(schema)
                    .bind(table);
                    let exists: bool = match &self.shared_target_connection {
                        Some(connection) => {
                            let mut connection = connection.lock().await;
                            query.fetch_one(&mut **connection).await
                        }
                        None => query.fetch_one(self.pool).await,
                    }
                    .map_err(|err| crate::migration::ApplyError::Unreachable(err.to_string()))?;
                    Ok(exists)
                }
                (_, "verify_resource" | "ensure_resource") => {
                    let resource_name = migration_resource_name(&payload);
                    let resources = self
                        .runtime
                        .list_resources_backend(&backend)
                        .await
                        .map_err(|err| {
                            crate::migration::ApplyError::Unreachable(err.to_string())
                        })?;
                    Ok(resources.iter().any(|value| value == &resource_name))
                }
                (_, "drop_resource") => {
                    let resource_name = migration_resource_name(&payload);
                    let resources = self
                        .runtime
                        .list_resources_backend(&backend)
                        .await
                        .map_err(|err| {
                            crate::migration::ApplyError::Unreachable(err.to_string())
                        })?;
                    Ok(!resources.iter().any(|value| value == &resource_name))
                }
                ("postgres", "reviewed_sql") => {
                    let applied = match &self.shared_target_connection {
                        Some(connection) => {
                            let mut connection = connection.lock().await;
                            self.runtime
                                .reviewed_artifact_applied_on_connection(
                                    &mut **connection,
                                    &payload,
                                )
                                .await
                        }
                        None => {
                            self.runtime
                                .reviewed_artifact_applied(self.pool, &payload)
                                .await
                        }
                    };
                    applied
                        .map_err(|err| crate::migration::ApplyError::Unreachable(err.to_string()))
                }
                ("postgres", "apply_sql") => Ok(false),
                _ => Err(crate::migration::ApplyError::BackendRejected {
                    backend,
                    message: format!("unsupported migration operation '{operation_kind}'"),
                }),
            }
        })
    }
}

struct ExistingRunMigrationAuditSink<'a> {
    connection: CatalogAuthorityConnection<'a>,
    runs_rel: String,
    ledger_rel: String,
    run_id: Uuid,
    op_ids: Vec<i64>,
    op_kinds: Vec<String>,
}

impl crate::migration::MigrationAuditSink for ExistingRunMigrationAuditSink<'_> {
    fn start_run<'a>(
        &'a self,
        _catalog_version: &'a str,
        _operations_hash: &'a str,
    ) -> crate::migration::ApplyFuture<'a, String> {
        Box::pin(async move { Ok(self.run_id.to_string()) })
    }

    fn record_op<'a>(
        &'a self,
        _run_id: &'a str,
        index: usize,
        result: &'a crate::migration::ArtifactApplyResult,
    ) -> crate::migration::ApplyFuture<'a, ()> {
        Box::pin(async move {
            let op_id = self.op_ids.get(index).copied().ok_or_else(|| {
                crate::migration::ApplyError::Io(format!(
                    "artifact result index {index} has no matching planned op"
                ))
            })?;
            let op_kind = self.op_kinds.get(index).map(String::as_str).unwrap_or("");
            let status = if result.error.is_some() {
                "FAILED"
            } else if result.skipped && (op_kind.starts_with("verify") || op_kind == "reviewed_sql")
            {
                "VERIFIED"
            } else if result.skipped {
                "SKIPPED"
            } else if op_kind.starts_with("verify") {
                "VERIFIED"
            } else {
                "APPLIED"
            };
            let error = result.error.clone().unwrap_or_default();
            let mut connection = self.connection.lock().await;
            sqlx::query(&format!(
                "UPDATE {}
                 SET status = $1,
                     error = $2,
                     applied_at = CASE WHEN $1 = 'APPLIED' THEN NOW() ELSE applied_at END
                 WHERE id = $3",
                self.ledger_rel
            ))
            .bind(status)
            .bind(error)
            .bind(op_id)
            .execute(&mut **connection)
            .await
            .map_err(|err| crate::migration::ApplyError::Io(err.to_string()))?;
            Ok(())
        })
    }

    fn finish_run<'a>(
        &'a self,
        _run_id: &'a str,
        state: &'a str,
        error: &'a str,
    ) -> crate::migration::ApplyFuture<'a, ()> {
        Box::pin(async move {
            let (next_state, finished) = if state == "COMPLETED" {
                ("VERIFYING", false)
            } else {
                ("ERROR", true)
            };
            let sql = if finished {
                format!(
                    "UPDATE {}
                     SET state = $1, error = $2, finished_at = NOW()
                     WHERE run_id = $3",
                    self.runs_rel
                )
            } else {
                format!(
                    "UPDATE {}
                     SET state = $1, error = $2
                     WHERE run_id = $3",
                    self.runs_rel
                )
            };
            let mut connection = self.connection.lock().await;
            sqlx::query(&sql)
                .bind(next_state)
                .bind(error)
                .bind(self.run_id)
                .execute(&mut **connection)
                .await
                .map_err(|err| crate::migration::ApplyError::Io(err.to_string()))?;
            Ok(())
        })
    }
}

impl DataBrokerRuntime {
    fn abac_policy_relation(&self) -> String {
        let schema = if self.config.abac_schema.trim().is_empty() {
            "udb_system"
        } else {
            self.config.abac_schema.as_str()
        };
        let table = if self.config.abac_table.trim().is_empty() {
            "udb_abac_policies"
        } else {
            self.config.abac_table.as_str()
        };
        format!("{}.{}", qi_runtime(schema), qi_runtime(table))
    }

    fn preflight_migration_apply_ops(
        &self,
        ops: &[(i64, String, String, String, serde_json::Value)],
    ) -> Vec<String> {
        ops.iter()
            .filter_map(|(op_id, backend, resource_uri, operation_kind, payload)| {
                self.validate_migration_apply_op(
                    *op_id,
                    backend,
                    resource_uri,
                    operation_kind,
                    payload,
                )
                .err()
            })
            .collect()
    }

    fn validate_migration_apply_op(
        &self,
        op_id: i64,
        backend: &str,
        resource_uri: &str,
        operation_kind: &str,
        payload: &serde_json::Value,
    ) -> Result<(), String> {
        match (backend, operation_kind) {
            ("postgres", "apply_sql" | "create_table") => {
                let content = payload
                    .get("content")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                if !migration_payload_has_executable_sql(content) {
                    Err(format!(
                        "operation {op_id} for {resource_uri} has no executable SQL"
                    ))
                } else {
                    Ok(())
                }
            }
            ("postgres", "reviewed_sql") => {
                super::catalog_transition::reviewed_sql_artifact(payload)
                    .map(|_| ())
                    .map_err(|err| err.to_string())
            }
            ("postgres", "verify_table") => Ok(()),
            (_, "ensure_resource" | "verify_resource" | "drop_resource") => {
                let plugin = crate::backend::plugin_for(backend).ok_or_else(|| {
                    format!(
                        "operation {op_id} targets backend '{backend}' which is not available in this binary"
                    )
                })?;
                if !migration_has_native_resource_lifecycle(&plugin.kind()) {
                    return Err(format!(
                        "operation {op_id} targets backend '{backend}' which does not expose native resource lifecycle operations"
                    ));
                }
                let resource_name = payload
                    .get("resource_name")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .trim();
                if resource_name.is_empty() {
                    return Err(format!(
                        "operation {op_id} for backend '{backend}' has no resource_name"
                    ));
                }
                Ok(())
            }
            _ => Err(format!(
                "operation {op_id} for backend '{backend}' kind '{operation_kind}' is not supported by the migration apply registry"
            )),
        }
    }

    async fn execute_migration_apply_op_on_connection(
        &self,
        connection: &mut sqlx::PgConnection,
        op_id: i64,
        backend: &str,
        resource_uri: &str,
        operation_kind: &str,
        payload: &serde_json::Value,
    ) -> Result<MigrationApplyOutcome, String> {
        self.validate_migration_apply_op(op_id, backend, resource_uri, operation_kind, payload)?;
        match (backend, operation_kind) {
            ("postgres", "reviewed_sql") => {
                let artifact = super::catalog_transition::reviewed_sql_artifact(payload)
                    .map_err(|err| err.to_string())?;
                Self::apply_reviewed_sql_artifact_on_connection(connection, &artifact)
                    .await
                    .map(|_| MigrationApplyOutcome::Applied)
                    .map_err(|err| err.to_string())
            }
            ("postgres", "apply_sql" | "create_table") => {
                let content = payload
                    .get("content")
                    .and_then(|value| value.as_str())
                    .unwrap_or_default();
                let batch = super::catalog_sql::with_session_limits_restored(content);
                match sqlx::Executor::execute(&mut *connection, sqlx::raw_sql(&batch)).await {
                    Ok(_) => Ok(MigrationApplyOutcome::Applied),
                    Err(error) => {
                        // Legacy artifacts can embed BEGIN. Their failed native
                        // transaction must finish before this same authority
                        // connection writes the durable phase/error record.
                        sqlx::Executor::execute(&mut *connection, "ROLLBACK").await
                            .map_err(|rollback| format!("SQL execution failed for {resource_uri}: {error}; rollback failed: {rollback}"))?;
                        Err(format!("SQL execution failed for {resource_uri}: {error}"))
                    }
                }
            }
            ("postgres", "verify_table") => {
                let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=$1 AND table_name=$2)")
                    .bind(payload.get("schema").and_then(|value| value.as_str()).unwrap_or_default())
                    .bind(payload.get("table").and_then(|value| value.as_str()).unwrap_or_default())
                    .fetch_one(&mut *connection).await.map_err(|err| format!("table verification query failed for {resource_uri}: {err}"))?;
                if exists {
                    Ok(MigrationApplyOutcome::Verified)
                } else {
                    Err(format!("table {resource_uri} does not exist"))
                }
            }
            _ => {
                self.execute_migration_apply_op(
                    self.pg_pool().map_err(|err| err.to_string())?,
                    op_id,
                    backend,
                    resource_uri,
                    operation_kind,
                    payload,
                )
                .await
            }
        }
    }

    async fn execute_migration_apply_op(
        &self,
        pool: &PgPool,
        op_id: i64,
        backend: &str,
        resource_uri: &str,
        operation_kind: &str,
        payload: &serde_json::Value,
    ) -> Result<MigrationApplyOutcome, String> {
        self.validate_migration_apply_op(op_id, backend, resource_uri, operation_kind, payload)?;
        match (backend, operation_kind) {
            ("postgres", "apply_sql" | "create_table") => {
                let content = payload
                    .get("content")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                sqlx::query(content)
                    .execute(pool)
                    .await
                    .map(|_| MigrationApplyOutcome::Applied)
                    .map_err(|err| format!("SQL execution failed for {resource_uri}: {err}"))
            }
            ("postgres", "reviewed_sql") => {
                let artifact = super::catalog_transition::reviewed_sql_artifact(payload)
                    .map_err(|err| err.to_string())?;
                let mut connection = pool.acquire().await.map_err(|err| err.to_string())?;
                // A distinct target also owns exactly one existing pool slot.
                // Cancellation must discard its uncommitted artifact, never
                // return an in-flight transaction to another target borrower.
                connection.close_on_drop();
                Self::apply_reviewed_sql_artifact_on_connection(&mut connection, &artifact)
                    .await
                    .map_err(|err| err.to_string())?;
                tokio::time::timeout(CATALOG_AUTHORITY_CLOSE_TIMEOUT, connection.close())
                    .await
                    .map_err(|_| "bounded reviewed target connection close timed out".to_string())?
                    .map_err(|err| err.to_string())?;
                Ok(MigrationApplyOutcome::Applied)
            }
            ("postgres", "verify_table") => {
                let schema = payload
                    .get("schema")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                let table = payload
                    .get("table")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM information_schema.tables
                         WHERE table_schema = $1 AND table_name = $2
                     )",
                )
                .bind(schema)
                .bind(table)
                .fetch_one(pool)
                .await
                .map_err(|err| {
                    format!("table verification query failed for {resource_uri}: {err}")
                })?;
                if exists {
                    Ok(MigrationApplyOutcome::Verified)
                } else {
                    Err(format!("table {schema}.{table} does not exist"))
                }
            }
            (_, "ensure_resource") => {
                let resource_name = migration_resource_name(payload);
                let spec_json = migration_resource_spec_json(payload);
                self.ensure_resource_backend(backend, &resource_name, &spec_json)
                    .await
                    .map(|_| MigrationApplyOutcome::Applied)
                    .map_err(|err| err.to_string())
            }
            (_, "verify_resource") => {
                let resource_name = migration_resource_name(payload);
                let resources = self
                    .list_resources_backend(backend)
                    .await
                    .map_err(|err| err.to_string())?;
                if resources.iter().any(|value| value == &resource_name) {
                    Ok(MigrationApplyOutcome::Verified)
                } else {
                    Err(format!(
                        "resource '{resource_name}' was not found on backend '{backend}'"
                    ))
                }
            }
            (_, "drop_resource") => {
                let resource_name = migration_resource_name(payload);
                self.drop_resource_backend(backend, &resource_name)
                    .await
                    .map(|_| MigrationApplyOutcome::Applied)
                    .map_err(|err| err.to_string())
            }
            _ => unreachable!("migration apply op was preflighted"),
        }
    }

    /// Stage a new catalog version.  Returns the assigned catalog_id.
    /// `pub(crate)`: returns the crate-private `CatalogMutationResult`.
    pub(crate) async fn stage_catalog(
        &self,
        project_id: &str,
        version: &str,
        manifest_json: &[u8],
        reason: &str,
        actor: &str,
        compatibility_level: &str,
        idempotency_key: &str,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        self.stage_catalog_with_review(
            project_id,
            version,
            manifest_json,
            reason,
            actor,
            compatibility_level,
            idempotency_key,
            None,
        )
        .await
    }

    pub(crate) async fn stage_catalog_reviewed(
        &self,
        project_id: &str,
        version: &str,
        manifest_json: &[u8],
        reason: &str,
        actor: &str,
        compatibility_level: &str,
        idempotency_key: &str,
        tenant_id: &str,
        reviewed_run_id: &str,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        super::catalog_transition::require_reviewed_identity(tenant_id, actor)?;
        self.ensure_catalog_transition_storage().await?;
        self.stage_catalog_with_review(
            project_id,
            version,
            manifest_json,
            reason,
            actor,
            compatibility_level,
            idempotency_key,
            Some((tenant_id, reviewed_run_id)),
        )
        .await
    }

    async fn stage_catalog_with_review(
        &self,
        project_id: &str,
        version: &str,
        manifest_json: &[u8],
        reason: &str,
        actor: &str,
        compatibility_level: &str,
        idempotency_key: &str,
        review: Option<(&str, &str)>,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        let version = version.trim();
        if version.is_empty() {
            return Err(catalog_admin_invalid_field(
                "version",
                "must identify the staged catalog version",
                "catalog version is required",
            ));
        }
        let idempotency_key = idempotency_key.trim();
        if idempotency_key.is_empty() {
            return Err(catalog_idempotency_required_status("stage_catalog"));
        }
        let manifest_value = parse_catalog_manifest_json(manifest_json)?;
        let manifest: CatalogManifest =
            serde_json::from_value(manifest_value.clone()).map_err(|err| {
                catalog_admin_invalid_field(
                    "manifest_json",
                    "must decode as a CatalogManifest",
                    format!("manifest_json is not a CatalogManifest: {err}"),
                )
            })?;
        let lint = crate::generation::lint_catalog(&manifest);
        let lint_errors: Vec<String> = lint
            .items
            .iter()
            .filter(|item| matches!(item.severity, crate::generation::LintSeverity::Error))
            .map(|item| item.description.clone())
            .collect();
        if !lint_errors.is_empty() {
            return Err(catalog_admin_schema_status(
                "stage_catalog",
                "catalog_validation_failed",
                format!("catalog validation failed: {}", lint_errors.join("; ")),
            ));
        }
        let compatibility_level = match compatibility_level.trim().to_ascii_lowercase().as_str() {
            "exact" => "exact",
            "backward" => "backward",
            "none" => "none",
            _ => {
                return Err(catalog_admin_invalid_field(
                    "compatibility_level",
                    "must be exact, backward, or none",
                    "invalid catalog compatibility level",
                ));
            }
        };
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        use sha2::{Digest, Sha256};
        // Preserve the v0.5.8 public selector kind (raw request SHA-256), while
        // storing a separate canonical decoded-payload integrity digest and the
        // manifest's semantic schema checksum as explicit provenance.
        let checksum = format!("{:x}", Sha256::digest(manifest_json));
        let manifest_integrity_sha256 =
            catalog_manifest_integrity_sha256("stage_catalog", &project_id, &manifest)?;
        let schema_checksum_sha256 = manifest.checksum_sha256.trim().to_string();
        let computed_schema_checksum =
            crate::generation::manifest::catalog_checksum_sha256(&manifest).map_err(|err| {
                catalog_admin_invalid_field(
                    "manifest_json",
                    "must have a reproducible semantic catalog checksum",
                    format!("catalog semantic checksum failed: {err}"),
                )
            })?;
        if schema_checksum_sha256 != computed_schema_checksum {
            return Err(catalog_admin_schema_status(
                "stage_catalog",
                "catalog_schema_checksum_mismatch",
                "manifest checksum_sha256 does not match the decoded catalog content",
            ));
        }
        let ordinary_request_fingerprint = stage_catalog_request_fingerprint(
            &project_id,
            version,
            &checksum,
            &manifest_integrity_sha256,
            compatibility_level,
            reason,
            actor,
        );
        let request_fingerprint = match review {
            Some((tenant, run)) => catalog_request_fingerprint(&[
                b"REVIEWED_STAGE_V1",
                ordinary_request_fingerprint.as_bytes(),
                tenant.as_bytes(),
                run.as_bytes(),
            ]),
            None => ordinary_request_fingerprint,
        };
        let cat_rel = config.catalog_versions_relation();
        let reload_rel = config.catalog_reload_log_relation();
        let mut tx = pool.begin().await.map_err(|err| {
            catalog_admin_internal_status(
                "stage_catalog_begin",
                format!("stage_catalog begin failed: {err}"),
            )
        })?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 534154))")
            .bind(&project_id)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "stage_catalog_lock",
                    format!("stage_catalog project lock failed: {err}"),
                )
            })?;

        let existing: Option<(Option<Uuid>, String)> = sqlx::query_as(&format!(
            "SELECT catalog_id, request_fingerprint FROM {reload_rel}
             WHERE project_id = $1 AND action = 'STAGE' AND idempotency_key = $2"
        ))
        .bind(&project_id)
        .bind(idempotency_key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "stage_catalog_idempotency_lookup",
                format!("stage_catalog idempotency lookup failed: {err}"),
            )
        })?;
        if let Some((catalog_id, stored_fingerprint)) = existing {
            if stored_fingerprint != request_fingerprint {
                return Err(catalog_idempotency_conflict_status("stage_catalog"));
            }
            let catalog_id = catalog_id.ok_or_else(|| {
                catalog_admin_internal_status(
                    "stage_catalog_idempotency_lookup",
                    "stage_catalog idempotency row has no catalog_id",
                )
            })?;
            if let Some((tenant, run)) = review {
                self.validate_reviewed_catalog_replay(
                    &mut tx,
                    tenant,
                    &project_id,
                    run,
                    catalog_id,
                    "stage_catalog",
                )
                .await?;
            }
            tx.commit().await.map_err(|err| {
                catalog_admin_internal_status(
                    "stage_catalog_commit",
                    format!("stage_catalog replay commit failed: {err}"),
                )
            })?;
            let catalog = self
                .load_catalog_record_for_project(&project_id, catalog_id)
                .await?;
            let mut catalog = catalog;
            if review.is_none() {
                catalog.status = "STAGED".to_string();
            }
            return Ok(CatalogMutationResult {
                catalog,
                replayed: true,
            });
        }

        let validated_against: Option<(
            Uuid,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
        )> = sqlx::query_as(&format!(
            "SELECT catalog.catalog_id, catalog.version, catalog.checksum_sha256,
                    catalog.manifest_json::TEXT, catalog.manifest_integrity_sha256,
                    catalog.schema_checksum_sha256, catalog.checksum_kind,
                    catalog.validation_checksum_sha256,
                    catalog.compatibility_evidence_sha256
             FROM {cat_rel} AS catalog
             JOIN {} AS binding
               ON binding.project_id = catalog.project_id
              AND binding.active_catalog_id = catalog.catalog_id
              AND binding.active_version = catalog.version
              AND binding.active_checksum_sha256 = catalog.checksum_sha256
              AND binding.compatibility_level = catalog.compatibility_level
              AND binding.compatibility_evidence_sha256 = catalog.compatibility_evidence_sha256
              AND binding.compatibility_evidence_sha256 <> ''
              AND EXISTS (
                    SELECT 1 FROM {reload_rel} AS reload
                     WHERE reload.project_id = binding.project_id
                       AND reload.catalog_id = binding.active_catalog_id
                       AND reload.version = binding.active_version
                       AND reload.checksum_sha256 = binding.active_checksum_sha256
                       AND reload.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
                       AND reload.action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD')
                       AND reload.result = 'ok'
              )
             WHERE catalog.project_id = $1 AND catalog.status = 'ACTIVE' FOR UPDATE",
            config.project_catalog_bindings_relation()
        ))
        .bind(&project_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "stage_catalog_compatibility_lookup",
                format!("stage_catalog compatibility lookup failed: {err}"),
            )
        })?;
        let active_rows: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*)::BIGINT FROM {cat_rel}
             WHERE project_id = $1 AND status = 'ACTIVE'"
        ))
        .bind(&project_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "stage_catalog_active_authority_count",
                format!("stage_catalog active authority count failed: {err}"),
            )
        })?;
        let proven_active_rows = if validated_against.is_some() { 1 } else { 0 };
        if active_rows != proven_active_rows {
            return Err(catalog_admin_schema_status(
                "stage_catalog",
                "catalog_active_binding_mismatch",
                "the project ACTIVE catalog lacks one exact binding and transition-evidence authority",
            ));
        }
        let validated_against_manifest = validated_against
            .as_ref()
            .map(|row| {
                validated_catalog_manifest(
                    "stage_catalog",
                    &project_id,
                    &row.3,
                    &row.4,
                    &row.5,
                    &row.6,
                    &row.7,
                    &row.8,
                )
            })
            .transpose()?;
        let compatibility_evidence_sha256 = match review {
            Some((tenant, run)) => {
                self.reviewed_catalog_compatibility_evidence(
                    &mut tx,
                    "stage_catalog",
                    tenant,
                    &project_id,
                    run,
                    None,
                    compatibility_level,
                    validated_against.as_ref().map(|row| row.0),
                    validated_against
                        .as_ref()
                        .map(|row| row.4.as_str())
                        .unwrap_or_default(),
                    validated_against_manifest.as_ref(),
                    version,
                    &manifest_integrity_sha256,
                    &manifest,
                    true,
                )
                .await?
            }
            None => {
                let from_version = validated_against
                    .as_ref()
                    .map(|row| row.1.as_str())
                    .unwrap_or_default();
                let from_integrity = validated_against
                    .as_ref()
                    .map(|row| row.4.as_str())
                    .unwrap_or_default();
                // The live schema (the migration ledger) lets UDB's own
                // already-applied built-in changes be adopted, and explains a
                // refusal. A ledger read failure adopts nothing.
                let live = if validated_against_manifest.is_some() {
                    self.load_last_manifest().await.ok().flatten()
                } else {
                    None
                };
                match catalog_compatibility_evidence(
                    "stage_catalog",
                    compatibility_level,
                    from_version,
                    from_integrity,
                    validated_against_manifest.as_ref(),
                    version,
                    &manifest_integrity_sha256,
                    &manifest,
                    live.as_ref(),
                ) {
                    Ok(evidence) => evidence,
                    Err(status) => {
                        // Refused: re-explain it against the live schema so
                        // drift the database already has is told apart from
                        // the candidate's own changes.
                        let Some(active) = validated_against_manifest.as_ref() else {
                            return Err(status);
                        };
                        // The adoption guard's own refusal is already exact.
                        if status
                            .message()
                            .contains("refuses to adopt a built-in change")
                        {
                            return Err(status);
                        }
                        return Err(catalog_incompatible_status(
                            "stage_catalog",
                            &CatalogIncompatibility {
                                level: compatibility_level,
                                project_id: &project_id,
                                from_version,
                                from_integrity,
                                from_manifest: Some(active),
                                to_version: version,
                                to_manifest: &manifest,
                                live_manifest: live.as_ref(),
                            },
                        ));
                    }
                }
            }
        };
        // Refuse early, at staging, a table another project's ACTIVE catalog
        // already declares on a shared backend. Activation re-checks under the
        // same lock, so a claim made between stage and activate is caught too.
        self.refuse_cross_project_relation_claims(&mut tx, "stage_catalog", &project_id, &manifest)
            .await?;
        let validated_against_id = validated_against.as_ref().map(|row| row.0);
        let validated_against_checksum = validated_against
            .as_ref()
            .map(|row| row.2.as_str())
            .unwrap_or_default();

        let catalog_id: Uuid = sqlx::query_scalar(&format!(
            "INSERT INTO {cat_rel}
                 (project_id, version, checksum_sha256, manifest_json,
                  manifest_integrity_sha256, schema_checksum_sha256, checksum_kind,
                  compatibility_level, validation_checksum_sha256, compatibility_evidence_sha256,
                  validated_against_catalog_id, validated_against_checksum_sha256, status)
             VALUES ($1, $2, $3, $4::JSONB, $5, $6, 'raw_request_sha256_v1',
                     $7, $5, $8, $9, $10, 'STAGED')
             RETURNING catalog_id"
        ))
        .bind(&project_id)
        .bind(version)
        .bind(&checksum)
        .bind(manifest_value.to_string())
        .bind(&manifest_integrity_sha256)
        .bind(&schema_checksum_sha256)
        .bind(compatibility_level)
        .bind(&compatibility_evidence_sha256)
        .bind(validated_against_id)
        .bind(validated_against_checksum)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("stage_catalog", format!("stage_catalog failed: {err}"))
        })?;
        sqlx::query(&format!(
            "INSERT INTO {reload_rel}
                 (project_id, catalog_id, version, checksum_sha256, action, message,
                  idempotency_key, request_fingerprint, actor, compatibility_evidence_sha256)
             VALUES ($1, $2, $3, $4, 'STAGE', $5, $6, $7, $8, $9)"
        ))
        .bind(&project_id)
        .bind(catalog_id)
        .bind(version)
        .bind(&checksum)
        .bind(reason)
        .bind(idempotency_key)
        .bind(&request_fingerprint)
        .bind(actor)
        .bind(&compatibility_evidence_sha256)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "stage_catalog_reload_log",
                format!("stage_catalog reload log failed: {err}"),
            )
        })?;
        if let Some((tenant, run)) = review {
            self.bind_reviewed_staged_catalog(
                &mut tx,
                tenant,
                &project_id,
                run,
                catalog_id,
                &compatibility_evidence_sha256,
            )
            .await?;
        }
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status(
                "stage_catalog_commit",
                format!("stage_catalog commit failed: {err}"),
            )
        })?;
        let catalog = self
            .load_catalog_record_for_project(&project_id, catalog_id)
            .await?;
        Ok(CatalogMutationResult {
            catalog,
            replayed: false,
        })
    }

    /// Stage the given manifest for `project_id` and activate it, returning the
    /// activated catalog id.
    ///
    /// This exists because a deployment created before projects had catalogs has
    /// ZERO rows in the catalog-version and project-binding tables. From 0.5.9
    /// the data plane refuses any principal whose project has no ACTIVE catalog,
    /// so after an upgrade every service authenticating under a named project
    /// fails its first call — and the only remedy was to write a gRPC client
    /// against StageCatalog + ActivateCatalog.
    ///
    /// Idempotent: if the project already has an ACTIVE catalog this returns its
    /// id and changes nothing, so it is safe to run repeatedly and safe to call
    /// on a healthy deployment.
    ///
    /// Deliberately a single public entry point rather than exposing the staging
    /// and activation types: the CLI lives in a separate crate and only needs the
    /// resulting id.
    pub async fn bootstrap_project_catalog(
        &self,
        project_id: &str,
        manifest_json: &[u8],
        reason: &str,
        actor: &str,
    ) -> Result<String, tonic::Status> {
        // Idempotence is checked against the DURABLE row, not an in-memory
        // snapshot: this runs on a freshly built runtime (CLI or first startup)
        // where nothing has been loaded yet.
        if let Some(active) = self.load_active_catalog_for_project(project_id).await? {
            return Ok(active.catalog_id);
        }
        let manifest: crate::CatalogManifest =
            serde_json::from_slice(manifest_json).map_err(|err| {
                catalog_admin_invalid_field(
                    "manifest_json",
                    "must be a serialized CatalogManifest",
                    format!("catalog manifest payload is not valid JSON: {err}"),
                )
            })?;
        // Same derivation the served StageCatalog path uses, so a catalog
        // bootstrapped here is indistinguishable from one staged over gRPC.
        let version = if !manifest.generator_version.trim().is_empty() {
            format!("generator-{}", manifest.generator_version.trim())
        } else if !manifest.checksum_sha256.trim().is_empty() {
            manifest.checksum_sha256.chars().take(12).collect()
        } else {
            "v1".to_string()
        };
        let compatibility_level = self.config().service.catalog_compatibility_level.clone();
        let idempotency_key = format!("bootstrap:{project_id}:{version}");
        let staged = self
            .stage_catalog(
                project_id,
                &version,
                manifest_json,
                reason,
                actor,
                &compatibility_level,
                &idempotency_key,
            )
            .await?;
        let catalog_id = staged.catalog.catalog_id.clone();
        self.activate_catalog(
            project_id,
            &catalog_id,
            reason,
            actor,
            &format!("bootstrap-activate:{project_id}:{version}"),
        )
        .await?;
        Ok(catalog_id)
    }

    /// `udb catalog stage`: stage `manifest_json` for `project_id` without
    /// activating it. Returns `(catalog_id, version, replayed)`; staging the same
    /// request again replays the earlier stage instead of adding a row.
    pub async fn stage_project_catalog(
        &self,
        project_id: &str,
        manifest_json: &[u8],
        reason: &str,
        actor: &str,
    ) -> Result<(String, String, bool), tonic::Status> {
        self.stage_project_catalog_with_idempotency_key(
            project_id,
            manifest_json,
            reason,
            actor,
            None,
        )
        .await
    }

    /// [`Self::stage_project_catalog`] with an optional operator-chosen
    /// idempotency key. Without one the key is derived from the full request
    /// fingerprint (see [`cli_stage_idempotency_key`]), so an identical retry
    /// replays and a different request is staged rather than refused.
    pub async fn stage_project_catalog_with_idempotency_key(
        &self,
        project_id: &str,
        manifest_json: &[u8],
        reason: &str,
        actor: &str,
        idempotency_key: Option<&str>,
    ) -> Result<(String, String, bool), tonic::Status> {
        let manifest: crate::CatalogManifest =
            serde_json::from_slice(manifest_json).map_err(|err| {
                catalog_admin_invalid_field(
                    "manifest_json",
                    "must be a serialized CatalogManifest",
                    format!("catalog manifest payload is not valid JSON: {err}"),
                )
            })?;
        let version = if !manifest.generator_version.trim().is_empty() {
            format!("generator-{}", manifest.generator_version.trim())
        } else if !manifest.checksum_sha256.trim().is_empty() {
            manifest.checksum_sha256.chars().take(12).collect()
        } else {
            "v1".to_string()
        };
        let compatibility_level = self.config().service.catalog_compatibility_level.clone();
        let idempotency_key = match idempotency_key.map(str::trim) {
            Some(key) if !key.is_empty() => key.to_string(),
            Some(_) => return Err(catalog_idempotency_required_status("stage_catalog")),
            None => cli_stage_idempotency_key(
                project_id,
                &version,
                manifest_json,
                &compatibility_level,
                reason,
                actor,
            )?,
        };
        let staged = self
            .stage_catalog(
                project_id,
                &version,
                manifest_json,
                reason,
                actor,
                &compatibility_level,
                &idempotency_key,
            )
            .await?;
        Ok((
            staged.catalog.catalog_id,
            staged.catalog.version,
            staged.replayed,
        ))
    }

    /// `udb catalog activate`: make a staged catalog the project's ACTIVE one.
    /// Running brokers pick it up through the catalog reload notification.
    pub async fn activate_project_catalog(
        &self,
        project_id: &str,
        catalog_id: &str,
        reason: &str,
        actor: &str,
    ) -> Result<bool, tonic::Status> {
        let activated = self
            .activate_catalog(
                project_id,
                catalog_id,
                reason,
                actor,
                // Each run is its own request. A key made of the project and
                // catalog alone would replay the first activation for ever.
                // Activating the ACTIVE catalog again changes nothing.
                &format!("cli-activate:{project_id}:{catalog_id}:{}", Uuid::new_v4()),
            )
            .await?;
        Ok(activated.replayed)
    }

    /// `udb catalog rollback`: make a catalog that was ACTIVE before the
    /// project's ACTIVE one again. It does not undo table changes. `reviewed_run` names the
    /// reviewed migration the catalog came from, for a catalog that has one.
    pub async fn rollback_project_catalog(
        &self,
        project_id: &str,
        catalog_id: &str,
        reason: &str,
        actor: &str,
        reviewed_run: Option<&str>,
    ) -> Result<(), tonic::Status> {
        let key = format!("cli-rollback:{project_id}:{catalog_id}:{}", Uuid::new_v4());
        match reviewed_run {
            Some(run) => {
                let tenant = self.reviewed_run_tenant(run).await?;
                self.rollback_catalog_reviewed(
                    project_id, catalog_id, reason, actor, &key, &tenant, run,
                )
                .await?
            }
            None => {
                self.rollback_catalog(project_id, catalog_id, reason, actor, &key)
                    .await?
            }
        };
        Ok(())
    }

    /// `udb catalog diff`: what catalog `catalog_id` changes compared with the
    /// project's ACTIVE catalog, or with `against`, and whether activating it now
    /// would be accepted. Reads stored catalogs only, in one read-only transaction.
    pub async fn diff_project_catalog(
        &self,
        project_id: &str,
        catalog_id: &str,
        against: Option<&str>,
    ) -> Result<serde_json::Value, tonic::Status> {
        let project_id = canonical_catalog_project_id(project_id)?;
        let id = parse_catalog_id("catalog_id", catalog_id)?;
        let against_id = against
            .map(|value| parse_catalog_id("against", value))
            .transpose()?;
        let mut tx = self.pg_pool()?.begin().await.map_err(|err| {
            catalog_admin_internal_status(
                "diff_catalog_begin",
                format!("diff_catalog begin failed: {err}"),
            )
        })?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "diff_catalog_read_only",
                    format!("diff_catalog could not start a read-only transaction: {err}"),
                )
            })?;
        let target = self
            .load_catalog_record_for_project_on_connection(&project_id, id, &mut *tx)
            .await?;
        let active = self
            .load_active_catalog_for_project_on_connection(&project_id, &mut *tx)
            .await?;
        let other = match against_id {
            Some(against_id) => Some(
                self.load_catalog_record_for_project_on_connection(
                    &project_id,
                    against_id,
                    &mut *tx,
                )
                .await?,
            ),
            None => None,
        };
        let refusal = match self
            .check_catalog_activation(&mut tx, &project_id, id, &target, active.as_ref())
            .await
        {
            Ok(()) => None,
            Err(status) if status.code() == tonic::Code::FailedPrecondition => {
                Some(status.message().replace("<project>", &project_id))
            }
            Err(status) => return Err(status),
        };
        tx.rollback().await.map_err(|err| {
            catalog_admin_internal_status(
                "diff_catalog_end",
                format!("diff_catalog read-only transaction did not close: {err}"),
            )
        })?;

        let base = other.as_ref().or(active.as_ref());
        let changes = crate::migration::diff::diff_manifests(
            base.map(|record| &record.manifest),
            &target.manifest,
        );
        let describe = |record: &ProjectCatalogRecord| {
            serde_json::json!({
                "catalog_id": record.catalog_id,
                "version": record.version,
                "status": record.status,
                "schema_checksum_sha256": record.manifest.checksum_sha256,
            })
        };
        Ok(serde_json::json!({
            "project": project_id,
            "catalog": describe(&target),
            "against": base.map(describe),
            "operation_counts": catalog_operation_counts(&changes),
            "operations": changes.iter().map(catalog_operation_json).collect::<Vec<_>>(),
            "activation": {
                "against_catalog_id": active.as_ref().map(|record| record.catalog_id.as_str()),
                "compatibility_level": target.compatibility_level,
                "accepted": refusal.is_none(),
                "reason": refusal.unwrap_or_default(),
            },
        }))
    }

    /// The checks `ActivateCatalog` runs on `target`, in its order, without
    /// changing anything. A refusal is the `FAILED_PRECONDITION` it would answer.
    async fn check_catalog_activation(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        project_id: &str,
        id: Uuid,
        target: &ProjectCatalogRecord,
        active: Option<&ProjectCatalogRecord>,
    ) -> Result<(), tonic::Status> {
        const OPERATION: &str = "diff_catalog";
        if target.status == "ACTIVE" {
            return Ok(());
        }
        if target.status != "STAGED" {
            return Err(catalog_admin_schema_status(
                OPERATION,
                "catalog_transition_state_invalid",
                format!(
                    "catalog {id} is {} and activation takes only a STAGED catalog{}",
                    target.status,
                    if target.status == "ROLLED_BACK" {
                        "; to return to an earlier catalog use `udb catalog rollback`"
                    } else {
                        ""
                    }
                ),
            ));
        }
        self.refuse_cross_project_relation_claims(
            &mut **tx,
            OPERATION,
            project_id,
            &target.manifest,
        )
        .await?;
        self.require_ordinary_catalog_transition(tx, id).await?;
        let cat_rel =
            crate::runtime::system::SystemCatalogConfig::default().catalog_versions_relation();
        let (validated_against, validated_checksum, stored_evidence, active_rows): (
            Option<Uuid>,
            String,
            String,
            i64,
        ) = sqlx::query_as(&format!(
            "SELECT validated_against_catalog_id, validated_against_checksum_sha256,
                    compatibility_evidence_sha256,
                    (SELECT COUNT(*)::BIGINT FROM {cat_rel}
                      WHERE project_id = $2 AND status = 'ACTIVE')
             FROM {cat_rel} WHERE catalog_id = $1 AND project_id = $2"
        ))
        .bind(id)
        .bind(project_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "diff_catalog_validation_lookup",
                format!("catalog validation provenance lookup failed: {err}"),
            )
        })?;
        if active_rows != i64::from(active.is_some()) {
            return Err(catalog_admin_schema_status(
                OPERATION,
                "catalog_active_binding_mismatch",
                "the project ACTIVE catalog lacks one exact binding and transition-evidence authority",
            ));
        }
        if active.map(|record| record.catalog_id.clone())
            != validated_against.map(|base| base.to_string())
            || active
                .map(|record| record.checksum_sha256.as_str())
                .unwrap_or_default()
                != validated_checksum
        {
            return Err(catalog_admin_schema_status(
                OPERATION,
                "catalog_validation_base_changed",
                "the project ACTIVE catalog changed after this staged catalog was validated; re-stage against the current catalog",
            ));
        }
        let live = if active.is_some() {
            self.load_last_manifest().await.ok().flatten()
        } else {
            None
        };
        let evidence = catalog_compatibility_evidence(
            OPERATION,
            &target.compatibility_level,
            active
                .map(|record| record.version.as_str())
                .unwrap_or_default(),
            active
                .map(|record| record.manifest_integrity_sha256.as_str())
                .unwrap_or_default(),
            active.map(|record| &record.manifest),
            &target.version,
            &target.manifest_integrity_sha256,
            &target.manifest,
            live.as_ref(),
        )?;
        if evidence != stored_evidence {
            return Err(catalog_admin_schema_status(
                OPERATION,
                "catalog_compatibility_evidence_mismatch",
                "staged compatibility evidence does not match the exact current ACTIVE catalog; re-stage it",
            ));
        }
        Ok(())
    }

    /// `udb catalog status`: the project's ACTIVE catalog as
    /// `(catalog_id, version, checksum_sha256, entity_count)`, if any.
    pub async fn active_project_catalog_summary(
        &self,
        project_id: &str,
    ) -> Result<Option<(String, String, String, usize)>, tonic::Status> {
        Ok(self
            .load_active_catalog_for_project(project_id)
            .await?
            .map(|record| {
                (
                    record.catalog_id,
                    record.version,
                    record.checksum_sha256,
                    record.manifest.tables.len(),
                )
            }))
    }

    /// The project's ACTIVE catalog id and manifest, for `udb schema change`.
    pub async fn active_project_catalog_manifest(
        &self,
        project_id: &str,
    ) -> Result<Option<(String, crate::generation::CatalogManifest)>, tonic::Status> {
        Ok(self
            .load_active_catalog_for_project(project_id)
            .await?
            .map(|record| (record.catalog_id, record.manifest)))
    }

    /// The first half of a reviewed transition run in process against a COPY of a
    /// database (`udb schema change --rehearse`): the durable plan, its approval
    /// and the apply, through the functions the broker's RPCs call. Running it
    /// again continues the same run. Returns the run id.
    pub async fn apply_reviewed_transition_on_copy(
        &self,
        project_id: &str,
        tenant_id: &str,
        actor: &str,
        manifest_json: &[u8],
        idempotency_key: &str,
    ) -> Result<String, tonic::Status> {
        let project = canonical_catalog_project_id(project_id)?;
        let active = self
            .load_active_catalog_for_project(&project)
            .await?
            .ok_or_else(|| {
                catalog_admin_invalid_field(
                    "project_id",
                    "must have an ACTIVE catalog",
                    "a reviewed transition needs an ACTIVE catalog",
                )
            })?;
        let run = self
            .plan_reviewed_catalog_transition(
                &project,
                &super::catalog_transition::ReviewedCatalogPlanRequest {
                    tenant_id: tenant_id.to_string(),
                    candidate_manifest_json: manifest_json.to_vec(),
                    expected_active_manifest_integrity_sha256: catalog_manifest_integrity_sha256(
                        "reviewed_catalog_transition",
                        &project,
                        &active.manifest,
                    )?,
                    expected_active_catalog_id: active.catalog_id,
                    idempotency_key: idempotency_key.to_string(),
                    actor: actor.to_string(),
                },
                false,
            )
            .await?;
        let evidence = self
            .reviewed_catalog_status(&project, parse_migration_run_id(&run)?)
            .await?
            .unwrap_or_default();
        let fingerprints: Vec<String> = evidence["reviewed_operation_fingerprints"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|value| value.as_str().map(str::to_string))
            .collect();
        // A completed run keeps its approval; applying it again replays.
        let token = format!("rehearsal-{run}");
        let token = if evidence["application_state"] == "PREFLIGHT" {
            self.approve_reviewed_catalog_transition(
                &project,
                &run,
                &token,
                tenant_id,
                actor,
                evidence["operations_hash"].as_str().unwrap_or_default(),
                &fingerprints,
            )
            .await?
        } else {
            token
        };
        self.apply_migration_for_caller(&project, &run, &token, tenant_id, actor)
            .await?;
        Ok(run)
    }

    /// The second half: stage the reviewed manifest and activate it on the copy.
    /// Returns the ACTIVE catalog id.
    pub async fn activate_reviewed_transition_on_copy(
        &self,
        project_id: &str,
        tenant_id: &str,
        actor: &str,
        manifest_json: &[u8],
        run_id: &str,
    ) -> Result<String, tonic::Status> {
        // The broker stages a candidate without a version of its own under the ACTIVE one.
        let active = self
            .load_active_catalog_for_project(project_id)
            .await?
            .ok_or_else(|| {
                catalog_admin_invalid_field(
                    "project_id",
                    "must have an ACTIVE catalog",
                    "a reviewed transition needs an ACTIVE catalog",
                )
            })?;
        let staged = self
            .stage_catalog_reviewed(
                project_id,
                &active.version,
                manifest_json,
                "udb schema change --rehearse",
                actor,
                &self.config().service.catalog_compatibility_level.clone(),
                &format!("rehearsal-stage:{run_id}"),
                tenant_id,
                run_id,
            )
            .await?;
        let activated = self
            .activate_catalog_reviewed(
                project_id,
                &staged.catalog.catalog_id,
                "udb schema change --rehearse",
                actor,
                &format!("rehearsal-activate:{run_id}"),
                tenant_id,
                run_id,
            )
            .await?;
        Ok(activated.catalog.catalog_id)
    }

    /// The project's ACTIVE catalog as `(catalog_id, schema_checksum_sha256)`,
    /// if any. The second value is the semantic checksum of the stored
    /// manifest (not the raw-payload selector `catalog status` prints), so it
    /// equals `checksum_sha256` of a manifest freshly built from the same
    /// protos exactly when they have not changed.
    pub async fn active_project_catalog_schema_checksum(
        &self,
        project_id: &str,
    ) -> Result<Option<(String, String)>, tonic::Status> {
        Ok(self
            .load_active_catalog_for_project(project_id)
            .await?
            .map(|record| (record.catalog_id, record.manifest.checksum_sha256)))
    }

    /// Whether the project's ACTIVE catalog serves exactly what `manifest`
    /// declares: names, topics, scopes and privacy marks too, not only the SQL
    /// that [`Self::active_project_catalog_schema_checksum`] compares.
    pub async fn active_project_catalog_serves(
        &self,
        project_id: &str,
        manifest: &CatalogManifest,
    ) -> Result<bool, tonic::Status> {
        Ok(self
            .load_active_catalog_for_project(project_id)
            .await?
            .is_some_and(|record| {
                record.manifest.serving_contract_sha256() == manifest.serving_contract_sha256()
            }))
    }

    /// Activate a catalog version (marks it ACTIVE, records activation log).
    pub(crate) async fn activate_catalog(
        &self,
        project_id: &str,
        catalog_id: &str,
        reason: &str,
        actor: &str,
        idempotency_key: &str,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        self.transition_catalog(
            project_id,
            catalog_id,
            reason,
            actor,
            "STAGED",
            "ACTIVATE",
            "activate_catalog",
            idempotency_key,
            None,
        )
        .await
    }

    pub(crate) async fn activate_catalog_reviewed(
        &self,
        project_id: &str,
        catalog_id: &str,
        reason: &str,
        actor: &str,
        idempotency_key: &str,
        tenant_id: &str,
        reviewed_run_id: &str,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        super::catalog_transition::require_reviewed_identity(tenant_id, actor)?;
        self.ensure_catalog_transition_storage().await?;
        self.transition_catalog(
            project_id,
            catalog_id,
            reason,
            actor,
            "STAGED",
            "ACTIVATE",
            "activate_catalog",
            idempotency_key,
            Some((tenant_id, reviewed_run_id)),
        )
        .await
    }

    async fn transition_catalog(
        &self,
        project_id: &str,
        catalog_id: &str,
        reason: &str,
        actor: &str,
        required_status: &'static str,
        reload_action: &'static str,
        operation: &'static str,
        idempotency_key: &str,
        review: Option<(&str, &str)>,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        let idempotency_key = idempotency_key.trim();
        if idempotency_key.is_empty() {
            return Err(catalog_idempotency_required_status(operation));
        }
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let cat_rel = config.catalog_versions_relation();
        let log_rel = config.catalog_activation_log_relation();
        let binding_rel = config.project_catalog_bindings_relation();
        let reload_rel = config.catalog_reload_log_relation();
        let ordinary_request_fingerprint = catalog_request_fingerprint(&[
            reload_action.as_bytes(),
            project_id.as_bytes(),
            catalog_id.as_bytes(),
            reason.as_bytes(),
            actor.as_bytes(),
        ]);
        let request_fingerprint = match review {
            Some((tenant, run)) => catalog_request_fingerprint(&[
                b"REVIEWED_ACTIVATE_V1",
                ordinary_request_fingerprint.as_bytes(),
                tenant.as_bytes(),
                run.as_bytes(),
            ]),
            None => ordinary_request_fingerprint,
        };
        // Activation mutates five tables; run them in a single transaction so a
        // mid-sequence failure cannot leave the catalog with no ACTIVE row (or
        // two). The transaction is dropped (rolled back) on any early return.
        let mut tx = pool.begin().await.map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_begin",
                format!("activate_catalog begin failed: {err}"),
            )
        })?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 534154))")
            .bind(&project_id)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_lock",
                    format!("catalog transition project lock failed: {err}"),
                )
            })?;

        let existing: Option<(Option<Uuid>, String)> = sqlx::query_as(&format!(
            "SELECT catalog_id, request_fingerprint FROM {reload_rel}
             WHERE project_id = $1 AND action = $2 AND idempotency_key = $3"
        ))
        .bind(&project_id)
        .bind(reload_action)
        .bind(idempotency_key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_idempotency_lookup",
                format!("catalog transition idempotency lookup failed: {err}"),
            )
        })?;
        if let Some((catalog_id, stored_fingerprint)) = existing {
            if stored_fingerprint != request_fingerprint {
                return Err(catalog_idempotency_conflict_status(operation));
            }
            let catalog_id = catalog_id.ok_or_else(|| {
                catalog_admin_internal_status(
                    "activate_catalog_idempotency_lookup",
                    "catalog transition idempotency row has no catalog_id",
                )
            })?;
            if let Some((tenant, run)) = review {
                self.validate_reviewed_catalog_replay(
                    &mut tx,
                    tenant,
                    &project_id,
                    run,
                    catalog_id,
                    operation,
                )
                .await?;
            } else {
                // The recorded transition can be older than the ones that
                // followed it. Repeating "ACTIVE" then would report a change
                // that did not happen.
                let active: Option<Uuid> = sqlx::query_scalar(&format!(
                    "SELECT catalog_id FROM {cat_rel}
                     WHERE project_id = $1 AND status = 'ACTIVE' LIMIT 1"
                ))
                .bind(&project_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status(
                        "activate_catalog_replay_state",
                        format!("catalog transition replay state lookup failed: {err}"),
                    )
                })?;
                if active != Some(catalog_id) {
                    let now = active.map_or_else(
                        || "the project has no ACTIVE catalog".to_string(),
                        |id| format!("the ACTIVE catalog is {id}"),
                    );
                    return Err(catalog_admin_schema_status(
                        operation,
                        "catalog_replay_superseded",
                        format!(
                            "this idempotency_key already made catalog {catalog_id} ACTIVE and a \
                             later transition replaced it; nothing was changed and {now}. To \
                             return to an earlier catalog, call RollbackCatalog with a new \
                             idempotency_key"
                        ),
                    ));
                }
            }
            tx.commit().await.map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_commit",
                    format!("catalog transition replay commit failed: {err}"),
                )
            })?;
            let catalog = self
                .load_catalog_record_for_project(&project_id, catalog_id)
                .await?;
            return Ok(CatalogMutationResult {
                catalog,
                replayed: true,
            });
        }

        let target: Option<(Uuid, String)> = if catalog_id.trim().is_empty() {
            sqlx::query_as(&format!(
                "SELECT catalog_id, status FROM {cat_rel}
                 WHERE project_id = $1 AND status = $2
                 ORDER BY created_at DESC LIMIT 1 FOR UPDATE"
            ))
            .bind(&project_id)
            .bind(required_status)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_lookup",
                    format!("catalog transition lookup failed: {err}"),
                )
            })?
        } else if let Ok(id) = catalog_id.parse::<Uuid>() {
            sqlx::query_as(&format!(
                "SELECT catalog_id, status FROM {cat_rel}
                 WHERE project_id = $1 AND catalog_id = $2 FOR UPDATE"
            ))
            .bind(&project_id)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_lookup",
                    format!("catalog transition lookup failed: {err}"),
                )
            })?
        } else {
            sqlx::query_as(&format!(
                "SELECT catalog_id, status FROM {cat_rel}
                 WHERE project_id = $1 AND (version = $2 OR checksum_sha256 = $2)
                   AND status IN ($3, 'ACTIVE')
                 ORDER BY CASE WHEN status = $3 THEN 0 ELSE 1 END, created_at DESC
                 LIMIT 1 FOR UPDATE"
            ))
            .bind(&project_id)
            .bind(catalog_id)
            .bind(required_status)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_lookup",
                    format!("catalog transition lookup failed: {err}"),
                )
            })?
        };
        let (id, target_status) = target.ok_or_else(|| {
            catalog_admin_not_found_status(
                operation,
                "catalog_transition_target_not_found",
                format!("no {required_status} catalog found for project"),
            )
        })?;
        let target_already_active = target_status == "ACTIVE";
        if target_status != required_status
            && !(reload_action == "ACTIVATE" && target_already_active)
        {
            return Err(catalog_admin_schema_status(
                operation,
                "catalog_transition_state_invalid",
                format!(
                    "catalog {id} is {target_status} and must be {required_status} for this \
                     transition{}",
                    if reload_action == "ACTIVATE" && target_status == "ROLLED_BACK" {
                        "; to return to an earlier catalog use RollbackCatalog"
                    } else {
                        ""
                    }
                ),
            ));
        }
        let target_provenance: (
            String,
            String,
            String,
            Option<Uuid>,
            String,
            String,
            String,
            String,
            String,
            String,
        ) = sqlx::query_as(&format!(
            "SELECT validation_checksum_sha256, manifest_integrity_sha256, compatibility_level,
                    validated_against_catalog_id, validated_against_checksum_sha256, version,
                    compatibility_evidence_sha256, manifest_json::TEXT,
                    schema_checksum_sha256, checksum_kind
             FROM {cat_rel} WHERE catalog_id = $1 AND project_id = $2"
        ))
        .bind(id)
        .bind(&project_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_validation_lookup",
                format!("catalog validation provenance lookup failed: {err}"),
            )
        })?;
        if target_provenance.0.trim().is_empty()
            || target_provenance.0 != target_provenance.1
            || !matches!(target_provenance.2.as_str(), "exact" | "backward" | "none")
            || target_provenance.6.trim().is_empty()
        {
            return Err(catalog_admin_schema_status(
                operation,
                "catalog_validation_provenance_invalid",
                "catalog is not bound to valid manifest-integrity and compatibility evidence",
            ));
        }
        let target_manifest = validated_catalog_manifest(
            operation,
            &project_id,
            &target_provenance.7,
            &target_provenance.1,
            &target_provenance.8,
            &target_provenance.9,
            &target_provenance.0,
            &target_provenance.6,
        )?;
        // One physical relation per project: a table another project's ACTIVE
        // catalog declares on a backend instance this project also reaches is
        // refused unless both mark it cross_project_shared or both scope its
        // rows by project. Covers activation and rollback; a re-activation of
        // the already-ACTIVE catalog changes nothing and is not re-judged.
        if !target_already_active {
            self.refuse_cross_project_relation_claims(
                &mut tx,
                operation,
                &project_id,
                &target_manifest,
            )
            .await?;
        }

        if review.is_none() {
            self.require_ordinary_catalog_transition(&mut tx, id)
                .await?;
        }
        // Find and lock the exact current active version for this project.
        let current_active: Option<(
            Uuid,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
        )> = sqlx::query_as(&format!(
            "SELECT catalog.catalog_id, catalog.version, catalog.checksum_sha256,
                    catalog.manifest_json::TEXT, catalog.manifest_integrity_sha256,
                    catalog.schema_checksum_sha256, catalog.checksum_kind,
                    catalog.validation_checksum_sha256,
                    catalog.compatibility_evidence_sha256
             FROM {cat_rel} AS catalog
             JOIN {binding_rel} AS binding
               ON binding.project_id = catalog.project_id
              AND binding.active_catalog_id = catalog.catalog_id
              AND binding.active_version = catalog.version
              AND binding.active_checksum_sha256 = catalog.checksum_sha256
              AND binding.compatibility_level = catalog.compatibility_level
              AND binding.compatibility_evidence_sha256 = catalog.compatibility_evidence_sha256
              AND binding.compatibility_evidence_sha256 <> ''
              AND EXISTS (
                    SELECT 1 FROM {reload_rel} AS reload
                     WHERE reload.project_id = binding.project_id
                       AND reload.catalog_id = binding.active_catalog_id
                       AND reload.version = binding.active_version
                       AND reload.checksum_sha256 = binding.active_checksum_sha256
                       AND reload.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
                       AND reload.action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD')
                       AND reload.result = 'ok'
              )
             WHERE catalog.project_id = $1 AND catalog.status = 'ACTIVE'
             ORDER BY catalog.activated_at DESC LIMIT 1 FOR UPDATE"
        ))
        .bind(&project_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_lookup",
                format!("activate_catalog lookup failed: {err}"),
            )
        })?;
        let active_rows: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*)::BIGINT FROM {cat_rel}
             WHERE project_id = $1 AND status = 'ACTIVE'"
        ))
        .bind(&project_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_active_authority_count",
                format!("catalog transition active authority count failed: {err}"),
            )
        })?;
        let proven_active_rows = if current_active.is_some() { 1 } else { 0 };
        if active_rows != proven_active_rows {
            return Err(catalog_admin_schema_status(
                operation,
                "catalog_active_binding_mismatch",
                "the project ACTIVE catalog lacks one exact binding and transition-evidence authority",
            ));
        }
        let current_active_manifest = current_active
            .as_ref()
            .map(|row| {
                validated_catalog_manifest(
                    operation,
                    &project_id,
                    &row.3,
                    &row.4,
                    &row.5,
                    &row.6,
                    &row.7,
                    &row.8,
                )
            })
            .transpose()?;
        if !target_already_active && reload_action == "ACTIVATE" {
            let current_id = current_active.as_ref().map(|row| row.0);
            let current_checksum = current_active
                .as_ref()
                .map(|row| row.2.as_str())
                .unwrap_or_default();
            if current_id != target_provenance.3 || current_checksum != target_provenance.4 {
                return Err(catalog_admin_schema_status(
                    operation,
                    "catalog_validation_base_changed",
                    "the project ACTIVE catalog changed after this staged catalog was validated; re-stage against the current catalog",
                ));
            }
        }
        let transition_compatibility_evidence = if let Some((tenant, run)) = review {
            let evidence = self
                .reviewed_catalog_compatibility_evidence(
                    &mut tx,
                    operation,
                    tenant,
                    &project_id,
                    run,
                    Some(id),
                    &target_provenance.2,
                    current_active.as_ref().map(|row| row.0),
                    current_active
                        .as_ref()
                        .map(|row| row.4.as_str())
                        .unwrap_or_default(),
                    current_active_manifest.as_ref(),
                    &target_provenance.5,
                    &target_provenance.1,
                    &target_manifest,
                    !target_already_active && reload_action == "ACTIVATE",
                )
                .await?;
            if reload_action == "ROLLBACK" {
                let live = self.load_last_manifest().await.ok().flatten();
                require_rollback_compatible(
                    operation,
                    &target_provenance.2,
                    current_active
                        .as_ref()
                        .map(|row| row.1.as_str())
                        .unwrap_or_default(),
                    current_active
                        .as_ref()
                        .map(|row| row.4.as_str())
                        .unwrap_or_default(),
                    current_active_manifest.as_ref(),
                    &target_provenance.5,
                    &target_provenance.1,
                    &target_manifest,
                    live.as_ref(),
                )?;
            }
            evidence
        } else if target_already_active {
            self.require_ordinary_catalog_transition(&mut tx, id)
                .await?;
            target_provenance.6.clone()
        } else {
            let live = if current_active_manifest.is_some() {
                self.load_last_manifest().await.ok().flatten()
            } else {
                None
            };
            if reload_action == "ROLLBACK" {
                require_rollback_compatible(
                    operation,
                    &target_provenance.2,
                    current_active
                        .as_ref()
                        .map(|row| row.1.as_str())
                        .unwrap_or_default(),
                    current_active
                        .as_ref()
                        .map(|row| row.4.as_str())
                        .unwrap_or_default(),
                    current_active_manifest.as_ref(),
                    &target_provenance.5,
                    &target_provenance.1,
                    &target_manifest,
                    live.as_ref(),
                )?;
                // The catalog keeps the evidence and baseline it was activated
                // with. Every broker start proves each stored catalog against
                // its baseline, and the later catalog is not one it was built on.
                target_provenance.6.clone()
            } else {
                catalog_compatibility_evidence(
                    operation,
                    &target_provenance.2,
                    current_active
                        .as_ref()
                        .map(|row| row.1.as_str())
                        .unwrap_or_default(),
                    current_active
                        .as_ref()
                        .map(|row| row.4.as_str())
                        .unwrap_or_default(),
                    current_active_manifest.as_ref(),
                    &target_provenance.5,
                    &target_provenance.1,
                    &target_manifest,
                    live.as_ref(),
                )?
            }
        };
        if !target_already_active
            && reload_action == "ACTIVATE"
            && transition_compatibility_evidence != target_provenance.6
        {
            return Err(catalog_admin_schema_status(
                operation,
                "catalog_compatibility_evidence_mismatch",
                "staged compatibility evidence does not match the exact current ACTIVE catalog",
            ));
        }
        if !target_already_active {
            // Deactivate old active, then activate the locked target. The
            // project advisory lock plus the unique partial index preserve the
            // one-ACTIVE invariant across every concurrent writer.
            sqlx::query(&format!(
                "UPDATE {cat_rel} SET status = 'ROLLED_BACK'
                 WHERE project_id = $1 AND status = 'ACTIVE'"
            ))
            .bind(&project_id)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_deactivate",
                    format!("activate_catalog deactivate failed: {err}"),
                )
            })?;
            let rows = sqlx::query(&format!(
                "UPDATE {cat_rel}
                 SET status = 'ACTIVE', activated_at = NOW(),
                     compatibility_evidence_sha256 = $4,
                     validated_against_catalog_id = $5,
                     validated_against_checksum_sha256 = $6
                 WHERE catalog_id = $1 AND project_id = $2 AND status = $3"
            ))
            .bind(id)
            .bind(&project_id)
            .bind(required_status)
            .bind(&transition_compatibility_evidence)
            .bind(if reload_action == "ROLLBACK" {
                target_provenance.3
            } else {
                current_active.as_ref().map(|row| row.0)
            })
            .bind(if reload_action == "ROLLBACK" {
                target_provenance.4.as_str()
            } else {
                current_active
                    .as_ref()
                    .map(|row| row.2.as_str())
                    .unwrap_or_default()
            })
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_update",
                    format!("activate_catalog update failed: {err}"),
                )
            })?;
            if rows.rows_affected() == 0 {
                return Err(catalog_admin_not_found_status(
                    operation,
                    "catalog_transition_target_not_found",
                    format!("catalog not found or not in {required_status} status"),
                ));
            }
        }
        // Log activation
        let to_version_row: (String, String) = sqlx::query_as(&format!(
            "SELECT version, checksum_sha256 FROM {cat_rel} WHERE catalog_id = $1"
        ))
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_version_fetch",
                format!("activate_catalog version fetch failed: {err}"),
            )
        })?;
        if !target_already_active {
            sqlx::query(&format!(
                "INSERT INTO {log_rel}
                     (project_id, from_version, to_version, actor, reason)
                 VALUES ($1, $2, $3, $4, $5)"
            ))
            .bind(&project_id)
            .bind(
                current_active
                    .as_ref()
                    .map(|row| row.1.clone())
                    .unwrap_or_default(),
            )
            .bind(&to_version_row.0)
            .bind(actor)
            .bind(reason)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_log",
                    format!("activate_catalog log failed: {err}"),
                )
            })?;
        }
        sqlx::query(&format!(
            "INSERT INTO {binding_rel}
                 (project_id, active_catalog_id, active_version, active_checksum_sha256,
                  compatibility_level, compatibility_evidence_sha256, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, NOW())
             ON CONFLICT (project_id) DO UPDATE
                SET active_catalog_id = EXCLUDED.active_catalog_id,
                    active_version = EXCLUDED.active_version,
                    active_checksum_sha256 = EXCLUDED.active_checksum_sha256,
                    compatibility_level = EXCLUDED.compatibility_level,
                    compatibility_evidence_sha256 = EXCLUDED.compatibility_evidence_sha256,
                    updated_at = NOW()"
        ))
        .bind(&project_id)
        .bind(id)
        .bind(&to_version_row.0)
        .bind(&to_version_row.1)
        .bind(&target_provenance.2)
        .bind(&transition_compatibility_evidence)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_project_binding",
                format!("activate_catalog project binding failed: {err}"),
            )
        })?;
        sqlx::query(&format!(
            "INSERT INTO {reload_rel}
                 (project_id, catalog_id, version, checksum_sha256, action, result, message,
                  idempotency_key, request_fingerprint, actor, compatibility_evidence_sha256)
             VALUES ($1, $2, $3, $4, $5, 'ok', $6, $7, $8, $9, $10)"
        ))
        .bind(&project_id)
        .bind(id)
        .bind(&to_version_row.0)
        .bind(&to_version_row.1)
        .bind(reload_action)
        .bind(reason)
        .bind(idempotency_key)
        .bind(&request_fingerprint)
        .bind(actor)
        .bind(&transition_compatibility_evidence)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_reload_log",
                format!("activate_catalog reload log failed: {err}"),
            )
        })?;
        sqlx::query("SELECT pg_notify('udb_catalog_reload', $1)")
            .bind(&project_id)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "activate_catalog_notify",
                    format!("catalog reload notification failed: {err}"),
                )
            })?;
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status(
                "activate_catalog_commit",
                format!("activate_catalog commit failed: {err}"),
            )
        })?;
        let catalog = self
            .load_catalog_record_for_project(&project_id, id)
            .await?;
        let mut catalog = catalog;
        catalog.status = "ACTIVE".to_string();
        Ok(CatalogMutationResult {
            catalog,
            replayed: false,
        })
    }

    /// Rollback the active catalog version.
    pub(crate) async fn rollback_catalog(
        &self,
        project_id: &str,
        target_catalog_id: &str,
        reason: &str,
        actor: &str,
        idempotency_key: &str,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        self.transition_catalog(
            project_id,
            target_catalog_id,
            reason,
            actor,
            "ROLLED_BACK",
            "ROLLBACK",
            "rollback_catalog",
            idempotency_key,
            None,
        )
        .await
    }

    /// Return to a catalog a reviewed migration produced. The run must still be the approved,
    /// completed one of this tenant and catalog, and the database must still hold everything
    /// the catalog declares; what later migrations added stays.
    pub(crate) async fn rollback_catalog_reviewed(
        &self,
        project_id: &str,
        target_catalog_id: &str,
        reason: &str,
        actor: &str,
        idempotency_key: &str,
        tenant_id: &str,
        reviewed_run_id: &str,
    ) -> Result<CatalogMutationResult, tonic::Status> {
        super::catalog_transition::require_reviewed_identity(tenant_id, actor)?;
        self.ensure_catalog_transition_storage().await?;
        self.transition_catalog(
            project_id,
            target_catalog_id,
            reason,
            actor,
            "ROLLED_BACK",
            "ROLLBACK",
            "rollback_catalog",
            idempotency_key,
            Some((tenant_id, reviewed_run_id)),
        )
        .await
    }

    pub(super) async fn load_catalog_record_for_project(
        &self,
        project_id: &str,
        catalog_id: Uuid,
    ) -> Result<ProjectCatalogRecord, tonic::Status> {
        let mut connection = self.pg_pool()?.acquire().await.map_err(|err| {
            catalog_admin_internal_status("load_catalog_record_for_project", err.to_string())
        })?;
        self.load_catalog_record_for_project_on_connection(project_id, catalog_id, &mut connection)
            .await
    }

    pub(super) async fn load_catalog_record_for_project_on_connection(
        &self,
        project_id: &str,
        catalog_id: Uuid,
        connection: &mut sqlx::PgConnection,
    ) -> Result<ProjectCatalogRecord, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        let config = SystemCatalogConfig::default();
        let cat_rel = config.catalog_versions_relation();
        let row: Option<CatalogRecordRow> = sqlx::query_as(&format!(
            "SELECT catalog_id, version, checksum_sha256, manifest_json::TEXT, status,
                        compatibility_level, manifest_integrity_sha256,
                        schema_checksum_sha256, checksum_kind, validation_checksum_sha256,
                        compatibility_evidence_sha256,
                        EXTRACT(EPOCH FROM created_at)::BIGINT AS created_at_unix
                 FROM {cat_rel} WHERE project_id = $1 AND catalog_id = $2"
        ))
        .bind(&project_id)
        .bind(catalog_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "load_catalog_record_for_project",
                format!("load project catalog record failed: {err}"),
            )
        })?;
        let (
            catalog_id,
            version,
            checksum_sha256,
            manifest_json,
            status,
            compatibility_level,
            manifest_integrity_sha256,
            schema_checksum_sha256,
            checksum_kind,
            validation_checksum_sha256,
            compatibility_evidence_sha256,
            created_at_unix,
        ) = row.ok_or_else(|| {
            catalog_admin_not_found_status(
                "load_catalog_record_for_project",
                "catalog_record_not_found",
                "catalog record not found for project",
            )
        })?;
        let manifest = validated_catalog_manifest(
            "load_catalog_record_for_project",
            &project_id,
            &manifest_json,
            &manifest_integrity_sha256,
            &schema_checksum_sha256,
            &checksum_kind,
            &validation_checksum_sha256,
            &compatibility_evidence_sha256,
        )?;
        Ok(ProjectCatalogRecord {
            catalog_id: catalog_id.to_string(),
            version,
            checksum_sha256,
            manifest_integrity_sha256,
            manifest,
            status,
            compatibility_level,
            created_at_unix,
        })
    }

    /// Load the exact durable ACTIVE catalog for `project_id`.
    ///
    /// No default-project fallback is permitted here. The result is the
    /// authoritative row written by [`activate_catalog`], including the
    /// project-local manifest payload that must be published into this node's
    /// in-memory [`CatalogManager`](crate::runtime::catalog::CatalogManager).
    pub(crate) async fn load_active_catalog_for_project(
        &self,
        project_id: &str,
    ) -> Result<Option<ProjectCatalogRecord>, tonic::Status> {
        let mut connection = self.pg_pool()?.acquire().await.map_err(|err| {
            catalog_admin_internal_status("load_active_catalog_for_project", err.to_string())
        })?;
        self.load_active_catalog_for_project_on_connection(project_id, &mut connection)
            .await
    }

    pub(super) async fn load_active_catalog_for_project_on_connection(
        &self,
        project_id: &str,
        connection: &mut sqlx::PgConnection,
    ) -> Result<Option<ProjectCatalogRecord>, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        let config = SystemCatalogConfig::default();
        let cat_rel = config.catalog_versions_relation();
        let binding_rel = config.project_catalog_bindings_relation();
        let reload_rel = config.catalog_reload_log_relation();
        let row: Option<CatalogRecordRow> = sqlx::query_as(&format!(
            "SELECT catalog.catalog_id, catalog.version, catalog.checksum_sha256,
                    catalog.manifest_json::TEXT, catalog.status, catalog.compatibility_level,
                    catalog.manifest_integrity_sha256, catalog.schema_checksum_sha256,
                    catalog.checksum_kind, catalog.validation_checksum_sha256,
                    catalog.compatibility_evidence_sha256,
                    EXTRACT(EPOCH FROM catalog.created_at)::BIGINT AS created_at_unix
             FROM {cat_rel} AS catalog
             JOIN {binding_rel} AS binding
               ON binding.project_id = catalog.project_id
              AND binding.active_catalog_id = catalog.catalog_id
              AND binding.active_version = catalog.version
              AND binding.active_checksum_sha256 = catalog.checksum_sha256
              AND binding.compatibility_level = catalog.compatibility_level
              AND binding.compatibility_evidence_sha256 = catalog.compatibility_evidence_sha256
              AND binding.compatibility_evidence_sha256 <> ''
              AND EXISTS (
                    SELECT 1 FROM {reload_rel} AS reload
                     WHERE reload.project_id = binding.project_id
                       AND reload.catalog_id = binding.active_catalog_id
                       AND reload.version = binding.active_version
                       AND reload.checksum_sha256 = binding.active_checksum_sha256
                       AND reload.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
                       AND reload.action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD')
                       AND reload.result = 'ok'
              )
             WHERE catalog.project_id = $1 AND catalog.status = 'ACTIVE'"
        ))
        .bind(&project_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "load_active_catalog_for_project",
                format!("load active project catalog failed: {err}"),
            )
        })?;

        row.map(
            |(
                catalog_id,
                version,
                checksum_sha256,
                manifest_json,
                status,
                compatibility_level,
                manifest_integrity_sha256,
                schema_checksum_sha256,
                checksum_kind,
                validation_checksum_sha256,
                compatibility_evidence_sha256,
                created_at_unix,
            )| {
                let manifest = validated_catalog_manifest(
                    "load_active_catalog_for_project",
                    &project_id,
                    &manifest_json,
                    &manifest_integrity_sha256,
                    &schema_checksum_sha256,
                    &checksum_kind,
                    &validation_checksum_sha256,
                    &compatibility_evidence_sha256,
                )?;
                Ok(ProjectCatalogRecord {
                    catalog_id: catalog_id.to_string(),
                    version,
                    checksum_sha256,
                    manifest_integrity_sha256,
                    manifest,
                    status,
                    compatibility_level,
                    created_at_unix,
                })
            },
        )
        .transpose()
    }

    /// Load one authoritative snapshot of every durable ACTIVE project catalog.
    /// Each broker node hydrates this on startup and periodically reconciles it,
    /// so restarts and multi-replica routing cannot lose project bindings.
    pub(crate) async fn load_all_active_project_catalogs(
        &self,
    ) -> Result<Vec<(String, ProjectCatalogRecord)>, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let cat_rel = config.catalog_versions_relation();
        let binding_rel = config.project_catalog_bindings_relation();
        let reload_rel = config.catalog_reload_log_relation();
        let invalid_bindings: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*)::BIGINT
             FROM {cat_rel} AS catalog
             LEFT JOIN {binding_rel} AS binding
               ON binding.project_id = catalog.project_id
              AND binding.active_catalog_id = catalog.catalog_id
              AND binding.active_version = catalog.version
              AND binding.active_checksum_sha256 = catalog.checksum_sha256
              AND binding.compatibility_level = catalog.compatibility_level
              AND binding.compatibility_evidence_sha256 = catalog.compatibility_evidence_sha256
              AND binding.compatibility_evidence_sha256 <> ''
              AND EXISTS (
                    SELECT 1 FROM {reload_rel} AS reload
                     WHERE reload.project_id = binding.project_id
                       AND reload.catalog_id = binding.active_catalog_id
                       AND reload.version = binding.active_version
                       AND reload.checksum_sha256 = binding.active_checksum_sha256
                       AND reload.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
                       AND reload.action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD')
                       AND reload.result = 'ok'
              )
             WHERE catalog.status = 'ACTIVE' AND binding.project_id IS NULL"
        ))
        .fetch_one(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "load_all_active_project_catalogs",
                format!("active catalog binding verification failed: {err}"),
            )
        })?;
        if invalid_bindings != 0 {
            return Err(catalog_admin_schema_status(
                "load_all_active_project_catalogs",
                "catalog_active_binding_mismatch",
                format!(
                    "{invalid_bindings} ACTIVE catalog row(s) lack an exact canonical project binding"
                ),
            ));
        }
        let orphan_bindings: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*)::BIGINT
             FROM {binding_rel} AS binding
             LEFT JOIN {cat_rel} AS catalog
               ON catalog.project_id = binding.project_id
              AND catalog.catalog_id = binding.active_catalog_id
              AND catalog.version = binding.active_version
              AND catalog.checksum_sha256 = binding.active_checksum_sha256
              AND catalog.compatibility_level = binding.compatibility_level
              AND catalog.status = 'ACTIVE'
              AND catalog.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
              AND binding.compatibility_evidence_sha256 <> ''
              AND EXISTS (
                    SELECT 1 FROM {reload_rel} AS reload
                     WHERE reload.project_id = binding.project_id
                       AND reload.catalog_id = binding.active_catalog_id
                       AND reload.version = binding.active_version
                       AND reload.checksum_sha256 = binding.active_checksum_sha256
                       AND reload.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
                       AND reload.action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD')
                       AND reload.result = 'ok'
              )
             WHERE catalog.catalog_id IS NULL"
        ))
        .fetch_one(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "load_all_active_project_catalogs",
                format!("catalog binding reverse verification failed: {err}"),
            )
        })?;
        if orphan_bindings != 0 {
            return Err(catalog_admin_schema_status(
                "load_all_active_project_catalogs",
                "catalog_binding_active_mismatch",
                format!(
                    "{orphan_bindings} canonical project binding row(s) lack matching ACTIVE transition evidence"
                ),
            ));
        }
        let rows: Vec<(String, Uuid, String, String, String, String, String, String, String, String, String, String, i64)> =
            sqlx::query_as(&format!(
                "SELECT catalog.project_id, catalog.catalog_id, catalog.version,
                        catalog.checksum_sha256, catalog.manifest_json::TEXT, catalog.status,
                        catalog.compatibility_level, catalog.manifest_integrity_sha256,
                        catalog.schema_checksum_sha256, catalog.checksum_kind,
                        catalog.validation_checksum_sha256,
                        catalog.compatibility_evidence_sha256,
                        EXTRACT(EPOCH FROM COALESCE(catalog.activated_at, catalog.created_at))::BIGINT
                 FROM {cat_rel} AS catalog
                 JOIN {binding_rel} AS binding
                   ON binding.project_id = catalog.project_id
                  AND binding.active_catalog_id = catalog.catalog_id
                  AND binding.active_version = catalog.version
                  AND binding.active_checksum_sha256 = catalog.checksum_sha256
                  AND binding.compatibility_level = catalog.compatibility_level
                  AND binding.compatibility_evidence_sha256 = catalog.compatibility_evidence_sha256
                  AND binding.compatibility_evidence_sha256 <> ''
                  AND EXISTS (
                        SELECT 1 FROM {reload_rel} AS reload
                         WHERE reload.project_id = binding.project_id
                           AND reload.catalog_id = binding.active_catalog_id
                           AND reload.version = binding.active_version
                           AND reload.checksum_sha256 = binding.active_checksum_sha256
                           AND reload.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
                           AND reload.action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD')
                           AND reload.result = 'ok'
                  )
                 WHERE catalog.status = 'ACTIVE' ORDER BY catalog.project_id"
            ))
            .fetch_all(pool)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "load_all_active_project_catalogs",
                    format!("load active project catalog snapshot failed: {err}"),
                )
            })?;
        rows.into_iter()
            .map(
                |(
                    project_id,
                    catalog_id,
                    version,
                    checksum_sha256,
                    manifest_json,
                    status,
                    compatibility_level,
                    manifest_integrity_sha256,
                    schema_checksum_sha256,
                    checksum_kind,
                    validation_checksum_sha256,
                    compatibility_evidence_sha256,
                    created_at_unix,
                )| {
                    let manifest = validated_catalog_manifest(
                        "load_all_active_project_catalogs",
                        &project_id,
                        &manifest_json,
                        &manifest_integrity_sha256,
                        &schema_checksum_sha256,
                        &checksum_kind,
                        &validation_checksum_sha256,
                        &compatibility_evidence_sha256,
                    )?;
                    Ok((
                        project_id,
                        ProjectCatalogRecord {
                            catalog_id: catalog_id.to_string(),
                            version,
                            checksum_sha256,
                            manifest_integrity_sha256,
                            manifest,
                            status,
                            compatibility_level,
                            created_at_unix,
                        },
                    ))
                },
            )
            .collect()
    }

    /// Backfill v0.5.8 rows with explicit checksum/validation provenance and
    /// validate every durable catalog before any node hydrates it. The raw-byte
    /// public checksum is preserved; canonical decoded-manifest integrity and
    /// semantic schema checksums remain distinct.
    /// Whether this version accepts the stored catalogs, asked before a start
    /// changes anything: a refusal here leaves the older version a database it
    /// still starts on. Writes nothing; a database that has no such tables or
    /// columns yet, or cannot be asked, is left to the check after the upgrade.
    pub(crate) async fn check_catalog_provenance(&self) -> Result<(), tonic::Status> {
        match self.catalog_provenance_pass(true).await {
            Err(err) if err.code() == tonic::Code::FailedPrecondition => Err(err),
            Err(err) => {
                tracing::debug!(error = %err, "stored catalogs could not be checked before the upgrade");
                Ok(())
            }
            Ok(()) => Ok(()),
        }
    }

    pub(crate) async fn upgrade_and_validate_catalog_provenance(
        &self,
    ) -> Result<(), tonic::Status> {
        self.ensure_catalog_transition_storage().await?;
        self.catalog_provenance_pass(false).await
    }

    /// One pass over every stored catalog. The ACTIVE one of a project must prove
    /// itself. Nothing serves the others: one that this version can no longer
    /// prove is set to REJECTED, so it is never activated or rolled back to, and
    /// the broker starts.
    async fn catalog_provenance_pass(&self, check_only: bool) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let cat_rel = config.catalog_versions_relation();
        let binding_rel = config.project_catalog_bindings_relation();
        let reload_rel = config.catalog_reload_log_relation();
        let mut tx = pool.begin().await.map_err(|err| {
            catalog_admin_internal_status(
                "catalog_provenance_begin",
                format!("catalog provenance transaction failed: {err}"),
            )
        })?;
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('udb.catalog.provenance', 534154))",
        )
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "catalog_provenance_lock",
                format!("catalog provenance lock failed: {err}"),
            )
        })?;
        let rows: Vec<(
            Uuid,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            Option<Uuid>,
            String,
            String,
        )> = sqlx::query_as(&format!(
            "SELECT catalog_id, project_id, version, checksum_sha256,
                    manifest_json::TEXT, status, manifest_integrity_sha256,
                    schema_checksum_sha256, checksum_kind, compatibility_level,
                    validated_against_catalog_id, validated_against_checksum_sha256,
                    compatibility_evidence_sha256
             FROM {cat_rel} FOR UPDATE"
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "catalog_provenance_load",
                format!("catalog provenance load failed: {err}"),
            )
        })?;
        for (
            catalog_id,
            project_id,
            version,
            checksum_sha256,
            manifest_json,
            status,
            stored_integrity,
            stored_schema_checksum,
            checksum_kind,
            compatibility_level,
            validated_against_catalog_id,
            validated_against_checksum_sha256,
            stored_compatibility_evidence,
        ) in rows
        {
            let outcome: Result<(), tonic::Status> = async {
            let value: serde_json::Value = serde_json::from_str(&manifest_json).map_err(|err| {
                catalog_admin_schema_status(
                    "catalog_provenance_upgrade",
                    "catalog_manifest_invalid",
                    format!(
                        "catalog {catalog_id} for project '{project_id}' is invalid JSON: {err}"
                    ),
                )
            })?;
            let manifest: CatalogManifest =
                serde_json::from_value(value.clone()).map_err(|err| {
                    catalog_admin_schema_status(
                        "catalog_provenance_upgrade",
                        "catalog_manifest_invalid",
                        format!(
                            "catalog {catalog_id} for project '{project_id}' cannot decode: {err}"
                        ),
                    )
                })?;
            let integrity = catalog_manifest_integrity_sha256(
                "catalog_provenance_upgrade",
                &project_id,
                &manifest,
            )?;
            let schema_checksum = manifest.checksum_sha256.trim();
            let computed_schema_checksum =
                crate::generation::manifest::catalog_checksum_sha256(&manifest).map_err(|err| {
                    catalog_admin_schema_status(
                        "catalog_provenance_upgrade",
                        "catalog_schema_checksum_invalid",
                        format!(
                            "catalog {catalog_id} for project '{project_id}' has no reproducible semantic checksum: {err}"
                        ),
                    )
                })?;
            let lint = crate::generation::lint_catalog(&manifest);
            let lint_errors: Vec<String> = lint
                .items
                .iter()
                .filter(|item| matches!(item.severity, crate::generation::LintSeverity::Error))
                .map(|item| item.description.clone())
                .collect();
            let raw_checksum_valid = checksum_sha256.len() == 64
                && checksum_sha256.chars().all(|ch| ch.is_ascii_hexdigit());
            let mut faults: Vec<String> = [
                (
                    project_id.trim().is_empty() || project_id != project_id.trim(),
                    "its project id is empty or padded",
                ),
                (version.trim().is_empty(), "it has no version"),
                (!raw_checksum_valid, "its checksum is not a SHA-256"),
                (
                    schema_checksum != computed_schema_checksum,
                    "its manifest does not have the checksum it names",
                ),
                (
                    !matches!(compatibility_level.as_str(), "exact" | "backward" | "none"),
                    "its compatibility level is unknown",
                ),
                (
                    !stored_integrity.is_empty() && stored_integrity != integrity,
                    "its manifest is not the one that was validated",
                ),
                (
                    !stored_schema_checksum.is_empty() && stored_schema_checksum != schema_checksum,
                    "its stored schema checksum is another one",
                ),
                (
                    checksum_kind != "raw_request_sha256_v1",
                    "its checksum kind is unknown",
                ),
            ]
            .into_iter()
            .filter_map(|(fault, text)| fault.then(|| text.to_string()))
            .collect();
            faults.extend(lint_errors);
            if !faults.is_empty() {
                return Err(catalog_admin_schema_status(
                    "catalog_provenance_upgrade",
                    "catalog_provenance_invalid",
                    format!(
                        "the {status} catalog {catalog_id} (version '{version}') of project \
                         '{project_id}' cannot be proven: {}",
                        faults.join("; ")
                    ),
                ));
            }
            let quarantine_legacy_transition = stored_compatibility_evidence.is_empty()
                && matches!(status.as_str(), "STAGED" | "ROLLED_BACK");
            let baseline: Option<(String, String, CatalogManifest)> =
                if stored_compatibility_evidence.is_empty()
                    || validated_against_catalog_id.is_none()
                {
                    None
                } else {
                    let baseline_id = validated_against_catalog_id.ok_or_else(|| {
                        catalog_admin_internal_status(
                            "catalog_provenance_baseline_load",
                            "catalog compatibility baseline id disappeared during upgrade",
                        )
                    })?;
                    let baseline_row: Option<(
                        String,
                        String,
                        String,
                        String,
                        String,
                        String,
                        String,
                    )> = sqlx::query_as(&format!(
                        "SELECT version, checksum_sha256, manifest_json::TEXT,
                                manifest_integrity_sha256, schema_checksum_sha256,
                                checksum_kind, validation_checksum_sha256
                           FROM {cat_rel}
                          WHERE catalog_id = $1 AND project_id = $2"
                    ))
                    .bind(baseline_id)
                    .bind(&project_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|err| {
                        catalog_admin_internal_status(
                            "catalog_provenance_baseline_load",
                            format!("catalog compatibility baseline load failed: {err}"),
                        )
                    })?;
                    let Some(baseline_row) = baseline_row else {
                        return Err(catalog_admin_schema_status(
                            "catalog_provenance_upgrade",
                            "catalog_compatibility_baseline_missing",
                            format!(
                                "the {status} catalog {catalog_id} (version '{version}') of \
                                 project '{project_id}' references missing compatibility \
                                 baseline {baseline_id}; restore that row of {cat_rel} from a \
                                 backup"
                            ),
                        ));
                    };
                    let (
                        baseline_version,
                        baseline_checksum,
                        baseline_json,
                        baseline_stored_integrity,
                        baseline_stored_schema_checksum,
                        baseline_checksum_kind,
                        baseline_validation_checksum,
                    ) = baseline_row;
                    let baseline_value: serde_json::Value = serde_json::from_str(&baseline_json)
                        .map_err(|err| {
                            catalog_admin_schema_status(
                                "catalog_provenance_upgrade",
                                "catalog_compatibility_baseline_invalid",
                                format!("catalog compatibility baseline is invalid JSON: {err}"),
                            )
                        })?;
                    let baseline_manifest: CatalogManifest =
                        serde_json::from_value(baseline_value.clone()).map_err(|err| {
                            catalog_admin_schema_status(
                                "catalog_provenance_upgrade",
                                "catalog_compatibility_baseline_invalid",
                                format!("catalog compatibility baseline cannot decode: {err}"),
                            )
                        })?;
                    let baseline_integrity = catalog_manifest_integrity_sha256(
                        "catalog_provenance_upgrade",
                        &project_id,
                        &baseline_manifest,
                    )?;
                    let baseline_schema_checksum =
                        crate::generation::manifest::catalog_checksum_sha256(&baseline_manifest)
                            .map_err(|err| {
                                catalog_admin_schema_status(
                                    "catalog_provenance_upgrade",
                                    "catalog_compatibility_baseline_invalid",
                                    format!(
                                        "catalog compatibility baseline checksum failed: {err}"
                                    ),
                                )
                            })?;
                    if baseline_checksum != validated_against_checksum_sha256
                        || baseline_checksum_kind != "raw_request_sha256_v1"
                        || (!baseline_stored_integrity.is_empty()
                            && baseline_stored_integrity != baseline_integrity)
                        || (!baseline_stored_schema_checksum.is_empty()
                            && baseline_stored_schema_checksum != baseline_schema_checksum)
                        || (!baseline_validation_checksum.is_empty()
                            && baseline_validation_checksum != baseline_integrity)
                        || baseline_manifest.checksum_sha256.trim() != baseline_schema_checksum
                    {
                        return Err(catalog_admin_schema_status(
                            "catalog_provenance_upgrade",
                            "catalog_compatibility_baseline_invalid",
                            format!(
                                "the compatibility baseline of the {status} catalog {catalog_id} \
                                 (version '{version}') of project '{project_id}' cannot be proven"
                            ),
                        ));
                    }
                    Some((baseline_version, baseline_integrity, baseline_manifest))
                };
            let compatibility_evidence = if let Some((tenant, run)) =
                self.reviewed_catalog_binding(&mut tx, catalog_id).await?
            {
                self.reviewed_catalog_compatibility_evidence(
                    &mut tx,
                    "catalog_provenance_upgrade",
                    &tenant,
                    &project_id,
                    &run,
                    Some(catalog_id),
                    &compatibility_level,
                    validated_against_catalog_id,
                    baseline
                        .as_ref()
                        .map(|row| row.1.as_str())
                        .unwrap_or_default(),
                    baseline.as_ref().map(|row| &row.2),
                    &version,
                    &integrity,
                    &manifest,
                    true,
                )
                .await?
            } else if let Some((from_version, from_integrity, _)) = baseline.as_ref()
                && (stored_compatibility_evidence
                    == plain_compatibility_evidence(
                        &compatibility_level,
                        from_version,
                        from_integrity,
                        &version,
                        &integrity,
                    )
                    || catalog_evidence_was_activated(
                        &mut tx,
                        &project_id,
                        catalog_id,
                        &checksum_sha256,
                        &stored_compatibility_evidence,
                    )
                    .await?)
            {
                // Settled when it was staged or activated, maybe by another release: both
                // catalogs are the exact ones, checked above. Judging the step anew would
                // compare it with the built-in tables and the rules of this release, and so
                // refuse the start of every release that changes one of them.
                stored_compatibility_evidence.clone()
            } else {
                let live = if baseline.is_some() {
                    self.load_last_manifest().await.ok().flatten()
                } else {
                    None
                };
                catalog_compatibility_evidence(
                    "catalog_provenance_upgrade",
                    &compatibility_level,
                    baseline
                        .as_ref()
                        .map(|row| row.0.as_str())
                        .unwrap_or_default(),
                    baseline
                        .as_ref()
                        .map(|row| row.1.as_str())
                        .unwrap_or_default(),
                    baseline.as_ref().map(|row| &row.2),
                    &version,
                    &integrity,
                    &manifest,
                    live.as_ref(),
                )?
            };
            if !stored_compatibility_evidence.is_empty()
                && stored_compatibility_evidence != compatibility_evidence
            {
                return Err(catalog_admin_schema_status(
                    "catalog_provenance_upgrade",
                    "catalog_compatibility_evidence_invalid",
                    format!(
                        "the {status} catalog {catalog_id} (version '{version}') of project \
                         '{project_id}' does not match the evidence of its baseline"
                    ),
                ));
            }
            sqlx::query(&format!(
                "UPDATE {cat_rel}
                    SET manifest_integrity_sha256 = $2,
                        schema_checksum_sha256 = $3,
                        checksum_kind = 'raw_request_sha256_v1',
                        validation_checksum_sha256 = $2,
                        compatibility_evidence_sha256 = $4,
                        status = CASE WHEN $5 THEN 'REJECTED' ELSE status END
                  WHERE catalog_id = $1"
            ))
            .bind(catalog_id)
            .bind(&integrity)
            .bind(schema_checksum)
            .bind(&compatibility_evidence)
            .bind(quarantine_legacy_transition)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "catalog_provenance_update",
                    format!("catalog provenance update failed: {err}"),
                )
            })?;
                Ok(())
            }
            .await;
            let Err(err) = outcome else { continue };
            if status == "ACTIVE" {
                return Err(err);
            }
            // Fails when the refusal was a database error, which ended the
            // transaction: then that error stands.
            let set_aside = sqlx::query(&format!(
                "UPDATE {cat_rel} SET status = 'REJECTED' \
                  WHERE catalog_id = $1 AND status <> 'REJECTED'"
            ))
            .bind(catalog_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| err.clone())?;
            if set_aside.rows_affected() > 0 && !check_only {
                tracing::warn!(
                    %catalog_id,
                    project_id = %project_id,
                    version = %version,
                    reason = %err.message(),
                    "an inactive catalog cannot be proven by this version; it is set to \
                     REJECTED and cannot be activated or rolled back to"
                );
            }
        }
        if check_only {
            return Ok(());
        }
        sqlx::query(&format!(
            "UPDATE {binding_rel} AS binding
                SET compatibility_evidence_sha256 = catalog.compatibility_evidence_sha256,
                    updated_at = NOW()
               FROM {cat_rel} AS catalog
              WHERE binding.project_id = catalog.project_id
                AND binding.active_catalog_id = catalog.catalog_id
                AND binding.active_version = catalog.version
                AND binding.active_checksum_sha256 = catalog.checksum_sha256
                AND binding.compatibility_level = catalog.compatibility_level
                AND catalog.status = 'ACTIVE'
                AND binding.compatibility_evidence_sha256 = ''"
        ))
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "catalog_provenance_binding_backfill",
                format!("catalog binding compatibility evidence backfill failed: {err}"),
            )
        })?;
        sqlx::query(&format!(
            "INSERT INTO {reload_rel}
                 (project_id, catalog_id, version, checksum_sha256, action, result, message,
                  idempotency_key, request_fingerprint, actor, compatibility_evidence_sha256)
             SELECT binding.project_id, catalog.catalog_id, catalog.version,
                    catalog.checksum_sha256, 'RELOAD', 'ok',
                    'v0.5.9 catalog provenance upgrade',
                    'catalog-provenance-upgrade:' || catalog.catalog_id::TEXT,
                    binding.compatibility_evidence_sha256,
                    'system:catalog-provenance-upgrade',
                    binding.compatibility_evidence_sha256
               FROM {binding_rel} AS binding
               JOIN {cat_rel} AS catalog
                 ON catalog.project_id = binding.project_id
                AND catalog.catalog_id = binding.active_catalog_id
                AND catalog.version = binding.active_version
                AND catalog.checksum_sha256 = binding.active_checksum_sha256
                AND catalog.compatibility_level = binding.compatibility_level
                AND catalog.status = 'ACTIVE'
              WHERE binding.compatibility_evidence_sha256 = catalog.compatibility_evidence_sha256
                AND NOT EXISTS (
                    SELECT 1 FROM {reload_rel} AS existing
                     WHERE existing.project_id = binding.project_id
                       AND existing.catalog_id = binding.active_catalog_id
                       AND existing.version = binding.active_version
                       AND existing.checksum_sha256 = binding.active_checksum_sha256
                       AND existing.compatibility_evidence_sha256 = binding.compatibility_evidence_sha256
                       AND existing.action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD')
                       AND existing.result = 'ok'
                )
             ON CONFLICT (project_id, action, idempotency_key)
               WHERE idempotency_key <> '' DO NOTHING"
        ))
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "catalog_provenance_reload_record",
                format!("catalog provenance reload record failed: {err}"),
            )
        })?;
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status(
                "catalog_provenance_commit",
                format!("catalog provenance commit failed: {err}"),
            )
        })
    }

    pub(crate) async fn catalog_reload_generation(&self) -> Result<i64, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let relation = SystemCatalogConfig::default().catalog_reload_log_relation();
        sqlx::query_scalar(&format!(
            "SELECT COALESCE(MAX(reload_seq), 0)::BIGINT FROM {relation}
             WHERE action IN ('ACTIVATE', 'ROLLBACK', 'RELOAD') AND result = 'ok'"
        ))
        .fetch_one(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "catalog_reload_generation",
                format!("catalog reload generation query failed: {err}"),
            )
        })
    }

    /// Read opaque history labels for `GetCapabilities`, without loading manifests.
    /// These labels are deployment diagnostics, never verified catalog authority.
    /// Public catalog reads and mutations continue to validate full provenance.
    pub(crate) async fn catalog_version_labels_for_capabilities(
        &self,
        project_id: &str,
    ) -> Result<Vec<String>, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        let pool = self.pg_pool()?;
        let cat_rel = SystemCatalogConfig::default().catalog_versions_relation();
        let rows = sqlx::query(&format!(
            "SELECT version FROM {cat_rel} WHERE project_id = $1 ORDER BY created_at DESC"
        ))
        .bind(&project_id)
        .fetch_all(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "catalog_version_labels_for_capabilities",
                format!("catalog version label query failed: {err}"),
            )
        })?;
        Ok(rows
            .into_iter()
            .map(|row| row.try_get::<String, _>("version").unwrap_or_default())
            .collect())
    }

    /// Return all catalog versions for a project.
    pub async fn get_catalog_versions(
        &self,
        project_id: &str,
    ) -> Result<Vec<serde_json::Value>, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let cat_rel = config.catalog_versions_relation();
        let rows = sqlx::query(&format!(
            "SELECT catalog_id, version, status, checksum_sha256,
                    manifest_json::TEXT,manifest_integrity_sha256,schema_checksum_sha256,
                    checksum_kind,validation_checksum_sha256,compatibility_evidence_sha256,
                    EXTRACT(EPOCH FROM created_at)::BIGINT AS created_at_unix,
                    EXTRACT(EPOCH FROM activated_at)::BIGINT AS activated_at_unix
             FROM {cat_rel}
             WHERE project_id = $1
             ORDER BY created_at DESC"
        ))
        .bind(&project_id)
        .fetch_all(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "get_catalog_versions",
                format!("get_catalog_versions failed: {err}"),
            )
        })?;
        let mut out = Vec::new();
        for row in rows {
            let read = |field: &str| {
                row.try_get::<String, _>(field).map_err(|err| {
                    catalog_admin_internal_status(
                        "get_catalog_versions_provenance",
                        err.to_string(),
                    )
                })
            };
            let stored_integrity = read("manifest_integrity_sha256")?;
            let validated = validated_catalog_manifest(
                "get_catalog_versions",
                &project_id,
                &read("manifest_json")?,
                &stored_integrity,
                &read("schema_checksum_sha256")?,
                &read("checksum_kind")?,
                &read("validation_checksum_sha256")?,
                &read("compatibility_evidence_sha256")?,
            );
            let integrity = match validated {
                Ok(_) => stored_integrity,
                // Quarantined historical rows remain diagnostic list entries;
                // they never advertise an integrity usable as ACTIVE authority.
                Err(_) if read("status")? == "REJECTED" => String::new(),
                Err(error) => return Err(error),
            };
            out.push(serde_json::json!({
                "catalog_id": row.try_get::<Uuid,_>("catalog_id").map(|u| u.to_string()).unwrap_or_default(),
                "version": row.try_get::<String,_>("version").unwrap_or_default(),
                "status": row.try_get::<String,_>("status").unwrap_or_default(),
                "checksum_sha256": row.try_get::<String,_>("checksum_sha256").unwrap_or_default(),
                "manifest_integrity_sha256": integrity,
                "created_at_unix": row.try_get::<i64,_>("created_at_unix").unwrap_or_default(),
                "activated_at_unix": row.try_get::<Option<i64>,_>("activated_at_unix").unwrap_or_default(),
            }));
        }
        Ok(out)
    }

    // ── Phase 1.3 — Migration apply engine ───────────────────────────────────

    /// Create a migration plan (dry-run or real) and store it as a run record.
    ///
    /// Loads the ACTIVE `CatalogManifest` for `project_id` from the
    /// `catalog_versions` table, resolves the project's exact PostgreSQL write
    /// target, diffs that database through `information_schema`, and writes one
    /// row per resource into `migration_op_ledger`. The `payload_json` column
    /// stores a JSON object
    /// `{"content": "<comment or DDL>", "checksum": "<sha>"}` that
    /// `apply_migration` reads to drive execution.
    pub async fn plan_migration(
        &self,
        project_id: &str,
        dry_run: bool,
    ) -> Result<String, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        use sha2::{Digest, Sha256};
        let project_id = canonical_catalog_project_id(project_id)?;
        let control_pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let runs_rel = config.migration_runs_relation();
        let ledger_rel = config.migration_op_ledger_relation();
        ensure_migration_payload_json_column(control_pool, &ledger_rel).await?;
        ensure_migration_run_provenance_columns(control_pool, &runs_rel).await?;

        // Serialize planning with catalog transitions for this project. The
        // plan rows are committed atomically through this transaction, while
        // physical schema introspection uses the separately-routed target pool.
        let mut plan_tx = control_pool.begin().await.map_err(|err| {
            catalog_admin_internal_status(
                "plan_migration_begin",
                format!("plan_migration transaction failed: {err}"),
            )
        })?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 534154))")
            .bind(&project_id)
            .execute(&mut *plan_tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "plan_migration_authority_lock",
                    format!("plan_migration project authority lock failed: {err}"),
                )
            })?;

        // ── 1. Load the proven ACTIVE catalog for this project ────────────────
        // Reuse the exact binding + reload-evidence + checksum-validation seam
        // used by serving and hydration. A raw ACTIVE row is not sufficient
        // authority to plan or apply schema changes.
        let active_catalog = self
            .load_active_catalog_for_project_on_connection(&project_id, &mut *plan_tx)
            .await?
            .ok_or_else(|| {
                catalog_admin_schema_status(
                    "plan_migration",
                    "catalog_project_not_active",
                    "migration planning requires an exact proven ACTIVE project catalog",
                )
            })?;
        let catalog_id: Uuid = active_catalog.catalog_id.parse().map_err(|err| {
            catalog_admin_internal_status(
                "plan_migration_catalog_authority",
                format!("exact ACTIVE catalog_id is not a UUID: {err}"),
            )
        })?;
        let catalog_checksum_sha256 = active_catalog.checksum_sha256.clone();
        let project_target = self
            .project_postgres_write_target_on_connection(&project_id, None, Some(&mut *plan_tx))
            .await?;

        // ── 2. Build operations list ──────────────────────────────────────────
        // Each entry: (backend, resource_uri, operation_kind, structured payload)
        let mut operations: Vec<(String, String, String, serde_json::Value)> = Vec::new();
        let catalog_version = active_catalog.version;
        let manifest = active_catalog.manifest;

        // Bulk-fetch existing tables so we can diff in memory.
        let schema_names: Vec<&str> = manifest
            .tables
            .iter()
            .map(|t| t.schema.as_str())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();

        let existing_tables: std::collections::HashSet<(String, String)> =
            if schema_names.is_empty() {
                Default::default()
            } else {
                let query = sqlx::query_as::<_, (String, String)>(
                    "SELECT table_schema, table_name
                     FROM information_schema.tables
                     WHERE table_schema = ANY($1)",
                )
                .bind(&schema_names);
                let same_pool = super::accessors::postgres_pools_share_connections(
                    control_pool,
                    &project_target.pool,
                );
                match same_pool {
                    true => query.fetch_all(&mut *plan_tx).await,
                    false => query.fetch_all(&project_target.pool).await,
                }
                .map_err(|err| {
                    catalog_admin_internal_status(
                        "plan_migration_schema_check",
                        format!("plan_migration schema check failed: {err}"),
                    )
                })?
                .into_iter()
                .collect()
            };

        // One operation per manifest table.
        for table in &manifest.tables {
            let exists = existing_tables.contains(&(table.schema.clone(), table.table.clone()));
            let (op_kind, payload) = if exists {
                (
                    "verify_table",
                    serde_json::json!({
                        "action": "verify_table",
                        "schema": table.schema,
                        "table": table.table,
                        "checksum": table.checksum_sha256,
                    }),
                )
            } else {
                (
                    "create_table",
                    postgres_create_table_payload(table, &manifest.checksum_sha256),
                )
            };
            operations.push((
                "postgres".to_string(),
                format!("postgres://{}/{}", table.schema, table.table),
                op_kind.to_string(),
                payload,
            ));
        }

        // One structured verify operation per non-postgres store.
        for store in &manifest.stores {
            let (backend, uri_scheme) = match store.backend.as_str() {
                "qdrant" => ("qdrant", "qdrant"),
                "s3" | "minio" => ("minio", "s3"),
                "redis" => ("redis", "redis"),
                "mongodb" => ("mongodb", "mongodb"),
                "neo4j" => ("neo4j", "neo4j"),
                "clickhouse" => ("clickhouse", "clickhouse"),
                _ => continue,
            };
            let kind = crate::backend::BackendKind::from_token(backend).ok_or_else(|| {
                catalog_admin_schema_status(
                    "plan_migration",
                    "migration_resource_backend_unknown",
                    format!("migration store backend '{backend}' is not registered"),
                )
            })?;
            match kind.capabilities_v2().lifecycle {
                crate::backend::LifecycleSupport::None => {
                    // Redis/cache entries describe logical key namespaces, not
                    // independently enumerable resources. There is no physical
                    // ResourceAdmin proof to request.
                    continue;
                }
                crate::backend::LifecycleSupport::Native => {}
                lifecycle => {
                    return Err(catalog_admin_schema_status(
                        "plan_migration",
                        "migration_resource_lifecycle_mismatch",
                        format!(
                            "migration store backend '{backend}' uses '{}' lifecycle, not native ResourceAdmin lifecycle",
                            lifecycle.as_str()
                        ),
                    ));
                }
            }
            operations.push((
                backend.to_string(),
                format!("{uri_scheme}://{}", store.resource_name),
                "verify_resource".to_string(),
                serde_json::json!({
                    "action": "verify_resource",
                    "backend": backend,
                    "resource_name": store.resource_name,
                    "checksum": manifest.checksum_sha256,
                    "spec": store,
                }),
            ));
        }

        // ── 3. Compute operations hash ────────────────────────────────────────
        let operations_hash = {
            let mut hasher = Sha256::new();
            for (backend, uri, kind, payload) in &operations {
                hasher.update(format!("{backend}:{uri}:{kind}:{payload}").as_bytes());
            }
            format!("{:x}", hasher.finalize())
        };

        // ── 4. Insert the run record ──────────────────────────────────────────
        let state = if dry_run { "DRY_RUN" } else { "PREFLIGHT" };
        let run_id: Uuid = sqlx::query_scalar(&format!(
            "INSERT INTO {runs_rel}
                 (project_id, catalog_version, catalog_id, catalog_checksum_sha256,
                  target_backend, target_instance, target_provenance_sha256,
                  state, operations_hash)
             VALUES ($1, $2, $3, $4, 'postgres', $5, $6, $7, $8)
             RETURNING run_id"
        ))
        .bind(&project_id)
        .bind(&catalog_version)
        .bind(catalog_id)
        .bind(&catalog_checksum_sha256)
        .bind(&project_target.instance)
        .bind(&project_target.provenance_sha256)
        .bind(state)
        .bind(&operations_hash)
        .fetch_one(&mut *plan_tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "plan_migration_run_insert",
                format!("plan_migration run insert failed: {err}"),
            )
        })?;

        // ── 5. Write operations to migration_op_ledger ────────────────────────
        for (idx, (backend, resource_uri, operation_kind, payload)) in operations.iter().enumerate()
        {
            sqlx::query(&format!(
                "INSERT INTO {ledger_rel}
                     (run_id, operation_index, backend, resource_uri,
                      operation_kind, status, payload_json)
                 VALUES ($1, $2, $3, $4, $5, 'PENDING', $6::JSONB)"
            ))
            .bind(run_id)
            .bind(idx as i32)
            .bind(backend)
            .bind(resource_uri)
            .bind(operation_kind)
            .bind(payload.to_string())
            .execute(&mut *plan_tx)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "plan_migration_op_insert",
                    format!("plan_migration op insert failed: {err}"),
                )
            })?;
        }

        plan_tx.commit().await.map_err(|err| {
            catalog_admin_internal_status(
                "plan_migration_commit",
                format!("plan_migration commit failed: {err}"),
            )
        })?;

        Ok(run_id.to_string())
    }

    /// Persist an approval token for a planned migration run and transition it
    /// to the explicit APPROVED state.
    pub async fn approve_migration_plan(
        &self,
        project_id: &str,
        run_id: &str,
        approval_token: &str,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        validate_approval_token_for_plan(approval_token)?;
        let id: Uuid = parse_migration_run_id(run_id)?;
        if self.reviewed_catalog_plan_exists(id).await? {
            return Err(catalog_admin_schema_status(
                "approve_migration_plan",
                "reviewed_approval_required",
                "candidate approval requires exact reviewed operation coverage and a verified actor",
            ));
        }
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let runs_rel = config.migration_runs_relation();
        ensure_migration_runs_approved_state(pool, &runs_rel, &config.migration_runs_table).await?;
        ensure_migration_run_provenance_columns(pool, &runs_rel).await?;

        let rows = sqlx::query(&format!(
            "UPDATE {runs_rel}
             SET state = 'APPROVED', approval_token = $1, error = ''
             WHERE run_id = $2 AND project_id = $3
               AND state = 'PREFLIGHT'
               AND approval_token = ''
               AND catalog_id IS NOT NULL
               AND catalog_checksum_sha256 <> ''
               AND target_backend = 'postgres'
               AND target_instance <> ''
               AND target_provenance_sha256 <> ''"
        ))
        .bind(approval_token.trim())
        .bind(id)
        .bind(&project_id)
        .execute(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "approve_migration_plan",
                format!("approve_migration_plan failed: {err}"),
            )
        })?;
        if rows.rows_affected() == 0 {
            return Err(migration_approve_not_preflight_status());
        }
        Ok(())
    }

    /// Apply a previously-planned migration run.
    pub async fn apply_migration(
        &self,
        project_id: &str,
        run_id: &str,
        approval_token: &str,
    ) -> Result<(), tonic::Status> {
        self.apply_migration_with_caller(project_id, run_id, approval_token, None)
            .await
    }

    pub async fn apply_migration_for_caller(
        &self,
        project_id: &str,
        run_id: &str,
        approval_token: &str,
        tenant_id: &str,
        actor: &str,
    ) -> Result<(), tonic::Status> {
        self.apply_migration_with_caller(
            project_id,
            run_id,
            approval_token,
            Some((tenant_id, actor)),
        )
        .await
    }

    async fn apply_migration_with_caller(
        &self,
        project_id: &str,
        run_id: &str,
        approval_token: &str,
        caller_tenant: Option<(&str, &str)>,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let project_id = canonical_catalog_project_id(project_id)?;
        require_migration_approval_token(approval_token)?;
        let id: Uuid = parse_migration_run_id(run_id)?;
        let control_pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let runs_rel = config.migration_runs_relation();
        let ledger_rel = config.migration_op_ledger_relation();
        let phase_ledger_rel = migration_phase_ledger_relation(&config);
        ensure_migration_runs_approved_state(control_pool, &runs_rel, &config.migration_runs_table)
            .await?;
        ensure_migration_payload_json_column(control_pool, &ledger_rel).await?;
        ensure_migration_run_provenance_columns(control_pool, &runs_rel).await?;

        // Keep the same project advisory lock held from authority verification
        // through physical apply. Session and transaction advisory locks for
        // the same PostgreSQL key conflict, so existing catalog writers remain
        // serialized even when each native artifact durably commits.
        let mut owned_connection = control_pool.acquire().await.map_err(|err| {
            catalog_admin_internal_status("apply_migration_authority_acquire", err.to_string())
        })?;
        // Mark BEFORE waiting for the session lock: cancellation can happen
        // after PostgreSQL grants it but before the client sees the response.
        // A locked/aborted connection must never return to the pool.
        owned_connection.close_on_drop();
        sqlx::query("SELECT pg_advisory_lock(hashtextextended($1, 534154))")
            .bind(&project_id)
            .execute(&mut *owned_connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("apply_migration_authority_lock", err.to_string())
            })?;
        let mut authority_guard = sqlx::Connection::begin(&mut *owned_connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "apply_migration_authority_begin",
                    format!("apply_migration authority transaction failed: {err}"),
                )
            })?;

        let run_row = sqlx::query(&format!(
            "SELECT state, approval_token, catalog_version, operations_hash,
                    catalog_id, catalog_checksum_sha256,
                    target_backend, target_instance, target_provenance_sha256
             FROM {runs_rel}
             WHERE run_id = $1 AND project_id = $2"
        ))
        .bind(id)
        .bind(&project_id)
        .fetch_optional(&mut *authority_guard)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "apply_migration_run_fetch",
                format!("apply_migration run fetch failed: {err}"),
            )
        })?
        .ok_or_else(|| migration_run_not_found_status("apply_migration"))?;
        let state = run_row.try_get::<String, _>("state").unwrap_or_default();
        let stored_token = run_row
            .try_get::<String, _>("approval_token")
            .unwrap_or_default();
        if state == "COMPLETED"
            && self
                .replay_reviewed_completed_application(
                    &mut authority_guard,
                    &project_id,
                    id,
                    caller_tenant,
                    approval_token,
                    &stored_token,
                )
                .await?
        {
            authority_guard.commit().await.map_err(|err| {
                catalog_admin_internal_status("reviewed_apply_replay_commit", err.to_string())
            })?;
            release_catalog_apply_authority(owned_connection, &project_id).await?;
            return Ok(());
        }
        validate_migration_apply_state_and_token(&state, approval_token, &stored_token)?;
        let catalog_version = run_row
            .try_get::<String, _>("catalog_version")
            .unwrap_or_default();
        let operations_hash = run_row
            .try_get::<String, _>("operations_hash")
            .unwrap_or_default();
        let stored_catalog_id = run_row
            .try_get::<Option<Uuid>, _>("catalog_id")
            .unwrap_or_default()
            .ok_or_else(|| {
                migration_authority_status(
                    "migration_authority_provenance_missing",
                    "migration run has no exact catalog authority; create a new plan",
                )
            })?;
        let stored_catalog_checksum = run_row
            .try_get::<String, _>("catalog_checksum_sha256")
            .unwrap_or_default();
        let stored_target_backend = run_row
            .try_get::<String, _>("target_backend")
            .unwrap_or_default();
        let stored_target_instance = run_row
            .try_get::<String, _>("target_instance")
            .unwrap_or_default();
        let stored_target_provenance = run_row
            .try_get::<String, _>("target_provenance_sha256")
            .unwrap_or_default();
        if stored_catalog_checksum.is_empty()
            || stored_target_backend != "postgres"
            || stored_target_instance.is_empty()
            || stored_target_provenance.is_empty()
        {
            return Err(migration_authority_status(
                "migration_authority_provenance_missing",
                "migration run lacks complete catalog/target authority; create a new plan",
            ));
        }

        let active_catalog = self
            .load_active_catalog_for_project_on_connection(&project_id, &mut *authority_guard)
            .await?
            .ok_or_else(|| {
                migration_authority_status(
                    "migration_catalog_authority_changed",
                    "the project has no exact proven ACTIVE catalog; migration apply refused",
                )
            })?;
        if active_catalog.catalog_id != stored_catalog_id.to_string()
            || active_catalog.version != catalog_version
            || active_catalog.checksum_sha256 != stored_catalog_checksum
        {
            return Err(migration_authority_status(
                "migration_catalog_authority_changed",
                "the exact ACTIVE catalog no longer matches the catalog used to create this migration plan",
            ));
        }
        let project_target = self
            .project_postgres_write_target_on_connection(
                &project_id,
                Some(&stored_target_instance),
                Some(&mut *authority_guard),
            )
            .await?;
        // A plan an earlier release made carries the address-bound provenance; it applies while
        // the address is unchanged. New plans carry the identity-bound one.
        if project_target.instance != stored_target_instance
            || project_target
                .binding_of(&stored_target_provenance)
                .is_err()
        {
            return Err(migration_authority_status(
                "migration_target_authority_changed",
                "the project PostgreSQL target or routing policy changed after planning; create a new plan",
            ));
        }

        let reviewed_plan = self
            .reviewed_catalog_apply_preflight(
                &mut authority_guard,
                &project_id,
                id,
                caller_tenant,
                &active_catalog,
                &project_target,
            )
            .await?;
        if let Some(plan) = &reviewed_plan {
            // Rows can have changed since the plan was made.
            let same_pool = super::accessors::postgres_pools_share_connections(
                self.pg_pool()?,
                &project_target.pool,
            );
            plan.refuse_on_existing_rows(
                same_pool.then_some(&mut *authority_guard),
                &project_target.pool,
            )
            .await?;
        }

        // Fetch and preflight all planned operations before moving the run into
        // APPLYING. On resume, previously APPLIED/VERIFIED/SKIPPED rows are
        // included so the phased engine can validate them without losing the
        // original operation ordering.
        let planned: Vec<(i64, i32, String, String, String, serde_json::Value)> =
            sqlx::query_as(&format!(
                "SELECT id, operation_index, backend, resource_uri, operation_kind, payload_json
                 FROM {ledger_rel}
                 WHERE run_id = $1
                   AND status IN ('PENDING','APPLIED','VERIFIED','SKIPPED','FAILED')
                 ORDER BY operation_index ASC"
            ))
            .bind(id)
            .fetch_all(&mut *authority_guard)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "apply_migration_fetch_ops",
                    format!("apply_migration fetch ops failed: {err}"),
                )
            })?;
        let preflight_ops: Vec<(i64, String, String, String, serde_json::Value)> = planned
            .iter()
            .map(
                |(op_id, _idx, backend, resource_uri, operation_kind, payload)| {
                    (
                        *op_id,
                        backend.clone(),
                        resource_uri.clone(),
                        operation_kind.clone(),
                        payload.clone(),
                    )
                },
            )
            .collect();
        if let Some(plan) = &reviewed_plan {
            self.validate_reviewed_native_operations(id, plan, &planned)?;
            self.record_verified_preapplied_catalog(
                id,
                plan,
                &project_target.pool,
                &mut *authority_guard,
            )
            .await?;
        }
        let preflight_errors = self.preflight_migration_apply_ops(&preflight_ops);
        if !preflight_errors.is_empty() {
            return Err(migration_apply_preflight_status(&preflight_errors));
        }

        let rows = sqlx::query(&format!(
            "UPDATE {runs_rel}
             SET state = 'APPLYING',
                 started_at = CASE WHEN state = 'APPROVED' THEN NOW() ELSE started_at END,
                 finished_at = NULL,
                 error = ''
             WHERE run_id = $2 AND project_id = $3
               AND state IN ('APPROVED','APPLYING','VERIFYING')
               AND approval_token = $1
               AND catalog_id = $4
               AND catalog_checksum_sha256 = $5
               AND target_backend = $6
               AND target_instance = $7
               AND target_provenance_sha256 = $8"
        ))
        .bind(&stored_token)
        .bind(id)
        .bind(&project_id)
        .bind(stored_catalog_id)
        .bind(&stored_catalog_checksum)
        .bind(&stored_target_backend)
        .bind(&stored_target_instance)
        .bind(&stored_target_provenance)
        .execute(&mut *authority_guard)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "apply_migration_state_update",
                format!("apply_migration failed: {err}"),
            )
        })?;
        if rows.rows_affected() == 0 {
            return Err(migration_apply_state_changed_status());
        }

        authority_guard.commit().await.map_err(|err| {
            catalog_admin_internal_status("apply_migration_preflight_commit", err.to_string())
        })?;

        let artifacts: Vec<GeneratedArtifact> = planned
            .iter()
            .map(
                |(op_id, operation_index, backend, resource_uri, operation_kind, payload)| {
                    GeneratedArtifact {
                        rel_path: resource_uri.clone(),
                        kind: operation_kind.clone(),
                        schema: payload
                            .get("schema")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string(),
                        table: payload
                            .get("table")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string(),
                        content: serde_json::json!({
                            "op_id": op_id,
                            "operation_index": operation_index,
                            "backend": backend,
                            "resource_uri": resource_uri,
                            "operation_kind": operation_kind,
                            "payload": payload,
                        })
                        .to_string(),
                    }
                },
            )
            .collect();
        let op_ids: Vec<i64> = planned
            .iter()
            .map(
                |(op_id, _operation_index, _backend, _resource_uri, _operation_kind, _payload)| {
                    *op_id
                },
            )
            .collect();
        let op_kinds: Vec<String> = planned
            .iter()
            .map(
                |(_op_id, _idx, _backend, _resource_uri, operation_kind, _payload)| {
                    operation_kind.clone()
                },
            )
            .collect();
        let phased = {
            let connection = Arc::new(tokio::sync::Mutex::new(&mut *owned_connection));
            let shared_target = super::accessors::postgres_pools_share_connections(
                control_pool,
                &project_target.pool,
            );
            let target = CatalogMigrationApplyTarget {
                runtime: self,
                pool: &project_target.pool,
                shared_target_connection: shared_target.then(|| connection.clone()),
            };
            let sink = ExistingRunMigrationAuditSink {
                connection: connection.clone(),
                runs_rel: runs_rel.clone(),
                ledger_rel: ledger_rel.clone(),
                run_id: id,
                op_ids,
                op_kinds,
            };
            let phase_ledger = crate::migration::phase_runner::PostgresPhaseLedger::on_connection(
                (*control_pool).clone(),
                phase_ledger_rel,
                connection,
            );
            crate::migration::apply_artifacts_phased(
                run_id,
                &target,
                &artifacts,
                &sink,
                &phase_ledger,
                &catalog_version,
                &operations_hash,
            )
            .await
        };

        let outcome = match phased {
            Ok((outcome, _results)) => outcome,
            Err(err) => {
                sqlx::query(&format!(
                    "UPDATE {runs_rel}
                     SET state = 'ERROR', finished_at = NOW(), error = $1
                     WHERE run_id = $2"
                ))
                .bind(&err)
                .bind(id)
                .execute(&mut *owned_connection)
                .await
                .map_err(|update_err| {
                    catalog_admin_internal_status(
                        "apply_migration_phase_failure_finalize",
                        format!(
                            "apply_migration phase failure '{err}', and finalize failed: {update_err}"
                        ),
                    )
                })?;
                return Err(catalog_admin_internal_status(
                    "apply_migration_phased_runner",
                    format!("apply_migration phased runner failed: {err}"),
                ));
            }
        };

        match outcome {
            crate::migration::phase_runner::RunnerOutcome::Completed { .. } => {}
            crate::migration::phase_runner::RunnerOutcome::Paused { phase, error, .. } => {
                sqlx::query(&format!(
                    "UPDATE {runs_rel}
                     SET state = 'ERROR', finished_at = NOW(), error = $1
                     WHERE run_id = $2"
                ))
                .bind(format!("phase {} paused: {error}", phase.as_str()))
                .bind(id)
                .execute(&mut *owned_connection)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status(
                        "apply_migration_finalize",
                        format!("apply_migration finalize failed: {err}"),
                    )
                })?;
                return Err(catalog_admin_internal_status(
                    "apply_migration_paused",
                    format!(
                        "apply_migration paused in phase {}: {error}",
                        phase.as_str()
                    ),
                ));
            }
            crate::migration::phase_runner::RunnerOutcome::Refused { phase, .. } => {
                let error = format!(
                    "phase {} refused by capability/ledger state",
                    phase.as_str()
                );
                sqlx::query(&format!(
                    "UPDATE {runs_rel}
                     SET state = 'ERROR', finished_at = NOW(), error = $1
                     WHERE run_id = $2"
                ))
                .bind(&error)
                .bind(id)
                .execute(&mut *owned_connection)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status(
                        "apply_migration_finalize",
                        format!("apply_migration finalize failed: {err}"),
                    )
                })?;
                return Err(migration_apply_phase_refused_status(error));
            }
        }

        let mut authority_guard = sqlx::Connection::begin(&mut *owned_connection)
            .await
            .map_err(|err| {
                catalog_admin_internal_status("apply_migration_completion_begin", err.to_string())
            })?;
        if let Some(plan) = &reviewed_plan {
            if let Err(error) = self
                .complete_reviewed_catalog_application(
                    &mut authority_guard,
                    id,
                    plan,
                    &project_target.pool,
                    caller_tenant.map(|(_, actor)| actor).unwrap_or_default(),
                )
                .await
            {
                authority_guard.rollback().await.map_err(|err| {
                    catalog_admin_internal_status(
                        "reviewed_apply_completion_rollback",
                        err.to_string(),
                    )
                })?;
                sqlx::query(&format!(
                    "UPDATE {runs_rel} SET state='ERROR',error=$2,finished_at=NOW() WHERE run_id=$1"
                ))
                .bind(id)
                .bind(error.message())
                .execute(&mut *owned_connection)
                .await
                .map_err(|err| {
                    catalog_admin_internal_status(
                        "reviewed_apply_failure_finalize",
                        err.to_string(),
                    )
                })?;
                return Err(error);
            }
        }
        sqlx::query(&format!(
            "UPDATE {runs_rel}
             SET state = 'COMPLETED', finished_at = NOW(), error = ''
             WHERE run_id = $1"
        ))
        .bind(id)
        .execute(&mut *authority_guard)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "apply_migration_finalize",
                format!("apply_migration finalize failed: {err}"),
            )
        })?;
        authority_guard.commit().await.map_err(|err| {
            catalog_admin_internal_status(
                "apply_migration_authority_commit",
                format!("apply_migration authority lock release failed: {err}"),
            )
        })?;
        release_catalog_apply_authority(owned_connection, &project_id).await?;
        Ok(())
    }

    /// Get the status of a migration run.
    pub async fn get_migration_status(
        &self,
        project_id: &str,
        run_id: &str,
    ) -> Result<serde_json::Value, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let id: Uuid = parse_migration_run_id(run_id)?;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let runs_rel = config.migration_runs_relation();
        let row = sqlx::query(&format!(
            "SELECT run_id, project_id, catalog_version, state, started_at, finished_at, error
             FROM {runs_rel}
             WHERE run_id = $1 AND project_id = $2"
        ))
        .bind(id)
        .bind(project_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "get_migration_status",
                format!("get_migration_status failed: {err}"),
            )
        })?
        .ok_or_else(|| migration_run_not_found_status("get_migration_status"))?;
        let mut result = serde_json::json!({
            "run_id": row.try_get::<Uuid,_>("run_id").map(|u| u.to_string()).unwrap_or_default(),
            "project_id": row.try_get::<String,_>("project_id").unwrap_or_default(),
            "catalog_version": row.try_get::<String,_>("catalog_version").unwrap_or_default(),
            "state": row.try_get::<String,_>("state").unwrap_or_default(),
            "error": row.try_get::<String,_>("error").unwrap_or_default(),
            "started_at": row.try_get::<DateTime<Utc>,_>("started_at").map(|v|v.to_rfc3339()).unwrap_or_default(),
            "finished_at": row.try_get::<Option<DateTime<Utc>>,_>("finished_at").ok().flatten().map(|v|v.to_rfc3339()).unwrap_or_default(),
        });
        let operations = sqlx::query(&format!(
            "SELECT operation_index,backend,resource_uri,operation_kind,status,error
             FROM {} WHERE run_id=$1 ORDER BY operation_index",
            config.migration_op_ledger_relation()
        ))
        .bind(id)
        .fetch_all(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("get_migration_status_operations", err.to_string())
        })?;
        result["operations"] = serde_json::Value::Array(operations.iter().map(|op| serde_json::json!({
            "index":op.try_get::<i32,_>("operation_index").unwrap_or_default(),
            "backend":op.try_get::<String,_>("backend").unwrap_or_default(),
            "resource_uri":op.try_get::<String,_>("resource_uri").unwrap_or_default(),
            "operation_kind":op.try_get::<String,_>("operation_kind").unwrap_or_default(),
            "status":op.try_get::<String,_>("status").unwrap_or_default(),
            "error":op.try_get::<String,_>("error").unwrap_or_default(),
        })).collect());
        if let Some(evidence) = self.reviewed_catalog_status(project_id, id).await? {
            result["reviewed_catalog_transition"] = evidence;
        }
        Ok(result)
    }

    // ── Phase 2.2 — DLQ management ───────────────────────────────────────────

    /// List DLQ events, optionally filtered by topic and status.
    ///
    /// GAP 26 fix: all filter values are now bound with `push_bind` via `QueryBuilder`;
    /// no string interpolation from gRPC-supplied strings into SQL.
    pub async fn list_dlq_events(
        &self,
        topic: &str,
        status_filter: &str,
        limit: i64,
        page_token: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<Vec<serde_json::Value>, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        use sqlx::QueryBuilder;
        let status_filter = parse_dlq_status_filter(status_filter)?;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::current();
        let dlq_rel = config.dlq_relation();

        let offset: i64 = page_token.parse().unwrap_or(0);

        // Build parameterised query — never interpolate caller strings
        let mut qb = QueryBuilder::new(
            "SELECT dlq_id, event_id, topic, tenant_id, project_id, payload, error_type, error_message,
                    status, EXTRACT(EPOCH FROM created_at)::BIGINT AS created_at_unix,
                    EXTRACT(EPOCH FROM updated_at)::BIGINT AS updated_at_unix,
                    COUNT(*) OVER() AS total_count
             FROM ",
        );
        qb.push(&dlq_rel);

        let mut first_filter = true;
        if !tenant_id.trim().is_empty() {
            qb.push(if first_filter { " WHERE " } else { " AND " });
            first_filter = false;
            qb.push("tenant_id = ");
            qb.push_bind(tenant_id);
        }
        if !project_id.trim().is_empty() {
            qb.push(if first_filter { " WHERE " } else { " AND " });
            first_filter = false;
            qb.push("project_id = ");
            qb.push_bind(project_id);
        }
        if !topic.is_empty() {
            qb.push(if first_filter { " WHERE " } else { " AND " });
            first_filter = false;
            qb.push("topic = ");
            qb.push_bind(topic);
        }
        if !status_filter.is_empty() {
            qb.push(if first_filter { " WHERE " } else { " AND " });
            qb.push("status = ");
            qb.push_bind(&status_filter);
        }

        qb.push(" ORDER BY created_at DESC LIMIT ");
        qb.push_bind(limit);
        qb.push(" OFFSET ");
        qb.push_bind(offset);

        let rows = qb.build().fetch_all(pool).await.map_err(|err| {
            catalog_admin_internal_status(
                "list_dlq_events",
                format!("list_dlq_events failed: {err}"),
            )
        })?;
        Ok(rows.iter().map(|row| serde_json::json!({
            "dlq_id": row.try_get::<Uuid,_>("dlq_id").map(|u| u.to_string()).unwrap_or_default(),
            "event_id": row.try_get::<Uuid,_>("event_id").map(|u| u.to_string()).unwrap_or_default(),
            "topic": row.try_get::<String,_>("topic").unwrap_or_default(),
            "tenant_id": row.try_get::<String,_>("tenant_id").unwrap_or_default(),
            "project_id": row.try_get::<String,_>("project_id").unwrap_or_default(),
            "payload_json": row.try_get::<serde_json::Value,_>("payload").map(|v| v.to_string()).unwrap_or_default(),
            "error_type": row.try_get::<String,_>("error_type").unwrap_or_default(),
            "error_message": row.try_get::<String,_>("error_message").unwrap_or_default(),
            "status": row.try_get::<String,_>("status").unwrap_or_default(),
            "created_at_unix": row.try_get::<i64,_>("created_at_unix").unwrap_or_default(),
            "updated_at_unix": row.try_get::<i64,_>("updated_at_unix").unwrap_or_default(),
            "total_count": row.try_get::<i64,_>("total_count").unwrap_or_default(),
        })).collect())
    }

    /// Fetch one DLQ event by id.
    pub async fn get_dlq_event(
        &self,
        dlq_id: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<serde_json::Value, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let id: Uuid = parse_dlq_id(dlq_id)?;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::current();
        let dlq_rel = config.dlq_relation();
        let row = sqlx::query(&format!(
            "SELECT dlq_id, event_id, topic, tenant_id, project_id, payload, error_type, error_message,
                    retry_count, last_retry_at, next_retry_at, status,
                    EXTRACT(EPOCH FROM created_at)::BIGINT AS created_at_unix,
                    EXTRACT(EPOCH FROM updated_at)::BIGINT AS updated_at_unix
             FROM {dlq_rel}
             WHERE dlq_id = $1 AND tenant_id = $2 AND project_id = $3"
        ))
        .bind(id)
        .bind(tenant_id)
        .bind(project_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "get_dlq_event",
                format!("get_dlq_event failed: {err}"),
            )
        })?
        .ok_or_else(|| {
            dlq_event_not_found_status("get_dlq_event", format!("DLQ event {dlq_id} not found"))
        })?;
        Ok(serde_json::json!({
            "dlq_id": row.try_get::<Uuid,_>("dlq_id").map(|u| u.to_string()).unwrap_or_default(),
            "event_id": row.try_get::<Uuid,_>("event_id").map(|u| u.to_string()).unwrap_or_default(),
            "topic": row.try_get::<String,_>("topic").unwrap_or_default(),
            "tenant_id": row.try_get::<String,_>("tenant_id").unwrap_or_default(),
            "project_id": row.try_get::<String,_>("project_id").unwrap_or_default(),
            "payload_json": row.try_get::<serde_json::Value,_>("payload").map(|v| v.to_string()).unwrap_or_default(),
            "error_type": row.try_get::<String,_>("error_type").unwrap_or_default(),
            "error_message": row.try_get::<String,_>("error_message").unwrap_or_default(),
            "retry_count": row.try_get::<i32,_>("retry_count").unwrap_or_default(),
            "status": row.try_get::<String,_>("status").unwrap_or_default(),
            "created_at_unix": row.try_get::<i64,_>("created_at_unix").unwrap_or_default(),
            "updated_at_unix": row.try_get::<i64,_>("updated_at_unix").unwrap_or_default(),
        }))
    }

    /// Replay one DLQ event by re-enqueueing its failed payload into the outbox.
    pub async fn replay_dlq_event(
        &self,
        dlq_id: &str,
        preserve_event_id: bool,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<String, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let id: Uuid = parse_dlq_id(dlq_id)?;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::current();
        let dlq_rel = config.dlq_relation();
        let outbox_rel = config.cdc.outbox_relation();
        let row = sqlx::query(&format!(
            "SELECT event_id, topic, payload, retry_count
             FROM {dlq_rel}
             WHERE dlq_id = $1 AND tenant_id = $2 AND project_id = $3 AND status IN ('OPEN','RETRYING','QUARANTINED')"
        ))
        .bind(id)
        .bind(tenant_id)
        .bind(project_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "replay_dlq_event_lookup",
                format!("replay_dlq_event lookup failed: {err}"),
            )
        })?
        .ok_or_else(dlq_event_not_found_or_not_replayable_status)?;

        let original_event_id: Uuid = row.try_get("event_id").map_err(|err| {
            catalog_admin_internal_status(
                "replay_dlq_event_id_decode",
                format!("DLQ event_id decode failed: {err}"),
            )
        })?;
        let retry_count = row.try_get::<i32, _>("retry_count").unwrap_or_default();
        let stored_topic = row.try_get::<String, _>("topic").unwrap_or_default();
        let stored_payload: serde_json::Value = row.try_get("payload").map_err(|err| {
            catalog_admin_internal_status(
                "replay_dlq_payload_decode",
                format!("DLQ payload decode failed: {err}"),
            )
        })?;
        let payload = stored_payload
            .get("failed_event")
            .cloned()
            .unwrap_or_else(|| stored_payload.clone());
        let topic = if stored_topic.trim().is_empty() {
            payload
                .get("topic")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string()
        } else {
            stored_topic
        };
        if topic.trim().is_empty() {
            return Err(dlq_missing_topic_status());
        }
        let replay_event_id = if preserve_event_id {
            original_event_id
        } else {
            Uuid::new_v4()
        };
        let partition_key = payload
            .get("partition_key")
            .or_else(|| payload.get("document_id"))
            .or_else(|| payload.get("event_id"))
            .and_then(|value| value.as_str())
            .unwrap_or(dlq_id)
            .to_string();

        let mut tx = pool.begin().await.map_err(|err| {
            catalog_admin_internal_status(
                "replay_dlq_begin",
                format!("DLQ replay begin failed: {err}"),
            )
        })?;
        // ONE shared insert path (`cdc::insert_outbox_row`): the DLQ replay re-enqueues
        // with the SAME SQL + bind types as every other writer. `replay_event_id` is
        // already a `Uuid` (Copy), and the canonical insert binds `$1::UUID` — folding
        // the prior bare-`$1` insert into the shared shape so it can't drift (§4).
        crate::runtime::cdc::insert_requested_outbox_row(
            &mut *tx,
            &outbox_rel,
            replay_event_id,
            &topic,
            &partition_key,
            &payload,
        )
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "replay_dlq_enqueue",
                format!("DLQ replay enqueue failed: {err}"),
            )
        })?;
        sqlx::query(&format!(
            "UPDATE {dlq_rel}
             SET status = 'REPLAYED',
                 retry_count = $1,
                 last_retry_at = NOW(),
                 updated_at = NOW()
             WHERE dlq_id = $2"
        ))
        .bind(retry_count + 1)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "replay_dlq_update",
                format!("DLQ replay update failed: {err}"),
            )
        })?;
        tx.commit().await.map_err(|err| {
            catalog_admin_internal_status(
                "replay_dlq_commit",
                format!("DLQ replay commit failed: {err}"),
            )
        })?;
        Ok(replay_event_id.to_string())
    }

    /// Update a DLQ event's status.
    pub async fn update_dlq_status(
        &self,
        dlq_id: &str,
        new_status: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let id: Uuid = parse_dlq_id(dlq_id)?;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::current();
        let dlq_rel = config.dlq_relation();
        let rows = sqlx::query(&format!(
            "UPDATE {dlq_rel} SET status = $1, updated_at = NOW() WHERE dlq_id = $2 AND tenant_id = $3 AND project_id = $4"
        ))
        .bind(new_status)
        .bind(id)
        .bind(tenant_id)
        .bind(project_id)
        .execute(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "update_dlq_status",
                format!("update_dlq_status failed: {err}"),
            )
        })?;
        if rows.rows_affected() == 0 {
            return Err(dlq_event_not_found_status(
                "update_dlq_status",
                format!("DLQ event {dlq_id} not found"),
            ));
        }
        Ok(())
    }

    // ── Phase 2.3 — CDC control plane ────────────────────────────────────────

    /// Get CDC status for a slot.
    pub async fn get_cdc_status(
        &self,
        slot_name: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<serde_json::Value, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::current();
        let ctrl_rel = config.cdc_control_relation();
        let out_rel = config.cdc.outbox_relation();
        let row = sqlx::query(&format!(
            // The transactional outbox is append-and-consume: the CDC tailer reads it
            // via logical replication and rows are pruned after publish — there is no
            // per-row `dispatched_at` column. Outbox depth is therefore the count of
            // rows currently present (the pending/unconsumed backlog).
            "SELECT c.slot_name, c.paused, c.pause_reason,
                    EXTRACT(EPOCH FROM c.updated_at)::BIGINT AS updated_at_unix,
                    (SELECT COUNT(*) FROM {out_rel}) AS outbox_depth
             FROM {ctrl_rel} c
             WHERE c.slot_name = $1 AND c.tenant_id = $2 AND c.project_id = $3"
        ))
        .bind(slot_name)
        .bind(tenant_id)
        .bind(project_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("get_cdc_status", format!("get_cdc_status failed: {err}"))
        })?;
        match row {
            Some(r) => {
                let consumers = self.cdc_consumer_lag(tenant_id, project_id).await?;
                Ok(serde_json::json!({
                    "slot_name": r.try_get::<String,_>("slot_name").unwrap_or_default(),
                    "paused": r.try_get::<bool,_>("paused").unwrap_or(false),
                    "pause_reason": r.try_get::<String,_>("pause_reason").unwrap_or_default(),
                    // Broker-global: the outbox carries no tenant/project ownership, so
                    // this is the whole broker's backlog, not the caller's. Reported as
                    // such because GetCdcStatus is an admin-scoped operational surface.
                    "outbox_depth": r.try_get::<i64,_>("outbox_depth").unwrap_or(0),
                    "updated_at_unix": r.try_get::<i64,_>("updated_at_unix").unwrap_or(0),
                    "consumers": consumers,
                }))
            }
            None => {
                // Previously returned paused=false / depth=0, i.e. a healthy empty
                // pipeline. An unregistered slot — or one owned by another
                // tenant/project — is UNKNOWN, and presenting unknown as healthy is
                // how a stopped pipeline goes unnoticed.
                Err(cdc_slot_not_controllable_status(
                    "get_cdc_status",
                    slot_name,
                ))
            }
        }
    }

    /// Pause CDC on a slot.
    pub async fn pause_cdc(
        &self,
        slot_name: &str,
        reason: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let ctrl_rel = config.cdc_control_relation();
        let result = sqlx::query(&format!(
            "INSERT INTO {ctrl_rel} (slot_name, tenant_id, project_id, paused, pause_reason)
             VALUES ($1, $2, $3, TRUE, $4)
             ON CONFLICT (slot_name) DO UPDATE
                SET paused = TRUE, pause_reason = EXCLUDED.pause_reason, updated_at = NOW()
                WHERE {ctrl_rel}.tenant_id = EXCLUDED.tenant_id AND {ctrl_rel}.project_id = EXCLUDED.project_id"
        ))
        .bind(slot_name)
        .bind(tenant_id)
        .bind(project_id)
        .bind(reason)
        .execute(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("pause_cdc", format!("pause_cdc failed: {err}"))
        })?;
        // The ownership guard above makes a foreign slot a NO-OP. Reporting
        // success would tell an operator the pipeline is paused when it is still
        // publishing — the worst possible answer for a control they reached for
        // during an incident.
        if result.rows_affected() == 0 {
            return Err(cdc_slot_not_controllable_status("pause_cdc", slot_name));
        }
        Ok(())
    }

    /// Resume a paused CDC slot.
    pub async fn resume_cdc(
        &self,
        slot_name: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let ctrl_rel = config.cdc_control_relation();
        let result = sqlx::query(&format!(
            "INSERT INTO {ctrl_rel} (slot_name, tenant_id, project_id, paused, pause_reason)
             VALUES ($1, $2, $3, FALSE, '')
             ON CONFLICT (slot_name) DO UPDATE
                SET paused = FALSE, pause_reason = '', updated_at = NOW()
                WHERE {ctrl_rel}.tenant_id = EXCLUDED.tenant_id AND {ctrl_rel}.project_id = EXCLUDED.project_id"
        ))
        .bind(slot_name)
        .bind(tenant_id)
        .bind(project_id)
        .execute(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("resume_cdc", format!("resume_cdc failed: {err}"))
        })?;
        // Resume was already ownership-guarded, but reported success either way,
        // so a caller could believe it had restarted a pipeline it never touched.
        if result.rows_affected() == 0 {
            return Err(cdc_slot_not_controllable_status("resume_cdc", slot_name));
        }
        Ok(())
    }

    /// Request a leader step-down on the CDC slot.
    pub async fn stepdown_cdc_leader(
        &self,
        slot_name: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let ctrl_rel = config.cdc_control_relation();
        sqlx::query(&format!(
            "INSERT INTO {ctrl_rel} (slot_name, tenant_id, project_id, paused, requested_leader_stepdown_at)
             VALUES ($1, $2, $3, FALSE, NOW())
             ON CONFLICT (slot_name) DO UPDATE
                SET requested_leader_stepdown_at = NOW(), updated_at = NOW()
                WHERE {ctrl_rel}.tenant_id = EXCLUDED.tenant_id AND {ctrl_rel}.project_id = EXCLUDED.project_id"
        ))
        .bind(slot_name)
        .bind(tenant_id)
        .bind(project_id)
        .execute(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "stepdown_cdc_leader",
                format!("stepdown_cdc_leader failed: {err}"),
            )
        })?;
        Ok(())
    }

    // ── Phase 3.2 — Saga admin ───────────────────────────────────────────────

    /// List sagas — delegates to the saga module.
    /// NW1-3c: routes through the SystemStores registry instead of
    /// the PG pool. A deployment without a registered canonical
    /// store returns `Unavailable`.
    pub async fn list_sagas_admin(
        &self,
        tenant_id: &str,
        status_filter: &str,
        tx_id_filter: &str,
        correlation_id_filter: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<crate::runtime::saga::SagaAdminRecord>, tonic::Status> {
        let store = self.default_system_stores_or_unready()?;
        let config = crate::runtime::system::SystemCatalogConfig::default();
        crate::runtime::saga::list_sagas(
            store.as_ref(),
            &config,
            tenant_id,
            status_filter,
            tx_id_filter,
            correlation_id_filter,
            limit,
            offset,
        )
        .await
    }

    /// Get a single saga by ID.
    pub async fn get_saga_admin(
        &self,
        saga_id: &str,
    ) -> Result<crate::runtime::saga::SagaAdminRecord, tonic::Status> {
        let store = self.default_system_stores_or_unready()?;
        let config = crate::runtime::system::SystemCatalogConfig::default();
        crate::runtime::saga::get_saga(store.as_ref(), &config, saga_id).await
    }

    /// Retry compensation for a saga.
    pub async fn retry_saga_compensation_admin(&self, saga_id: &str) -> Result<(), tonic::Status> {
        let store = self.default_system_stores_or_unready()?;
        let config = crate::runtime::system::SystemCatalogConfig::default();
        crate::runtime::saga::retry_saga_compensation(store.as_ref(), &config, saga_id).await
    }

    /// Mark a saga as reviewed.
    pub async fn mark_saga_reviewed_admin(&self, saga_id: &str) -> Result<(), tonic::Status> {
        let store = self.default_system_stores_or_unready()?;
        let config = crate::runtime::system::SystemCatalogConfig::default();
        crate::runtime::saga::mark_saga_reviewed(store.as_ref(), &config, saga_id).await
    }

    /// Resolves the default `SystemStores` trait object, or returns gRPC
    /// `FailedPrecondition` (NOT `Unavailable`) when no canonical store is
    /// registered.
    ///
    /// Rationale (S2): "no canonical store registered" is a permanent
    /// configuration/provisioning state, not a transient outage — the caller
    /// must NOT retry until an operator fixes it. `Unavailable` is in the SDK
    /// retry set, so returning it here made an unprovisioned broker look like a
    /// ~0.7 s "slow RPC" (4 retries × backoff) on the benchmark dashboard
    /// instead of a clear, fail-fast precondition error. `FailedPrecondition`
    /// is the correct gRPC code for "system not in the required state."
    fn default_system_stores_or_unready(
        &self,
    ) -> Result<std::sync::Arc<dyn crate::runtime::canonical_store::SystemStores>, tonic::Status>
    {
        self.default_system_stores()
            .ok_or_else(|| system_store_unregistered_status())
    }

    // ── Phase 5.1 — Policy admin ─────────────────────────────────────────────

    /// List all ABAC policies from the DB.
    pub async fn list_policies(
        &self,
        include_disabled: bool,
    ) -> Result<Vec<serde_json::Value>, tonic::Status> {
        let pool = self.pg_pool()?;
        let abac_table = self.abac_policy_relation();
        let enabled_clause = if include_disabled {
            ""
        } else {
            "WHERE enabled = TRUE"
        };
        let rows = sqlx::query(&format!(
            "SELECT policy_id, effect, service_identity, tenant_id, purpose,
                    message_type, operation, required_scope, priority, enabled
             FROM {abac_table}
             {enabled_clause}
             ORDER BY priority DESC, policy_id ASC"
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("list_policies", format!("list_policies failed: {err}"))
        })?;
        Ok(rows.iter().map(|row| serde_json::json!({
            "policy_id": row.try_get::<i64,_>("policy_id").unwrap_or_default(),
            "effect": row.try_get::<String,_>("effect").unwrap_or_default(),
            "service_identity": row.try_get::<String,_>("service_identity").unwrap_or_default(),
            "tenant_id": row.try_get::<String,_>("tenant_id").unwrap_or_default(),
            "purpose": row.try_get::<String,_>("purpose").unwrap_or_default(),
            "message_type": row.try_get::<String,_>("message_type").unwrap_or_default(),
            "operation": row.try_get::<String,_>("operation").unwrap_or_default(),
            "required_scope": row.try_get::<String,_>("required_scope").unwrap_or_default(),
            "priority": row.try_get::<i32,_>("priority").unwrap_or_default(),
            "enabled": row.try_get::<bool,_>("enabled").unwrap_or(true),
        })).collect())
    }

    /// `tenant` limits the listing to one tenant's rules.
    pub async fn list_policies_page(
        &self,
        tenant: Option<&str>,
        include_disabled: bool,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<serde_json::Value>, i64), tonic::Status> {
        let pool = self.pg_pool()?;
        let abac_table = self.abac_policy_relation();
        let enabled_clause = if include_disabled {
            ""
        } else {
            "AND enabled = TRUE"
        };
        let rows = sqlx::query(&format!(
            "SELECT policy_id, effect, service_identity, tenant_id, purpose,
                    message_type, operation, required_scope, priority, enabled,
                    COUNT(*) OVER() AS total_count
             FROM {abac_table}
             WHERE ($3::TEXT IS NULL OR tenant_id = $3) {enabled_clause}
             ORDER BY priority DESC, policy_id ASC
             LIMIT $1 OFFSET $2"
        ))
        .bind(limit.max(1))
        .bind(offset.max(0))
        .bind(tenant)
        .fetch_all(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status(
                "list_policies_page",
                format!("list_policies_page failed: {err}"),
            )
        })?;
        let total = rows
            .first()
            .and_then(|row| row.try_get::<i64, _>("total_count").ok())
            .unwrap_or(0);
        Ok((rows.iter().map(|row| serde_json::json!({
            "policy_id": row.try_get::<i64,_>("policy_id").unwrap_or_default(),
            "effect": row.try_get::<String,_>("effect").unwrap_or_default(),
            "service_identity": row.try_get::<String,_>("service_identity").unwrap_or_default(),
            "tenant_id": row.try_get::<String,_>("tenant_id").unwrap_or_default(),
            "purpose": row.try_get::<String,_>("purpose").unwrap_or_default(),
            "message_type": row.try_get::<String,_>("message_type").unwrap_or_default(),
            "operation": row.try_get::<String,_>("operation").unwrap_or_default(),
            "required_scope": row.try_get::<String,_>("required_scope").unwrap_or_default(),
            "priority": row.try_get::<i32,_>("priority").unwrap_or_default(),
            "enabled": row.try_get::<bool,_>("enabled").unwrap_or(true),
        })).collect(), total))
    }

    /// Delete a policy by ID.
    /// `tenant` limits the deletion to one tenant's rule; any other is not found.
    pub async fn delete_policy(
        &self,
        tenant: Option<&str>,
        policy_id: i64,
    ) -> Result<(), tonic::Status> {
        let pool = self.pg_pool()?;
        let abac_table = self.abac_policy_relation();
        let rows = sqlx::query(&format!(
            "DELETE FROM {abac_table} \
             WHERE policy_id = $1 AND ($2::TEXT IS NULL OR tenant_id = $2)"
        ))
        .bind(policy_id)
        .bind(tenant)
        .execute(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("delete_policy", format!("delete_policy failed: {err}"))
        })?;
        if rows.rows_affected() == 0 {
            return Err(catalog_admin_policy_not_found_status(
                "delete_policy",
                "policy_not_found",
                format!("policy {policy_id} not found"),
            ));
        }
        Ok(())
    }

    /// Lint policies: detect obvious conflicts and dead rules.
    pub async fn lint_policies(&self, tenant: Option<&str>) -> Result<Vec<String>, tonic::Status> {
        let mut policies = self.list_policies(true).await?;
        if let Some(tenant) = tenant {
            policies.retain(|policy| policy["tenant_id"] == tenant);
        }
        let mut findings = Vec::new();
        // Detect allow+deny pairs with identical selectors
        for (i, a) in policies.iter().enumerate() {
            for b in policies.iter().skip(i + 1) {
                let same_selector = a["service_identity"] == b["service_identity"]
                    && a["tenant_id"] == b["tenant_id"]
                    && a["message_type"] == b["message_type"]
                    && a["operation"] == b["operation"];
                if same_selector && a["effect"] != b["effect"] {
                    findings.push(format!(
                        "conflicting allow+deny policies: ids {} and {}",
                        a["policy_id"], b["policy_id"]
                    ));
                }
            }
        }
        if findings.is_empty() {
            findings.push("lint passed: no conflicts detected".to_string());
        }
        Ok(findings)
    }

    // ── Phase 5.2 — Audit trail ──────────────────────────────────────────────

    /// Write an entry to the admin audit log.
    ///
    /// NW1-3d: routes through `AdminAuditStore::append_admin_audit`.
    /// The atomic chain-append (latest-hash read + canonical hash
    /// compute + INSERT with the chain lock held) is owned by the
    /// trait impl. The hash function is the same canonical one
    /// (`compute_admin_audit_hash`) used by `verify_admin_audit_chain`,
    /// so chains written here verify cleanly via the trait's verify
    /// method too.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_audit_log(
        &self,
        actor: &str,
        operation: &str,
        target: &str,
        request_json: &serde_json::Value,
        result: &str,
        tenant_id: &str,
        project_id: &str,
        correlation_id: &str,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::canonical_store::system_store::{AdminAuditInsert, AdminAuditStore};
        let Some(store) = self.default_system_stores() else {
            // Audit log is best-effort; if no canonical store is
            // registered (slim deployments) we silently drop the
            // audit entry — same behavior the pre-NW1-3d
            // "no pg_pool" path had.
            return Ok(());
        };
        let signer_key_id = crate::runtime::security::SecurityConfig::current()
            .current_encryption_key_id
            .trim()
            .to_string();
        let signer_key_id = if signer_key_id.is_empty() {
            "default".to_string()
        } else {
            signer_key_id
        };
        let entry = AdminAuditInsert {
            actor: actor.to_string(),
            operation: operation.to_string(),
            target: target.to_string(),
            request_json: request_json.clone(),
            result: result.to_string(),
            tenant_id: tenant_id.to_string(),
            project_id: project_id.to_string(),
            correlation_id: correlation_id.to_string(),
            signer_key_id,
            external_anchor: String::new(),
        };
        AdminAuditStore::append_admin_audit(store.as_ref(), &entry)
            .await
            .map(|_| ())
            .map_err(|err| {
                tracing::warn!(error=?err, "audit log write failed (non-fatal)");
                catalog_admin_internal_status(
                    "write_audit_log",
                    format!("write_audit_log failed: {err}"),
                )
            })
    }

    // ── Phase 6.1 — Project registry ─────────────────────────────────────────

    /// Ensure a project exists in the registry; upsert if already present.
    pub async fn ensure_project(
        &self,
        project_id: &str,
        name: &str,
        cdc_topic_prefix: &str,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let proj_rel = format!(
            "\"{}\".\"{}\"",
            config.cdc.system_schema, config.projects_table
        );
        sqlx::query(&format!(
            "INSERT INTO {proj_rel} (project_id, name, cdc_topic_prefix)
             VALUES ($1,$2,$3)
             ON CONFLICT (project_id) DO UPDATE
                SET name = EXCLUDED.name, cdc_topic_prefix = EXCLUDED.cdc_topic_prefix"
        ))
        .bind(project_id)
        .bind(name)
        .bind(cdc_topic_prefix)
        .execute(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("ensure_project", format!("ensure_project failed: {err}"))
        })?;
        Ok(())
    }

    /// List all projects.
    pub async fn list_projects(&self) -> Result<Vec<serde_json::Value>, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let proj_rel = format!(
            "\"{}\".\"{}\"",
            config.cdc.system_schema, config.projects_table
        );
        let rows = sqlx::query(&format!(
            "SELECT project_id, name, cdc_topic_prefix, active_catalog_version,
                    EXTRACT(EPOCH FROM created_at)::BIGINT AS created_at_unix
             FROM {proj_rel}
             ORDER BY created_at ASC"
        ))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            catalog_admin_internal_status("list_projects", format!("list_projects failed: {err}"))
        })?;
        Ok(rows.iter().map(|row| serde_json::json!({
            "project_id": row.try_get::<String,_>("project_id").unwrap_or_default(),
            "name": row.try_get::<String,_>("name").unwrap_or_default(),
            "cdc_topic_prefix": row.try_get::<String,_>("cdc_topic_prefix").unwrap_or_default(),
            "active_catalog_version": row.try_get::<String,_>("active_catalog_version").unwrap_or_default(),
            "created_at_unix": row.try_get::<i64,_>("created_at_unix").unwrap_or_default(),
        })).collect())
    }

    /// Paginated migration run list for the operator console.
    pub async fn list_migration_runs(
        &self,
        project_id: &str,
        state_filter: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<serde_json::Value>, tonic::Status> {
        use crate::runtime::system::SystemCatalogConfig;
        let pool = self.pg_pool()?;
        let config = SystemCatalogConfig::default();
        let run_rel = config.migration_runs_relation();
        let mut qb = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "SELECT run_id, project_id, catalog_version, state,
                    EXTRACT(EPOCH FROM started_at)::BIGINT AS started_at_unix,
                    EXTRACT(EPOCH FROM finished_at)::BIGINT AS finished_at_unix,
                    error
             FROM ",
        );
        qb.push(run_rel);
        let mut where_written = false;
        if !project_id.trim().is_empty() {
            qb.push(if where_written { " AND " } else { " WHERE " });
            where_written = true;
            qb.push("project_id = ");
            qb.push_bind(project_id);
        }
        if !state_filter.trim().is_empty() {
            qb.push(if where_written { " AND " } else { " WHERE " });
            qb.push("state = ");
            qb.push_bind(state_filter);
        }
        qb.push(" ORDER BY started_at DESC LIMIT ");
        qb.push_bind(limit.max(1));
        qb.push(" OFFSET ");
        qb.push_bind(offset.max(0));
        let rows = qb.build().fetch_all(pool).await.map_err(|err| {
            catalog_admin_internal_status(
                "list_migration_runs",
                format!("list_migration_runs failed: {err}"),
            )
        })?;
        Ok(rows
            .iter()
            .map(|row| {
                serde_json::json!({
                    "run_id": row.try_get::<Uuid,_>("run_id").map(|id| id.to_string()).unwrap_or_default(),
                    "project_id": row.try_get::<String,_>("project_id").unwrap_or_default(),
                    "catalog_version": row.try_get::<String,_>("catalog_version").unwrap_or_default(),
                    "state": row.try_get::<String,_>("state").unwrap_or_default(),
                    "started_at_unix": row.try_get::<i64,_>("started_at_unix").unwrap_or_default(),
                    "finished_at_unix": row.try_get::<i64,_>("finished_at_unix").unwrap_or_default(),
                    "error": row.try_get::<String,_>("error").unwrap_or_default(),
                })
            })
            .collect())
    }

    /// Paginated admin audit log list for the operator console.
    ///
    /// NW1-3d: routes through `AdminAuditStore::list_admin_audit`.
    /// The wire shape returned (one JSON object per row with the
    /// existing field set) is preserved exactly so the operator
    /// console doesn't see a contract change.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_admin_audit_logs(
        &self,
        operation_filter: &str,
        actor_filter: &str,
        tenant_id_filter: &str,
        project_id_filter: &str,
        limit: i64,
        offset: i64,
        redact: bool,
    ) -> Result<Vec<serde_json::Value>, tonic::Status> {
        use crate::runtime::canonical_store::system_store::{
            AdminAuditListFilter, AdminAuditStore,
        };
        let store = self.default_system_stores_or_unready()?;
        let filter = AdminAuditListFilter {
            operation: (!operation_filter.trim().is_empty()).then(|| operation_filter.to_string()),
            actor: (!actor_filter.trim().is_empty()).then(|| actor_filter.to_string()),
            tenant_id: (!tenant_id_filter.trim().is_empty()).then(|| tenant_id_filter.to_string()),
            project_id: (!project_id_filter.trim().is_empty())
                .then(|| project_id_filter.to_string()),
            limit: limit.max(1),
            offset: offset.max(0),
            redact_request_json: redact,
        };
        let rows = AdminAuditStore::list_admin_audit(store.as_ref(), &filter)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "list_admin_audit_logs",
                    format!("list_admin_audit_logs failed: {err}"),
                )
            })?;
        Ok(rows
            .into_iter()
            .map(|row| {
                serde_json::json!({
                    "audit_id": row.audit_id.to_string(),
                    "actor": row.actor,
                    "operation": row.operation,
                    "target": row.target,
                    "request_json": row.request_json,
                    "result": row.result,
                    "tenant_id": row.tenant_id,
                    "project_id": row.project_id,
                    "correlation_id": row.correlation_id,
                    "previous_hash": row.previous_hash,
                    "current_hash": row.current_hash,
                    "signer_key_id": row.signer_key_id,
                    "external_anchor": row.external_anchor,
                    "created_at_unix": row.created_at.timestamp(),
                })
            })
            .collect())
    }

    /// Verify the admin audit log hash chain from oldest to newest.
    ///
    /// NW1-3d: routes through `AdminAuditStore::verify_admin_audit_chain`.
    /// The trait impl streams 1,000-row pages and uses the shared
    /// `verify_admin_audit_chain_step` helper — same canonical hash
    /// function and same `previous_hash`/`current_hash` checks the
    /// pre-NW1-3d code used. The output JSON shape is preserved
    /// (passed / checked_count / first_broken_audit_id / reason /
    /// expected_* / actual_* / last_hash) so the operator console
    /// doesn't see a wire-contract change.
    pub async fn verify_admin_audit_log_chain(
        &self,
        limit: i64,
    ) -> Result<serde_json::Value, tonic::Status> {
        use crate::runtime::canonical_store::system_store::{
            AdminAuditChainReport, AdminAuditStore,
        };
        let store = self.default_system_stores_or_unready()?;
        let limit_opt = if limit > 0 { Some(limit) } else { None };
        let report = AdminAuditStore::verify_admin_audit_chain(store.as_ref(), limit_opt)
            .await
            .map_err(|err| {
                catalog_admin_internal_status(
                    "verify_admin_audit_log_chain",
                    format!("verify_admin_audit_log_chain failed: {err}"),
                )
            })?;
        Ok(match report {
            AdminAuditChainReport::Passed {
                checked_count,
                last_hash,
            } => serde_json::json!({
                "passed": true,
                "checked_count": checked_count as i32,
                "first_broken_audit_id": "",
                "reason": "",
                "expected_previous_hash": "",
                "actual_previous_hash": "",
                "expected_current_hash": "",
                "actual_current_hash": "",
                "last_hash": last_hash,
            }),
            AdminAuditChainReport::Failed {
                checked_count,
                first_broken_audit_id,
                reason,
                expected_previous_hash,
                actual_previous_hash,
                expected_current_hash,
                actual_current_hash,
            } => serde_json::json!({
                "passed": false,
                "checked_count": checked_count as i32,
                "first_broken_audit_id": first_broken_audit_id.to_string(),
                "reason": reason.as_str(),
                "expected_previous_hash": expected_previous_hash,
                "actual_previous_hash": actual_previous_hash,
                "expected_current_hash": expected_current_hash,
                "actual_current_hash": actual_current_hash,
                "last_hash": "",
            }),
        })
    }
}

#[cfg(test)]
mod migration_approval_tests {
    use super::*;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;

    fn decode_detail(status: &tonic::Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed error detail trailer");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    fn assert_single_field_violation(status: &tonic::Status, field: &str, description: &str) {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert!(!detail.retryable);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, field);
        assert_eq!(detail.field_violations[0].description, description);
    }

    fn assert_policy_detail(
        status: &tonic::Status,
        operation: &str,
        policy_decision_id: &str,
        message: &str,
    ) {
        assert_policy_detail_with_code(
            status,
            tonic::Code::FailedPrecondition,
            operation,
            policy_decision_id,
            message,
        );
    }

    fn assert_policy_detail_with_code(
        status: &tonic::Status,
        code: tonic::Code,
        operation: &str,
        policy_decision_id: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    fn assert_schema_detail(
        status: &tonic::Status,
        operation: &str,
        schema_code: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "catalog");
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.capability_required, schema_code);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    fn assert_not_found_schema_detail(
        status: &tonic::Status,
        operation: &str,
        schema_code: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::NotFound);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "catalog");
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.capability_required, schema_code);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    fn assert_capability_detail(
        status: &tonic::Status,
        backend: &str,
        operation: &str,
        capability_required: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Capability as i32);
        assert_eq!(detail.backend, backend);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.capability_required, capability_required);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    fn assert_internal_detail(status: &tonic::Status, operation: &str, message: &str) {
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "catalog_admin");
        assert_eq!(detail.operation, operation);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn approval_token_match_rejects_empty_and_wrong_tokens() {
        assert!(!migration_approval_tokens_match("", "stored-token"));
        assert!(!migration_approval_tokens_match("provided-token", ""));
        assert!(!migration_approval_tokens_match(
            "wrong-token",
            "stored-token"
        ));
        assert!(migration_approval_tokens_match(
            "stored-token",
            "stored-token"
        ));
    }

    #[test]
    fn migration_resource_ops_follow_native_lifecycle_capability() {
        assert!(migration_has_native_resource_lifecycle(
            &crate::backend::BackendKind::Qdrant
        ));
        assert!(migration_has_native_resource_lifecycle(
            &crate::backend::BackendKind::Minio
        ));
        assert!(!migration_has_native_resource_lifecycle(
            &crate::backend::BackendKind::Redis
        ));
        assert!(!migration_has_native_resource_lifecycle(
            &crate::backend::BackendKind::Postgres
        ));
        #[cfg(feature = "qdrant")]
        {
            let plugin = crate::backend::plugin_for("qdrant")
                .expect("the enabled native backend is present in the compiled plugin registry");
            assert!(migration_has_native_resource_lifecycle(&plugin.kind()));
        }
        #[cfg(feature = "redis")]
        {
            let plugin = crate::backend::plugin_for("redis")
                .expect("the enabled logical-only backend is present in the plugin registry");
            assert!(!migration_has_native_resource_lifecycle(&plugin.kind()));
        }
    }

    #[test]
    fn catalog_admin_manifest_validation_carries_field_violations() {
        let utf8 = parse_catalog_manifest_json(&[0xff]).unwrap_err();
        assert_eq!(utf8.message(), "manifest_json is not valid UTF-8");
        assert_single_field_violation(&utf8, "manifest_json", "must be valid UTF-8");

        let json = parse_catalog_manifest_json(b"{").unwrap_err();
        assert!(
            json.message().starts_with("manifest_json parse error:"),
            "unexpected message: {}",
            json.message()
        );
        assert_single_field_violation(&json, "manifest_json", "must be valid JSON");
    }

    #[test]
    fn cli_stage_key_follows_the_full_request_fingerprint() {
        let manifest = CatalogManifest {
            generator_version: "1.2.3".to_string(),
            checksum_sha256: "a".repeat(64),
            ..CatalogManifest::default()
        };
        let json = serde_json::to_vec(&manifest).unwrap();
        let key = |json: &[u8], level: &str, reason: &str, actor: &str| {
            cli_stage_idempotency_key("proj", "generator-1.2.3", json, level, reason, actor)
                .expect("key derives")
        };
        let base = key(&json, "backward", "udb catalog stage", "udb-cli");
        assert!(base.starts_with("cli-stage:proj:generator-1.2.3:"));
        // An identical retry derives the identical key, so it replays.
        assert_eq!(base, key(&json, "backward", "udb catalog stage", "udb-cli"));
        // Case and surrounding whitespace in the compatibility level do not
        // change the stored fingerprint, so they do not change the key either.
        assert_eq!(
            base,
            key(&json, " Backward ", "udb catalog stage", "udb-cli")
        );

        // The same semantic checksum with different raw bytes (pretty-printed)
        // is a different stored fingerprint: it must get a different key, not
        // collide with the first stage and be refused as an idempotency conflict.
        let pretty = serde_json::to_vec_pretty(&manifest).unwrap();
        assert_ne!(
            base,
            key(&pretty, "backward", "udb catalog stage", "udb-cli")
        );
        assert_ne!(base, key(&json, "exact", "udb catalog stage", "udb-cli"));
        assert_ne!(base, key(&json, "backward", "another reason", "udb-cli"));
        assert_ne!(
            base,
            key(&json, "backward", "udb catalog stage", "someone-else")
        );

        // The key embeds a prefix of exactly the fingerprint the stage stores.
        let fingerprint = stage_catalog_request_fingerprint(
            "proj",
            "generator-1.2.3",
            &{
                use sha2::{Digest, Sha256};
                format!("{:x}", Sha256::digest(&json))
            },
            &catalog_manifest_integrity_sha256("stage_catalog", "proj", &manifest).unwrap(),
            "backward",
            "udb catalog stage",
            "udb-cli",
        );
        assert_eq!(
            base,
            format!("cli-stage:proj:generator-1.2.3:{}", &fingerprint[..32])
        );

        let empty_project =
            cli_stage_idempotency_key(" ", "v1", &json, "backward", "r", "a").unwrap_err();
        assert_eq!(empty_project.code(), tonic::Code::InvalidArgument);
        let not_manifest =
            cli_stage_idempotency_key("proj", "v1", b"[1]", "backward", "r", "a").unwrap_err();
        assert_single_field_violation(
            &not_manifest,
            "manifest_json",
            "must decode as a CatalogManifest",
        );
    }

    #[test]
    fn catalog_admin_id_and_filter_validation_carries_field_violations() {
        let token = validate_approval_token_for_plan(" ").unwrap_err();
        assert_eq!(token.message(), "approval_token must not be empty");
        assert_single_field_violation(&token, "approval_token", "must be non-empty");

        let run_id = parse_migration_run_id("not-a-uuid").unwrap_err();
        assert_eq!(run_id.message(), "run_id must be a UUID");
        assert_single_field_violation(&run_id, "run_id", "must be a UUID");

        let dlq_id = parse_dlq_id("not-a-uuid").unwrap_err();
        assert_eq!(dlq_id.message(), "dlq_id must be a UUID");
        assert_single_field_violation(&dlq_id, "dlq_id", "must be a UUID");

        let status = parse_dlq_status_filter("bogus").unwrap_err();
        assert_eq!(
            status.message(),
            "invalid status_filter 'BOGUS'; must be one of [\"OPEN\", \"REPLAYED\", \"DISMISSED\", \"QUARANTINED\", \"RETRYING\"]"
        );
        assert_single_field_violation(
            &status,
            "status_filter",
            "must be one of OPEN, REPLAYED, DISMISSED, QUARANTINED, RETRYING",
        );
    }

    /// Audit item 10: `apply_migration`'s reject paths, exercised through the
    /// extracted validator the serving path now calls
    /// (`validate_migration_apply_state_and_token`), so the empty-token,
    /// wrong-token and non-APPROVED-state rejections are unit-tested without a
    /// live PostgreSQL ledger.
    #[test]
    fn apply_migration_validation_rejects_empty_token() {
        let err = validate_migration_apply_state_and_token("APPROVED", "", "stored-token")
            .expect_err("empty approval_token must be rejected");
        assert_policy_detail(
            &err,
            "apply_migration",
            "approval_token_required",
            "approval_token is required",
        );

        let err = validate_migration_apply_state_and_token("APPROVED", "   ", "stored-token")
            .expect_err("whitespace-only approval_token must be rejected");
        assert_policy_detail(
            &err,
            "apply_migration",
            "approval_token_required",
            "approval_token is required",
        );
    }

    #[test]
    fn apply_migration_validation_rejects_wrong_token() {
        let err =
            validate_migration_apply_state_and_token("APPROVED", "wrong-token", "stored-token")
                .expect_err("mismatched approval_token must be rejected");
        assert_policy_detail(
            &err,
            "apply_migration",
            "approval_token_mismatch",
            "approval_token is missing or does not match the approved token",
        );

        // A run whose stored token was never set must also fail closed.
        let err = validate_migration_apply_state_and_token("APPROVED", "provided-token", "")
            .expect_err("missing stored token must be rejected");
        assert_policy_detail(
            &err,
            "apply_migration",
            "approval_token_mismatch",
            "approval_token is missing or does not match the approved token",
        );
    }

    #[test]
    fn apply_migration_validation_rejects_non_approved_states() {
        for state in [
            "DRY_RUN",
            "PREFLIGHT",
            "COMPLETED",
            "ERROR",
            "DEAD_LETTER",
            "",
        ] {
            let err =
                validate_migration_apply_state_and_token(state, "stored-token", "stored-token")
                    .expect_err("non-approved migration state must be rejected");
            assert_policy_detail(
                &err,
                "apply_migration",
                "migration_run_not_approved",
                "migration run must be approved before apply and not be terminal",
            );
        }
    }

    #[test]
    fn catalog_admin_failed_preconditions_carry_typed_detail() {
        assert_policy_detail(
            &migration_approve_not_preflight_status(),
            "approve_migration_plan",
            "migration_run_not_preflight",
            "migration run not found, not in PREFLIGHT, or already approved",
        );
        assert_schema_detail(
            &migration_apply_preflight_status(&["operation 7 has no executable SQL".to_string()]),
            "apply_migration",
            "migration_apply_preflight_failed",
            "apply_migration preflight failed: operation 7 has no executable SQL",
        );
        assert_policy_detail(
            &migration_apply_state_changed_status(),
            "apply_migration",
            "migration_approval_state_changed",
            "migration run approval state changed before apply",
        );
        assert_policy_detail(
            &migration_apply_phase_refused_status("phase Apply refused by capability/ledger state"),
            "apply_migration",
            "migration_phase_refused",
            "phase Apply refused by capability/ledger state",
        );
        assert_schema_detail(
            &dlq_missing_topic_status(),
            "replay_dlq_event",
            "dlq_event_missing_topic",
            "DLQ event has no topic and cannot be replayed",
        );
        assert_capability_detail(
            &system_store_unregistered_status(),
            "catalog_admin",
            "system_store",
            "canonical_system_store",
            "no canonical store is registered; saga/audit admin requires a provisioned Postgres / MySQL / SQLite system store (udb_system)",
        );
    }

    #[test]
    fn catalog_admin_activate_not_found_statuses_carry_schema_detail() {
        for (schema_code, message) in [
            (
                "staged_catalog_not_found",
                "no staged catalog found for project",
            ),
            (
                "staged_catalog_version_not_found",
                "staged catalog version not found",
            ),
            (
                "staged_catalog_not_found",
                "catalog not found or not in STAGED status",
            ),
        ] {
            assert_not_found_schema_detail(
                &catalog_admin_not_found_status("activate_catalog", schema_code, message),
                "activate_catalog",
                schema_code,
                message,
            );
        }
    }

    #[test]
    fn catalog_admin_migration_dlq_not_found_statuses_carry_schema_detail() {
        let dlq_id = "11111111-1111-4111-8111-111111111111";
        for (status, operation, schema_code, message) in [
            (
                migration_run_not_found_status("apply_migration"),
                "apply_migration",
                "migration_run_not_found",
                "migration run not found".to_string(),
            ),
            (
                migration_run_not_found_status("get_migration_status"),
                "get_migration_status",
                "migration_run_not_found",
                "migration run not found".to_string(),
            ),
            (
                dlq_event_not_found_status(
                    "get_dlq_event",
                    format!("DLQ event {dlq_id} not found"),
                ),
                "get_dlq_event",
                "dlq_event_not_found",
                format!("DLQ event {dlq_id} not found"),
            ),
            (
                dlq_event_not_found_or_not_replayable_status(),
                "replay_dlq_event",
                "dlq_event_not_found_or_not_replayable",
                "DLQ event not found or not replayable".to_string(),
            ),
            (
                dlq_event_not_found_status(
                    "update_dlq_status",
                    format!("DLQ event {dlq_id} not found"),
                ),
                "update_dlq_status",
                "dlq_event_not_found",
                format!("DLQ event {dlq_id} not found"),
            ),
        ] {
            assert_not_found_schema_detail(&status, operation, schema_code, &message);
        }
    }

    #[test]
    fn catalog_admin_internal_status_carries_typed_detail() {
        assert_internal_detail(
            &catalog_admin_internal_status(
                "activate_catalog_lookup",
                "activate_catalog lookup failed: broken",
            ),
            "activate_catalog_lookup",
            "activate_catalog lookup failed: broken",
        );
        assert_internal_detail(
            &catalog_admin_internal_status(
                "replay_dlq_enqueue",
                "DLQ replay enqueue failed: broken",
            ),
            "replay_dlq_enqueue",
            "DLQ replay enqueue failed: broken",
        );
    }

    #[test]
    fn catalog_admin_policy_delete_not_found_carries_policy_detail() {
        assert_policy_detail_with_code(
            &catalog_admin_policy_not_found_status(
                "delete_policy",
                "policy_not_found",
                "policy 42 not found",
            ),
            tonic::Code::NotFound,
            "delete_policy",
            "policy_not_found",
            "policy 42 not found",
        );
    }

    #[test]
    fn apply_migration_validation_accepts_resumable_states_with_matching_token() {
        for state in ["APPROVED", "APPLYING", "VERIFYING"] {
            validate_migration_apply_state_and_token(state, "stored-token", "stored-token")
                .unwrap_or_else(|err| {
                    panic!("state {state:?} with matching token must pass: {err}")
                });
        }
    }

    #[test]
    fn create_table_payload_contains_executable_bootstrap_ddl() {
        let mut table = crate::generation::ManifestTable {
            schema: "public".to_string(),
            table: "widgets".to_string(),
            checksum_sha256: "table-sha".to_string(),
            columns: vec![crate::generation::ManifestColumn {
                field_name: "id".to_string(),
                column_name: "id".to_string(),
                proto_type: "string".to_string(),
                sql_type: "TEXT".to_string(),
                not_null: true,
                ..Default::default()
            }],
            primary_key: vec!["id".to_string()],
            ..Default::default()
        };
        table.table_security.tenant_isolation_mode = "none".to_string();

        let payload = postgres_create_table_payload(&table, "manifest-sha");
        let content = payload
            .get("content")
            .and_then(|value| value.as_str())
            .unwrap_or_default();

        assert!(!content.trim().is_empty());
        assert!(migration_payload_has_executable_sql(content));
        assert!(content.contains("CREATE TABLE IF NOT EXISTS"));
        assert!(content.contains("\"public\".\"widgets\""));
        assert!(content.contains("PRIMARY KEY"));
    }
}

#[cfg(test)]
mod catalog_incompatibility_message_tests {
    use super::*;
    use crate::generation::manifest::{ManifestColumn, ManifestIndex, ManifestTable};

    fn manifest(indexes: &[&str]) -> CatalogManifest {
        CatalogManifest {
            checksum_sha256: indexes.join(","),
            tables: vec![ManifestTable {
                // The diff skips a table whose checksum is unchanged.
                checksum_sha256: format!("lessons:{}", indexes.join(",")),
                schema: "edu".to_string(),
                table: "lessons".to_string(),
                columns: vec![ManifestColumn {
                    column_name: "title".to_string(),
                    field_name: "title".to_string(),
                    sql_type: "TEXT".to_string(),
                    ..ManifestColumn::default()
                }],
                indexes: indexes
                    .iter()
                    .map(|name| ManifestIndex {
                        name: (*name).to_string(),
                        columns: vec!["title".to_string()],
                        where_clause: format!("title <> '{name}'"),
                        ..ManifestIndex::default()
                    })
                    .collect(),
                ..ManifestTable::default()
            }],
            ..CatalogManifest::default()
        }
    }

    /// One UDB built-in table with row-level security and its policies, as the
    /// running UDB embeds it, plus an ACTIVE catalog recorded by an older UDB
    /// that still carried one more (since removed) index on it.
    fn native_pair() -> (CatalogManifest, CatalogManifest) {
        let table = crate::runtime::native_catalog::native_manifest()
            .tables
            .iter()
            .find(|table| table.enable_rls && !table.rls_policies.is_empty())
            .expect("a built-in table with row-level security")
            .clone();
        let current = CatalogManifest {
            checksum_sha256: "current".to_string(),
            tables: vec![table.clone()],
            ..CatalogManifest::default()
        };
        let mut old_table = table;
        old_table.checksum_sha256 = format!("{}-old", old_table.checksum_sha256);
        old_table.indexes.push(ManifestIndex {
            name: "idx_built_in_retired".to_string(),
            columns: vec![old_table.columns[0].column_name.clone()],
            ..ManifestIndex::default()
        });
        let old = CatalogManifest {
            checksum_sha256: "old".to_string(),
            tables: vec![old_table],
            ..CatalogManifest::default()
        };
        (old, current)
    }

    fn evidence(
        active: &CatalogManifest,
        candidate: &CatalogManifest,
        live: Option<&CatalogManifest>,
    ) -> Result<String, tonic::Status> {
        catalog_compatibility_evidence(
            "stage_catalog",
            "backward",
            "1.2.0",
            "active-integrity",
            Some(active),
            "1.3.0",
            "candidate-integrity",
            candidate,
            live,
        )
    }

    /// Catalogs stored by earlier releases carry the proto root in their source
    /// paths: no operation, and still the same catalog at `exact`.
    #[test]
    fn a_source_path_alone_is_neither_a_change_nor_an_exact_mismatch() {
        let mut stored = crate::runtime::native_catalog::native_manifest().clone();
        for table in &mut stored.tables {
            table.source_file = format!("proto/{}", table.source_file);
        }
        let fresh = crate::runtime::native_catalog::native_manifest();
        assert_eq!(
            crate::generation::manifest::catalog_checksum_sha256(&stored).expect("checksum"),
            fresh.checksum_sha256
        );
        assert!(crate::migration::diff::diff_manifests(Some(&stored), fresh).is_empty());
        let exact = |to: &CatalogManifest| {
            catalog_compatibility_evidence(
                "stage_catalog",
                "exact",
                "1.0.0",
                "stored-integrity",
                Some(&stored),
                "1.0.0",
                "fresh-integrity",
                to,
                None,
            )
        };
        exact(fresh).expect("only the source paths differ");
        let mut changed = fresh.clone();
        changed.tables[0].comment.push_str(" changed");
        exact(&changed).expect_err("a real difference is not exact");
    }

    #[test]
    fn operation_counts_and_actions_describe_the_diff() {
        let changes = crate::migration::diff::diff_manifests(
            Some(&manifest(&["idx_a"])),
            &manifest(&["idx_b"]),
        );
        let actions: Vec<_> = changes
            .iter()
            .map(|change| change_action(&change.kind))
            .collect();
        assert!(actions.contains(&"add"), "{changes:?}");
        assert!(actions.contains(&"drop"), "{changes:?}");
        let counts = catalog_operation_counts(&changes);
        let count = |key: &str| counts[key].as_u64().expect("a count") as usize;
        assert_eq!(count("total") + count("hint_warnings"), changes.len());
        assert_eq!(
            count("add") + count("drop") + count("alter"),
            count("total")
        );
        assert_eq!(
            count("safe_auto") + count("requires_review") + count("blocked"),
            count("total")
        );
        use crate::migration::diff::ChangeKind;
        assert_eq!(change_action(&ChangeKind::DropNotNull), "alter");
        assert_eq!(change_action(&ChangeKind::ChangeColumnType), "alter");
        assert_eq!(change_action(&ChangeKind::HintWarning), "warning");
        let line = catalog_operation_json(&changes[0]);
        assert_eq!(line["schema"], "edu");
        assert_eq!(line["table"], "lessons");
    }

    #[test]
    fn a_rollback_is_allowed_when_the_active_catalog_only_added_to_the_target() {
        let (_, earlier) = native_pair();
        let mut added = earlier.tables[0].clone();
        added.table = "added_later".to_string();
        added.message_name = "AddedLater".to_string();
        let mut later = earlier.clone();
        later.checksum_sha256 = "later".to_string();
        later.tables.push(added);
        let rollback = |level: &str, active: &CatalogManifest, target: &CatalogManifest| {
            require_rollback_compatible(
                "rollback_catalog",
                level,
                "1.3.0",
                "active-integrity",
                Some(active),
                "1.2.0",
                "target-integrity",
                target,
                None,
            )
        };
        rollback("backward", &later, &earlier).expect("only a table was added since");
        // `exact` still means the same catalog.
        rollback("exact", &later, &earlier).expect_err("not the same catalog");
        // Activation is judged as before: leaving the table out is refused.
        evidence(&later, &earlier, None).expect_err("an activation may not drop it");
    }

    #[test]
    fn a_built_in_change_the_broker_already_applied_is_adopted() {
        let (active, current) = native_pair();
        // The live ledger already has the removal and the candidate agrees.
        let adopted = evidence(&active, &current, Some(&current)).expect("adopted");
        // Adoption changes the evidence, so a later recheck must adopt the same set.
        let plain = catalog_request_fingerprint(&[
            b"CATALOG_COMPATIBILITY_V1",
            b"backward",
            b"1.2.0",
            b"active-integrity",
            b"1.3.0",
            b"candidate-integrity",
        ]);
        assert_ne!(adopted, plain);
        // Without the live schema nothing is adopted: refused as before.
        let refused = evidence(&active, &current, None).expect_err("no live schema");
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        // The live database does not have the removal yet: refused.
        let refused = evidence(&active, &current, Some(&active)).expect_err("not applied");
        assert!(
            refused.message().contains("idx_built_in_retired"),
            "{}",
            refused.message()
        );
    }

    #[test]
    fn a_policy_the_running_udb_no_longer_declares_for_its_own_table_needs_no_review() {
        let (_, current) = native_pair();
        let mut active = current.clone();
        active.checksum_sha256 = "active".to_string();
        let table = &mut active.tables[0];
        table.checksum_sha256.push_str("-active");
        let mut retired = table.rls_policies[0].clone();
        retired.name = "table_security_isolation_retired".to_string();
        table.rls_policies.push(retired);
        evidence(&active, &current, None).expect("the built-in policies replace the older ones");
        let mut open = current.clone();
        open.checksum_sha256 = "open".to_string();
        open.tables[0].checksum_sha256 = "open".to_string();
        open.tables[0].rls_policies.clear();
        evidence(&active, &open, None).expect_err("isolation is never dropped without review");
    }

    #[test]
    fn the_same_change_on_a_user_table_is_never_adopted() {
        let (mut active, mut current) = native_pair();
        for manifest in [&mut active, &mut current] {
            manifest.tables[0].proto_package = "acme.clinic.v1".to_string();
        }
        let refused = evidence(&active, &current, Some(&current)).expect_err("user table");
        assert!(
            refused
                .message()
                .contains("is behind the live database schema by 1 op(s)"),
            "{}",
            refused.message()
        );
    }

    #[test]
    fn adoption_never_leaves_a_built_in_table_without_isolation() {
        let (active, mut current) = native_pair();
        current.tables[0].rls_policies.clear();
        current.tables[0].checksum_sha256 = "no-policies".to_string();
        let refused = evidence(&active, &current, Some(&current)).expect_err("isolation");
        assert!(
            refused
                .message()
                .contains("refuses to adopt a built-in change that removes tenant isolation"),
            "{}",
            refused.message()
        );
    }

    #[test]
    fn a_stale_active_catalog_is_told_apart_from_the_candidates_own_changes() {
        // ACTIVE has idx_a and idx_b. The live database already dropped idx_a
        // (the ACTIVE catalog is behind it); the candidate also drops idx_b.
        let active = manifest(&["idx_a", "idx_b"]);
        let live = manifest(&["idx_b"]);
        let candidate = manifest(&[]);
        let status = catalog_incompatible_status(
            "stage_catalog",
            &CatalogIncompatibility {
                level: "backward",
                project_id: "billing",
                from_version: "1.2.0",
                from_integrity: "0123456789abcdef0123",
                from_manifest: Some(&active),
                to_version: "1.3.0",
                to_manifest: &candidate,
                live_manifest: Some(&live),
            },
        );
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let message = status.message();
        assert!(
            message.contains("is behind the live database schema by 1 op(s)"),
            "{message}"
        );
        assert!(message.contains("idx_a"), "{message}");
        assert!(
            message.contains("the candidate's own changes: 1 op(s)"),
            "{message}"
        );
        assert!(message.contains("idx_b"), "{message}");
        assert!(
            message.contains("udb catalog transition status --project billing"),
            "{message}"
        );
        assert!(
            message.contains("`udb schema change --project billing`"),
            "{message}"
        );
        assert!(message.contains("version 1.2.0"), "{message}");

        // Without the live schema the refusal still lists the ops and says what
        // a stale ACTIVE catalog would look like.
        let status = catalog_incompatible_status(
            "stage_catalog",
            &CatalogIncompatibility {
                level: "backward",
                project_id: "",
                from_version: "1.2.0",
                from_integrity: "0123",
                from_manifest: Some(&active),
                to_version: "1.3.0",
                to_manifest: &candidate,
                live_manifest: None,
            },
        );
        let message = status.message();
        assert!(
            message.contains("Changes from the ACTIVE catalog: 2 op(s)"),
            "{message}"
        );
        assert!(message.contains("ACTIVE catalog is stale"), "{message}");
        assert!(!message.contains("udb schema change"), "{message}");
        assert!(message.contains("--project <project>"), "{message}");
    }
}
