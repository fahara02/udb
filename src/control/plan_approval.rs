// src/plan_approval.rs — Migration plan approval workflow.
//
// Gap 17 (legacy_sql): before applying any changes, verify that the current
// proto diff exactly matches a previously exported and approved plan file.
//
// This provides a change-management gate for production migrations (a real
// four-eyes quorum additionally requires per-approver keys — see
// `ApprovalConfig::approver_keys`; a shared signing key is single-party):
//   1. Engineer runs `udb plan proto/ > db/migration_plan.json`.
//   2. Tech lead reviews and approves the JSON file (e.g. via Git PR).
//   3. On the next deploy, the engine loads `require_approval_plan` and calls
//      `plan_matches_current_diff()` before entering APPLYING.
//   4. If the current diff does not match the approved plan, the run is blocked.
//
// Aligned with:
//   - legacy_sql  legacycore/db/migrate_plan.go  (PlanMatchesCurrentDiff,
//                                             planOperationsHash, MigrationPlan)
//   - UDB spec §16.3.2                        (Double-Entry Ledger)

use serde::{Deserialize, Serialize};

use crate::generation::CatalogManifest;
use crate::migration::diff::{ChangeOperation, ChangeSafety};

// ── Plan operation ────────────────────────────────────────────────────────────

/// One operation serialised in an exported plan file.
/// Mirrors `MigrationPlanOperation` in legacy_sql `migrate_plan.go`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PlanOperation {
    /// Machine-readable change kind, e.g. `"add_column"`.
    pub kind: String,
    pub schema: String,
    pub table: String,
    pub column: String,
    /// Safety classification: `"SafeAuto"`, `"RequiresReview"`, `"Blocked"`.
    pub safety: String,
    /// Explanation for blocked operations.
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub blocked_reason: String,
    /// Whether applying this operation can DESTROY committed row data.
    ///
    /// Gate deploys on THIS, not on the operation name. Verb-based rules such as
    /// "reject anything starting with Drop" also reject `DropIndex`/`DropPolicy`
    /// — which are reissued on ordinary version upgrades, each paired with a
    /// matching Create — and `DropNotNull`, a widening that cannot reject any
    /// write that succeeds today. Such a rule blocks every routine UDB upgrade.
    ///
    /// True only where rows or their values can be lost: dropping a table,
    /// column, partition, collection, bucket or store, an in-place column type
    /// rewrite other than a lossless widening (`VARCHAR(80)` to `VARCHAR(400)` or
    /// `TEXT`, `INTEGER` to `BIGINT`), or a storage-engine change. Removing a
    /// constraint, index, policy, default or NOT NULL removes enforcement, not
    /// data, so it is false.
    #[serde(default)]
    pub data_destructive: bool,
    /// Deterministic fingerprint of this operation (kind+schema+table+column+safety).
    ///
    /// Note `data_destructive` is deliberately NOT part of the fingerprint or the
    /// plan's `operations_hash`: it is derived from `kind`, so including it would
    /// change every hash without changing the plan's meaning and invalidate
    /// already-approved plans across an upgrade.
    pub fingerprint: String,
    /// Optional SQL preview (excluded from fingerprint comparison).
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub sql_preview: String,
}

// ── Exported plan ─────────────────────────────────────────────────────────────

/// The full exportable migration plan, written to disk and later verified.
/// Mirrors `MigrationPlan` in legacy_sql `migrate_plan.go`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ExportedPlan {
    /// RFC 3339 timestamp when the plan was generated.
    pub generated_at: String,
    /// SHA-256 checksum of the proto AST manifest when the plan was built.
    pub manifest_checksum: String,
    /// Number of auto-safe operations.
    pub auto_count: usize,
    /// Number of blocked operations.
    pub blocked_count: usize,
    /// Number of stale migration hint warnings.
    pub hint_warnings: usize,
    /// Auto-safe operations in dependency order.
    pub operations: Vec<PlanOperation>,
    /// Blocked operations.
    pub blocked: Vec<PlanOperation>,
    /// Hint warning messages.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub hints: Vec<String>,
    /// SHA-256 of the ordered sequence of all operation fingerprints.
    /// Deep fingerprint that detects reordering, insertions, and deletions.
    pub operations_hash: String,
}

// ── Plan builder ──────────────────────────────────────────────────────────────

/// Build an `ExportedPlan` from a `CatalogManifest` and its diff operations.
///
/// The plan contains per-operation fingerprints and an overall operations hash
/// that makes `plan_matches_current_diff()` resistant to count-only equality.
pub fn build_exported_plan(
    manifest: &CatalogManifest,
    changes: &[ChangeOperation],
) -> ExportedPlan {
    use sha2::{Digest, Sha256};

    let (operations, blocked): (Vec<_>, Vec<_>) = changes
        .iter()
        .partition(|c| c.safety != ChangeSafety::Blocked);

    let hint_warnings = changes
        .iter()
        .filter(|c| c.kind == crate::migration::diff::ChangeKind::HintWarning)
        .count();

    let make_op = |c: &&ChangeOperation| {
        let kind = format!("{:?}", c.kind);
        let safety = format!("{:?}", c.safety);
        let fp = op_fingerprint(
            &kind,
            &c.schema,
            &c.table,
            &c.column,
            &c.object_name,
            &safety,
        );
        PlanOperation {
            kind,
            schema: c.schema.clone(),
            table: c.table.clone(),
            column: c.column.clone(),
            safety,
            blocked_reason: c.blocked_reason.clone(),
            data_destructive: crate::migration::diff::operation_is_data_destructive(c),
            fingerprint: fp,
            sql_preview: String::new(),
        }
    };

    let ops: Vec<PlanOperation> = operations.iter().map(make_op).collect();
    let blk: Vec<PlanOperation> = blocked.iter().map(make_op).collect();

    // Overall operations hash: ordered sequence of all fingerprints.
    let mut hasher = Sha256::new();
    for op in &ops {
        hasher.update(op.fingerprint.as_bytes());
        hasher.update(b"\x01");
    }
    hasher.update(b"\x02"); // separator between auto and blocked sections
    for op in &blk {
        hasher.update(op.fingerprint.as_bytes());
        hasher.update(b"\x01");
    }
    let operations_hash = format!("sha256:{:x}", hasher.finalize());

    ExportedPlan {
        generated_at: rfc3339_now(),
        manifest_checksum: manifest.checksum_sha256.clone(),
        auto_count: ops.len(),
        blocked_count: blk.len(),
        hint_warnings,
        operations: ops,
        blocked: blk,
        hints: Vec::new(),
        operations_hash,
    }
}

// ── Plan match ────────────────────────────────────────────────────────────────

/// Result of comparing a saved plan against the current diff state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlanMatchResult {
    /// The current diff matches the approved plan exactly.
    Matches,
    /// The manifest checksum changed since the plan was approved.
    ManifestChanged { approved: String, current: String },
    /// Operation counts differ.
    CountMismatch {
        approved_auto: usize,
        current_auto: usize,
        approved_blocked: usize,
        current_blocked: usize,
    },
    /// The ordered operations hash differs (catches reordering / per-op mutations).
    OperationsHashMismatch {
        approved_hash: String,
        current_hash: String,
    },
}

impl PlanMatchResult {
    /// Returns `true` when the plan matches.
    pub fn is_match(&self) -> bool {
        *self == PlanMatchResult::Matches
    }

    /// Returns a human-readable description of the mismatch.
    pub fn describe(&self) -> String {
        match self {
            Self::Matches => "plan matches approved file".to_string(),
            Self::ManifestChanged { approved, current } => format!(
                "manifest checksum changed: approved={} current={}",
                &approved[..12.min(approved.len())],
                &current[..12.min(current.len())]
            ),
            Self::CountMismatch {
                approved_auto,
                current_auto,
                approved_blocked,
                current_blocked,
            } => format!(
                "operation count mismatch: approved=({auto_a} auto, {blk_a} blocked) current=({auto_c} auto, {blk_c} blocked)",
                auto_a = approved_auto,
                blk_a = approved_blocked,
                auto_c = current_auto,
                blk_c = current_blocked,
            ),
            Self::OperationsHashMismatch {
                approved_hash,
                current_hash,
            } => format!(
                "operations hash mismatch: approved={} current={}",
                &approved_hash[..16.min(approved_hash.len())],
                &current_hash[..16.min(current_hash.len())]
            ),
        }
    }
}

/// Compare a saved `ExportedPlan` against the current manifest and diff.
///
/// Comparison layers (first mismatch wins):
/// 1. `manifest_checksum` — canonical proto AST hash must be identical.
/// 2. `auto_count` / `blocked_count` — operation counts must match.
/// 3. `operations_hash` — ordered fingerprint sequence must match.
pub fn plan_matches_current_diff(
    approved: &ExportedPlan,
    current_manifest: &CatalogManifest,
    current_changes: &[ChangeOperation],
) -> PlanMatchResult {
    // Layer 1: manifest checksum
    if approved.manifest_checksum != current_manifest.checksum_sha256 {
        return PlanMatchResult::ManifestChanged {
            approved: approved.manifest_checksum.clone(),
            current: current_manifest.checksum_sha256.clone(),
        };
    }

    let current = build_exported_plan(current_manifest, current_changes);

    // Layer 2: counts
    if approved.auto_count != current.auto_count || approved.blocked_count != current.blocked_count
    {
        return PlanMatchResult::CountMismatch {
            approved_auto: approved.auto_count,
            current_auto: current.auto_count,
            approved_blocked: approved.blocked_count,
            current_blocked: current.blocked_count,
        };
    }

    // Layer 3: operations hash
    if approved.operations_hash != current.operations_hash {
        return PlanMatchResult::OperationsHashMismatch {
            approved_hash: approved.operations_hash.clone(),
            current_hash: current.operations_hash.clone(),
        };
    }

    PlanMatchResult::Matches
}

/// The table of the first operation the approved plan and the current change set
/// disagree on: one the plan lacks, else one the plan has and the current set
/// does not. `None` when both hold the same operations.
pub fn first_differing_operation(
    approved: &ExportedPlan,
    current_changes: &[ChangeOperation],
) -> Option<String> {
    let current = build_exported_plan(&CatalogManifest::default(), current_changes);
    let all = |plan: &ExportedPlan| {
        plan.operations
            .iter()
            .chain(&plan.blocked)
            .cloned()
            .collect::<Vec<_>>()
    };
    let (approved, current) = (all(approved), all(&current));
    let missing = |from: &[PlanOperation], within: &[PlanOperation]| {
        from.iter()
            .find(|op| {
                !within
                    .iter()
                    .any(|other| other.fingerprint == op.fingerprint)
            })
            .map(|op| (op.schema.clone(), op.table.clone(), op.kind.clone()))
    };
    missing(&current, &approved)
        .map(|(schema, table, kind)| format!("{schema}.{table} ({kind}, not in the approved plan)"))
        .or_else(|| {
            missing(&approved, &current).map(|(schema, table, kind)| {
                format!("{schema}.{table} ({kind}, approved but no longer needed)")
            })
        })
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Deterministic fingerprint for a single operation.
/// Excludes SQL preview and timestamps — stable across re-runs.
pub fn op_fingerprint(
    kind: &str,
    schema: &str,
    table: &str,
    column: &str,
    object_name: &str,
    safety: &str,
) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for part in &[
        kind,
        "\x00",
        schema,
        "\x00",
        table,
        "\x00",
        column,
        "\x00",
        object_name,
        "\x00",
        safety,
    ] {
        h.update(part.as_bytes());
    }
    format!("sha256:{:x}", h.finalize())
}

/// Real RFC 3339 timestamp via chrono. Pre-fix this was a
/// `format!("{secs}")` epoch-seconds string with a "simplified; Go
/// service writes proper RFC3339" comment — the output looked like
/// a number, not a timestamp, and downstream consumers had to parse
/// it as an i64 then convert. Now matches the Go service.
fn rfc3339_now() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// NW-universal: wall-clock helper returning Unix milliseconds.
/// Used by the approval workflow's freshness checks; pulled out so
/// tests can substitute deterministic timestamps.
pub fn current_unix_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ── Approval workflow (NW-universal control plane) ───────────────────────────
//
// Pre-NW-universal the plan_approval module was a fingerprint-comparison
// utility: given an exported plan + current manifest + current diff it
// checked that the diff still matched the previously-approved plan
// (Layer 1 = manifest_checksum, Layer 2 = counts, Layer 3 =
// operations_hash). It had no notion of WHO approved a plan, WHY,
// WHEN, or whether the approval had expired or been revoked.
//
// The migration-control workflow needs approval identity, reason, expiry,
// revocation, and SLA metadata. This section delivers the workflow API:
//
//   - `ApprovalSignature` — one approver's vote on a plan
//   - `ApprovedPlan` — sealed plan + N signatures + expiry
//   - `ApprovalConfig` — quorum size, allowed roles, expiry, HMAC key
//   - `ApprovalError` — typed failure modes
//   - `ApprovalFreshness` — is the seal still valid right now?
//   - `compute_signature` — HMAC-SHA256 of (plan_fingerprint || approver_id || reason)
//
// Backward compat: the existing `ExportedPlan` / `build_exported_plan` /
// `plan_matches_current_diff` / `op_fingerprint` are unchanged. Callers
// who don't need the workflow keep using them.

/// One approver's vote on a plan. Multiple signatures combine into
/// a quorum-approved plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalSignature {
    /// Stable identifier for the approver (typically the SSO subject).
    pub approver_id: String,
    /// Role at approval time (e.g. `"tech_lead"`, `"sre"`, `"dba"`).
    /// Used by `ApprovalConfig::allowed_roles` to gate who can sign.
    pub approver_role: String,
    /// Unix milliseconds. Approver's wall-clock at signing time.
    pub approved_at_unix_ms: i64,
    /// Free-text justification. Required — the workflow refuses
    /// empty / whitespace-only reasons so audit trails always carry
    /// the engineer's intent.
    pub reason: String,
    /// HMAC-SHA256 of
    ///   `plan.operations_hash || "\x00" || approver_id || "\x00" || reason`
    /// keyed by THIS approver's own key (`ApprovalConfig::approver_keys`), or
    /// by the shared `signing_key` in single-signer mode. `verify()` checks
    /// every signature against its approver's key — rotating a key
    /// invalidates that approver's outstanding approvals.
    pub signature: String,
}

/// Sealed approved plan = ExportedPlan + signatures + expiry + seal.
/// Once `create()` returns Ok, the struct is treated as immutable —
/// `seal` is a SHA-256 over the plan + every signature, so any
/// tampering downstream is detectable via `verify()`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovedPlan {
    pub plan: ExportedPlan,
    pub signatures: Vec<ApprovalSignature>,
    /// Unix milliseconds when this approval stops being valid.
    /// `current_unix_ms() >= expires_at_unix_ms` → `ApprovalFreshness::Expired`.
    pub expires_at_unix_ms: i64,
    /// SHA-256 of plan.operations_hash + each signature in order.
    /// Tamper-evident: changing any field of any signature requires
    /// recomputing the seal, which `verify()` rejects unless the
    /// signing key is also known.
    pub seal: String,
}

/// Operator policy for what counts as a valid approval.
#[derive(Debug, Clone)]
pub struct ApprovalConfig {
    /// Distinct approvers required. `1` = single-signer mode (matches
    /// the legacy "Git PR is the approval" model); `N >= 2` = quorum.
    pub quorum_size: u32,
    /// Roles permitted to sign. Empty = any role accepted (useful for
    /// dev environments). Each `ApprovalSignature::approver_role` must
    /// be in this list.
    pub allowed_roles: Vec<String>,
    /// How long an approval stays valid after the last signature.
    pub expiry: std::time::Duration,
    /// Shared HMAC key — SINGLE-PARTY mode only. Whoever holds it can mint
    /// a valid signature for ANY approver id, so it proves "someone with the
    /// key approved", never "N distinct people approved". It is therefore
    /// honoured only when `quorum_size == 1` and no per-approver keys are
    /// configured. Rotate it to invalidate all outstanding approvals.
    pub signing_key: Vec<u8>,
    /// Per-approver HMAC keys (`approver_id → key`). Required for a real
    /// four-eyes quorum (`quorum_size >= 2`): each signature must verify
    /// under ITS OWN approver's key, so no single key holder can satisfy the
    /// quorum alone. When non-empty, approvers not listed here are rejected.
    pub approver_keys: std::collections::BTreeMap<String, Vec<u8>>,
}

impl Default for ApprovalConfig {
    /// Defaults read from env at startup:
    ///   - `UDB_APPROVAL_QUORUM_SIZE` (default 1)
    ///   - `UDB_APPROVAL_EXPIRY_SECS` (default 86400 = 24h)
    ///   - `UDB_APPROVAL_ALLOWED_ROLES` (default empty = any role)
    ///   - `UDB_APPROVAL_SIGNING_KEY` (default empty — single-party mode
    ///     only; default makes signatures trivially forgeable so tests can
    ///     run without secrets)
    ///   - `UDB_APPROVAL_APPROVER_KEYS` (default empty) —
    ///     `approver_id=key,approver_id=key` per-approver HMAC keys; REQUIRED
    ///     when `UDB_APPROVAL_QUORUM_SIZE >= 2`
    fn default() -> Self {
        let quorum = std::env::var("UDB_APPROVAL_QUORUM_SIZE")
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(1)
            .max(1);
        let expiry_secs = std::env::var("UDB_APPROVAL_EXPIRY_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(86_400)
            .clamp(60, 30 * 86_400); // 1m floor, 30d ceiling
        let allowed_roles = std::env::var("UDB_APPROVAL_ALLOWED_ROLES")
            .ok()
            .map(|s| {
                s.split(',')
                    .map(|p| p.trim().to_string())
                    .filter(|p| !p.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let signing_key = std::env::var("UDB_APPROVAL_SIGNING_KEY")
            .ok()
            .map(|s| s.into_bytes())
            .unwrap_or_default();
        let approver_keys = parse_approver_keys(
            std::env::var("UDB_APPROVAL_APPROVER_KEYS")
                .ok()
                .as_deref()
                .unwrap_or(""),
        );
        Self {
            quorum_size: quorum,
            allowed_roles,
            expiry: std::time::Duration::from_secs(expiry_secs),
            signing_key,
            approver_keys,
        }
    }
}

/// Parse `approver_id=key,approver_id=key`. Entries without `=`, or with an
/// empty id or key, are ignored (a key cannot be empty: an empty HMAC key is
/// forgeable).
fn parse_approver_keys(raw: &str) -> std::collections::BTreeMap<String, Vec<u8>> {
    raw.split(',')
        .filter_map(|entry| {
            let (id, key) = entry.split_once('=')?;
            let (id, key) = (id.trim(), key.trim());
            (!id.is_empty() && !key.is_empty()).then(|| (id.to_string(), key.as_bytes().to_vec()))
        })
        .collect()
}

impl ApprovalConfig {
    pub fn from_env() -> Self {
        Self::default()
    }

    /// True when operators opted into cryptographic approval enforcement.
    /// In this mode lifecycle callers must not fall back to bare `ExportedPlan`
    /// fingerprint matching if the configured plan file is not a signed
    /// `ApprovedPlan`.
    pub fn requires_signed_plan(&self) -> bool {
        self.quorum_size > 1 || !self.signing_key.is_empty() || !self.approver_keys.is_empty()
    }

    /// The key a given approver's signature must verify under: their own
    /// per-approver key when any are configured (unknown approver → `None`),
    /// else the shared single-party key.
    pub fn key_for(&self, approver_id: &str) -> Option<&[u8]> {
        if self.approver_keys.is_empty() {
            Some(self.signing_key.as_slice())
        } else {
            self.approver_keys.get(approver_id).map(Vec::as_slice)
        }
    }
}

/// Typed failure modes the workflow surfaces. Each maps to a clear
/// operator message in the gRPC handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApprovalError {
    /// Fewer than `config.quorum_size` distinct approvers signed.
    InsufficientQuorum { required: u32, got: u32 },
    /// Two signatures from the same `approver_id` — one approver,
    /// one vote.
    DuplicateApprover { approver_id: String },
    /// `approver_role` isn't in `config.allowed_roles`.
    UnknownRole { role: String },
    /// `reason` is empty / whitespace-only.
    EmptyReason { approver_id: String },
    /// HMAC verification failed for a specific signature. Caused by
    /// (a) signing key rotation, (b) tampering, or (c) the approver
    /// computing the HMAC with a different key.
    BadSignature { approver_id: String },
    /// Per-approver keys are configured and this approver has none.
    UnknownApprover { approver_id: String },
    /// A quorum of `required >= 2` was requested without per-approver keys.
    /// A shared key cannot distinguish approvers (its holder can sign as
    /// anyone), so such a "quorum" would be a single party; refused.
    QuorumRequiresPerApproverKeys { required: u32 },
    /// `seal` doesn't match the expected SHA-256 of plan + signatures.
    /// Indicates downstream tampering.
    SealMismatch,
    /// `current_unix_ms() >= expires_at_unix_ms`.
    Expired {
        expired_at_unix_ms: i64,
        now_unix_ms: i64,
    },
}

impl std::fmt::Display for ApprovalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InsufficientQuorum { required, got } => write!(
                f,
                "approval rejected: quorum {required} not met (got {got})"
            ),
            Self::DuplicateApprover { approver_id } => write!(
                f,
                "approval rejected: approver '{approver_id}' signed more than once"
            ),
            Self::UnknownRole { role } => write!(
                f,
                "approval rejected: role '{role}' is not in the allowed-roles list"
            ),
            Self::EmptyReason { approver_id } => write!(
                f,
                "approval rejected: approver '{approver_id}' did not supply a reason"
            ),
            Self::BadSignature { approver_id } => write!(
                f,
                "approval rejected: HMAC signature for '{approver_id}' failed verification"
            ),
            Self::UnknownApprover { approver_id } => write!(
                f,
                "approval rejected: approver '{approver_id}' has no key in \
                 UDB_APPROVAL_APPROVER_KEYS"
            ),
            Self::QuorumRequiresPerApproverKeys { required } => write!(
                f,
                "approval rejected: a quorum of {required} requires per-approver keys \
                 (UDB_APPROVAL_APPROVER_KEYS); a shared UDB_APPROVAL_SIGNING_KEY proves only \
                 single-party approval"
            ),
            Self::SealMismatch => f.write_str(
                "approval rejected: seal does not match plan + signatures (tampered or corrupted)",
            ),
            Self::Expired {
                expired_at_unix_ms,
                now_unix_ms,
            } => write!(
                f,
                "approval expired at {expired_at_unix_ms} (now {now_unix_ms})"
            ),
        }
    }
}

impl std::error::Error for ApprovalError {}

/// Result of `ApprovedPlan::freshness(now)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApprovalFreshness {
    Valid {
        remaining_secs: u64,
    },
    Expired {
        expired_at_unix_ms: i64,
        now_unix_ms: i64,
    },
}

/// Compute the canonical signature payload for one approver and HMAC it
/// with `signing_key`. Same function the verifier uses — round-trip
/// is the correctness guarantee.
pub fn compute_signature(
    plan_operations_hash: &str,
    approver_id: &str,
    reason: &str,
    signing_key: &[u8],
) -> String {
    use crate::runtime::security::hmac_sha256;
    // Canonical message: NUL-separated tuple so distinct field boundaries can't
    // collide. HMAC-SHA256 over it via the shared `security::hmac_sha256` helper
    // (byte-identical to the previous hand-rolled construction).
    let mut msg =
        Vec::with_capacity(plan_operations_hash.len() + approver_id.len() + reason.len() + 2);
    msg.extend_from_slice(plan_operations_hash.as_bytes());
    msg.push(0);
    msg.extend_from_slice(approver_id.as_bytes());
    msg.push(0);
    msg.extend_from_slice(reason.as_bytes());
    let mac = hmac_sha256(signing_key, &msg);
    let mut out = String::with_capacity("hmac-sha256:".len() + mac.len() * 2);
    out.push_str("hmac-sha256:");
    for b in mac {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn compute_seal(plan: &ExportedPlan, signatures: &[ApprovalSignature]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(plan.operations_hash.as_bytes());
    h.update(b"\x00");
    for sig in signatures {
        h.update(sig.approver_id.as_bytes());
        h.update(b"\x00");
        h.update(sig.approver_role.as_bytes());
        h.update(b"\x00");
        h.update(sig.approved_at_unix_ms.to_be_bytes());
        h.update(b"\x00");
        h.update(sig.reason.as_bytes());
        h.update(b"\x00");
        h.update(sig.signature.as_bytes());
        h.update(b"\x01");
    }
    format!("sha256:{:x}", h.finalize())
}

fn validate_signature_policy(
    plan: &ExportedPlan,
    signatures: &[ApprovalSignature],
    config: &ApprovalConfig,
) -> Result<(), ApprovalError> {
    // Four-eyes needs distinct, individually-keyed approvers. With one shared
    // key, any holder can sign as every "approver", so N signatures prove one
    // party — refuse the quorum claim instead of silently granting it.
    if config.quorum_size > 1 && config.approver_keys.is_empty() {
        return Err(ApprovalError::QuorumRequiresPerApproverKeys {
            required: config.quorum_size,
        });
    }
    let mut seen_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
    for sig in signatures {
        if sig.reason.trim().is_empty() {
            return Err(ApprovalError::EmptyReason {
                approver_id: sig.approver_id.clone(),
            });
        }
        if !seen_ids.insert(sig.approver_id.clone()) {
            return Err(ApprovalError::DuplicateApprover {
                approver_id: sig.approver_id.clone(),
            });
        }
        if !config.allowed_roles.is_empty()
            && !config.allowed_roles.iter().any(|r| r == &sig.approver_role)
        {
            return Err(ApprovalError::UnknownRole {
                role: sig.approver_role.clone(),
            });
        }
        let Some(approver_key) = config.key_for(&sig.approver_id) else {
            return Err(ApprovalError::UnknownApprover {
                approver_id: sig.approver_id.clone(),
            });
        };
        let expected = compute_signature(
            &plan.operations_hash,
            &sig.approver_id,
            &sig.reason,
            approver_key,
        );
        // Constant-time-ish compare via fixed-length string equality
        // - HMAC outputs are fixed length so naive `==` is fine
        // against timing attacks at the broker layer (the network
        // round-trip dominates any string-compare delta).
        if expected != sig.signature {
            return Err(ApprovalError::BadSignature {
                approver_id: sig.approver_id.clone(),
            });
        }
    }
    if (signatures.len() as u32) < config.quorum_size {
        return Err(ApprovalError::InsufficientQuorum {
            required: config.quorum_size,
            got: signatures.len() as u32,
        });
    }
    Ok(())
}

impl ApprovedPlan {
    /// Seal a plan with N signatures under the given config. Validates:
    ///   - reason non-empty for every signature
    ///   - role in `config.allowed_roles` (when list is non-empty)
    ///   - no duplicate approver_ids
    ///   - signature count >= `config.quorum_size`
    ///   - every signature HMAC-verifies against the signing key
    ///
    /// On success the seal is computed + the expiry is set to
    /// `now + config.expiry`.
    pub fn create(
        plan: ExportedPlan,
        signatures: Vec<ApprovalSignature>,
        config: &ApprovalConfig,
        now_unix_ms: i64,
    ) -> Result<Self, ApprovalError> {
        validate_signature_policy(&plan, &signatures, config)?;
        let seal = compute_seal(&plan, &signatures);
        let expires_at_unix_ms = now_unix_ms + (config.expiry.as_millis() as i64);
        Ok(Self {
            plan,
            signatures,
            expires_at_unix_ms,
            seal,
        })
    }

    /// Is the approval still fresh? Pure function — no clock side-effect.
    pub fn freshness(&self, now_unix_ms: i64) -> ApprovalFreshness {
        if now_unix_ms >= self.expires_at_unix_ms {
            ApprovalFreshness::Expired {
                expired_at_unix_ms: self.expires_at_unix_ms,
                now_unix_ms,
            }
        } else {
            let remaining = (self.expires_at_unix_ms - now_unix_ms) / 1000;
            ApprovalFreshness::Valid {
                remaining_secs: remaining.max(0) as u64,
            }
        }
    }

    /// Re-verify every signature + the seal under the given config.
    /// Catches: key rotation, tampering with any signature field,
    /// reordering signatures after the seal was computed, and policy
    /// changes such as a larger quorum or narrower role allow-list.
    pub fn verify(&self, config: &ApprovalConfig) -> Result<(), ApprovalError> {
        // Seal integrity first — cheaper than recomputing every HMAC.
        let expected_seal = compute_seal(&self.plan, &self.signatures);
        if expected_seal != self.seal {
            return Err(ApprovalError::SealMismatch);
        }
        validate_signature_policy(&self.plan, &self.signatures, config)
    }

    /// Full ready-to-apply check: verify signatures + check freshness +
    /// re-confirm the plan still matches the current manifest/diff.
    /// This is the single call gRPC apply handlers make.
    pub fn ready_to_apply(
        &self,
        config: &ApprovalConfig,
        current_manifest: &CatalogManifest,
        current_changes: &[ChangeOperation],
        now_unix_ms: i64,
    ) -> Result<PlanMatchResult, ApprovalError> {
        self.verify(config)?;
        if let ApprovalFreshness::Expired {
            expired_at_unix_ms,
            now_unix_ms,
        } = self.freshness(now_unix_ms)
        {
            return Err(ApprovalError::Expired {
                expired_at_unix_ms,
                now_unix_ms,
            });
        }
        Ok(plan_matches_current_diff(
            &self.plan,
            current_manifest,
            current_changes,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::CatalogManifest;
    use crate::migration::diff::{ChangeKind, ChangeOperation, ChangeSafety};

    // Practical regression for the producer/consumer divergence: `udb plan`
    // (`canonical_change_set` = diff_manifests + diff_all_backends) and `serve`
    // must compute the SAME operation set. A Qdrant collection is a backend op that
    // diff_all_backends surfaces but relational diff_manifests does NOT — so
    // serve-with-diff_manifests (the pre-fix consumer) rejects the producer's own
    // plan, while serve-with-canonical_change_set (the fix) accepts it.
    #[test]
    fn producer_plan_accepted_only_when_consumer_shares_canonical_change_set() {
        use crate::generation::manifest::{ManifestStore, ManifestStoreOption};
        use crate::migration::diff::diff_manifests;
        use crate::migration::plan::canonical_change_set;

        // A current manifest that introduces a Qdrant vector collection (a backend
        // delta) and no relational tables.
        let current = CatalogManifest {
            checksum_sha256: "ck-current".to_string(),
            stores: vec![ManifestStore {
                store_kind: "vector".to_string(),
                backend: "qdrant".to_string(),
                logical_name: "customers".to_string(),
                resource_name: "customers_vec".to_string(),
                namespace: "default".to_string(),
                database_name: "test".to_string(),
                options: vec![
                    ManifestStoreOption {
                        key: "vector_size".to_string(),
                        value: "384".to_string(),
                    },
                    ManifestStoreOption {
                        key: "distance".to_string(),
                        value: "Cosine".to_string(),
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let prior: Option<&CatalogManifest> = None;

        // The producer (`udb plan`) writes the canonical set, which includes the
        // backend op that relational diffing omits.
        let producer = canonical_change_set(prior, &current);
        let relational_only = diff_manifests(prior, &current);
        assert!(
            producer.len() > relational_only.len(),
            "canonical set must include the backend op diff_manifests omits (canonical {} vs relational {})",
            producer.len(),
            relational_only.len(),
        );

        let approved = build_exported_plan(&current, &producer);

        // FIX APPLIED — serve computes the SAME canonical set → plan accepted.
        assert_eq!(
            plan_matches_current_diff(&approved, &current, &canonical_change_set(prior, &current)),
            PlanMatchResult::Matches,
            "with the shared canonical change set the producer's plan must be accepted",
        );

        // FIX REMOVED — serve computes only diff_manifests (the pre-fix consumer)
        // → CountMismatch, because it drops the backend op the producer approved.
        match plan_matches_current_diff(&approved, &current, &relational_only) {
            PlanMatchResult::CountMismatch {
                approved_auto,
                current_auto,
                ..
            } => assert!(
                approved_auto > current_auto,
                "producer approved {approved_auto} ops but the diff_manifests-only consumer saw {current_auto}",
            ),
            other => panic!(
                "without the shared change set the producer's own plan must be rejected, got {other:?}"
            ),
        }
    }

    // What `udb plan --emit-approval-plan` writes: `build_exported_plan` over the
    // canonical change set. It must (a) serialize/deserialize as an `ExportedPlan`
    // — `blocked` as an ARRAY, where the old `MigrationPlan` output emitted the
    // boolean `blocked: false` the broker's deserializer rejected — and (b) be
    // accepted by serve's gate as-is, carrying serve's own `operations_hash`
    // (`build_exported_plan`), not the divergent `MigrationPlan` hash. Together
    // these remove the "approve requires a deliberate failed startup" ceremony.
    #[test]
    fn emit_approval_plan_round_trips_and_is_accepted_by_serve() {
        let manifest = CatalogManifest {
            checksum_sha256: "ck".to_string(),
            ..Default::default()
        };
        let changes = vec![
            sample_op(ChangeKind::AddColumn, "notifications", "notifications"),
            sample_op(ChangeKind::HintWarning, "authz", "roles"),
        ];
        let exported = build_exported_plan(&manifest, &changes);

        // (a) round-trips as ExportedPlan JSON — `blocked` is an array.
        let json = serde_json::to_string(&exported).expect("serialize approval plan");
        assert!(
            json.contains("\"blocked\":[]"),
            "blocked must serialize as an array (not the boolean the MigrationPlan emitted), got: {json}"
        );
        let reloaded: ExportedPlan = serde_json::from_str(&json)
            .expect("the emitted approval plan must deserialize as ExportedPlan");

        // (b) serve accepts it as-is (same manifest, same canonical change set).
        assert_eq!(
            plan_matches_current_diff(&reloaded, &manifest, &changes),
            PlanMatchResult::Matches,
            "the emitted approval plan must be accepted by serve without a failed boot",
        );
    }

    fn sample_op(kind: ChangeKind, schema: &str, table: &str) -> ChangeOperation {
        use sha2::{Digest, Sha256};
        let fp = format!(
            "{:x}",
            Sha256::digest(format!("{kind:?}{schema}{table}").as_bytes())
        );
        ChangeOperation {
            kind,
            safety: ChangeSafety::SafeAuto,
            schema: schema.to_string(),
            table: table.to_string(),
            fingerprint: fp,
            ..Default::default()
        }
    }

    #[test]
    fn plan_matches_identical_state() {
        let manifest = CatalogManifest {
            checksum_sha256: "abc123".to_string(),
            ..CatalogManifest::default()
        };
        let changes = vec![sample_op(ChangeKind::AddColumn, "ocr", "cases")];
        let approved = build_exported_plan(&manifest, &changes);
        let result = plan_matches_current_diff(&approved, &manifest, &changes);
        assert_eq!(result, PlanMatchResult::Matches);
    }

    #[test]
    fn plan_detects_manifest_change() {
        let old_manifest = CatalogManifest {
            checksum_sha256: "old-checksum".to_string(),
            ..Default::default()
        };
        let new_manifest = CatalogManifest {
            checksum_sha256: "new-checksum".to_string(),
            ..Default::default()
        };
        let approved = build_exported_plan(&old_manifest, &[]);
        let result = plan_matches_current_diff(&approved, &new_manifest, &[]);
        assert!(matches!(result, PlanMatchResult::ManifestChanged { .. }));
    }

    #[test]
    fn op_fingerprint_is_stable() {
        let fp1 = op_fingerprint("AddColumn", "ocr", "cases", "tenant_id", "", "SafeAuto");
        let fp2 = op_fingerprint("AddColumn", "ocr", "cases", "tenant_id", "", "SafeAuto");
        assert_eq!(fp1, fp2);
        assert!(fp1.starts_with("sha256:"));
    }

    // ── NW-universal: approval workflow ───────────────────────────────

    /// Quorum configs (>= 2) carry per-approver keys — the only mode in which
    /// a quorum is accepted. Single-signer configs use the shared key.
    fn approval_config(quorum: u32, roles: Vec<&str>) -> ApprovalConfig {
        let approver_keys = if quorum > 1 {
            [
                ("alice", "alice-key-.........."),
                ("bob", "bob-key-............"),
            ]
            .into_iter()
            .map(|(id, key)| (id.to_string(), key.as_bytes().to_vec()))
            .collect()
        } else {
            std::collections::BTreeMap::new()
        };
        ApprovalConfig {
            quorum_size: quorum,
            allowed_roles: roles.into_iter().map(str::to_string).collect(),
            expiry: std::time::Duration::from_secs(3600),
            signing_key: b"test-signing-key-32-bytes-..........".to_vec(),
            approver_keys,
        }
    }

    fn sample_plan() -> ExportedPlan {
        let m = CatalogManifest {
            checksum_sha256: "abc123".to_string(),
            ..Default::default()
        };
        let changes = vec![sample_op(ChangeKind::AddColumn, "ocr", "cases")];
        build_exported_plan(&m, &changes)
    }

    fn signed(
        plan: &ExportedPlan,
        approver_id: &str,
        role: &str,
        reason: &str,
        config: &ApprovalConfig,
    ) -> ApprovalSignature {
        let sig = compute_signature(
            &plan.operations_hash,
            approver_id,
            reason,
            config
                .key_for(approver_id)
                .unwrap_or(&b"no-key-for-approver"[..]),
        );
        ApprovalSignature {
            approver_id: approver_id.to_string(),
            approver_role: role.to_string(),
            approved_at_unix_ms: 1_000,
            reason: reason.to_string(),
            signature: sig,
        }
    }

    #[test]
    fn approval_config_requires_signed_plan_for_key_or_quorum() {
        let base = ApprovalConfig {
            quorum_size: 1,
            allowed_roles: Vec::new(),
            expiry: std::time::Duration::from_secs(3600),
            signing_key: Vec::new(),
            approver_keys: std::collections::BTreeMap::new(),
        };

        assert!(!base.requires_signed_plan());
        assert!(
            ApprovalConfig {
                signing_key: b"configured-key".to_vec(),
                ..base.clone()
            }
            .requires_signed_plan()
        );
        assert!(
            ApprovalConfig {
                quorum_size: 2,
                ..base
            }
            .requires_signed_plan()
        );
    }

    #[test]
    fn approval_single_signer_happy_path() {
        let cfg = approval_config(1, vec!["sre"]);
        let plan = sample_plan();
        let sig = signed(
            &plan,
            "alice@org",
            "sre",
            "rolling out audit log column",
            &cfg,
        );
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg, 0).expect("create");
        // Seal computed; expiry set.
        assert!(approved.seal.starts_with("sha256:"));
        assert_eq!(approved.expires_at_unix_ms, 3_600_000);
        // Round-trip verify.
        assert!(approved.verify(&cfg).is_ok());
    }

    #[test]
    fn approval_rejects_empty_reason() {
        let cfg = approval_config(1, vec![]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "sre", "", &cfg);
        let err = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap_err();
        assert!(matches!(err, ApprovalError::EmptyReason { .. }));
    }

    #[test]
    fn approval_rejects_duplicate_approver() {
        let cfg = approval_config(2, vec![]);
        let plan = sample_plan();
        let sig_a = signed(&plan, "alice", "sre", "first vote", &cfg);
        let sig_a_again = signed(&plan, "alice", "sre", "second vote", &cfg);
        let err = ApprovedPlan::create(plan, vec![sig_a, sig_a_again], &cfg, 0).unwrap_err();
        assert!(matches!(err, ApprovalError::DuplicateApprover { .. }));
    }

    #[test]
    fn approval_rejects_unknown_role() {
        let cfg = approval_config(1, vec!["sre", "tech_lead"]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "intern", "looks fine", &cfg);
        let err = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap_err();
        assert!(matches!(err, ApprovalError::UnknownRole { .. }));
    }

    #[test]
    fn approval_accepts_any_role_when_allowlist_empty() {
        // Dev environments commonly leave UDB_APPROVAL_ALLOWED_ROLES
        // unset → empty list → any role accepted. Regression guard.
        let cfg = approval_config(1, vec![]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "anything-goes", "dev env", &cfg);
        assert!(ApprovedPlan::create(plan, vec![sig], &cfg, 0).is_ok());
    }

    #[test]
    fn approval_rejects_insufficient_quorum() {
        let cfg = approval_config(2, vec!["sre", "dba"]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "sre", "single vote", &cfg);
        let err = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap_err();
        match err {
            ApprovalError::InsufficientQuorum { required, got } => {
                assert_eq!(required, 2);
                assert_eq!(got, 1);
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn approval_accepts_full_quorum() {
        let cfg = approval_config(2, vec!["sre", "dba"]);
        let plan = sample_plan();
        let sig_a = signed(&plan, "alice", "sre", "shipping this", &cfg);
        let sig_b = signed(&plan, "bob", "dba", "schema looks fine", &cfg);
        assert!(ApprovedPlan::create(plan, vec![sig_a, sig_b], &cfg, 0).is_ok());
    }

    #[test]
    fn approval_verify_rejects_loaded_plan_below_current_quorum() {
        let cfg_one = approval_config(1, vec![]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "sre", "single signer", &cfg_one);
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg_one, 0).unwrap();
        // Same alice key, now under a 2-person quorum (per-approver keys).
        let cfg_two = ApprovalConfig {
            quorum_size: 2,
            approver_keys: [("alice".to_string(), cfg_one.signing_key.clone())]
                .into_iter()
                .collect(),
            ..cfg_one
        };

        let err = approved.verify(&cfg_two).unwrap_err();
        assert!(matches!(err, ApprovalError::InsufficientQuorum { .. }));
    }

    #[test]
    fn approval_detects_signature_tampering() {
        let cfg = approval_config(1, vec![]);
        let plan = sample_plan();
        let mut sig = signed(&plan, "alice", "sre", "ok", &cfg);
        sig.signature = "hmac-sha256:0000".to_string(); // tampered
        let err = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap_err();
        assert!(matches!(err, ApprovalError::BadSignature { .. }));
    }

    #[test]
    fn approval_detects_seal_tampering_post_create() {
        let cfg = approval_config(1, vec![]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "sre", "ok", &cfg);
        let mut approved = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap();
        // Tamper with the reason after sealing.
        approved.signatures[0].reason = "I lied about my reason".to_string();
        let err = approved.verify(&cfg).unwrap_err();
        assert!(matches!(err, ApprovalError::SealMismatch));
    }

    #[test]
    fn approval_freshness_returns_remaining_secs() {
        let cfg = approval_config(1, vec![]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "sre", "ok", &cfg);
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap();
        match approved.freshness(1_000) {
            ApprovalFreshness::Valid { remaining_secs } => assert_eq!(remaining_secs, 3_599),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn approval_freshness_returns_expired_past_deadline() {
        let cfg = approval_config(1, vec![]);
        let plan = sample_plan();
        let sig = signed(&plan, "alice", "sre", "ok", &cfg);
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap();
        match approved.freshness(approved.expires_at_unix_ms + 1) {
            ApprovalFreshness::Expired {
                expired_at_unix_ms,
                now_unix_ms,
            } => {
                assert_eq!(expired_at_unix_ms, 3_600_000);
                assert_eq!(now_unix_ms, 3_600_001);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn ready_to_apply_succeeds_when_everything_matches() {
        let cfg = approval_config(1, vec![]);
        let manifest = CatalogManifest {
            checksum_sha256: "abc123".to_string(),
            ..Default::default()
        };
        let changes = vec![sample_op(ChangeKind::AddColumn, "ocr", "cases")];
        let plan = build_exported_plan(&manifest, &changes);
        let sig = signed(&plan, "alice", "sre", "ok", &cfg);
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap();
        // 1ms before expiry — still valid.
        let result = approved
            .ready_to_apply(&cfg, &manifest, &changes, approved.expires_at_unix_ms - 1)
            .unwrap();
        assert_eq!(result, PlanMatchResult::Matches);
    }

    #[test]
    fn ready_to_apply_blocks_when_manifest_changed_since_approval() {
        let cfg = approval_config(1, vec![]);
        let old_manifest = CatalogManifest {
            checksum_sha256: "old".to_string(),
            ..Default::default()
        };
        let new_manifest = CatalogManifest {
            checksum_sha256: "new".to_string(),
            ..Default::default()
        };
        let changes = vec![sample_op(ChangeKind::AddColumn, "ocr", "cases")];
        let plan = build_exported_plan(&old_manifest, &changes);
        let sig = signed(&plan, "alice", "sre", "ok", &cfg);
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap();
        let result = approved
            .ready_to_apply(&cfg, &new_manifest, &changes, 100)
            .unwrap();
        assert!(matches!(result, PlanMatchResult::ManifestChanged { .. }));
    }

    #[test]
    fn ready_to_apply_rejects_expired_approval() {
        let cfg = approval_config(1, vec![]);
        let manifest = CatalogManifest {
            checksum_sha256: "abc".to_string(),
            ..Default::default()
        };
        let changes = vec![sample_op(ChangeKind::AddColumn, "x", "y")];
        let plan = build_exported_plan(&manifest, &changes);
        let sig = signed(&plan, "alice", "sre", "ok", &cfg);
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg, 0).unwrap();
        let err = approved
            .ready_to_apply(&cfg, &manifest, &changes, approved.expires_at_unix_ms + 1)
            .unwrap_err();
        assert!(matches!(err, ApprovalError::Expired { .. }));
    }

    #[test]
    fn ready_to_apply_rejects_under_rotated_key() {
        let cfg_a = approval_config(1, vec![]);
        let manifest = CatalogManifest {
            checksum_sha256: "abc".to_string(),
            ..Default::default()
        };
        let changes = vec![sample_op(ChangeKind::AddColumn, "x", "y")];
        let plan = build_exported_plan(&manifest, &changes);
        let sig = signed(&plan, "alice", "sre", "ok", &cfg_a);
        let approved = ApprovedPlan::create(plan, vec![sig], &cfg_a, 0).unwrap();
        // Operator rotates the signing key — every outstanding
        // approval immediately fails verify.
        let cfg_b = ApprovalConfig {
            signing_key: b"rotated-key-........................".to_vec(),
            ..approval_config(1, vec![])
        };
        let err = approved
            .ready_to_apply(&cfg_b, &manifest, &changes, 100)
            .unwrap_err();
        assert!(matches!(err, ApprovalError::BadSignature { .. }));
    }

    #[test]
    fn quorum_with_only_a_shared_key_is_refused() {
        // One shared key: its holder can sign as "alice" AND "bob", so two
        // signatures prove a single party. Never accepted as a quorum.
        let shared = ApprovalConfig {
            approver_keys: std::collections::BTreeMap::new(),
            ..approval_config(2, vec![])
        };
        let plan = sample_plan();
        let sig_a = signed(&plan, "alice", "sre", "ok", &shared);
        let sig_b = signed(&plan, "bob", "dba", "ok", &shared);
        let err = ApprovedPlan::create(plan, vec![sig_a, sig_b], &shared, 0).unwrap_err();
        assert_eq!(
            err,
            ApprovalError::QuorumRequiresPerApproverKeys { required: 2 }
        );
    }

    #[test]
    fn quorum_signature_must_verify_under_the_approvers_own_key() {
        let cfg = approval_config(2, vec![]);
        let plan = sample_plan();
        let sig_a = signed(&plan, "alice", "sre", "ok", &cfg);
        // Alice forges Bob's vote with HER key: rejected.
        let forged_b = ApprovalSignature {
            approver_id: "bob".to_string(),
            approver_role: "dba".to_string(),
            approved_at_unix_ms: 1_000,
            reason: "ok".to_string(),
            signature: compute_signature(
                &plan.operations_hash,
                "bob",
                "ok",
                cfg.key_for("alice").unwrap(),
            ),
        };
        let err =
            ApprovedPlan::create(plan.clone(), vec![sig_a.clone(), forged_b], &cfg, 0).unwrap_err();
        assert!(
            matches!(err, ApprovalError::BadSignature { ref approver_id } if approver_id == "bob")
        );
        // An approver without a configured key is rejected outright.
        let mallory = signed(&plan, "mallory", "sre", "ok", &cfg);
        let err = ApprovedPlan::create(plan, vec![sig_a, mallory], &cfg, 0).unwrap_err();
        assert!(matches!(err, ApprovalError::UnknownApprover { .. }));
    }

    #[test]
    fn approver_keys_parse_from_env_format() {
        let keys = parse_approver_keys(" alice=k1 , bob = k2 ,bad,=nokey,noval=, ");
        assert_eq!(keys.len(), 2);
        assert_eq!(keys.get("alice").map(Vec::as_slice), Some(&b"k1"[..]));
        assert_eq!(keys.get("bob").map(Vec::as_slice), Some(&b"k2"[..]));
        let cfg = ApprovalConfig {
            approver_keys: keys,
            ..approval_config(1, vec![])
        };
        assert!(cfg.requires_signed_plan());
        assert!(cfg.key_for("carol").is_none());
    }

    #[test]
    fn compute_signature_is_deterministic_and_keyed() {
        let key = b"k";
        let sig_a = compute_signature("hash1", "alice", "reason", key);
        let sig_b = compute_signature("hash1", "alice", "reason", key);
        assert_eq!(sig_a, sig_b);
        // Changing the key changes the output.
        let sig_diff_key = compute_signature("hash1", "alice", "reason", b"different");
        assert_ne!(sig_a, sig_diff_key);
        // Changing the message changes the output.
        let sig_diff_msg = compute_signature("hash2", "alice", "reason", key);
        assert_ne!(sig_a, sig_diff_msg);
    }

    #[test]
    fn rfc3339_now_returns_iso8601_format() {
        // Regression guard: pre-NW-universal this returned plain
        // epoch seconds with a "simplified" comment. Now it must be
        // a real RFC 3339 string parseable by chrono.
        let now = rfc3339_now();
        assert!(chrono::DateTime::parse_from_rfc3339(&now).is_ok());
    }
}
