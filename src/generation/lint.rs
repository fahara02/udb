use super::pg_reserved::{PG_RESERVED_WORDS, check_column_reference};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::generation::manifest::{
    CatalogManifest, ManifestColumn, ManifestProjection, ManifestTable, POLICY_ASYNC_PROJECTION,
    POLICY_CACHE_FIRST, POLICY_EVENTUAL, POLICY_PRIMARY, POLICY_PRIMARY_ONLY, POLICY_PROJECTION,
    POLICY_REPLICA, POLICY_STRONG,
};

// ── Severity ─────────────────────────────────────────────────────────────────

/// Severity level for a lint finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum LintSeverity {
    /// Migration will be blocked or data may be lost without remediation.
    Error,
    /// Schema is functional but the pattern should be corrected.
    Warning,
    /// Informational note; migration can proceed.
    #[default]
    Info,
}

// ── Item ─────────────────────────────────────────────────────────────────────

/// One lint finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct LintItem {
    pub severity: LintSeverity,
    /// Machine-readable kind identifier (snake_case).
    pub kind: String,
    pub schema: String,
    pub table: String,
    /// Empty when the finding is table-level.
    pub column: String,
    pub description: String,
    pub suggestion: String,
    pub source_file: String,
}

impl LintItem {
    /// One human-readable line carrying every field an operator needs to locate a
    /// finding — severity, kind, the schema/table (and column, when set), the
    /// source file, and the description (which for routing findings names the
    /// fully-qualified message). Used by `udb admin dry-run` and the startup
    /// lifecycle to surface EVERY finding instead of only aggregate counts.
    pub fn display_line(&self) -> String {
        let severity = match self.severity {
            LintSeverity::Error => "ERROR",
            LintSeverity::Warning => "WARNING",
            LintSeverity::Info => "INFO",
        };
        let mut location = String::new();
        if !self.schema.is_empty() || !self.table.is_empty() {
            location.push_str(&format!(" {}.{}", self.schema, self.table));
            if !self.column.is_empty() {
                location.push_str(&format!(".{}", self.column));
            }
        }
        let source = if self.source_file.is_empty() {
            String::new()
        } else {
            format!(" [{}]", self.source_file)
        };
        // UDB-CAT-002: carry the remediation with the finding — the startup
        // failure path renders these lines, and a finding without its fix
        // forces the operator back to source.
        let remediation = if self.suggestion.trim().is_empty() {
            String::new()
        } else {
            format!(" (fix: {})", self.suggestion.trim())
        };
        format!(
            "[{severity}] {kind}{location}{source}: {description}{remediation}",
            kind = self.kind,
            description = self.description
        )
    }
}

// ── Report ───────────────────────────────────────────────────────────────────

/// Complete lint analysis of a `CatalogManifest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct LintReport {
    pub generated_at_unix: u64,
    pub checksum_sha256: String,
    pub table_count: usize,
    pub store_count: usize,
    pub error_count: usize,
    pub warning_count: usize,
    pub info_count: usize,
    /// True when error_count == 0.
    pub passed: bool,
    pub items: Vec<LintItem>,
}

// ── Entry point ──────────────────────────────────────────────────────────────

/// Analyse a compiled `CatalogManifest` and return a structured lint report.
///
/// This is a **static** analysis that never requires a live database connection.
/// The Go UDB service runs this after every proto reload to gate the FSM at the
/// `PROTO_CHECKSUM_LINT` state.
pub fn lint_catalog(manifest: &CatalogManifest) -> LintReport {
    let mut items = Vec::new();

    // ── Promote manifest validation errors ───────────────────────────────────
    for error in &manifest.validation_errors {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "manifest_validation_error".to_string(),
            description: error.clone(),
            suggestion: "Fix the referenced schema issue before applying migrations.".to_string(),
            ..LintItem::default()
        });
    }

    // ── Promote manifest warnings ────────────────────────────────────────────
    for warning in &manifest.warnings {
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: "manifest_warning".to_string(),
            description: warning.clone(),
            ..LintItem::default()
        });
    }

    // ── Per-table lint ───────────────────────────────────────────────────────
    for table in &manifest.tables {
        lint_table(table, &mut items);
    }

    // ── Cross-table: duplicate PHYSICAL identity ─────────────────────────────
    // UDB-CAT-001: keyed by (schema, table) — a duplicate within ONE schema is a
    // real DDL collision (Error). Reusing a table name across DIFFERENT schemas
    // is legal PostgreSQL (`authn.otps` vs `udb_authn.otps`) and is exactly how
    // a consumer catalog composes with the embedded native schemas, so the old
    // schema-blind Warning fabricated findings for valid catalogs; the runtime
    // resolver already refuses ambiguous BARE names (see
    // `generation::manifest_index`), which is the actual misroute risk.
    let mut physical_identity_counts = BTreeMap::<(&str, &str), usize>::new();
    for table in &manifest.tables {
        *physical_identity_counts
            .entry((table.schema.as_str(), table.table.as_str()))
            .or_default() += 1;
    }
    for ((schema, table_name), count) in &physical_identity_counts {
        if *count > 1 {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "duplicate_physical_table_identity".to_string(),
                schema: schema.to_string(),
                table: table_name.to_string(),
                description: format!(
                    "Physical table '{schema}.{table_name}' is declared by {count} manifest tables; the DDL for one would clobber the other."
                ),
                suggestion:
                    "Give each message its own table_name, or move one message to a different schema."
                        .to_string(),
                ..LintItem::default()
            });
        }
    }

    // ── Cross-table: schema-level store duplication ──────────────────────────
    lint_duplicate_stores(manifest, &mut items);
    lint_manifest_routing(manifest, &mut items);

    // ── GAP 13: annotation key consistency ───────────────────────────────────
    lint_unknown_annotation_keys(manifest, &mut items);

    // ── Options the catalog records but no runtime path acts on ──────────────
    lint_unenforced_options(manifest, &mut items);

    // ── GAP 24: Cross-table FK target validation ─────────────────────────────
    // Build a set of (schema, table) pairs present in this manifest.  Any FK
    // that points outside this set is an error: either the proto is wrong or
    // the migration will fail with a missing-table referential integrity error.
    {
        let table_set: std::collections::HashSet<(String, String)> = manifest
            .tables
            .iter()
            .map(|t| (t.schema.clone(), t.table.clone()))
            .collect();

        for table in &manifest.tables {
            for fk in &table.foreign_keys {
                if fk.ref_table.is_empty() {
                    continue;
                }
                // ref_schema defaults to the same schema when empty.
                let ref_schema = if fk.ref_schema.is_empty() {
                    table.schema.as_str()
                } else {
                    fk.ref_schema.as_str()
                };
                let key = (ref_schema.to_string(), fk.ref_table.clone());
                if !table_set.contains(&key) {
                    items.push(LintItem {
                        severity: LintSeverity::Error,
                        kind: "fk_target_not_in_manifest".to_string(),
                        schema: table.schema.clone(),
                        table: table.table.clone(),
                        description: format!(
                            "Foreign key '{}' references '{}.{}' \
                             which is not declared in this manifest.",
                            fk.name, ref_schema, fk.ref_table
                        ),
                        suggestion: "Add the referenced table to the manifest \
                                     or correct the ref_table / ref_schema options."
                            .to_string(),
                        ..LintItem::default()
                    });
                }
            }
        }
    }

    // ── GAP 37: Detect stores using backends with no runtime support ─────────
    // The proto store enums name more backends than UDB runs (MILVUS, PGVECTOR,
    // MEMGRAPH, ARANGODB, DYNAMODB, TIMESCALEDB, ...). The backend NAME is
    // resolved on its own here: `BackendKind::from_store_kind` falls back to
    // the store kind's default for an unrecognised name, which would quietly
    // turn a Milvus store into a Qdrant one rather than reject it. Only an
    // empty or UNSPECIFIED backend selects that default on purpose.
    //
    // `backend::support_state_for_token` is the single source of truth for
    // which backends have runtime executors in this binary.
    {
        use crate::backend::{BackendSupportState, support_state_for_token};
        for store in &manifest.stores {
            let backend = store.backend.trim();
            if backend.is_empty() || backend.eq_ignore_ascii_case("unspecified") {
                continue;
            }
            let state = support_state_for_token(backend);
            let severity = match state {
                BackendSupportState::RuntimeSupported => continue,
                // The binary running lint may be a slimmer build than the one
                // that serves (the portable release asset): warn, don't fail.
                BackendSupportState::DisabledByFeature => LintSeverity::Warning,
                BackendSupportState::Unknown | BackendSupportState::KnownUnsupported => {
                    LintSeverity::Error
                }
            };
            items.push(LintItem {
                severity,
                kind: "backend_not_implemented".to_string(),
                schema: store.owner_schema.clone(),
                table: store.owner_table.clone(),
                description: format!(
                    "Store '{}' ({} store) uses backend '{}': {}.",
                    store.logical_name,
                    store.store_kind,
                    backend,
                    state.diagnostic(backend)
                ),
                suggestion: format!(
                    "Switch this store to a runtime-supported backend: {}.",
                    crate::backend::all_plugins()
                        .iter()
                        .map(|plugin| plugin.kind().as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                ..LintItem::default()
            });
        }
    }

    let error_count = items
        .iter()
        .filter(|item| item.severity == LintSeverity::Error)
        .count();
    let warning_count = items
        .iter()
        .filter(|item| item.severity == LintSeverity::Warning)
        .count();
    let info_count = items
        .iter()
        .filter(|item| item.severity == LintSeverity::Info)
        .count();

    LintReport {
        generated_at_unix: generated_at_unix(),
        checksum_sha256: manifest.checksum_sha256.clone(),
        table_count: manifest.tables.len(),
        store_count: manifest.stores.len(),
        error_count,
        warning_count,
        info_count,
        passed: error_count == 0,
        items,
    }
}

// ── Table-level lint ─────────────────────────────────────────────────────────

/// Projection option keys the manifest builder emits or the runtime reads. A
/// key outside this list is ignored at runtime, so a typo (`payload_field`, `fts_column`) silently
/// changes nothing; `udb check` reports it.
pub const KNOWN_PROJECTION_OPTION_KEYS: &[&str] = &[
    "acl",
    "artifact_path",
    "auto_register",
    "bucket_env_key",
    "column_name",
    "compression",
    "dimension",
    "distance",
    "downsample_policy",
    "edge_source_field",
    "edge_source_label",
    "edge_target_field",
    "edge_target_label",
    "embedding_field",
    "engine",
    "eviction_policy",
    "experiment_name",
    "field_name",
    "fts_columns",
    "fts_config",
    "hnsw_m",
    "id_field",
    "key_pattern",
    "key_prefix",
    "kms_key_id",
    "metric_keys",
    "node_label",
    "on_disk",
    "order_by",
    "param_keys",
    "partition_by",
    "partition_key",
    "payload_fields",
    "presigned_read",
    "presigned_write",
    "projection_filter",
    "read_through",
    "replica_count",
    "retention_days",
    "server_side_encryption",
    "shard_count",
    "sort_key",
    "stage",
    "storage_uri_env",
    "tag_fields",
    "tenant_field",
    "time_field",
    "ttl_seconds",
    "validator",
    "value_fields",
    "vector_field",
    "vector_size",
    "write_through",
];

/// Projection option checks: unknown keys, and `payload_fields` /
/// `fts_columns` naming a column that does not exist, is encrypted, or (for
/// payload copies into another store) is PII.
fn lint_projection_options(table: &ManifestTable, items: &mut Vec<LintItem>) {
    let resolver = crate::planning::broker::column_resolver(table);
    let finding = |severity: LintSeverity,
                   kind: &str,
                   column: &str,
                   description: String,
                   suggestion: &str| LintItem {
        severity,
        kind: kind.to_string(),
        schema: table.schema.clone(),
        table: table.table.clone(),
        column: column.to_string(),
        description,
        suggestion: suggestion.to_string(),
        source_file: table.source_file.clone(),
    };
    for projection in &table.projections {
        let target = format!(
            "{} projection '{}'",
            projection.backend, projection.resource_name
        );
        for option in &projection.options {
            let key = option.key.trim();
            if let Some(canonical) = match key {
                "from_label" => Some("edge_source_label"),
                "to_label" => Some("edge_target_label"),
                _ => None,
            } {
                items.push(finding(
                    LintSeverity::Error,
                    "projection_option_removed_alias",
                    "",
                    format!(
                        "{target} sets '{key}', an option alias removed in 0.6.0; the runtime no longer reads it"
                    ),
                    &format!(
                        "Set the typed data_store field `{canonical}` instead (option key '{canonical}')."
                    ),
                ));
                continue;
            }
            if !KNOWN_PROJECTION_OPTION_KEYS.contains(&key) {
                items.push(finding(
                    LintSeverity::Warning,
                    "projection_option_unknown",
                    "",
                    format!("{target} sets option '{key}', which the runtime never reads"),
                    "Check the spelling against the documented projection options; unknown keys are ignored.",
                ));
                continue;
            }
            if key != "payload_fields" && key != "fts_columns" {
                continue;
            }
            for name in option
                .value
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
            {
                let Some(column_name) = resolver.get(&name.to_ascii_lowercase()) else {
                    items.push(finding(
                        LintSeverity::Error,
                        "projection_option_column_missing",
                        name,
                        format!(
                            "{target}: {key} names '{name}', which is not a column of this table"
                        ),
                        "Name an existing field or column, or remove it from the list.",
                    ));
                    continue;
                };
                let Some(column) = table
                    .columns
                    .iter()
                    .find(|column| &column.column_name == column_name)
                else {
                    continue;
                };
                if column.encrypted || column.security.is_encrypted {
                    items.push(finding(
                        LintSeverity::Error,
                        "projection_option_column_encrypted",
                        &column.column_name,
                        format!("{target}: {key} names encrypted column '{}'; its ciphertext cannot be searched or copied usefully", column.column_name),
                        "Remove the column from the list, or stop encrypting it.",
                    ));
                } else if key == "payload_fields" && column.security.is_pii {
                    items.push(finding(
                        LintSeverity::Warning,
                        "projection_option_column_sensitive",
                        &column.column_name,
                        format!("{target}: payload_fields copies PII column '{}' into another store, outside the masking the data plane applies", column.column_name),
                        "Leave PII columns out of payload_fields; read them from the canonical table.",
                    ));
                }
            }
        }
    }
}

fn lint_table(table: &ManifestTable, items: &mut Vec<LintItem>) {
    lint_projection_options(table, items);
    // Propagate per-table warnings already computed during manifest build
    for warning in &table.warnings {
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: "table_shape_warning".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            description: warning.clone(),
            source_file: table.source_file.clone(),
            ..LintItem::default()
        });
    }

    // ── Must have at least one column ────────────────────────────────────────
    if table.columns.is_empty() {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "empty_table".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            description: format!("{}.{} has no columns defined.", table.schema, table.table),
            suggestion: "Add at least one field to the proto message.".to_string(),
            source_file: table.source_file.clone(),
            ..LintItem::default()
        });
        return; // remaining column-level checks are meaningless on an empty table
    }

    // ── Must have a primary key ──────────────────────────────────────────────
    if table.primary_key.is_empty() {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "missing_primary_key".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            description: format!(
                "{}.{} has no primary key. Every table must declare at least one primary-key column.",
                table.schema, table.table
            ),
            suggestion: "Add `primary_key: true` to the identifying column in its column option.".to_string(),
            source_file: table.source_file.clone(),
            ..LintItem::default()
        });
    }

    // ── RLS enabled but no policies ──────────────────────────────────────────
    if table.enable_rls && table.rls_policies.is_empty() {
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: "rls_enabled_no_policies".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            description: format!(
                "{}.{} has RLS enabled but no policies are defined — all rows will be hidden by default under PostgreSQL's deny-by-default model.",
                table.schema, table.table
            ),
            suggestion: "Add at least one `rls_policies` block to the table option.".to_string(),
            source_file: table.source_file.clone(),
            ..LintItem::default()
        });
    }

    // ── Partition strategy without partition column ──────────────────────────
    if !table.partition_strategy.is_empty() && table.partition_column.is_empty() {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "partition_column_missing".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            description: format!(
                "{}.{} declares partition_strategy='{}' but partition_column is empty.",
                table.schema, table.table, table.partition_strategy
            ),
            suggestion: "Set `partition_column` in the table option block.".to_string(),
            source_file: table.source_file.clone(),
            ..LintItem::default()
        });
    }

    // ── Soft-delete column not declared ─────────────────────────────────────
    if table.soft_delete {
        let has_col = table
            .columns
            .iter()
            .any(|col| col.column_name == table.soft_delete_column);
        if !has_col {
            items.push(LintItem {
                severity: LintSeverity::Warning,
                kind: "soft_delete_column_missing".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "{}.{} has soft_delete=true but the column '{}' is not declared in this message.",
                    table.schema, table.table, table.soft_delete_column
                ),
                suggestion: "Add the soft-delete field to the proto message with the correct column_name.".to_string(),
                source_file: table.source_file.clone(),
                ..LintItem::default()
            });
        }
    }

    // ── Security classification without RLS ──────────────────────────────────
    let classification = table.security.classification_level.to_ascii_uppercase();
    if matches!(
        classification.as_str(),
        "CONFIDENTIAL" | "RESTRICTED" | "SECRET" | "PII" | "SENSITIVE"
    ) && !table.enable_rls
    {
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: "security_classification_without_rls".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            description: format!(
                "{}.{} has classification_level='{}' but row-level security is disabled.",
                table.schema, table.table, classification
            ),
            suggestion: "Enable RLS (`enable_rls: true`) and add tenant-isolation policies."
                .to_string(),
            source_file: table.source_file.clone(),
            ..LintItem::default()
        });
    }

    // ── Encryption required but no encrypted columns ─────────────────────────
    if table.security.encryption_required {
        let has_encrypted = table
            .columns
            .iter()
            .any(|col| col.encrypted || col.security.is_encrypted);
        if !has_encrypted {
            items.push(LintItem {
                severity: LintSeverity::Warning,
                kind: "encryption_required_no_encrypted_columns".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "{}.{} sets encryption_required=true but no column is marked `encrypted: true`.",
                    table.schema, table.table
                ),
                suggestion: "Annotate at-rest-sensitive columns with `encrypted: true` in their column option.".to_string(),
                source_file: table.source_file.clone(),
                ..LintItem::default()
            });
        }
    }

    // ── Indexes with no columns ──────────────────────────────────────────────
    for index in &table.indexes {
        if index.columns.is_empty() {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "index_no_columns".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "{}.{} index '{}' has no columns defined.",
                    table.schema, table.table, index.name
                ),
                suggestion: "Add `composite_fields` or a column reference to the index block."
                    .to_string(),
                source_file: table.source_file.clone(),
                ..LintItem::default()
            });
        }
    }

    // ── Foreign keys with empty referenced table ─────────────────────────────
    for fk in &table.foreign_keys {
        if fk.ref_table.is_empty() {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "fk_missing_ref_table".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "{}.{} foreign-key '{}' has no referenced table name.",
                    table.schema, table.table, fk.name
                ),
                suggestion: "Set `references_table` in the foreign_key block.".to_string(),
                source_file: table.source_file.clone(),
                ..LintItem::default()
            });
        }
        // Deferrable requires initially_deferred XOR explicit false
        if fk.deferrable && fk.initially_deferred {
            // Valid — just an info note
            items.push(LintItem {
                severity: LintSeverity::Info,
                kind: "fk_deferrable_initially_deferred".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "{}.{} FK '{}' is DEFERRABLE INITIALLY DEFERRED — ensure transaction code sets `SET CONSTRAINTS ALL IMMEDIATE` before commits that depend on ordering.",
                    table.schema, table.table, fk.name
                ),
                ..LintItem::default()
            });
        }
    }

    // ── CHECK expressions PostgreSQL cannot parse ────────────────────────────
    // The DDL quotes column names but embeds a CHECK expression verbatim, so a
    // column named `to` works everywhere except in an author's `to IN (...)`.
    for check in &table.checks {
        for word in unquoted_reserved_words(&check.expression) {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "check_unquoted_reserved_word".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                column: table
                    .columns
                    .iter()
                    .find(|column| column.column_name.eq_ignore_ascii_case(&word))
                    .map(|column| column.column_name.clone())
                    .unwrap_or_default(),
                description: format!(
                    "{}.{} CHECK '{}' uses the reserved word `{word}` as a bare identifier in \
                     `{}`; PostgreSQL refuses the expression when the table is created.",
                    table.schema, table.table, check.name, check.expression
                ),
                suggestion: format!(
                    "Quote the identifier in the check_constraint: \"{word}\" (in a proto string, \
                     \\\"{word}\\\")."
                ),
                source_file: table.source_file.clone(),
            });
        }
    }

    // ── Per-column lint ──────────────────────────────────────────────────────
    for column in &table.columns {
        lint_column(table, column, items);
    }
}

// ── SQL shape helpers ────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlToken {
    /// A bare word, lowercased.
    Word(String),
    /// A string literal, quoted identifier or number: an operand of its own.
    Operand,
    Symbol(char),
}

/// Split a SQL expression just far enough to see its bare words.
fn sql_expression_tokens(expression: &str) -> Vec<SqlToken> {
    let mut tokens = Vec::new();
    let mut chars = expression.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            quote @ ('\'' | '"') => {
                // A doubled quote stays inside the literal: the loop closes and
                // reopens it, and both halves read as one operand.
                for inner in chars.by_ref() {
                    if inner == quote {
                        break;
                    }
                }
                if tokens.last() != Some(&SqlToken::Operand) {
                    tokens.push(SqlToken::Operand);
                }
            }
            ch if ch.is_alphabetic() || ch == '_' => {
                let mut word = ch.to_lowercase().collect::<String>();
                while let Some(&next) = chars.peek() {
                    if next.is_alphanumeric() || next == '_' || next == '$' {
                        word.extend(next.to_lowercase());
                        chars.next();
                    } else {
                        break;
                    }
                }
                tokens.push(SqlToken::Word(word));
            }
            ch if ch.is_ascii_digit() => {
                while chars
                    .peek()
                    .is_some_and(|next| next.is_alphanumeric() || *next == '.' || *next == '_')
                {
                    chars.next();
                }
                tokens.push(SqlToken::Operand);
            }
            ch if ch.is_whitespace() => {}
            other => tokens.push(SqlToken::Symbol(other)),
        }
    }
    tokens
}

/// Whether a reserved word at this position is SQL expression syntax rather than
/// a column reference. Anything else cannot parse in a CHECK expression (which
/// also cannot hold a subquery), so an unlisted word is refused.
fn reserved_word_is_expression_syntax(
    word: &str,
    previous: Option<&SqlToken>,
    next: Option<&SqlToken>,
    depth: usize,
    has_case: bool,
) -> bool {
    let previous_word = match previous {
        Some(SqlToken::Word(word)) => word.as_str(),
        _ => "",
    };
    let next_is_open_paren = next == Some(&SqlToken::Symbol('('));
    let follows_operand = match previous {
        Some(SqlToken::Word(word)) => !matches!(
            word.as_str(),
            "and" | "or" | "not" | "case" | "when" | "then" | "else"
        ),
        Some(SqlToken::Operand) => true,
        Some(SqlToken::Symbol(symbol)) => matches!(symbol, ')' | ']'),
        None => false,
    };
    match word {
        "not" | "null" | "true" | "false" | "case" | "current_catalog" | "current_date"
        | "current_role" | "current_schema" | "current_time" | "current_timestamp"
        | "current_user" | "localtime" | "localtimestamp" | "session_user" | "system_user" => true,
        // Binary and postfix operators need a left operand: `and = 1` or
        // `is > 0` uses the word as a column.
        "and" | "or" | "is" | "isnull" | "notnull" | "overlaps" | "collate" => follows_operand,
        // `x [NOT] IN (...)`, `x [NOT] LIKE 'p'`.
        "in" => next_is_open_paren && (follows_operand || previous_word == "not"),
        "like" | "ilike" | "similar" => follows_operand || previous_word == "not",
        "symmetric" | "asymmetric" => previous_word == "between",
        "when" | "then" | "else" => has_case,
        // `END` closes a CASE after its last operand; `CASE WHEN end > 0` is a column.
        "end" => has_case && follows_operand,
        // `any (...)`, `array[...]`, `cast (...)`, `left (...)`: only as a call.
        "any" | "some" | "all" | "cast" | "left" | "right" | "full" | "inner" | "outer"
        | "cross" | "natural" | "join" | "binary" | "authorization" | "collation"
        | "concurrently" | "freeze" | "tablesample" | "verbose" => next_is_open_paren,
        "array" => next_is_open_paren || next == Some(&SqlToken::Symbol('[')),
        // `x IS [NOT] DISTINCT FROM y`.
        "distinct" => matches!(previous_word, "is" | "not"),
        "from" => previous_word == "distinct" || (depth > 0 && follows_operand),
        // `x SIMILAR TO 'pattern'`.
        "to" => previous_word == "similar",
        // `timestamp WITH TIME ZONE` in a cast.
        "with" => next == Some(&SqlToken::Word("time".to_string())),
        // Inside a call: `cast(x AS text)`, `substring(x FOR 2)`, `overlay(...)`.
        "as" | "for" | "placing" | "using" => depth > 0 && follows_operand,
        // Lead a call's arguments: `trim(BOTH FROM x)`, `f(VARIADIC args)`.
        "both" | "leading" | "trailing" | "variadic" => depth > 0,
        _ => false,
    }
}

/// The reserved words `expression` uses as bare identifiers, each once.
fn unquoted_reserved_words(expression: &str) -> Vec<String> {
    let tokens = sql_expression_tokens(expression);
    let has_case = tokens.contains(&SqlToken::Word("case".to_string()));
    let mut found: Vec<String> = Vec::new();
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        match token {
            SqlToken::Symbol('(') => depth += 1,
            SqlToken::Symbol(')') => depth = depth.saturating_sub(1),
            SqlToken::Word(word) if PG_RESERVED_WORDS.contains(&word.as_str()) => {
                let previous = index.checked_sub(1).and_then(|at| tokens.get(at));
                // A qualified name may use any word: `t.to`.
                if previous == Some(&SqlToken::Symbol('.')) {
                    continue;
                }
                if !reserved_word_is_expression_syntax(
                    word,
                    previous,
                    tokens.get(index + 1),
                    depth,
                    has_case,
                ) && !found.contains(word)
                {
                    found.push(word.clone());
                }
            }
            _ => {}
        }
    }
    found
}

/// The content of a default that is one string literal, optionally cast. `None`
/// for anything else (a function call, an expression, a concatenation).
fn string_literal_default(default_value: &str) -> Option<String> {
    let rest = default_value.trim().strip_prefix('\'')?;
    let mut content = String::new();
    let mut chars = rest.char_indices().peekable();
    while let Some((at, ch)) = chars.next() {
        if ch != '\'' {
            content.push(ch);
            continue;
        }
        if chars.peek().is_some_and(|(_, next)| *next == '\'') {
            content.push('\'');
            chars.next();
            continue;
        }
        let tail = rest[at + 1..].trim_start();
        return (tail.is_empty() || tail.starts_with("::")).then_some(content);
    }
    None
}

/// Why PostgreSQL would refuse this default for an array column, if it would. An
/// array default is `'{...}'`, `ARRAY[...]`, NULL or an expression; a string that
/// is not an array literal fails with "malformed array literal", and a bare
/// number or boolean fails on its type.
fn array_default_problem(default_value: &str) -> Option<&'static str> {
    if let Some(content) = string_literal_default(default_value) {
        let content = content.trim();
        return (!content.starts_with('{') || !content.ends_with('}'))
            .then_some("is not an array literal (\"malformed array literal\")");
    }
    let bare = default_value.trim();
    (bare.eq_ignore_ascii_case("true")
        || bare.eq_ignore_ascii_case("false")
        || bare.parse::<f64>().is_ok())
    .then_some("is a scalar, not an array")
}

/// Types whose input function refuses the empty string, so `default_value: "''"`
/// stops the broker at startup. A custom type is left alone: it may accept it.
fn sql_type_refuses_empty_string(sql_type: &str) -> bool {
    let base = sql_type
        .trim()
        .split('(')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_uppercase();
    matches!(
        base.as_str(),
        "SMALLINT"
            | "INT"
            | "INTEGER"
            | "BIGINT"
            | "INT2"
            | "INT4"
            | "INT8"
            | "NUMERIC"
            | "DECIMAL"
            | "REAL"
            | "FLOAT"
            | "FLOAT4"
            | "FLOAT8"
            | "DOUBLE PRECISION"
            | "BOOLEAN"
            | "BOOL"
            | "UUID"
            | "DATE"
            | "TIME"
            | "TIMETZ"
            | "TIMESTAMP"
            | "TIMESTAMPTZ"
            | "JSON"
            | "JSONB"
            | "INET"
            | "CIDR"
    )
}

/// Lint kind for an option that is accepted and stored but changes nothing.
pub const OPTION_NOT_ENFORCED_KIND: &str = "option_not_enforced";

/// How many declaring locations one `option_not_enforced` finding names.
const UNENFORCED_LOCATIONS_SHOWN: usize = 5;

/// True when a free-text profile/policy option declares something. `none`
/// spells out "nothing", so it is not a declaration.
fn declares(value: &str) -> bool {
    let value = value.trim();
    !value.is_empty() && !value.eq_ignore_ascii_case("none")
}

/// Options the catalog accepts and stores in the manifest that no runtime path
/// acts on in this UDB version. A schema author who sets one may believe the
/// broker encrypts, audits, retains, restricts or shards data accordingly; it
/// does not. Each option yields ONE warning naming how many places declare it
/// (and the first few), so a catalog that sets it on every table stays readable.
/// Catalogs are never refused for these.
fn lint_unenforced_options(manifest: &CatalogManifest, items: &mut Vec<LintItem>) {
    let mut found: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
    let mut note = |option: &'static str, location: String| {
        found.entry(option).or_default().push(location);
    };
    // UDB's own tables are not the reader's to change.
    let own = |table: &&ManifestTable| !table.proto_package.starts_with("udb.core.");
    for table in manifest.tables.iter().filter(own) {
        let at = || format!("{}.{}", table.schema, table.table);
        let ts = &table.table_security;
        if declares(&ts.encryption_profile) {
            note("db_table_security.encryption_profile", at());
        }
        if declares(&ts.pii_profile) {
            note("db_table_security.pii_profile", at());
        }
        if ts.break_glass_visible {
            note("db_table_security.break_glass_visible", at());
        }
        if ts.export_eligible {
            note("db_table_security.export_eligible", at());
        }
        if declares(&ts.data_residency_policy_ref) {
            note("db_table_security.data_residency_policy_ref", at());
        }
        if table.security.audit_reads {
            note("security.audit_reads", at());
        }
        if table.security.audit_writes {
            note("security.audit_writes", at());
        }
        if table.security.retention_days > 0 {
            note("security.retention_days", at());
        }
        for column in &table.columns {
            let at = || format!("{}.{}.{}", table.schema, table.table, column.column_name);
            let cs = &column.security;
            if cs.consent_required {
                note("requires_consent (consent_required)", at());
            }
            // `data_purpose` is folded into the class `PURPOSE_LIMITED`, and
            // `sensitive` into `SENSITIVE` (its log masking IS enforced), so
            // neither derived value is reported as a declared data_class.
            match cs.data_class.trim() {
                "" | "SENSITIVE" => {}
                "PURPOSE_LIMITED" => note("data_purpose", at()),
                _ => note("data_class (security_classification / data_category)", at()),
            }
            if cs.retention_days > 0 {
                note("column retention_days", at());
            }
        }
    }
    for store in &manifest.stores {
        let keys: &[&'static str] = match store.store_kind.as_str() {
            "object" => &["kms_key_id", "acl", "presigned_ttl_seconds"],
            "vector" => &["shard_count", "replica_count", "on_disk"],
            _ => continue,
        };
        for option in &store.options {
            // The manifest keeps only options that were set (non-empty, non-zero, true).
            if let Some(key) = keys.iter().find(|key| **key == option.key) {
                note(
                    *key,
                    format!("{} store {}", store.store_kind, store.logical_name),
                );
            }
        }
    }
    for (option, locations) in found {
        let shown = locations
            .iter()
            .take(UNENFORCED_LOCATIONS_SHOWN)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let more = locations.len().saturating_sub(UNENFORCED_LOCATIONS_SHOWN);
        let more = if more > 0 {
            format!(" and {more} more")
        } else {
            String::new()
        };
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: OPTION_NOT_ENFORCED_KIND.to_string(),
            description: format!(
                "{option} is recorded but not enforced by this UDB version (declared {} time(s): {shown}{more}).",
                locations.len()
            ),
            suggestion: "Do not rely on this option for access control, retention, encryption, \
                         audit or placement; enforce it in the application, or remove it."
                .to_string(),
            ..LintItem::default()
        });
    }
}

/// The message-level findings the parser leaves as diagnostics, because the
/// manifest no longer holds the message it dropped. `udb lint` promotes a table
/// name two messages share to an error.
pub fn add_parser_findings(
    report: &mut LintReport,
    diagnostics: &[crate::parser::ParserDiagnostic],
) {
    for diagnostic in diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.code == crate::parser::DUPLICATE_TABLE_DIAGNOSTIC_CODE)
    {
        report.items.push(LintItem {
            severity: LintSeverity::Error,
            kind: diagnostic.code.clone(),
            description: diagnostic.message.clone(),
            suggestion: "Give each message its own table_name, or put one in a different schema."
                .to_string(),
            source_file: diagnostic.file.clone(),
            ..LintItem::default()
        });
        report.error_count += 1;
        report.passed = false;
    }
}

/// An enum of another proto package whose Go type has no import path: said here,
/// not first when `udb sdk generate` runs. A warning, because a project that
/// generates no Go is not affected.
pub fn add_enum_go_package_findings(
    report: &mut LintReport,
    entities: &[crate::runtime::sdk_manifest::EntityDescriptor],
) {
    for entity in entities {
        for column in &entity.columns {
            if !column.declared_in_proto
                || !column.enum_cross_package
                || column.enum_go_import.is_some()
                || column.enum_values.is_empty()
            {
                continue;
            }
            let is_key = entity
                .primary_keys
                .iter()
                .chain(entity.unique_keys.iter().flatten())
                .any(|key| {
                    column.field_name.eq_ignore_ascii_case(key)
                        || column.column_name.eq_ignore_ascii_case(key)
                });
            let sql_type = column.sql_type.trim().to_ascii_uppercase();
            let text = ["VARCHAR", "CHARACTER VARYING", "TEXT", "CHAR", "CITEXT"]
                .iter()
                .any(|prefix| sql_type.starts_with(prefix));
            let effect = if is_key && text {
                "`udb sdk generate --lang go` refuses it, because the field is part of a key"
            } else {
                "generated Go code cannot name its type and treats it as a number"
            };
            report.items.push(LintItem {
                severity: LintSeverity::Warning,
                kind: "enum_go_package_unknown".to_string(),
                table: entity.table.clone(),
                column: column.column_name.clone(),
                description: format!(
                    "{}.{} is the enum {} of another package, whose Go package is unknown: {effect}.",
                    entity.message_type,
                    column.field_name,
                    column.proto_type.trim_start_matches('.')
                ),
                suggestion: "Add `option go_package` to the proto file that declares the enum, \
                             and keep that file under the proto directory."
                    .to_string(),
                ..LintItem::default()
            });
            report.warning_count += 1;
        }
    }
}

// ── Column-level lint ─────────────────────────────────────────────────────────

fn lint_column(table: &ManifestTable, column: &ManifestColumn, items: &mut Vec<LintItem>) {
    // ── Default PostgreSQL refuses for the column's type ─────────────────────
    if !column.default_value.trim().is_empty() {
        let is_array = column.sql_type.trim_end().ends_with(']')
            || column
                .sql_type
                .trim_end()
                .to_ascii_uppercase()
                .ends_with(" ARRAY");
        let problem = if is_array {
            array_default_problem(&column.default_value)
        } else if string_literal_default(&column.default_value).as_deref() == Some("")
            && sql_type_refuses_empty_string(&column.sql_type)
        {
            Some("is the empty string, which this type cannot hold")
        } else {
            None
        };
        if let Some(problem) = problem {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "default_value_invalid_for_type".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                column: column.column_name.clone(),
                description: format!(
                    "{}.{}.{} default_value `{}` {problem} for sql_type {}; PostgreSQL refuses it \
                     when the table is created.",
                    table.schema,
                    table.table,
                    column.column_name,
                    column.default_value,
                    column.sql_type
                ),
                suggestion: if is_array {
                    "Use an array literal: default_value: \"'{}'\".".to_string()
                } else {
                    "Use a value of the column's type, or remove the default.".to_string()
                },
                source_file: table.source_file.clone(),
            });
        }
    }

    // ── PII not masked in logs ───────────────────────────────────────────────
    if column.security.is_pii && !column.security.mask_in_logs {
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: "pii_not_masked_in_logs".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            column: column.column_name.clone(),
            description: format!(
                "{}.{}.{} is marked `is_pii` but `mask_in_logs` is false — values may appear in plaintext application logs.",
                table.schema, table.table, column.column_name
            ),
            suggestion: "Set `mask_in_logs: true` on every PII field.".to_string(),
            source_file: table.source_file.clone(),
        });
    }

    // ── PII not encrypted at column level ────────────────────────────────────
    if column.security.is_pii && !column.encrypted && !column.security.is_encrypted {
        items.push(LintItem {
            severity: LintSeverity::Info,
            kind: "pii_not_encrypted".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            column: column.column_name.clone(),
            description: format!(
                "{}.{}.{} is PII but does not have column-level encryption enabled.",
                table.schema, table.table, column.column_name
            ),
            suggestion: "Consider `encrypted: true` for strong at-rest protection of PII values."
                .to_string(),
            source_file: table.source_file.clone(),
        });
    }

    // ── NOT NULL without default or backfill for non-PK column ───────────────
    if column.not_null
        && !column.is_primary
        && column.default_value.is_empty()
        && column.backfill_sql.is_empty()
        && !column.auto_increment
        && !column.is_identity
        && !column.generated
    {
        items.push(LintItem {
            severity: LintSeverity::Info,
            kind: "not_null_no_default".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            column: column.column_name.clone(),
            description: format!(
                "{}.{}.{} is NOT NULL without a `default_value` or `backfill_sql` — adding this to an existing table will require a full-table backfill pass.",
                table.schema, table.table, column.column_name
            ),
            suggestion: "Add `default_value` or `backfill_sql` to support zero-downtime delta migrations.".to_string(),
            source_file: table.source_file.clone(),
        });
    }

    // ── Blind index requires is_encrypted ────────────────────────────────────
    if column.security.is_blind_index && !column.security.is_encrypted && !column.encrypted {
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: "blind_index_without_encryption".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            column: column.column_name.clone(),
            description: format!(
                "{}.{}.{} has `is_blind_index: true` but the column itself is not encrypted — a blind index is only useful alongside an encrypted value.",
                table.schema, table.table, column.column_name
            ),
            suggestion: "Set `is_encrypted: true` on the primary column and keep the blind-index hash in a separate column.".to_string(),
            source_file: table.source_file.clone(),
        });
    }

    // ── JSONB columns should declare is_json ─────────────────────────────────
    let sql_upper = column.sql_type.to_ascii_uppercase();
    if (sql_upper == "JSONB" || sql_upper == "JSON") && !column.is_json {
        items.push(LintItem {
            severity: LintSeverity::Info,
            kind: "json_column_not_flagged".to_string(),
            schema: table.schema.clone(),
            table: table.table.clone(),
            column: column.column_name.clone(),
            description: format!(
                "{}.{}.{} uses sql_type='{}' but `is_json: true` is not set — UDB dynamic mapping uses the flag for safe serialisation.",
                table.schema, table.table, column.column_name, column.sql_type
            ),
            suggestion: "Set `is_json: true` in the column option to enable typed JSON handling in the UDB broker.".to_string(),
            source_file: table.source_file.clone(),
        });
    }
}

// ── Cross-store lint ─────────────────────────────────────────────────────────

fn lint_duplicate_stores(manifest: &CatalogManifest, items: &mut Vec<LintItem>) {
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for store in &manifest.stores {
        let key = format!(
            "{}:{}:{}",
            store.store_kind, store.backend, store.resource_name
        );
        *seen.entry(key.clone()).or_default() += 1;
        if seen[&key] == 2 {
            items.push(LintItem {
                severity: LintSeverity::Warning,
                kind: "duplicate_store_resource".to_string(),
                description: format!(
                    "Store resource '{}' (kind={} backend={}) is declared by more than one proto message — collection/index creation will be idempotent but configuration may diverge.",
                    store.resource_name, store.store_kind, store.backend
                ),
                suggestion: "Extract the shared store declaration into a single canonical proto message.".to_string(),
                ..LintItem::default()
            });
        }
    }
}

// ── Manifest routing lint ────────────────────────────────────────────────────

const SUPPORTED_PROJECTION_KINDS: &[&str] = &[
    "relational",
    "document",
    "vector",
    "graph",
    "columnar",
    "cache",
    "object",
];
const SUPPORTED_READ_POLICIES: &[&str] = &[
    POLICY_PRIMARY,
    POLICY_REPLICA,
    POLICY_CACHE_FIRST,
    "cache-first",
    "vector",
    "document",
    "graph",
    "analytics",
    "object",
    "fallback_chain",
    "fallback-chain",
    POLICY_PROJECTION,
];
const SUPPORTED_WRITE_POLICIES: &[&str] = &[
    POLICY_PRIMARY,
    POLICY_PROJECTION,
    "readonly",
    "read_only",
    "read-only",
    "dual_write",
    "dual-write",
    "outbox",
    POLICY_ASYNC_PROJECTION,
    "async-projection",
    "saga",
];
const SUPPORTED_FANOUT_POLICIES: &[&str] = &[
    POLICY_PRIMARY_ONLY,
    "primary-only",
    "dual_write",
    "dual-write",
    "outbox",
    POLICY_ASYNC_PROJECTION,
    "async-projection",
    "saga",
    POLICY_PROJECTION,
];
const SUPPORTED_CONSISTENCY_MODELS: &[&str] = &[
    POLICY_STRONG,
    POLICY_EVENTUAL,
    "read_your_writes",
    "read-your-writes",
    "bounded_staleness",
    "bounded-staleness",
    "backend_default",
    "backend-default",
];

fn lint_manifest_routing(manifest: &CatalogManifest, items: &mut Vec<LintItem>) {
    // Routing identity is the FULLY-QUALIFIED message name (`proto_package` +
    // message), never the bare short name. Keying by the short name conflated
    // unrelated packages that happen to reuse a name (e.g. consumer
    // `acme.authn.entity.v1.User` and embedded `udb.core.authn.entity.v1.User`),
    // fabricating `ambiguous_projection_write_owner` collisions across two
    // legitimately-distinct tables. A genuine same-FQN conflict is still grouped
    // together and still reported — only different FQNs are now separated.
    let mut table_by_message = BTreeMap::<String, &ManifestTable>::new();
    for table in &manifest.tables {
        table_by_message.insert(table.message_fqn(), table);
    }

    let declared_projections: Vec<&ManifestProjection> = if manifest.projections.is_empty() {
        manifest
            .tables
            .iter()
            .flat_map(|table| table.projections.iter())
            .collect()
    } else {
        manifest.projections.iter().collect()
    };

    let mut projections_by_message = BTreeMap::<String, Vec<&ManifestProjection>>::new();
    for projection in declared_projections {
        let fqn = projection.message_fqn();
        lint_projection_supported(projection, table_by_message.get(&fqn), items);
        projections_by_message
            .entry(fqn)
            .or_default()
            .push(projection);
    }

    for table in &manifest.tables {
        let projections = projections_by_message
            .get(&table.message_fqn())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if projections.is_empty() {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "missing_message_projection".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "{}.{} has no manifest projection; the broker cannot route reads or writes for message '{}'.",
                    table.schema, table.table, table.message_fqn()
                ),
                suggestion: "Declare at least one projection, usually the relational PostgreSQL projection for the base table.".to_string(),
                source_file: table.source_file.clone(),
                ..LintItem::default()
            });
            continue;
        }

        let write_owners: Vec<_> = projections
            .iter()
            .copied()
            .filter(|projection| projection.write_owner)
            .collect();
        if write_owners.is_empty() {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "missing_projection_write_owner".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "Message '{}' has {} projection(s) but none is marked as the write owner.",
                    table.message_fqn(),
                    projections.len()
                ),
                suggestion: "Mark exactly one primary projection as write_owner=true, or use a fan-out policy when more than one backend owns writes.".to_string(),
                source_file: table.source_file.clone(),
                ..LintItem::default()
            });
        }

        if write_owners.len() > 1
            && !write_owners
                .iter()
                .any(|projection| is_multi_write_fanout(&projection.fanout_policy))
        {
            items.push(LintItem {
                severity: LintSeverity::Error,
                kind: "ambiguous_projection_write_owner".to_string(),
                schema: table.schema.clone(),
                table: table.table.clone(),
                description: format!(
                    "Message '{}' has multiple write-owner projections but no dual-write, outbox, async-projection, or saga fan-out policy.",
                    table.message_fqn()
                ),
                suggestion: "Choose a single write owner, or set an explicit multi-backend fanout_policy for the owner set.".to_string(),
                source_file: table.source_file.clone(),
                ..LintItem::default()
            });
        }
    }
}

fn lint_projection_supported(
    projection: &ManifestProjection,
    table: Option<&&ManifestTable>,
    items: &mut Vec<LintItem>,
) {
    let (schema, table_name, source_file) = table
        .map(|table| {
            (
                table.schema.clone(),
                table.table.clone(),
                table.source_file.clone(),
            )
        })
        .unwrap_or_default();

    if !supported_value(&projection.projection_kind, SUPPORTED_PROJECTION_KINDS) {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "unsupported_projection_kind".to_string(),
            schema: schema.clone(),
            table: table_name.clone(),
            description: format!(
                "Projection for message '{}' uses unsupported projection_kind '{}'.",
                projection.message_fqn(),
                projection.projection_kind
            ),
            suggestion: "Use one of: relational, document, vector, graph, columnar, cache, object."
                .to_string(),
            source_file: source_file.clone(),
            ..LintItem::default()
        });
    }

    if supported_value(&projection.projection_kind, SUPPORTED_PROJECTION_KINDS)
        && !crate::runtime::projection::projection_target_supported(projection)
    {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "projection_backend_not_materialized".to_string(),
            schema: schema.clone(),
            table: table_name.clone(),
            description: format!(
                "Projection '{}' for message '{}' targets backend '{}' ({} projection), \
                 which the projection worker cannot write: every write would \
                 dead-letter with \"projection backend not supported\".",
                projection.resource_name,
                projection.message_fqn(),
                projection.backend,
                projection.projection_kind
            ),
            suggestion: format!(
                "Project onto one of: {}.",
                crate::runtime::projection::supported_projection_backends()
            ),
            source_file: source_file.clone(),
            ..LintItem::default()
        });
    }

    if !supported_value(&projection.read_policy, SUPPORTED_READ_POLICIES) {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "unsupported_projection_read_policy".to_string(),
            schema: schema.clone(),
            table: table_name.clone(),
            description: format!(
                "Projection '{}' for message '{}' uses unsupported read_policy '{}'.",
                projection.resource_name, projection.message_fqn(), projection.read_policy
            ),
            suggestion: "Use primary, replica, cache-first, vector, document, analytics, object, or fallback-chain.".to_string(),
            source_file: source_file.clone(),
            ..LintItem::default()
        });
    }

    if !supported_value(&projection.write_policy, SUPPORTED_WRITE_POLICIES) {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "unsupported_projection_write_policy".to_string(),
            schema: schema.clone(),
            table: table_name.clone(),
            description: format!(
                "Projection '{}' for message '{}' uses unsupported write_policy '{}'.",
                projection.resource_name,
                projection.message_fqn(),
                projection.write_policy
            ),
            suggestion:
                "Use primary, projection, readonly, dual-write, outbox, async-projection, or saga."
                    .to_string(),
            source_file: source_file.clone(),
            ..LintItem::default()
        });
    }

    if !supported_value(&projection.fanout_policy, SUPPORTED_FANOUT_POLICIES) {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "unsupported_projection_fanout_policy".to_string(),
            schema: schema.clone(),
            table: table_name.clone(),
            description: format!(
                "Projection '{}' for message '{}' uses unsupported fanout_policy '{}'.",
                projection.resource_name,
                projection.message_fqn(),
                projection.fanout_policy
            ),
            suggestion:
                "Use primary-only, dual-write, outbox, async-projection, saga, or projection."
                    .to_string(),
            source_file: source_file.clone(),
            ..LintItem::default()
        });
    }

    if !projection.consistency.model.is_empty()
        && !supported_value(&projection.consistency.model, SUPPORTED_CONSISTENCY_MODELS)
    {
        items.push(LintItem {
            severity: LintSeverity::Warning,
            kind: "unsupported_projection_consistency_model".to_string(),
            schema: schema.clone(),
            table: table_name.clone(),
            description: format!(
                "Projection '{}' for message '{}' declares unknown consistency model '{}'.",
                projection.resource_name, projection.message_fqn(), projection.consistency.model
            ),
            suggestion: "Use strong, eventual, read-your-writes, bounded-staleness, backend-default, or document the backend-specific alternative in projection options.".to_string(),
            source_file: source_file.clone(),
            ..LintItem::default()
        });
    }

    if projection.write_owner
        && supported_value(
            &projection.write_policy,
            &["readonly", "read_only", "read-only"],
        )
    {
        items.push(LintItem {
            severity: LintSeverity::Error,
            kind: "readonly_projection_marked_write_owner".to_string(),
            schema,
            table: table_name,
            description: format!(
                "Projection '{}' for message '{}' is readonly but is also marked as write_owner.",
                projection.resource_name,
                projection.message_fqn()
            ),
            suggestion:
                "Either clear write_owner or change write_policy to primary/projection/fan-out."
                    .to_string(),
            source_file,
            ..LintItem::default()
        });
    }
}

fn supported_value(value: &str, allowed: &[&str]) -> bool {
    let normalized = value.trim().to_ascii_lowercase();
    allowed.iter().any(|allowed| normalized == *allowed)
}

fn is_multi_write_fanout(value: &str) -> bool {
    supported_value(
        value,
        &[
            "dual_write",
            "dual-write",
            "outbox",
            "async_projection",
            "async-projection",
            "saga",
        ],
    )
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn generated_at_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

// ── GAP 13: Unknown annotation key lint ───────────────────────────────────────

/// All known table-level annotation keys.  When a proto declares a key that is
/// not in this set, UDB will silently ignore it and the intended behaviour will
/// never be applied.  The lint emits a Warning so the author is alerted early.
const KNOWN_TABLE_KEYS: &[&str] = &[
    "table_name",
    "schema",
    "migration_order",
    "soft_delete",
    "soft_delete_column",
    "audit_fields",
    "enable_rls",
    "force_rls",
    "unlogged",
    "tablespace",
    "previous_table_name",
    "allow_drop",
    "cross_project_shared",
    "partition_by",
    "partition_column",
    "partition_interval",
    "partition_premake",
    "partition_default",
    "partition_retention_months",
    "retention_days",
    "replica_hint",
    "cdc_topic",
    "required_scope",
    "vector_store",
    "classification_level",
    "audit_writes",
    "audit_reads",
    "encryption_required",
    "table_comment",
    "migration_dir",
];

/// All known column-level annotation keys.
const KNOWN_COLUMN_KEYS: &[&str] = &[
    "column_name",
    "sql_type",
    "not_null",
    "unique",
    "primary_key",
    "auto_increment",
    "is_array",
    "default",
    "default_value",
    "check",
    "check_constraint",
    "collation",
    "enum_values",
    "comment",
    "exclude_from_insert",
    "exclude_from_update",
    "encrypted",
    "is_json",
    "is_jsonb",
    "json_path_ops",
    "is_tsvector",
    "tsvector_language",
    "tsvector_source_columns",
    "tsvector_source_column",
    "trigram_index",
    "references",
    "on_delete",
    "on_update",
    "is_pii",
    "is_encrypted",
    "is_blind_index",
    "mask_in_logs",
    "data_class",
    "consent_required",
    "field_retention_days",
    "previous_column_name",
    "backfill_sql",
    "using_expression",
    "allow_drop",
    "generated",
    "generated_expr",
    "is_identity",
];

/// Warn when a table or column option declares a key that UDB does not recognise.
/// This is a best-effort static lint; it cannot catch all typos because option
/// names are validated against a fixed allowlist.
pub fn lint_unknown_annotation_keys(manifest: &CatalogManifest, items: &mut Vec<LintItem>) {
    let known_key_count = KNOWN_TABLE_KEYS.len() + KNOWN_COLUMN_KEYS.len();
    debug_assert!(known_key_count > 0);

    // The manifest has already lost the raw annotation keys by this point
    // (they have been normalised into typed fields), so this lint operates
    // on the *presence* of empty/default values for fields that *should* be
    // set when a key is provided.  A full key-level check requires access to
    // the raw proto AST, which is available at parse time.
    //
    // What we CAN do here: warn when a column declares is_jsonb but the
    // sql_type is not JSONB, and vice-versa (annotation/type mismatch).
    for table in &manifest.tables {
        for column in &table.columns {
            let sql_upper = column.sql_type.to_ascii_uppercase();

            // is_jsonb on a non-JSONB column
            if column.is_jsonb && sql_upper != "JSONB" {
                items.push(LintItem {
                    severity: LintSeverity::Warning,
                    kind: "is_jsonb_type_mismatch".to_string(),
                    schema: table.schema.clone(),
                    table: table.table.clone(),
                    column: column.column_name.clone(),
                    description: format!(
                        "{}.{}.{} declares is_jsonb=true but sql_type='{}' is not JSONB — GIN index will still be generated but the DDL may be invalid.",
                        table.schema, table.table, column.column_name, column.sql_type
                    ),
                    suggestion: "Change sql_type to JSONB or remove is_jsonb annotation.".to_string(),
                    source_file: table.source_file.clone(),
                });
            }
            // JSONB type without is_jsonb flag (already caught by json_column_not_flagged
            // in the column lint, but this variant is more specific to JSONB)
            if (sql_upper == "JSONB") && !column.is_jsonb && !column.is_json {
                items.push(LintItem {
                    severity: LintSeverity::Warning,
                    kind: "jsonb_missing_is_jsonb".to_string(),
                    schema: table.schema.clone(),
                    table: table.table.clone(),
                    column: column.column_name.clone(),
                    description: format!(
                        "{}.{}.{} has sql_type=JSONB but neither is_json nor is_jsonb is set — the UDB broker will not generate a GIN index and JSON binding may be incorrect.",
                        table.schema, table.table, column.column_name
                    ),
                    suggestion: "Add `is_jsonb: true` to the column option block.".to_string(),
                    source_file: table.source_file.clone(),
                });
            }
            // tsvector_source_columns without is_tsvector
            if !column.tsvector_source_columns.is_empty() && !column.is_tsvector {
                items.push(LintItem {
                    severity: LintSeverity::Warning,
                    kind: "tsvector_source_without_is_tsvector".to_string(),
                    schema: table.schema.clone(),
                    table: table.table.clone(),
                    column: column.column_name.clone(),
                    description: format!(
                        "{}.{}.{} declares tsvector_source_columns but is_tsvector is not set — the FTS expression index will not be generated.",
                        table.schema, table.table, column.column_name
                    ),
                    suggestion: "Add `is_tsvector: true` to the column option block.".to_string(),
                    source_file: table.source_file.clone(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::manifest::{ManifestConsistency, ManifestProjection};

    fn base_projection(write_owner: bool) -> ManifestProjection {
        ManifestProjection {
            message_type: "Patient".to_string(),
            projection_kind: "relational".to_string(),
            backend: "postgres".to_string(),
            resource_name: "public.patients".to_string(),
            read_policy: "primary".to_string(),
            write_policy: "primary".to_string(),
            fanout_policy: "primary_only".to_string(),
            consistency: ManifestConsistency {
                model: "strong".to_string(),
                read_your_writes: true,
                ..ManifestConsistency::default()
            },
            write_owner,
            ..ManifestProjection::default()
        }
    }

    fn base_manifest(projections: Vec<ManifestProjection>) -> CatalogManifest {
        CatalogManifest {
            tables: vec![ManifestTable {
                message_name: "Patient".to_string(),
                schema: "public".to_string(),
                table: "patients".to_string(),
                columns: vec![ManifestColumn {
                    field_name: "id".to_string(),
                    column_name: "id".to_string(),
                    proto_type: "string".to_string(),
                    sql_type: "UUID".to_string(),
                    is_primary: true,
                    field_number: 1,
                    ..ManifestColumn::default()
                }],
                primary_key: vec!["id".to_string()],
                projections: projections.clone(),
                ..ManifestTable::default()
            }],
            projections,
            ..CatalogManifest::default()
        }
    }

    fn has_kind(report: &LintReport, kind: &str) -> bool {
        report.items.iter().any(|item| item.kind == kind)
    }

    /// C1: a misspelled option and a PII column in payload_fields warn; a
    /// payload/fts list naming a missing or encrypted column is an error.
    #[test]
    fn projection_option_rules() {
        let option = |key: &str, value: &str| crate::generation::manifest::ManifestStoreOption {
            key: key.to_string(),
            value: value.to_string(),
        };
        let mut projection = base_projection(false);
        projection.backend = "qdrant".to_string();
        projection.options = vec![
            option("payload_field", "id"),
            option("payload_fields", "id, nope, ssn"),
            option("fts_columns", "secret"),
        ];
        let mut manifest = base_manifest(vec![projection]);
        let table = &mut manifest.tables[0];
        let mut ssn = table.columns[0].clone();
        ssn.field_name = "ssn".to_string();
        ssn.column_name = "ssn".to_string();
        ssn.is_primary = false;
        ssn.sql_type = "TEXT".to_string();
        ssn.security.is_pii = true;
        let mut secret = ssn.clone();
        secret.field_name = "secret".to_string();
        secret.column_name = "secret".to_string();
        secret.security.is_pii = false;
        secret.encrypted = true;
        table.columns.push(ssn);
        table.columns.push(secret);
        let report = lint_catalog(&manifest);
        assert!(has_kind(&report, "projection_option_unknown"));
        assert!(has_kind(&report, "projection_option_column_missing"));
        assert!(has_kind(&report, "projection_option_column_sensitive"));
        assert!(has_kind(&report, "projection_option_column_encrypted"));
        assert!(!report.passed);
    }

    /// 0.6.0: the `from_label` / `to_label` option aliases are errors that name
    /// the typed replacement, not warnings the runtime still honours.
    #[test]
    fn removed_edge_label_aliases_are_errors_naming_the_typed_field() {
        let option = |key: &str, value: &str| crate::generation::manifest::ManifestStoreOption {
            key: key.to_string(),
            value: value.to_string(),
        };
        let mut projection = base_projection(false);
        projection.backend = "neo4j".to_string();
        projection.options = vec![
            option("from_label", "Doctor"),
            option("to_label", "Patient"),
        ];
        let report = lint_catalog(&base_manifest(vec![projection]));
        let removed: Vec<&LintItem> = report
            .items
            .iter()
            .filter(|item| item.kind == "projection_option_removed_alias")
            .collect();
        assert_eq!(removed.len(), 2, "{:?}", report.items);
        assert!(
            removed
                .iter()
                .all(|item| item.severity == LintSeverity::Error)
        );
        assert!(removed[0].suggestion.contains("edge_source_label"));
        assert!(removed[1].suggestion.contains("edge_target_label"));
        assert!(!has_kind(&report, "projection_option_unknown"));
        assert!(!report.passed);
    }

    fn store(store_kind: &str, backend: &str) -> crate::generation::manifest::ManifestStore {
        crate::generation::manifest::ManifestStore {
            store_kind: store_kind.to_string(),
            backend: backend.to_string(),
            logical_name: "Patient".to_string(),
            owner_schema: "public".to_string(),
            owner_table: "patients".to_string(),
            ..Default::default()
        }
    }

    fn backend_findings(report: &LintReport) -> Vec<&LintItem> {
        report
            .items
            .iter()
            .filter(|item| item.kind == "backend_not_implemented")
            .collect()
    }

    /// The bug: MILVUS / PGVECTOR / MEMGRAPH / ARANGODB passed lint because an
    /// unrecognised name fell back to the store kind's default backend, and the
    /// only rejected state (KnownUnsupported) is unreachable for known kinds.
    #[test]
    fn lint_rejects_store_backends_with_no_runtime_support() {
        for (kind, backend) in [
            ("vector", "milvus"),
            ("vector", "pgvector"),
            ("graph", "memgraph"),
            ("graph", "arangodb"),
            ("nosql", "dynamodb"),
            ("timeseries", "timescaledb"),
        ] {
            let mut manifest = base_manifest(vec![base_projection(true)]);
            manifest.stores = vec![store(kind, backend)];
            let report = lint_catalog(&manifest);
            let findings = backend_findings(&report);
            assert_eq!(findings.len(), 1, "{kind}/{backend}: {:?}", report.items);
            assert_eq!(findings[0].severity, LintSeverity::Error);
            assert!(findings[0].description.contains(backend));
            assert!(!report.passed);
        }
    }

    #[test]
    fn lint_accepts_runtime_backends_and_the_store_default() {
        for (kind, backend) in [
            ("vector", "qdrant"),
            ("graph", "neo4j"),
            ("cache", "redis"),
            // `STORAGE_BACKEND_AZURE_BLOB` normalizes to `azure_blob`.
            ("storage", "azure_blob"),
            ("vector", "unspecified"),
            ("vector", ""),
        ] {
            let mut manifest = base_manifest(vec![base_projection(true)]);
            manifest.stores = vec![store(kind, backend)];
            let report = lint_catalog(&manifest);
            assert!(
                backend_findings(&report)
                    .iter()
                    .all(|item| item.severity != LintSeverity::Error),
                "{kind}/{backend}: {:?}",
                report.items
            );
        }
    }

    #[test]
    fn lint_rejects_projections_the_worker_cannot_materialize() {
        let projection = |backend: &str| ManifestProjection {
            projection_kind: "vector".to_string(),
            backend: backend.to_string(),
            resource_name: "patient_vectors".to_string(),
            read_policy: "vector".to_string(),
            write_policy: "projection".to_string(),
            fanout_policy: "async_projection".to_string(),
            write_owner: false,
            ..base_projection(false)
        };
        for backend in ["weaviate", "milvus"] {
            let report = lint_catalog(&base_manifest(vec![
                base_projection(true),
                projection(backend),
            ]));
            assert!(
                has_kind(&report, "projection_backend_not_materialized"),
                "{backend}: {:?}",
                report.items
            );
        }
        let report = lint_catalog(&base_manifest(vec![
            base_projection(true),
            projection("qdrant"),
        ]));
        assert!(!has_kind(&report, "projection_backend_not_materialized"));
    }

    #[test]
    fn lint_manifest_routing_requires_write_owner() {
        let report = lint_catalog(&base_manifest(vec![base_projection(false)]));

        assert!(has_kind(&report, "missing_projection_write_owner"));
        assert!(!report.passed);
    }

    #[test]
    fn lint_manifest_routing_rejects_unsupported_projection_policy() {
        let mut projection = base_projection(true);
        projection.read_policy = "nearest_moon".to_string();
        projection.projection_kind = "spreadsheet".to_string();

        let report = lint_catalog(&base_manifest(vec![projection]));

        assert!(has_kind(&report, "unsupported_projection_kind"));
        assert!(has_kind(&report, "unsupported_projection_read_policy"));
        assert!(!report.passed);
    }

    #[test]
    fn lint_manifest_routing_rejects_ambiguous_write_owners() {
        let primary = base_projection(true);
        let mut document = base_projection(true);
        document.projection_kind = "document".to_string();
        document.backend = "mongodb".to_string();
        document.resource_name = "patients".to_string();

        let report = lint_catalog(&base_manifest(vec![primary, document]));

        assert!(has_kind(&report, "ambiguous_projection_write_owner"));
        assert!(!report.passed);
    }

    #[test]
    fn lint_manifest_routing_allows_explicit_fanout_owner_set() {
        let primary = base_projection(true);
        let mut document = base_projection(true);
        document.projection_kind = "document".to_string();
        document.backend = "mongodb".to_string();
        document.resource_name = "patients".to_string();
        document.fanout_policy = "outbox".to_string();

        let report = lint_catalog(&base_manifest(vec![primary, document]));

        assert!(!has_kind(&report, "ambiguous_projection_write_owner"));
    }

    // ── UDB-SRV-003: FQN-keyed composition & collision ────────────────────────

    /// One relational, write-owner table + projection keyed by the FULLY-QUALIFIED
    /// message name (`proto_package.message`). Mirrors what `build_manifest_projections`
    /// emits for a real proto: a single primary write-owner relational projection
    /// carrying the owning package.
    fn fqn_table(proto_package: &str, message: &str, schema: &str, table: &str) -> ManifestTable {
        let projection = ManifestProjection {
            message_type: message.to_string(),
            proto_package: proto_package.to_string(),
            projection_kind: "relational".to_string(),
            backend: "postgres".to_string(),
            resource_name: format!("{schema}.{table}"),
            read_policy: "primary".to_string(),
            write_policy: "primary".to_string(),
            fanout_policy: "primary_only".to_string(),
            consistency: ManifestConsistency {
                model: "strong".to_string(),
                read_your_writes: true,
                ..ManifestConsistency::default()
            },
            write_owner: true,
            ..ManifestProjection::default()
        };
        ManifestTable {
            message_name: message.to_string(),
            proto_package: proto_package.to_string(),
            schema: schema.to_string(),
            table: table.to_string(),
            columns: vec![ManifestColumn {
                field_name: "id".to_string(),
                column_name: "id".to_string(),
                proto_type: "string".to_string(),
                sql_type: "UUID".to_string(),
                is_primary: true,
                field_number: 1,
                ..ManifestColumn::default()
            }],
            primary_key: vec!["id".to_string()],
            projections: vec![projection],
            ..ManifestTable::default()
        }
    }

    fn manifest_of(tables: Vec<ManifestTable>) -> CatalogManifest {
        let projections = tables
            .iter()
            .flat_map(|table| table.projections.iter().cloned())
            .collect();
        CatalogManifest {
            tables,
            projections,
            ..CatalogManifest::default()
        }
    }

    /// Embedded `udb.core.authn.entity.v1.User` and consumer
    /// `acme.authn.entity.v1.User` (same SHORT name, different package) compose
    /// cleanly: no fabricated write-owner collision, and each maps to a DISTINCT
    /// resource keyed by its FQN. Reverting the FQN keying re-collapses both under
    /// bare `User`, which fails with `ambiguous_projection_write_owner`.
    #[test]
    fn distinct_fqns_sharing_short_name_compose_without_collision() {
        let consumer = fqn_table("acme.authn.entity.v1", "User", "authn", "users");
        let embedded = fqn_table("udb.core.authn.entity.v1", "User", "udb_authn", "users");
        let session_c = fqn_table("acme.authn.entity.v1", "Session", "authn", "sessions");
        let session_e = fqn_table(
            "udb.core.authn.entity.v1",
            "Session",
            "udb_authn",
            "sessions",
        );
        // UDB-CAT-001 acceptance pair: the exact message the consumer's A/B
        // probe renamed to unbrick v0.4.14 startup — it must now compose as-is.
        let otp_c = fqn_table("acme.authn.entity.v1", "OTP", "authn", "otps");
        let otp_e = fqn_table("udb.core.authn.entity.v1", "OTP", "udb_authn", "otps");

        let report = lint_catalog(&manifest_of(vec![
            consumer, embedded, session_c, session_e, otp_c, otp_e,
        ]));

        // Cross-schema physical-name reuse is legal — the old schema-blind
        // duplicate warning must not fire for a valid composed catalog.
        assert!(
            !has_kind(&report, "duplicate_physical_table_identity"),
            "cross-schema table-name reuse is legal: {:#?}",
            report.items
        );

        assert!(
            !has_kind(&report, "ambiguous_projection_write_owner"),
            "different FQNs sharing a short name must NOT collide: {:#?}",
            report.items
        );
        assert!(!has_kind(&report, "missing_projection_write_owner"));
        assert!(!has_kind(&report, "missing_message_projection"));
        assert_eq!(
            report.error_count, 0,
            "merged catalog must lint clean: {:#?}",
            report.items
        );

        // Distinct mapped resources, keyed by FQN.
        let resources: std::collections::BTreeSet<_> = manifest_of(vec![
            fqn_table("acme.authn.entity.v1", "User", "authn", "users"),
            fqn_table("udb.core.authn.entity.v1", "User", "udb_authn", "users"),
        ])
        .projections
        .iter()
        .map(|p| (p.message_fqn(), p.resource_name.clone()))
        .collect();
        assert!(resources.contains(&(
            "acme.authn.entity.v1.User".to_string(),
            "authn.users".to_string()
        )));
        assert!(resources.contains(&(
            "udb.core.authn.entity.v1.User".to_string(),
            "udb_authn.users".to_string()
        )));
    }

    /// UDB-CAT-001 full acceptance: the consumer's `User`/`Session`/`OTP` twins
    /// composed with the REAL embedded native catalog (all native schemas, not a
    /// synthetic pair) must lint with zero errors — i.e. `udb serve` would pass
    /// `PROTO_CHECKSUM_LINT` without renaming any consumer message — and the
    /// runtime resolver must route each FQN to its own table while refusing the
    /// ambiguous bare name instead of first-wins misrouting.
    #[test]
    fn consumer_short_name_twins_compose_with_real_embedded_native_catalog() {
        let native = crate::runtime::native_catalog::native_manifest();
        let mut tables = vec![
            fqn_table("acme.authn.entity.v1", "User", "authn", "users"),
            fqn_table("acme.authn.entity.v1", "Session", "authn", "sessions"),
            fqn_table("acme.authn.entity.v1", "OTP", "authn", "otps"),
        ];
        tables.extend(native.tables.iter().cloned());
        let mut manifest = manifest_of(tables);
        manifest.checksum_sha256 = "cat001-real-native-compose".to_string();

        let report = lint_catalog(&manifest);
        let errors: Vec<_> = report
            .items
            .iter()
            .filter(|item| matches!(item.severity, LintSeverity::Error))
            .collect();
        assert_eq!(
            report.error_count, 0,
            "composed consumer+native catalog must lint clean: {errors:#?}"
        );

        let consumer_otp = crate::generation::manifest_index::table_for_message(
            &manifest,
            "acme.authn.entity.v1.OTP",
        )
        .expect("consumer OTP FQN resolves");
        assert_eq!(consumer_otp.schema, "authn");
        let native_otp = crate::generation::manifest_index::table_for_message(
            &manifest,
            "udb.core.authn.entity.v1.OTP",
        )
        .expect("embedded OTP FQN resolves");
        assert_eq!(native_otp.schema, "udb_authn");
        assert!(
            crate::generation::manifest_index::table_for_message(&manifest, "OTP").is_none(),
            "ambiguous bare short name must refuse, not first-wins"
        );
    }

    /// The real collision guard is preserved: two write-owner projections that
    /// resolve to the SAME FQN with no multi-write fan-out are still an error
    /// before migration. FQN keying separates different FQNs; it does not soften a
    /// genuine same-identity conflict.
    #[test]
    fn same_fqn_incompatible_projections_still_fail() {
        let mut table = fqn_table("acme.authn.entity.v1", "User", "authn", "users");
        // A second, conflicting write-owner projection for the SAME message FQN.
        table.projections.push(ManifestProjection {
            message_type: "User".to_string(),
            proto_package: "acme.authn.entity.v1".to_string(),
            projection_kind: "document".to_string(),
            backend: "mongodb".to_string(),
            resource_name: "authn.users_doc".to_string(),
            read_policy: "document".to_string(),
            write_policy: "primary".to_string(),
            fanout_policy: "primary_only".to_string(),
            write_owner: true,
            ..ManifestProjection::default()
        });

        let report = lint_catalog(&manifest_of(vec![table]));

        assert!(
            has_kind(&report, "ambiguous_projection_write_owner"),
            "same-FQN conflicting write owners must still fail: {:#?}",
            report.items
        );
        assert!(!report.passed);
    }

    fn check_findings(report: &LintReport) -> Vec<&LintItem> {
        report
            .items
            .iter()
            .filter(|item| item.kind == "check_unquoted_reserved_word")
            .collect()
    }

    fn table_with_check(expression: &str) -> ManifestTable {
        let mut table = fqn_table("acme.mail.v1", "Message", "mail", "messages");
        table.columns.push(ManifestColumn {
            field_name: "to".to_string(),
            column_name: "to".to_string(),
            sql_type: "TEXT".to_string(),
            ..ManifestColumn::default()
        });
        table.checks = vec![crate::generation::manifest::ManifestCheck {
            name: "chk_messages_to".to_string(),
            expression: expression.to_string(),
        }];
        table
    }

    /// PostgreSQL refuses `CHECK (to IN (...))` at startup, so lint must too.
    #[test]
    fn lint_refuses_an_unquoted_reserved_word_in_a_check() {
        let report = lint_catalog(&manifest_of(vec![table_with_check(
            "to IN ('alice', 'bob')",
        )]));
        let findings = check_findings(&report);
        assert_eq!(findings.len(), 1, "{:#?}", report.items);
        assert_eq!(findings[0].severity, LintSeverity::Error);
        assert_eq!(findings[0].column, "to");
        assert!(findings[0].description.contains("`to`"));
        assert!(!report.passed);

        // The fix the finding names passes.
        let report = lint_catalog(&manifest_of(vec![table_with_check(
            "\"to\" IN ('alice', 'bob')",
        )]));
        assert!(check_findings(&report).is_empty(), "{:#?}", report.items);
    }

    #[test]
    fn check_reserved_word_scan_accepts_expression_syntax() {
        for expression in [
            "status IN ('a', 'b') AND NOT archived",
            "a IS NOT NULL OR b IS NULL",
            "a IS DISTINCT FROM b",
            "a IS NOT DISTINCT FROM b",
            "code SIMILAR TO '[a-z]+'",
            "name LIKE 'to%' OR name ILIKE 'from%'",
            "username ~ '^[a-z][a-z0-9._-]{2,79}$'",
            "CASE WHEN kind = 'x' THEN total > 0 ELSE TRUE END",
            "EXTRACT(year FROM created_at) > 2000",
            "substring(code FROM 1 FOR 2) = 'ab'",
            "trim(BOTH FROM name) <> ''",
            "CAST(total AS numeric) > 0",
            "total = ANY (ARRAY[1, 2])",
            "tags = ARRAY['a']::text[]",
            "left(code, 2) = 'ab' AND right(code, 1) = 'z'",
            "created_at::timestamp with time zone < CURRENT_TIMESTAMP",
            "name COLLATE \"C\" = 'x'",
            "m.to = 'x'",
            "\"to\" <> \"from\"",
            "note <> 'select from to where'",
            "note <> 'it''s to'",
            "num_nonnulls(a, b) <= 1",
            "name NOT LIKE 'x%' AND code NOT IN ('a') AND tag NOT ILIKE 'y'",
            "x BETWEEN SYMMETRIC 1 AND 5",
            "a ISNULL OR b NOTNULL",
            "(a, b) OVERLAPS (c, d)",
            "CASE WHEN a THEN 'x' ELSE (b) END = 'x'",
        ] {
            assert_eq!(
                unquoted_reserved_words(expression),
                Vec::<String>::new(),
                "{expression}"
            );
        }
    }

    #[test]
    fn check_reserved_word_scan_names_bare_identifiers() {
        for (expression, word) in [
            ("to IN ('a')", "to"),
            ("TO IN ('a')", "to"),
            ("from <> 'a'", "from"),
            ("(from IN ('a'))", "from"),
            ("a = 1 AND from = 2", "from"),
            ("user = 'x'", "user"),
            ("order > 0", "order"),
            ("group IS NOT NULL", "group"),
            ("end > start_at", "end"),
            ("all = 1", "all"),
            ("default = 'x'", "default"),
            ("in > 0", "in"),
            ("is = 1", "is"),
            ("a = 1 AND like = 'x'", "like"),
            ("a = 1 OR and = 2", "and"),
            ("CASE WHEN end > 0 THEN 1 ELSE 0 END = 1", "end"),
        ] {
            assert_eq!(
                unquoted_reserved_words(expression),
                vec![word.to_string()],
                "{expression}"
            );
        }
    }

    /// A generated check quotes only what must be quoted: the checksum of every
    /// other column's expression stays the same.
    #[test]
    fn generated_check_column_reference_quotes_only_reserved_words() {
        assert_eq!(check_column_reference("to"), "\"to\"");
        assert_eq!(check_column_reference("Order"), "\"Order\"");
        assert_eq!(check_column_reference("status"), "status");
    }

    fn column_with_default(sql_type: &str, default_value: &str) -> ManifestTable {
        let mut table = fqn_table("acme.mail.v1", "Message", "mail", "messages");
        table.columns.push(ManifestColumn {
            field_name: "c".to_string(),
            column_name: "c".to_string(),
            sql_type: sql_type.to_string(),
            default_value: default_value.to_string(),
            ..ManifestColumn::default()
        });
        table
    }

    fn default_findings(sql_type: &str, default_value: &str) -> Vec<LintItem> {
        lint_catalog(&manifest_of(vec![column_with_default(
            sql_type,
            default_value,
        )]))
        .items
        .into_iter()
        .filter(|item| item.kind == "default_value_invalid_for_type")
        .collect()
    }

    /// `TEXT[] DEFAULT ''` stops the broker at startup with "malformed array
    /// literal".
    #[test]
    fn lint_refuses_a_default_that_is_not_an_array_literal() {
        for bad in ["''", "'a'", "'{a'", "'x'::text[]", "0", "1.5", "true"] {
            let findings = default_findings("TEXT[]", bad);
            assert_eq!(findings.len(), 1, "TEXT[] DEFAULT {bad}");
            assert_eq!(findings[0].severity, LintSeverity::Error);
            assert_eq!(findings[0].column, "c");
        }
        for good in [
            "'{}'",
            "'{}'::text[]",
            "'{a,b}'",
            "ARRAY[]::text[]",
            "ARRAY['a']",
            "NULL",
            "my_default()",
        ] {
            assert!(
                default_findings("TEXT[]", good).is_empty(),
                "TEXT[] DEFAULT {good}"
            );
        }
    }

    #[test]
    fn lint_refuses_an_empty_string_default_only_where_the_type_cannot_hold_it() {
        for sql_type in ["UUID", "INTEGER", "BOOLEAN", "JSONB", "TIMESTAMPTZ"] {
            assert_eq!(default_findings(sql_type, "''").len(), 1, "{sql_type}");
        }
        for sql_type in ["TEXT", "VARCHAR(40)", "CITEXT", "my_enum"] {
            assert!(default_findings(sql_type, "''").is_empty(), "{sql_type}");
        }
        assert!(default_findings("JSONB", "'[]'").is_empty());
        assert!(default_findings("INTEGER", "0").is_empty());
    }

    #[test]
    fn an_enum_without_a_go_package_is_reported_at_lint_time() {
        let root = std::env::temp_dir().join(format!("udb-lint-enum-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).expect("create scratch proto dir");
        for (file, text) in [
            (
                "bare.proto",
                "syntax = \"proto3\";\npackage acme.bare.v1;\nenum State {\n  STATE_UNSPECIFIED = 0;\n}\n",
            ),
            (
                "geo.proto",
                "syntax = \"proto3\";\npackage acme.geo.v1;\noption go_package = \"acme.test/geo;geov1\";\nenum Region {\n  REGION_UNSPECIFIED = 0;\n}\n",
            ),
            (
                "order.proto",
                r#"syntax = "proto3";
package acme.order.v1;
message Order {
  option (table) = { table_name: "orders" schema_name: "acme" migration_order: 1 };
  string id = 1;
  acme.bare.v1.State state = 2;
  acme.geo.v1.Region region = 3;
}
"#,
            ),
        ] {
            std::fs::write(root.join(file), text).expect("write proto");
        }
        let entities = crate::runtime::sdk_manifest::entity_manifest_from_proto_dir(&root)
            .expect("build descriptors");
        std::fs::remove_dir_all(&root).ok();
        let mut report = LintReport {
            passed: true,
            ..LintReport::default()
        };
        add_enum_go_package_findings(&mut report, &entities);
        assert_eq!(report.items.len(), 1, "{:#?}", report.items);
        assert_eq!(report.items[0].column, "state");
        assert!(report.items[0].description.contains("acme.bare.v1.State"));
        assert_eq!(report.warning_count, 1);
        assert!(report.passed);
    }

    #[test]
    fn a_table_name_two_messages_share_fails_the_lint_report() {
        let mut report = lint_catalog(&manifest_of(vec![fqn_table(
            "acme.notes.v1",
            "Note",
            "notes",
            "notes",
        )]));
        assert!(report.passed, "{:#?}", report.items);
        add_parser_findings(
            &mut report,
            &[
                crate::parser::ParserDiagnostic {
                    file: "proto/notes.proto".to_string(),
                    line: 1,
                    column: 1,
                    code: "unrelated_style_note".to_string(),
                    message: "not a duplicate".to_string(),
                },
                crate::parser::ParserDiagnostic {
                    file: "proto/draft.proto".to_string(),
                    line: 1,
                    column: 1,
                    code: crate::parser::DUPLICATE_TABLE_DIAGNOSTIC_CODE.to_string(),
                    message: "acme.notes.v1.Draft and acme.notes.v1.Note share notes.notes"
                        .to_string(),
                },
            ],
        );
        assert!(!report.passed);
        assert_eq!(report.error_count, 1);
        assert!(has_kind(
            &report,
            crate::parser::DUPLICATE_TABLE_DIAGNOSTIC_CODE
        ));
    }

    /// The real native catalog must stay clean under the new checks: lint also
    /// gates broker startup.
    #[test]
    fn real_native_catalog_has_no_invalid_defaults_or_bare_reserved_words() {
        let report = lint_catalog(&crate::runtime::native_catalog::native_manifest());
        let found: Vec<_> = report
            .items
            .iter()
            .filter(|item| {
                item.kind == "check_unquoted_reserved_word"
                    || item.kind == "default_value_invalid_for_type"
            })
            .collect();
        assert!(found.is_empty(), "{found:#?}");
    }

    /// The merged lint exposes EVERY finding as an individual, operator-readable
    /// item (kind + FQN + schema/table) — not just aggregate counts. This is the
    /// data the startup lifecycle / `udb admin dry-run` now surface per finding.
    #[test]
    fn failing_lint_surfaces_individual_findings_with_fqn() {
        let mut table = fqn_table("acme.authn.entity.v1", "User", "authn", "users");
        table.projections.push(ManifestProjection {
            message_type: "User".to_string(),
            proto_package: "acme.authn.entity.v1".to_string(),
            projection_kind: "document".to_string(),
            backend: "mongodb".to_string(),
            resource_name: "authn.users_doc".to_string(),
            write_policy: "primary".to_string(),
            fanout_policy: "primary_only".to_string(),
            write_owner: true,
            ..ManifestProjection::default()
        });

        let report = lint_catalog(&manifest_of(vec![table]));

        let finding = report
            .items
            .iter()
            .find(|item| item.kind == "ambiguous_projection_write_owner")
            .expect("individual finding must be present in the report, not just counts");
        let line = finding.display_line();
        assert!(line.contains("[ERROR]"), "line: {line}");
        assert!(
            line.contains("ambiguous_projection_write_owner"),
            "line: {line}"
        );
        assert!(line.contains("authn.users"), "schema/table missing: {line}");
        assert!(
            line.contains("acme.authn.entity.v1.User"),
            "fully-qualified message name missing: {line}"
        );
    }
}

#[cfg(test)]
mod unenforced_option_tests {
    use super::*;
    use crate::generation::manifest::{ManifestStore, ManifestStoreOption};

    fn table(name: &str) -> ManifestTable {
        ManifestTable {
            message_name: name.to_string(),
            schema: "public".to_string(),
            table: name.to_ascii_lowercase(),
            ..ManifestTable::default()
        }
    }

    fn unenforced(report: &LintReport) -> Vec<&LintItem> {
        report
            .items
            .iter()
            .filter(|item| item.kind == OPTION_NOT_ENFORCED_KIND)
            .collect()
    }

    #[test]
    fn a_catalog_without_these_options_gets_no_warning() {
        let manifest = CatalogManifest {
            tables: vec![table("Plain")],
            ..CatalogManifest::default()
        };
        assert!(unenforced(&lint_catalog(&manifest)).is_empty());
    }

    #[test]
    fn each_declared_but_unenforced_option_is_one_warning() {
        let mut first = table("First");
        first.table_security.encryption_profile = "tenant".to_string();
        first.table_security.pii_profile = "none".to_string();
        first.security.audit_reads = true;
        first.columns.push(ManifestColumn {
            column_name: "email".to_string(),
            security: crate::generation::manifest::ManifestColumnSecurity {
                consent_required: true,
                data_class: "PURPOSE_LIMITED".to_string(),
                ..Default::default()
            },
            ..ManifestColumn::default()
        });
        let mut second = table("Second");
        second.table_security.encryption_profile = "tenant".to_string();
        let mut native = second.clone();
        native.proto_package = "udb.core.vault.entity.v1".to_string();
        let manifest = CatalogManifest {
            tables: vec![first, second, native],
            stores: vec![ManifestStore {
                store_kind: "vector".to_string(),
                logical_name: "First".to_string(),
                options: vec![ManifestStoreOption {
                    key: "shard_count".to_string(),
                    value: "3".to_string(),
                }],
                ..ManifestStore::default()
            }],
            ..CatalogManifest::default()
        };
        let report = lint_catalog(&manifest);
        let found = unenforced(&report);
        let named = |option: &str| {
            found
                .iter()
                .filter(|item| item.description.starts_with(option))
                .count()
        };
        // A table of UDB itself declares it too, and is not mentioned.
        // Two tables declare encryption_profile: still ONE finding.
        assert_eq!(named("db_table_security.encryption_profile"), 1);
        assert!(
            found
                .iter()
                .any(|item| item.description.contains("declared 2 time(s)"))
        );
        // `none` declares nothing.
        assert_eq!(named("db_table_security.pii_profile"), 0);
        assert_eq!(named("security.audit_reads"), 1);
        assert_eq!(named("requires_consent"), 1);
        assert_eq!(named("data_purpose"), 1);
        assert_eq!(named("shard_count"), 1);
        for item in &found {
            assert_eq!(item.severity, LintSeverity::Warning);
            assert!(
                item.description
                    .contains("is recorded but not enforced by this UDB version"),
                "{}",
                item.description
            );
        }
    }
}
