//! sql.rs split — render_ext (Phase I).
use super::*;

pub(crate) fn render_materialized_view(view: &ManifestMaterializedView) -> String {
    let with_data = if view.with_data {
        "WITH DATA"
    } else {
        "WITH NO DATA"
    };
    format!(
        "\nCREATE SCHEMA IF NOT EXISTS {};\nCREATE MATERIALIZED VIEW IF NOT EXISTS {}.{} AS\n{}\n{};\n",
        qi(&view.schema),
        qi(&view.schema),
        qi(&view.name),
        view.query,
        with_data
    )
}

pub(crate) fn render_sql_artifacts(table: &ManifestTable, phase: &str) -> String {
    let mut out = String::new();
    for artifact in &table.sql_artifacts {
        if let Some(sql) = render_sql_artifact(artifact, phase) {
            out.push_str(&sql);
        }
    }
    out
}

pub(crate) fn render_sql_artifact(artifact: &ManifestSqlArtifact, phase: &str) -> Option<String> {
    if !artifact_applies_to_phase(artifact, phase) {
        return None;
    }
    if !artifact.backend.trim().is_empty() && artifact.backend != "postgres" {
        return None;
    }
    if !artifact.sql.trim().is_empty() {
        let mut out = format!(
            "\n-- UDB:sql_artifact={}\n-- UDB:sql_artifact_phase={}\n-- UDB:sql_artifact_requires_review={}\n",
            artifact.name, phase, artifact.requires_review
        );
        if !artifact.checksum_sha256.trim().is_empty() {
            out.push_str(&format!(
                "-- UDB:sql_artifact_sha256={}\n",
                artifact.checksum_sha256
            ));
        }
        if !artifact.file.trim().is_empty() {
            out.push_str(&format!("-- UDB:sql_artifact_file={}\n", artifact.file));
        }
        out.push_str(artifact.sql.trim());
        out.push_str("\n\n");
        return Some(out);
    }
    if !artifact.file.trim().is_empty() {
        return Some(format!(
            "\n-- UDB:sql_artifact={} file={} phase={} sha256={} requires_review={}\n",
            artifact.name, artifact.file, phase, artifact.checksum_sha256, artifact.requires_review
        ));
    }
    None
}

pub(crate) fn artifact_applies_to_phase(artifact: &ManifestSqlArtifact, phase: &str) -> bool {
    let artifact_phase = artifact.phase.trim();
    if artifact_phase.is_empty() {
        return phase == "before_triggers";
    }
    artifact_phase == phase
}

pub(crate) fn render_trigger(trigger: &ManifestTrigger) -> String {
    let timing = if trigger.timing.trim().is_empty() {
        "AFTER"
    } else {
        trigger.timing.as_str()
    };
    let event = if trigger.event.trim().is_empty() {
        "INSERT"
    } else {
        trigger.event.as_str()
    };
    let for_each = if trigger.for_each.trim().eq_ignore_ascii_case("STATEMENT") {
        "STATEMENT"
    } else {
        "ROW"
    };
    let when_clause = if trigger.when_clause.trim().is_empty() {
        String::new()
    } else {
        format!("\n    WHEN ({})", trigger.when_clause)
    };
    format!(
        "\nDROP TRIGGER IF EXISTS {} ON {}.{};\nCREATE TRIGGER {}\n    {} {} ON {}.{}\n    FOR EACH {}{}\n    EXECUTE FUNCTION {};\n",
        qi(&trigger.name),
        qi(&trigger.schema),
        qi(&trigger.table),
        qi(&trigger.name),
        timing,
        event,
        qi(&trigger.schema),
        qi(&trigger.table),
        for_each,
        when_clause,
        trigger.function
    )
}

pub(crate) fn render_add_fk(
    schema: &str,
    table: &str,
    fk: &ManifestForeignKey,
    table_is_partitioned: bool,
) -> String {
    let name = derive_fk_name(table, fk);
    let mut inner = format!(
        "ALTER TABLE {}.{}\n    ADD CONSTRAINT {}\n    FOREIGN KEY ({}) REFERENCES {}.{} ({})",
        qi(schema),
        qi(table),
        qi(&name),
        quote_list(&fk.columns),
        qi(&fk.ref_schema),
        qi(&fk.ref_table),
        quote_list(&fk.ref_columns)
    );
    if !fk.on_delete.trim().is_empty() && fk.on_delete != "NO ACTION" {
        inner.push_str(&format!("\n    ON DELETE {}", fk.on_delete));
    }
    if !fk.on_update.trim().is_empty() && fk.on_update != "NO ACTION" {
        inner.push_str(&format!("\n    ON UPDATE {}", fk.on_update));
    }
    if fk.deferrable {
        inner.push_str("\n    DEFERRABLE");
        if fk.initially_deferred {
            inner.push_str(" INITIALLY DEFERRED");
        } else {
            inner.push_str(" INITIALLY IMMEDIATE");
        }
    }
    if fk.not_valid && !table_is_partitioned {
        // NOT VALID adds the FK without scanning existing rows (fast, low lock
        // contention).  Validation must happen in a SEPARATE migration using
        // `VALIDATE CONSTRAINT` — auto-appending it here would negate the benefit
        // because both statements would hold locks for the full row-scan duration.
        // NOTE: PostgreSQL does not support NOT VALID on FKs from partitioned tables;
        // silently omit it when the table is partitioned.
        inner.push_str("\n    NOT VALID");
    }
    inner.push(';');
    // Wrap in a DO block so re-runs are idempotent: if the constraint already
    // exists the duplicate_object exception is silently swallowed.
    //
    // The live referenced table may already be partitioned on columns that differ
    // from today's proto manifest (for example after changing partition_column on
    // an existing parent table). PostgreSQL requires FKs to partitioned parents to
    // reference every live partition key column. If the child FK does not carry
    // those columns, skip this FK with a NOTICE rather than aborting force-sync.
    format!(
        "DO $$\n\
         DECLARE\n\
         \t_missing_partition_cols TEXT[];\n\
         BEGIN\n\
         \tSELECT COALESCE(array_agg(a.attname ORDER BY key.ord), ARRAY[]::TEXT[])\n\
         \tINTO _missing_partition_cols\n\
         \tFROM pg_partitioned_table p\n\
         \tJOIN LATERAL unnest(p.partattrs) WITH ORDINALITY AS key(attnum, ord) ON TRUE\n\
         \tJOIN pg_attribute a ON a.attrelid = p.partrelid AND a.attnum = key.attnum\n\
         \tWHERE p.partrelid = to_regclass({ref_relation})\n\
         \t  AND NOT (a.attname = ANY({ref_columns}));\n\
         \n\
         \tIF COALESCE(array_length(_missing_partition_cols, 1), 0) > 0 THEN\n\
         \t\tRAISE NOTICE 'Skipping FK {fk_name}: referenced partition key columns % are not present in ref_columns {ref_columns_notice}', _missing_partition_cols;\n\
         \t\tRETURN;\n\
         \tEND IF;\n\
         \n\
         \t{inner}\n\
         EXCEPTION WHEN duplicate_object THEN NULL;\n\
         END$$;",
        ref_relation = ql(&format!("{}.{}", fk.ref_schema, fk.ref_table)),
        ref_columns = sql_text_array(&fk.ref_columns),
        fk_name = name.replace('\'', "''"),
        ref_columns_notice = fk.ref_columns.join(", ").replace('\'', "''"),
        inner = inner
    )
}

/// The name Postgres gives an inline column `CHECK`, as its `makeObjectName` builds it:
/// `<table>_<column>_check`, cutting the longer of the two names to fit 63 bytes.
fn postgres_inline_check_name(table: &str, column: &str) -> String {
    const LABEL: &str = "check";
    let available = 63 - (LABEL.len() + 2);
    let (mut table_len, mut column_len) = (table.len(), column.len());
    while table_len + column_len > available {
        if table_len > column_len {
            table_len -= 1;
        } else {
            column_len -= 1;
        }
    }
    let clip = |name: &str, mut len: usize| {
        while !name.is_char_boundary(len) {
            len -= 1;
        }
        name[..len].to_string()
    };
    format!(
        "{}_{}_{LABEL}",
        clip(table, table_len),
        clip(column, column_len)
    )
}

/// `DROP CONSTRAINT` clauses for a generated check: its own name, and the copy Postgres
/// named itself when the column was created with the same rule inline.
fn drop_check_clauses(table: &str, name: &str) -> String {
    let mut clauses = format!("DROP CONSTRAINT IF EXISTS {}", qi(name));
    if let Some(column) = name.strip_prefix(&format!("chk_{table}_")) {
        clauses.push_str(&format!(
            ", DROP CONSTRAINT IF EXISTS {}",
            qi(&postgres_inline_check_name(table, column))
        ));
    }
    clauses
}

/// Add a rule the table does not hold. `NOT VALID` keeps old rows from failing the
/// adoption of an existing table, and new writes are enforced at once.
pub(crate) fn render_missing_check(schema: &str, table: &str, check: &ManifestCheck) -> String {
    format!(
        "DO $$BEGIN\n  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass({}) \
         AND conname = {}) THEN\n    ALTER TABLE {}.{} ADD CONSTRAINT {} CHECK ({}) NOT VALID;\n  \
         END IF;\nEND$$;\n",
        ql(&format!("{}.{}", qi(schema), qi(table))),
        ql(&check.name),
        qi(schema),
        qi(table),
        qi(&check.name),
        check.expression
    )
}

pub(crate) fn render_drop_check(schema: &str, table: &str, name: &str) -> String {
    format!(
        "ALTER TABLE {}.{} {};",
        qi(schema),
        qi(table),
        drop_check_clauses(table, name)
    )
}

pub(crate) fn render_add_check(schema: &str, table: &str, check: &ManifestCheck) -> String {
    let name = if check.name.trim().is_empty() {
        format!("chk_{}_auto", table)
    } else {
        check.name.clone()
    };
    // One statement, so a rule the existing rows break fails with the old rule still in
    // place. Replacing by name means a changed rule can never be skipped as a duplicate.
    format!(
        "ALTER TABLE {}.{} {}, ADD CONSTRAINT {} CHECK ({});",
        qi(schema),
        qi(table),
        drop_check_clauses(table, &name),
        qi(&name),
        check.expression
    )
}

pub(crate) fn render_policy(schema: &str, table: &str, policy: &ManifestPolicy) -> String {
    // GAP 8: Use ALTER POLICY when the policy already exists to avoid the security
    // gap introduced by DROP + CREATE (table is momentarily without the policy if
    // CREATE fails).  A DO block tries ALTER first and falls back to CREATE for new
    // policies — this is safe for both bootstrap and delta runs.
    let mode = if policy.permissive {
        "PERMISSIVE"
    } else {
        "RESTRICTIVE"
    };
    let command = if policy.command.trim().is_empty() {
        "ALL"
    } else {
        policy.command.as_str()
    };
    let using = policy.using_expression.trim();
    let check = policy.with_check.trim();

    let using_clause = if using.is_empty() {
        String::new()
    } else {
        format!("\n        USING ({})", using)
    };
    let check_clause = if check.is_empty() {
        String::new()
    } else {
        format!("\n        WITH CHECK ({})", check)
    };

    // The ALTER POLICY branch handles updates to USING / WITH CHECK without dropping.
    // The EXCEPTION branch creates the policy if it does not yet exist.
    format!(
        "DO $$BEGIN\n\
         \tALTER POLICY {name} ON {schema}.{table}{using_clause}{check_clause};\n\
         EXCEPTION WHEN undefined_object THEN\n\
         \tCREATE POLICY {name} ON {schema}.{table}\n\
         \t    AS {mode} FOR {command}{using_clause}{check_clause};\n\
         END$$;",
        name = qi(&policy.name),
        schema = qi(schema),
        table = qi(table),
        mode = mode,
        command = command,
        using_clause = using_clause,
        check_clause = check_clause,
    )
}

pub(crate) fn find_column<'a>(table: &'a ManifestTable, name: &str) -> Option<&'a ManifestColumn> {
    table
        .columns
        .iter()
        .find(|column| column.column_name == name)
}

/// Derive the auto-generated name for an index, honoring an explicit `name`.
/// Single source of truth shared by the finder (`find_index`) and the renderer
/// (`render_index_impl`) so the two cannot drift apart.
pub(crate) fn derive_index_name(table: &ManifestTable, index: &ManifestIndex) -> String {
    if index.name.trim().is_empty() {
        format!(
            "idx_{}_{}_{}",
            table.schema,
            table.table,
            index.columns.join("_")
        )
    } else {
        index.name.clone()
    }
}

/// Derive the auto-generated name for a foreign key, honoring an explicit `name`.
/// Single source of truth shared by the finder (`find_fk`) and the renderer
/// (`render_add_fk`).
pub(crate) fn derive_fk_name(table: &str, fk: &ManifestForeignKey) -> String {
    if fk.name.trim().is_empty() {
        format!("fk_{}_{}", table, fk.columns.join("_"))
    } else {
        fk.name.clone()
    }
}

pub(crate) fn find_index<'a>(table: &'a ManifestTable, name: &str) -> Option<&'a ManifestIndex> {
    table
        .indexes
        .iter()
        .find(|index| derive_index_name(table, index) == name)
}

pub(crate) fn find_fk<'a>(table: &'a ManifestTable, name: &str) -> Option<&'a ManifestForeignKey> {
    table
        .foreign_keys
        .iter()
        .find(|fk| derive_fk_name(&table.table, fk) == name)
}

pub(crate) fn find_check<'a>(table: &'a ManifestTable, name: &str) -> Option<&'a ManifestCheck> {
    table.checks.iter().find(|check| {
        if check.name.trim().is_empty() {
            check.expression == name
        } else {
            check.name == name
        }
    })
}

pub(crate) fn find_policy<'a>(table: &'a ManifestTable, name: &str) -> Option<&'a ManifestPolicy> {
    table.rls_policies.iter().find(|policy| policy.name == name)
}

pub(crate) fn find_extension<'a>(
    manifest: &'a CatalogManifest,
    schema: &str,
    name: &str,
) -> Option<&'a ManifestExtension> {
    manifest
        .tables
        .iter()
        .flat_map(|table| table.extensions.iter())
        .find(|extension| extension.schema == schema && extension.name == name)
}

pub(crate) fn find_materialized_view<'a>(
    table: &'a ManifestTable,
    object_name: &str,
) -> Option<&'a ManifestMaterializedView> {
    table
        .materialized_views
        .iter()
        .find(|view| format!("{}.{}", view.schema, view.name) == object_name)
}

pub(crate) fn find_trigger<'a>(
    table: &'a ManifestTable,
    name: &str,
) -> Option<&'a ManifestTrigger> {
    table.triggers.iter().find(|trigger| trigger.name == name)
}

pub(crate) fn find_sql_artifact<'a>(
    table: &'a ManifestTable,
    name: &str,
) -> Option<&'a ManifestSqlArtifact> {
    table
        .sql_artifacts
        .iter()
        .find(|artifact| artifact.name == name)
}

/// Render an index DDL statement.
///
/// `in_transaction` controls whether CONCURRENTLY can be emitted: inside a
/// `BEGIN/COMMIT` block PostgreSQL forbids CONCURRENTLY, so we downgrade
/// automatically to a plain (locking) index creation.
/// Render an index DDL statement for a **standalone, non-transactional**
/// artifact (`in_transaction=false`), so `CONCURRENTLY` is preserved for
/// concurrent non-unique indexes. Used by the bootstrap/delta concurrent-index
/// artifacts (#120); the content MUST be the single statement (no surrounding
/// `SET`/`BEGIN`) so the applier runs it in autocommit.
pub(crate) fn render_index_standalone(table: &ManifestTable, index: &ManifestIndex) -> String {
    render_index_impl(table, index, /*in_transaction=*/ false)
}

#[cfg(test)]
pub(crate) fn render_index(table: &ManifestTable, index: &ManifestIndex) -> String {
    render_index_impl(table, index, /*in_transaction=*/ false)
}

pub(crate) fn render_index_in_tx(table: &ManifestTable, index: &ManifestIndex) -> String {
    render_index_impl(table, index, /*in_transaction=*/ true)
}

pub(crate) fn render_index_impl(
    table: &ManifestTable,
    index: &ManifestIndex,
    in_transaction: bool,
) -> String {
    if index.columns.is_empty() {
        return String::new();
    }
    let unique = if index.unique { "UNIQUE " } else { "" };
    // GAP 8: CONCURRENTLY is only valid outside a transaction; unique indexes
    // also cannot be created concurrently in PostgreSQL.
    let concurrently = if index.concurrent && !in_transaction && !index.unique {
        "CONCURRENTLY "
    } else {
        ""
    };
    let name = derive_index_name(table, index);
    let raw_method = if index.method.trim().is_empty() {
        "BTREE".to_string()
    } else {
        index.method.to_ascii_uppercase()
    };
    // PostgreSQL only supports unique indexes with the BTREE access method.
    // Automatically downgrade to BTREE when uniqueness is requested with an
    // incompatible method (e.g. HASH) to avoid DDL errors at apply time.
    let method = if index.unique && raw_method != "BTREE" {
        "BTREE".to_string()
    } else {
        raw_method
    };

    // PostgreSQL requires UNIQUE indexes on partitioned tables to include the
    // partition key column. Keep that rule centralized so bootstrap and delta
    // SQL cannot drift apart.
    let effective_columns = if index.unique {
        partition_aware_unique_columns(table, &index.columns)
    } else {
        index.columns.clone()
    };

    let column_sql_parts = effective_columns
        .iter()
        .map(|column| {
            // Resolve operator class: explicit > auto-default for vector index methods.
            let op_class = if !index.operator_class.trim().is_empty() {
                index.operator_class.as_str().to_string()
            } else if matches!(method.as_str(), "HNSW" | "IVFFLAT") {
                // pgvector requires an explicit operator class for ANN indexes.
                // Default to cosine similarity, which is the most common choice
                // for embedding search. Users can override via operator_class.
                "vector_cosine_ops".to_string()
            } else {
                String::new()
            };
            if op_class.is_empty() {
                col_or_expr(column)
            } else {
                format!("{} {}", col_or_expr(column), op_class)
            }
        })
        .collect::<Vec<_>>();
    let include = if index.include_columns.is_empty() {
        String::new()
    } else {
        format!(" INCLUDE ({})", quote_list(&index.include_columns))
    };
    let params = if index.index_params.is_empty() {
        String::new()
    } else {
        format!(
            " WITH ({})",
            index
                .index_params
                .iter()
                .map(|param| format!("{} = {}", param.key, param.value))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let where_clause = if index.where_clause.trim().is_empty() {
        String::new()
    } else {
        format!("\n    WHERE {}", index.where_clause)
    };
    if index.unique {
        return render_partitioned_unique_index_create(
            table,
            &name,
            &effective_columns,
            &column_sql_parts,
            &method,
            &format!("{params}{include}"),
            &where_clause,
        );
    }
    format!(
        "CREATE {}INDEX {}IF NOT EXISTS {}\n    ON {}.{} USING {} ({}){}{}{};\n\n",
        unique,
        concurrently,
        qi(&name),
        qi(&table.schema),
        qi(&table.table),
        method,
        column_sql_parts.join(", "),
        params,
        include,
        where_clause
    )
}

// ── GAP 4: ENUM type DDL ───────────────────────────────────────────────────────

// Emit idempotent CREATE TYPE … AS ENUM DDL for every column whose SQL type is
// its derived enum type, `<table>_<column>_enum` scoped to the table's schema
// (see `column_uses_enum_type`). A VARCHAR/TEXT column with `enum_values` gets
// its CHECK only, never an unused type. PostgreSQL does not have CREATE TYPE IF NOT
// EXISTS, so we wrap inside a DO block that ignores duplicate_object.
// ── GAP 31: ENUM value validation ────────────────────────────────────────────

/// Validate a single ENUM value before embedding it in generated SQL DDL.
///
/// The `replace('\'', "''")` escaping technique is insufficient against
/// dollar-quoting escape sequences (`$$...$$`, `E'...'`).  Rejecting unsafe
/// characters at source is the safer approach.
///
/// Returns `Ok(())` when the value is safe to embed; `Err(reason)` otherwise.
pub(crate) fn validate_enum_value(v: &str) -> Result<(), String> {
    if v.is_empty() {
        return Err("enum value cannot be empty".to_string());
    }
    if v.len() > 128 {
        return Err(format!(
            "enum value exceeds 128 characters (got {})",
            v.len()
        ));
    }
    // Single quotes, backslashes, dollar signs, NUL bytes, and newlines can all
    // break out of PostgreSQL string literals or the surrounding DO $$ block.
    if v.contains(['\'', '\\', '$', '\0', '\n', '\r']) {
        return Err(
            "enum value contains an unsafe character (quote, backslash, dollar, null, or newline)"
                .to_string(),
        );
    }
    Ok(())
}

/// An enum's values as declared, which is the order PostgreSQL sorts them by. Repeats go.
pub(crate) fn declared_enum_values(values: &[String]) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    values
        .iter()
        .filter(|value| seen.insert(value.as_str()))
        .cloned()
        .collect()
}

/// The PostgreSQL enum type a column's `enum_values` would derive:
/// `<table>_<column>_enum`, in the table's schema.
pub(crate) fn enum_type_base_name(table: &str, column: &str) -> String {
    format!("{table}_{column}_enum")
}

/// Whether the column is declared with its derived enum type
/// (`<table>_<column>_enum`, optionally schema-qualified or quoted) as its SQL
/// type. Only such a column needs the `CREATE TYPE … AS ENUM`; a VARCHAR/TEXT
/// column with `enum_values` is constrained by its CHECK alone, and a type
/// nothing uses is an orphan.
pub(crate) fn column_uses_enum_type(table: &ManifestTable, column: &ManifestColumn) -> bool {
    if column.enum_values.is_empty() {
        return false;
    }
    let sql_type: String = column
        .sql_type
        .trim()
        .chars()
        .filter(|c| *c != '"')
        .collect::<String>()
        .to_ascii_lowercase();
    let base = enum_type_base_name(&table.table, &column.column_name).to_ascii_lowercase();
    let qualified = format!("{}.{base}", table.schema.to_ascii_lowercase());
    sql_type == base || sql_type == qualified
}

pub(crate) fn render_enum_types(table: &ManifestTable) -> String {
    let mut out = String::new();
    for column in &table.columns {
        if !column_uses_enum_type(table, column) {
            continue;
        }
        let values = declared_enum_values(&column.enum_values);
        let type_name = format!(
            "{}.{}_{}_enum",
            qi(&table.schema),
            table.table,
            column.column_name
        );
        // GAP 31: a value that could break out of the SQL literal or the surrounding
        // DO $$…END$$ block never reaches the text. The type would lack a declared value, so
        // the migration stops instead.
        if values.iter().any(|v| validate_enum_value(v).is_err()) {
            out.push_str(&format!(
                "DO $$BEGIN\n  RAISE EXCEPTION 'enum column {}.{}.{} declares a value that fails SQL safety validation';\nEND$$;\n\n",
                table.schema.replace('\'', "''"),
                table.table.replace('\'', "''"),
                column.column_name.replace('\'', "''"),
            ));
            continue;
        }
        let value_list = values
            .iter()
            .map(|v| format!("'{}'", v.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!(
            "DO $$BEGIN\n  CREATE TYPE {type_name} AS ENUM ({value_list});\nEXCEPTION WHEN duplicate_object THEN NULL;\nEND$$;\n\n"
        ));
    }
    out
}

// ── GAP 1: JSONB auto GIN index ───────────────────────────────────────────────

/// Emit `CREATE INDEX … USING GIN` for every column marked `is_jsonb: true`.
/// The index name is `gin_<schema>_<table>_<column>`.
/// When `json_path_ops: true` the `jsonb_path_ops` operator class is used
/// (smaller index, only supports `@>` / `@@`; otherwise full GIN is created).
pub(crate) fn render_jsonb_gin_indexes(table: &ManifestTable) -> String {
    let mut out = String::new();
    for column in &table.columns {
        if !column.is_jsonb {
            continue;
        }
        let op_class = if column.json_path_ops {
            " jsonb_path_ops".to_string()
        } else {
            String::new()
        };
        let name = format!(
            "gin_{}_{}_{}",
            table.schema, table.table, column.column_name
        );
        out.push_str(&format!(
            "CREATE INDEX IF NOT EXISTS {}\n    ON {}.{} USING GIN ({}{});\n\n",
            qi(&name),
            qi(&table.schema),
            qi(&table.table),
            qi(&column.column_name),
            op_class
        ));
    }
    out
}

// ── GAP 5: tsvector + trigram indexes ─────────────────────────────────────────

/// Emit FTS expression indexes for `is_tsvector` columns and pg_trgm GIN indexes
/// for `trigram_index` columns.  These require the `pg_trgm` extension to be
/// already installed (declare it in the proto extensions block).
/// Validate a tsvector language token for direct embedding inside a quoted
/// regconfig literal: PostgreSQL regconfig identifiers are plain alphanumeric
/// plus underscores, so anything else is rejected (SQL-injection guard shared
/// by the DDL renderer and the IR search compiler — both sides MUST apply the
/// same rule or the query-time config diverges from the indexed one).
pub(crate) fn safe_ts_language(raw: &str) -> Option<&str> {
    if !raw.is_empty() && raw.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        Some(raw)
    } else {
        None
    }
}

pub(crate) fn render_tsvector_indexes(table: &ManifestTable) -> String {
    let mut out = String::new();
    for column in &table.columns {
        // tsvector FTS expression index
        if column.is_tsvector && !column.tsvector_source_columns.is_empty() {
            // Validate the language name: PostgreSQL regconfig identifiers must
            // be plain alphanumeric + underscores. Embedding an unvalidated value
            // directly inside a single-quoted string literal is a SQL injection
            // risk (e.g. a value of "english', evil_fn()--" breaks out).
            let raw_lang = if column.tsvector_language.trim().is_empty() {
                "simple"
            } else {
                column.tsvector_language.as_str()
            };
            let lang = match safe_ts_language(raw_lang) {
                Some(lang) => lang,
                None => {
                    tracing::warn!(
                        schema = %table.schema,
                        table = %table.table,
                        column = %column.column_name,
                        lang = %raw_lang,
                        "tsvector_language contains unsafe characters — falling back to 'simple'"
                    );
                    "simple"
                }
            };
            let concat = column
                .tsvector_source_columns
                .iter()
                .map(|c| format!("coalesce({}, '')", qi(c)))
                .collect::<Vec<_>>()
                .join(" || ' ' || ");
            let idx_name = format!(
                "idx_fts_{}_{}_{}",
                table.schema, table.table, column.column_name
            );
            out.push_str(&format!(
                "CREATE INDEX IF NOT EXISTS {}\n    ON {}.{} USING GIN (to_tsvector('{}', {}));\n\n",
                qi(&idx_name),
                qi(&table.schema),
                qi(&table.table),
                lang,
                concat,
            ));
        }
        // pg_trgm GIN index for ILIKE search
        if column.trigram_index {
            let idx_name = format!(
                "idx_trgm_{}_{}_{}",
                table.schema, table.table, column.column_name
            );
            out.push_str(&format!(
                "CREATE INDEX IF NOT EXISTS {}\n    ON {}.{} USING GIN ({} gin_trgm_ops);\n\n",
                qi(&idx_name),
                qi(&table.schema),
                qi(&table.table),
                qi(&column.column_name),
            ));
        }
    }
    out
}

// ── GAP 3: Partition child setup ──────────────────────────────────────────────

/// Emit pg_partman `create_parent()` call and optional DEFAULT partition.
/// A table can provide an explicit `partition_interval`; otherwise the UDB
/// partition strategy enum is the source of truth (`RANGE_MONTH` -> monthly).
pub(crate) fn render_partition_setup(table: &ManifestTable) -> String {
    if !is_partitioned(table) {
        return String::new();
    }
    let interval = partition_interval_for_table(table);
    if interval.trim().is_empty() {
        return String::new();
    }
    let premake = if table.partition_premake > 0 {
        table.partition_premake
    } else {
        4
    };
    let mut out = String::new();
    out.push_str(&render_partition_unique_constraint_cleanup(table));
    // pg_partman call — idempotent: skip if this table is already registered
    // in partman.part_config to avoid duplicate key violations on re-runs.
    // All user-controlled string arguments are passed through ql() (single-quote
    // escaping) to prevent SQL injection. p_premake is an integer — safe as-is.
    // The fully-qualified table name must use the raw schema/table strings inside
    // a string literal (pg_partman accepts a text argument, not an identifier),
    // so we use ql() on the concatenated form rather than qi().
    out.push_str(&format!(
        "DO $$\n\
         DECLARE\n\
         \t_rel REGCLASS := to_regclass({parent_table});\n\
         \t_control_col TEXT := {part_col};\n\
         BEGIN\n\
         IF _rel IS NOT NULL THEN\n\
         \tSELECT a.attname\n\
         \tINTO _control_col\n\
         \tFROM pg_partitioned_table p\n\
         \tJOIN LATERAL unnest(p.partattrs) WITH ORDINALITY AS key(attnum, ord) ON TRUE\n\
         \tJOIN pg_attribute a ON a.attrelid = p.partrelid AND a.attnum = key.attnum\n\
         \tWHERE p.partrelid = _rel\n\
         \tORDER BY key.ord\n\
         \tLIMIT 1;\n\
         \t_control_col := COALESCE(_control_col, {part_col});\n\
         END IF;\n\
         \n\
         IF to_regclass('partman.part_config') IS NOT NULL THEN\n\
         \tIF NOT EXISTS (\n\
         \t\t    SELECT 1 FROM partman.part_config WHERE parent_table = {parent_table}\n\
         \t) THEN\n\
         \t\tPERFORM partman.create_parent(\n\
         \t\t\tp_parent_table := {parent_table},\n\
         \t\t\tp_control := _control_col,\n\
         \t\t\tp_interval := {interval},\n\
         \t\t\tp_premake := {premake},\n\
         \t\t\tp_start_partition := to_char(now(), 'YYYY-MM-DD'),\n\
         \t\t\tp_date_trunc_interval := {date_trunc_interval}\n\
         \t\t);\n\
         \tEND IF;\n\
         END IF;\n\
         END$$;\n\n",
        parent_table = ql(&format!("{}.{}", table.schema, table.table)),
        part_col = ql(&table.partition_column),
        interval = ql(&normalize_partition_interval(&interval)),
        premake = premake,
        date_trunc_interval = partition_date_trunc_interval(&interval)
            .map(|value| ql(&value))
            .unwrap_or_else(|| "NULL".to_string()),
    ));
    out.push_str(&render_current_partition_fallback(table, &interval));

    // DEFAULT partition: catches rows whose partition key falls outside every
    // premade child range (without it such an INSERT errors). pg_partman does
    // not create this automatically, so emit it when the table opts in.
    let parent_ident = format!("{}.{}", qi(&table.schema), qi(&table.table));
    if table.partition_default {
        let default_ident = format!(
            "{}.{}",
            qi(&table.schema),
            qi(&format!("{}_default", table.table))
        );
        out.push_str(&format!(
            "CREATE TABLE IF NOT EXISTS {default_ident} PARTITION OF {parent_ident} DEFAULT;\n\n"
        ));
        out.push_str(&render_static_child_rls(
            table,
            &format!("{}_default", table.table),
        ));
    }

    // Retention: configure pg_partman to drop child partitions older than the
    // declared window. retention_keep_table=false detaches AND drops the child
    // (rather than leaving an orphaned table). run_maintenance enforces it.
    if table.retention_days > 0 {
        out.push_str(&format!(
            "DO $$\n\
             BEGIN\n\
             \tIF to_regclass('partman.part_config') IS NOT NULL THEN\n\
             \t\tUPDATE partman.part_config\n\
             \t\tSET retention = {retention}, retention_keep_table = false\n\
             \t\tWHERE parent_table = {parent_lit};\n\
             \tEND IF;\n\
             END$$;\n\n",
            retention = ql(&format!("{} days", table.retention_days)),
            parent_lit = ql(&format!("{}.{}", table.schema, table.table)),
        ));
    }
    out
}

/// The row-level security policies the parent carries, as the table's DDL
/// creates them: the declared policies, else the synthesized tenant policy.
/// Empty when the parent does not enable row-level security.
pub(crate) fn partition_child_rls_policies(table: &ManifestTable) -> Vec<ManifestPolicy> {
    if !table.enable_rls {
        return Vec::new();
    }
    if !table.rls_policies.is_empty() {
        return table
            .rls_policies
            .iter()
            .filter(|policy| !policy.name.trim().is_empty())
            .cloned()
            .collect();
    }
    default_tenant_rls_policy(table).into_iter().collect()
}

/// A partition UDB creates under a static name carries the parent's row-level
/// security: a query that names the partition directly is filtered exactly as
/// one through the parent.
pub(crate) fn render_static_child_rls(table: &ManifestTable, child: &str) -> String {
    if !table.enable_rls {
        return String::new();
    }
    let ident = format!("{}.{}", qi(&table.schema), qi(child));
    let mut out = format!("ALTER TABLE {ident} ENABLE ROW LEVEL SECURITY;\n");
    if table.force_rls {
        out.push_str(&format!("ALTER TABLE {ident} FORCE ROW LEVEL SECURITY;\n"));
    }
    for policy in partition_child_rls_policies(table) {
        out.push_str(&render_policy(&table.schema, child, &policy));
        out.push('\n');
    }
    out.push('\n');
    out
}

/// The same for a partition a DO block creates under a computed name: the
/// statements run on `%I.%I` filled from the plpgsql variables `_schema` and
/// `_child_table`. The child was just created, so its policies are created.
fn render_dynamic_child_rls(table: &ManifestTable, indent: &str) -> String {
    if !table.enable_rls {
        return String::new();
    }
    let execute = |template: String| {
        format!(
            "{indent}EXECUTE format({}, _schema, _child_table);\n",
            ql(&template)
        )
    };
    let mut out = execute("ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY".to_string());
    if table.force_rls {
        out.push_str(&execute(
            "ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY".to_string(),
        ));
    }
    for policy in partition_child_rls_policies(table) {
        // Everything but the two placeholders is literal text to format().
        let literal = |text: &str| text.replace('%', "%%");
        let mode = if policy.permissive {
            "PERMISSIVE"
        } else {
            "RESTRICTIVE"
        };
        let command = if policy.command.trim().is_empty() {
            "ALL"
        } else {
            policy.command.trim()
        };
        let mut statement = format!(
            "CREATE POLICY {} ON %I.%I AS {mode} FOR {}",
            literal(&qi(&policy.name)),
            literal(command)
        );
        if !policy.using_expression.trim().is_empty() {
            statement.push_str(&format!(
                " USING ({})",
                literal(policy.using_expression.trim())
            ));
        }
        if !policy.with_check.trim().is_empty() {
            statement.push_str(&format!(
                " WITH CHECK ({})",
                literal(policy.with_check.trim())
            ));
        }
        out.push_str(&execute(statement));
    }
    out
}

fn render_current_partition_fallback(table: &ManifestTable, interval: &str) -> String {
    if table.partition_default {
        return String::new();
    }
    let Some(date_trunc) = partition_date_trunc_interval(interval) else {
        return String::new();
    };
    let suffix_format = match date_trunc.as_str() {
        "year" => "YYYY",
        "month" => "YYYYMM",
        "week" | "day" => "YYYYMMDD",
        "hour" => "YYYYMMDDHH24",
        _ => return String::new(),
    };
    let normalized = normalize_partition_interval(interval);
    format!(
        "DO $$\n\
         DECLARE\n\
         \t_parent REGCLASS := to_regclass({parent_table});\n\
         \t_schema TEXT := {schema};\n\
         \t_table TEXT := {table};\n\
         \t_child_table TEXT;\n\
         \t_start_ts TIMESTAMPTZ;\n\
         \t_end_ts TIMESTAMPTZ;\n\
         BEGIN\n\
         \tIF _parent IS NULL OR to_regclass('partman.part_config') IS NOT NULL THEN\n\
         \t\tRETURN;\n\
         \tEND IF;\n\
         \tRAISE WARNING 'pg_partman is not installed: % has partitions up to % periods ahead. A running broker creates the later ones while its cleanup worker is on (UDB_CLEANUP_ENABLED, default on) and this catalog is active; without that, writes past the last partition fail', _table, {periods};\n\
         \t_start_ts := date_trunc({date_trunc}, now());\n\
         \tFOR _period IN 0..{periods} LOOP\n\
         \t\t_end_ts := _start_ts + INTERVAL {interval};\n\
         \t\t_child_table := format('%s_p_%s', _table, to_char(_start_ts, {suffix_format}));\n\
         \t\tIF to_regclass(format('%I.%I', _schema, _child_table)) IS NULL THEN\n\
         \t\t\tBEGIN\n\
         \t\t\t\tEXECUTE format(\n\
         \t\t\t\t\t'CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %I.%I FOR VALUES FROM (%L) TO (%L)',\n\
         \t\t\t\t\t_schema, _child_table, _schema, _table, _start_ts, _end_ts\n\
         \t\t\t\t);\n\
         {child_rls}\
         \t\t\tEXCEPTION WHEN duplicate_table OR invalid_object_definition THEN\n\
         \t\t\t\tRAISE NOTICE 'Skipping fallback partition %.%: %', _schema, _child_table, SQLERRM;\n\
         \t\t\tEND;\n\
         \t\tEND IF;\n\
         \t\t_start_ts := _end_ts;\n\
         \tEND LOOP;\n\
         END$$;\n\n",
        periods = if table.partition_premake > 0 {
            table.partition_premake
        } else {
            4
        },
        parent_table = ql(&format!("{}.{}", table.schema, table.table)),
        schema = ql(&table.schema),
        table = ql(&table.table),
        date_trunc = ql(&date_trunc),
        interval = ql(&normalized),
        suffix_format = ql(suffix_format),
        child_rls = render_dynamic_child_rls(table, "\t\t\t\t"),
    )
}

fn table_ident(table: &ManifestTable) -> String {
    format!("{}.{}", qi(&table.schema), qi(&table.table))
}

/// The declared primary key replaces the table's. A foreign key that depends on the old one,
/// duplicate rows or a key without the partition column stop the migration, in its transaction.
pub(crate) fn render_primary_key_change(table: &ManifestTable) -> String {
    let ident = table_ident(table);
    let mut out = format!(
        "DO $udb$\nDECLARE _name TEXT;\nBEGIN\n  \
         SELECT conname INTO _name FROM pg_constraint \
         WHERE conrelid = to_regclass({regclass}) AND contype = 'p';\n  \
         IF _name IS NOT NULL THEN\n    \
         EXECUTE format('ALTER TABLE {literal_ident} DROP CONSTRAINT %I', _name);\n  \
         END IF;\nEND $udb$;\n",
        regclass = ql(&ident),
        literal_ident = ident.replace('\'', "''").replace('%', "%%"),
    );
    if !table.primary_key.is_empty() {
        out.push_str(&format!(
            "ALTER TABLE {ident} ADD PRIMARY KEY ({});\n",
            table
                .primary_key
                .iter()
                .map(|column| qi(column))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    out
}

/// The column is filled the declared way. What it is filled by today is read from the
/// database, so a re-run after a partial failure lands in the same place.
pub(crate) fn render_column_generation_change(
    table: &ManifestTable,
    column: &ManifestColumn,
) -> String {
    let ident = table_ident(table);
    let name = qi(&column.column_name);
    let attribute = format!(
        "FROM pg_attribute WHERE attrelid = to_regclass({}) AND attname = {} AND NOT attisdropped",
        ql(&ident),
        ql(&column.column_name)
    );
    let mut out = format!(
        "DO $udb$\nDECLARE _generated \"char\"; _identity \"char\";\nBEGIN\n  \
         SELECT attgenerated, attidentity INTO _generated, _identity {attribute};\n"
    );
    if !column.is_identity {
        out.push_str(&format!(
            "  IF _identity <> '' THEN\n    EXECUTE {};\n  END IF;\n",
            ql(&format!(
                "ALTER TABLE {ident} ALTER COLUMN {name} DROP IDENTITY"
            ))
        ));
    }
    let expression = column.generated_expr.trim();
    if column.generated && !expression.is_empty() {
        let replace = format!(
            "ALTER TABLE {ident} DROP COLUMN {name}; ALTER TABLE {ident} ADD COLUMN {}",
            render_column(column)
        );
        out.push_str(&format!(
            "  IF _generated <> '' AND current_setting('server_version_num')::INT >= 170000 THEN\n    \
             EXECUTE {};\n  ELSE\n    EXECUTE {};\n  END IF;\n",
            ql(&format!(
                "ALTER TABLE {ident} ALTER COLUMN {name} SET EXPRESSION AS ({expression})"
            )),
            ql(&replace),
        ));
    } else {
        // A column that stops being generated keeps the values it holds.
        out.push_str(&format!(
            "  IF _generated <> '' THEN\n    EXECUTE {};\n  END IF;\n",
            ql(&format!(
                "ALTER TABLE {ident} ALTER COLUMN {name} DROP EXPRESSION"
            ))
        ));
    }
    if column.is_identity {
        out.push_str(&format!(
            "  IF _identity = '' THEN\n    EXECUTE {};\n    EXECUTE {};\n  END IF;\n",
            ql(&format!(
                "ALTER TABLE {ident} ALTER COLUMN {name} ADD GENERATED ALWAYS AS IDENTITY"
            )),
            ql(&format!(
                "SELECT setval(pg_get_serial_sequence({}, {}), COALESCE((SELECT MAX({name}) FROM {ident}), 1))",
                ql(&ident),
                ql(&column.column_name),
            )),
        ));
    }
    if column.auto_increment {
        let sequence = format!(
            "{}.{}",
            qi(&table.schema),
            qi(&format!("{}_{}_seq", table.table, column.column_name))
        );
        out.push_str(&format!(
            "  EXECUTE {};\n  EXECUTE {};\n  EXECUTE {};\n",
            ql(&format!(
                "CREATE SEQUENCE IF NOT EXISTS {sequence} OWNED BY {ident}.{name}"
            )),
            ql(&format!(
                "ALTER TABLE {ident} ALTER COLUMN {name} SET DEFAULT nextval({})",
                ql(&sequence)
            )),
            ql(&format!(
                "SELECT setval({}, COALESCE((SELECT MAX({name}) FROM {ident}), 1))",
                ql(&sequence)
            )),
        ));
    } else {
        out.push_str(&format!(
            "  IF EXISTS (SELECT 1 FROM pg_attrdef d JOIN pg_attribute a \
             ON a.attrelid = d.adrelid AND a.attnum = d.adnum \
             WHERE d.adrelid = to_regclass({}) AND a.attname = {} \
             AND pg_get_expr(d.adbin, d.adrelid) LIKE 'nextval(%') THEN\n    EXECUTE {};\n  END IF;\n",
            ql(&ident),
            ql(&column.column_name),
            ql(&format!("ALTER TABLE {ident} ALTER COLUMN {name} DROP DEFAULT")),
        ));
    }
    out.push_str("END $udb$;\n");
    // Replacing the column took its indexes with it.
    out.push_str(&render_jsonb_gin_indexes(table));
    out.push_str(&render_tsvector_indexes(table));
    for index in table
        .indexes
        .iter()
        .filter(|index| index.columns.iter().any(|name| *name == column.column_name))
    {
        out.push_str(&render_index_in_tx(table, index));
    }
    out
}

/// Every index UDB derives from `column` goes, and the table's declared ones come back.
pub(crate) fn render_derived_index_rebuild(table: &ManifestTable, column: &str) -> String {
    let mut out = String::new();
    for prefix in ["gin", "idx_fts", "idx_trgm"] {
        out.push_str(&format!(
            "DROP INDEX IF EXISTS {}.{};\n",
            qi(&table.schema),
            qi(&format!(
                "{prefix}_{}_{}_{column}",
                table.schema, table.table
            ))
        ));
    }
    out.push_str(&render_jsonb_gin_indexes(table));
    out.push_str(&render_tsvector_indexes(table));
    out
}

/// Options of a partitioned table: they steer the partitions still to come.
pub(crate) fn render_partition_options(table: &ManifestTable) -> String {
    if !is_partitioned(table) {
        return String::new();
    }
    let interval = normalize_partition_interval(&partition_interval_for_table(table));
    let mut out = format!(
        "DO $udb$\nBEGIN\n  IF to_regclass('partman.part_config') IS NOT NULL THEN\n    \
         UPDATE partman.part_config SET partition_interval = {interval}{premake} \
         WHERE parent_table = {parent};\n  END IF;\nEND $udb$;\n",
        interval = ql(&interval),
        premake = if table.partition_premake > 0 {
            format!(", premake = {}", table.partition_premake)
        } else {
            String::new()
        },
        parent = ql(&format!("{}.{}", table.schema, table.table)),
    );
    out.push_str(&render_partition_setup(table));
    out
}

/// Rebuild the table in its declared partitioning: a new table takes the name, the rows are
/// copied in the migration transaction, and the previous table stays under
/// `<table>__pre_repartition` until an operator drops it. A table other tables reference is
/// refused, because their foreign keys would follow the old table.
pub(crate) fn render_table_rebuild(table: &ManifestTable) -> String {
    let ident = table_ident(table);
    let previous_name = {
        let mut name = format!("{}__pre_repartition", table.table);
        name.truncate(63);
        name
    };
    let previous = format!("{}.{}", qi(&table.schema), qi(&previous_name));
    let partition_by = if is_partitioned(table) {
        format!(
            " PARTITION BY {} ({})",
            normalize_partition_strategy(&table.partition_strategy),
            qi(&table.partition_column)
        )
    } else {
        String::new()
    };
    let mut out = format!(
        "DO $udb$\nBEGIN\n  IF EXISTS (SELECT 1 FROM pg_constraint \
         WHERE confrelid = to_regclass({regclass}) AND contype = 'f') THEN\n    \
         RAISE EXCEPTION 'table % is referenced by a foreign key: drop it before changing how the table is partitioned', {regclass};\n  \
         END IF;\nEND $udb$;\n\
         ALTER TABLE {ident} RENAME TO {previous_quoted};\n\
         CREATE TABLE {ident} (LIKE {previous} INCLUDING ALL){partition_by};\n",
        regclass = ql(&ident),
        previous_quoted = qi(&previous_name),
    );
    if is_partitioned(table) {
        out.push_str(&render_partition_setup(table));
        // Rows older than the premade range still need a home for the copy.
        if !table.partition_default
            && normalize_partition_strategy(&table.partition_strategy) != "HASH"
        {
            out.push_str(&format!(
                "CREATE TABLE IF NOT EXISTS {}.{} PARTITION OF {ident} DEFAULT;\n",
                qi(&table.schema),
                qi(&format!("{}_default", table.table)),
            ));
            out.push_str(&render_static_child_rls(
                table,
                &format!("{}_default", table.table),
            ));
        }
    }
    out.push_str(&format!(
        "DO $udb$\nDECLARE _columns TEXT; _identity RECORD; _forced BOOLEAN;\nBEGIN\n  \
         -- A forced policy filters the owner too: the copy would read no rows. \n  \
         -- The rename holds the table exclusively until commit, so no other \n  \
         -- session sees it unforced.\n  \
         SELECT relforcerowsecurity INTO _forced FROM pg_class \
         WHERE oid = to_regclass({previous_literal});\n  \
         IF _forced THEN\n    \
         EXECUTE format('ALTER TABLE %s NO FORCE ROW LEVEL SECURITY', {previous_literal});\n  \
         END IF;\n  \
         SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum) INTO _columns \
         FROM pg_attribute WHERE attrelid = to_regclass({previous_literal}) \
         AND attnum > 0 AND NOT attisdropped AND attgenerated = '';\n  \
         EXECUTE format('INSERT INTO %s (%s) OVERRIDING SYSTEM VALUE SELECT %s FROM %s', \
         {ident_literal}, _columns, _columns, {previous_literal});\n  \
         FOR _identity IN SELECT attname FROM pg_attribute \
         WHERE attrelid = to_regclass({ident_literal}) AND attidentity <> '' AND NOT attisdropped LOOP\n    \
         EXECUTE format('SELECT setval(pg_get_serial_sequence(%L, %L), COALESCE((SELECT MAX(%I) FROM %s), 1))', \
         {ident_literal}, _identity.attname, _identity.attname, {ident_literal});\n  \
         END LOOP;\n  \
         IF _forced THEN\n    \
         EXECUTE format('ALTER TABLE %s FORCE ROW LEVEL SECURITY', {previous_literal});\n  \
         END IF;\nEND $udb$;\n",
        previous_literal = ql(&previous),
        ident_literal = ql(&ident),
    ));
    for fk in &table.foreign_keys {
        out.push_str(&render_add_fk(
            &table.schema,
            &table.table,
            fk,
            is_partitioned(table),
        ));
        out.push('\n');
    }
    if table.enable_rls {
        out.push_str(&format!("ALTER TABLE {ident} ENABLE ROW LEVEL SECURITY;\n"));
        if table.force_rls {
            out.push_str(&format!("ALTER TABLE {ident} FORCE ROW LEVEL SECURITY;\n"));
        }
        for policy in &table.rls_policies {
            out.push_str(&render_policy(&table.schema, &table.table, policy));
            out.push('\n');
        }
    }
    for trigger in &table.triggers {
        out.push_str(&render_trigger(trigger));
        out.push('\n');
    }
    out
}

pub(crate) fn is_partitioned(table: &ManifestTable) -> bool {
    !table.partition_strategy.trim().is_empty()
        && !table.partition_column.trim().is_empty()
        && !table.partition_strategy.ends_with("NONE")
        && !table.partition_strategy.ends_with("UNSPECIFIED")
}

/// Translate human-readable partition interval names to valid PostgreSQL
/// interval strings accepted by pg_partman 5.x.
pub(crate) fn normalize_partition_interval(interval: &str) -> String {
    match interval.trim().to_ascii_uppercase().as_str() {
        "MONTHLY" | "MONTH" => "1 month".to_string(),
        "WEEKLY" | "WEEK" => "1 week".to_string(),
        "DAILY" | "DAY" => "1 day".to_string(),
        "HOURLY" | "HOUR" => "1 hour".to_string(),
        "YEARLY" | "YEAR" => "1 year".to_string(),
        _ => interval.to_string(), // already a valid PG interval string
    }
}

fn partition_interval_for_table(table: &ManifestTable) -> String {
    let explicit = table.partition_interval.trim();
    if !explicit.is_empty() {
        return explicit.to_string();
    }
    match table
        .partition_strategy
        .trim()
        .to_ascii_uppercase()
        .as_str()
    {
        value if value.contains("RANGE_YEAR") => "YEARLY".to_string(),
        value if value.contains("RANGE_MONTH") => "MONTHLY".to_string(),
        value if value.contains("RANGE_WEEK") => "WEEKLY".to_string(),
        value if value.contains("RANGE_DAY") => "DAILY".to_string(),
        value if value.contains("RANGE_HOUR") => "HOURLY".to_string(),
        _ => String::new(),
    }
}

fn partition_date_trunc_interval(interval: &str) -> Option<String> {
    match interval.trim().to_ascii_uppercase().as_str() {
        "YEARLY" | "YEAR" | "1 YEAR" => Some("year".to_string()),
        "MONTHLY" | "MONTH" | "1 MONTH" => Some("month".to_string()),
        "WEEKLY" | "WEEK" | "1 WEEK" => Some("week".to_string()),
        "DAILY" | "DAY" | "1 DAY" => Some("day".to_string()),
        "HOURLY" | "HOUR" | "1 HOUR" => Some("hour".to_string()),
        _ => None,
    }
}

pub(crate) fn normalize_partition_strategy(value: &str) -> &'static str {
    let value = value.to_ascii_uppercase();
    if value.contains("LIST") {
        "LIST"
    } else if value.contains("HASH") {
        "HASH"
    } else {
        "RANGE"
    }
}

pub(crate) fn quote_list(values: &[String]) -> String {
    values
        .iter()
        .map(|value| qi(value))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn first_non_empty<'a>(a: &'a str, b: &'a str, fallback: &'a str) -> &'a str {
    if !a.trim().is_empty() {
        a
    } else if !b.trim().is_empty() {
        b
    } else {
        fallback
    }
}

pub(crate) fn delta_slug(ops: &[&ChangeOperation]) -> String {
    let mut parts = ops
        .iter()
        .map(|op| format!("{:?}", op.kind).to_ascii_lowercase())
        .collect::<Vec<_>>();
    parts.sort();
    parts.dedup();
    let slug = parts.join("_");
    if slug.len() > 64 {
        slug[..64].to_string()
    } else {
        slug
    }
}

pub(crate) fn split_qualified_name(value: &str, fallback_schema: &str) -> (String, String) {
    if let Some((schema, name)) = value.split_once('.') {
        (schema.to_string(), name.to_string())
    } else {
        (fallback_schema.to_string(), value.to_string())
    }
}

// Canonical SQL identifier quoter — single source shared across generation,
// planning, and runtime (runtime's `executor_utils::qi_runtime` delegates here).
pub(crate) fn qi(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

/// Render a column reference OR a raw SQL expression.
/// If `col` contains `(` or `'` it is treated as a SQL expression and passed
/// through as-is (e.g. `date_trunc('day', requested_at)`). Otherwise it is
/// quoted as a plain identifier with `qi()`.
pub(crate) fn col_or_expr(col: &str) -> String {
    if col.contains('(') || col.contains('\'') {
        col.to_string()
    } else {
        qi(col)
    }
}

pub(crate) fn ql(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Rename a column only while the old one exists and the new one does not. A
/// `previous_column_name` rename is issued twice in one start, by the bootstrap of an
/// existing table and by the delta, and either may run first or alone; whichever does,
/// the other must find nothing to do rather than fail or add an empty column.
pub(crate) fn guarded_rename_column_sql(schema: &str, table: &str, from: &str, to: &str) -> String {
    format!(
        "DO $$\nBEGIN\n  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = {schema_l} \
         AND table_name = {table_l} AND column_name = {from_l})\n     AND NOT EXISTS (SELECT 1 FROM \
         information_schema.columns WHERE table_schema = {schema_l} AND table_name = {table_l} AND \
         column_name = {to_l}) THEN\n    ALTER TABLE {schema_q}.{table_q} RENAME COLUMN {from_q} TO {to_q};\n  \
         END IF;\nEND$$;",
        schema_l = ql(schema),
        table_l = ql(table),
        from_l = ql(from),
        to_l = ql(to),
        schema_q = qi(schema),
        table_q = qi(table),
        from_q = qi(from),
        to_q = qi(to),
    )
}

// generated_at_unix() intentionally removed — embedding timestamps in artifact
// content broke idempotency: every run produced a new SHA-256 checksum for
// otherwise-identical artifacts, causing the skip logic in execute_sql_artifacts
// to treat every artifact as unapplied. Timestamps belong in the audit ledger
// (schema_migrations.applied_at), not in the SQL content itself.

#[cfg(test)]
mod partition_warning_tests {
    use super::*;

    #[test]
    fn missing_pg_partman_warning_names_who_creates_later_partitions() {
        let table = ManifestTable {
            schema: "app".to_string(),
            table: "events".to_string(),
            partition_column: "created_at".to_string(),
            partition_strategy: "RANGE_MONTH".to_string(),
            ..Default::default()
        };
        let sql = render_current_partition_fallback(&table, "MONTHLY");
        assert!(
            sql.contains("cleanup worker is on (UDB_CLEANUP_ENABLED"),
            "{sql}"
        );
        assert!(!sql.contains("nothing creates more"), "{sql}");
    }
}
