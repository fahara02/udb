//! Declaration discovery only. A manifest is not evidence of a live index or
//! extractable wildcard trigrams; neither this API nor its result admits SQL.
use super::*;
use crate::generation::sql::derive_index_name;

// Conservative stock-PostgreSQL identifier boundary; longer declarations need
// a runtime-supported truncation/collision contract, not an invented index name.
const MAX_PG_IDENTIFIER_BYTES: usize = 63;

/// Server-derived alternatives for ONE physical column. Runtime must attest at
/// least one exact named index on its actual connection before any future opt-in.
/// Deliberately not deserializable: callers cannot supply index evidence.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PgTrgmIndexRequirement {
    pub schema: String,
    pub table: String,
    pub column: String,
    pub index_names: Vec<String>,
    pub extension_schema: String,
    pub extension_version: String,
    /// Empty means the column's database-default collation, not a wildcard.
    pub column_collation: String,
    /// One entry per distinct operator and wildcard pattern, including
    /// patterns from different OR branches. An empty interior remains unproved.
    pub patterns: BTreeMap<(PgTrgmMatch, String), Vec<String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PgTrgmMatch {
    Like,
    Ilike,
}

/// Discover declared PostgreSQL GIN requirements for leading LIKE/ILIKE in a
/// SELECT. Reuses physical-column resolution and mandatory tenant/project scope.
/// An Ok result (even nonempty) is NOT a query plan, authorization token, live
/// catalogue attestation or proof that a short/locale-sensitive pattern can use
/// trigrams. The ordinary SQL/IR planners still reject leading wildcards. Any
/// future runtime opt-in must preserve ALL of their other validation and guards.
pub(crate) fn select_pg_trgm_requirements(
    manifest: &CatalogManifest,
    request: &SelectPlanRequest,
) -> Result<Vec<PgTrgmIndexRequirement>, Vec<String>> {
    let table = resolve_table_for_message(manifest, &request.message_type)
        .map_err(|error| vec![error.to_string()])?;
    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".into());
    }
    if request.context.purpose.trim().is_empty() {
        errors.push("purpose is required".into());
    }
    if !has_scope(&request.context, "udb:read") {
        errors.push("scope udb:read is required".into());
    }
    errors.extend(table_required_scope_error(&request.context, table));
    let target = request.context.target_backend.trim();
    if !target.is_empty()
        // An empty tier prevents the helper's unknown-hint -> SQL default.
        && BackendKind::from_store_kind("", target) != Some(BackendKind::Postgres)
    {
        errors.push("indexed LIKE declaration discovery requires PostgreSQL".into());
    }
    let resolver = column_resolver(table);
    let allowed = allowed_columns(table);
    let normalized = normalize_filter_keys(&resolver, &request.filter);
    let _ = filter_columns(&normalized, &allowed, &mut errors);
    let mandatory = mandatory_and_columns(&normalized, &allowed);
    let tenant = tenant_column(table);
    if tenant.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !mandatory.contains(&tenant) {
        errors.push(format!("tenant isolation requires filter on {tenant}"));
    }
    let project = project_column(table);
    if !project.is_empty() && !mandatory.contains(&project) {
        errors.push(format!("project isolation requires filter on {project}"));
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    let mut requirements = BTreeMap::new();
    // Visit original keys as well as resolving them: normalization can collapse
    // two aliases, which must never hide an unsupported branch from this API.
    discover_filter(
        table,
        &resolver,
        &request.filter,
        &mut requirements,
        &mut errors,
    );
    if errors.is_empty() {
        Ok(requirements.into_values().collect())
    } else {
        Err(errors)
    }
}

fn discover_filter(
    table: &ManifestTable,
    resolver: &HashMap<String, String>,
    value: &Value,
    out: &mut BTreeMap<String, PgTrgmIndexRequirement>,
    errors: &mut Vec<String>,
) {
    let Some(map) = value.as_object() else {
        errors.push("indexed LIKE discovery requires a filter object".into());
        return;
    };
    let mut seen = BTreeSet::new();
    for (key, value) in map {
        if matches!(
            key.to_ascii_lowercase().as_str(),
            "$and" | "and" | "$or" | "or"
        ) {
            if let Some(items) = value.as_array() {
                for item in items {
                    discover_filter(table, resolver, item, out, errors);
                }
            } else {
                errors.push("logical filter operator requires an array".into());
            }
            continue;
        }
        let column = resolve_column(resolver, key);
        if !seen.insert(column.clone()) {
            errors.push(format!("repeated normalized filter field {column}"));
        }
        discover_column(table, &column, value, false, out, errors);
    }
}

fn discover_column(
    table: &ManifestTable,
    column: &str,
    value: &Value,
    negated: bool,
    out: &mut BTreeMap<String, PgTrgmIndexRequirement>,
    errors: &mut Vec<String>,
) {
    let Some(operators) = value.as_object() else {
        return;
    };
    for (operator, value) in operators {
        match sql_operator(operator) {
            Some("NOT") if value.is_object() => {
                discover_column(table, column, value, true, out, errors)
            }
            Some("NOT") => errors.push(format!(
                "$not filter on {column} requires an operator object"
            )),
            Some(sql_match @ ("LIKE" | "ILIKE")) => {
                let Some(pattern) = value.as_str() else {
                    errors.push(format!(
                        "$like/$ilike on column '{column}' requires a string value"
                    ));
                    continue;
                };
                match like_pattern::validate(pattern, true) {
                    Ok(()) => {}
                    Err(like_pattern::PatternError::TooLong) => errors.push(format!(
                        "$like/$ilike pattern on column '{column}' {}",
                        like_pattern::PatternError::TooLong.reason()
                    )),
                    Err(like_pattern::PatternError::LeadingWildcard) if negated => errors.push(
                        format!("negated leading LIKE/ILIKE on column '{column}' is unsupported"),
                    ),
                    Err(like_pattern::PatternError::LeadingWildcard) => {
                        match declared_requirement(table, column) {
                            Ok(requirement) => {
                                let mode = if sql_match == "LIKE" {
                                    PgTrgmMatch::Like
                                } else {
                                    PgTrgmMatch::Ilike
                                };
                                out.entry(column.into())
                                    .or_insert(requirement)
                                    .patterns
                                    .entry((mode, pattern.into()))
                                    .or_insert_with(|| {
                                        like_pattern::interior_trigram_candidates(pattern)
                                    });
                            }
                            Err(error) => errors.push(error),
                        }
                    }
                }
            }
            None => errors.push(format!("unsupported filter operator {operator}")),
            _ => {} // Full value/SQL validation still belongs to the ordinary planner.
        }
    }
}

fn declared_requirement(
    table: &ManifestTable,
    column: &str,
) -> Result<PgTrgmIndexRequirement, String> {
    let unsupported = || {
        format!("no supported plain PostgreSQL GIN gin_trgm_ops declaration for column '{column}'")
    };
    let field = table
        .columns
        .iter()
        .find(|field| field.column_name == column)
        .ok_or_else(unsupported)?;
    let sql_type = field.sql_type.trim().to_ascii_uppercase();
    let base_type = sql_type.split('(').next().unwrap_or_default().trim();
    if field.encrypted
        || field.security.is_encrypted
        || field.generated
        || !field.generated_expr.is_empty()
        || field.is_array
        || !matches!(base_type, "TEXT" | "VARCHAR" | "CHARACTER VARYING")
    {
        return Err(unsupported());
    }
    let extensions: Vec<_> = table
        .extensions
        .iter()
        .filter(|ext| ext.name == "pg_trgm")
        .collect();
    let [extension] = extensions.as_slice() else {
        return Err(unsupported());
    };
    if extension.schema.trim().is_empty() {
        return Err(unsupported());
    }
    let mut names = BTreeSet::new();
    for index in &table.indexes {
        if index.method.eq_ignore_ascii_case("GIN")
            && index.operator_class.eq_ignore_ascii_case("gin_trgm_ops")
            && index.columns.len() == 1
            && index.columns[0] == column
            && !index.unique
            && index.where_clause.trim().is_empty()
            && index.include_columns.is_empty()
            && index.index_params.is_empty()
        {
            names.insert(derive_index_name(table, index));
        }
    }
    if field.trigram_index {
        // Exact annotation name emitted by render_tsvector_indexes; the regression
        // below compares it to canonical DDL rather than guessing an index prefix.
        names.insert(format!(
            "idx_trgm_{}_{}_{}",
            table.schema, table.table, column
        ));
    }
    if names.is_empty()
        || [
            &table.schema,
            &table.table,
            &field.column_name,
            &extension.schema,
        ]
        .into_iter()
        .chain(names.iter())
        .any(|name| name.is_empty() || name.len() > MAX_PG_IDENTIFIER_BYTES || name.contains('\0'))
    {
        return Err(unsupported());
    }
    Ok(PgTrgmIndexRequirement {
        schema: table.schema.clone(),
        table: table.table.clone(),
        column: column.into(),
        index_names: names.into_iter().collect(),
        extension_schema: extension.schema.clone(),
        extension_version: extension.version.clone(),
        column_collation: field.collation.clone(),
        patterns: BTreeMap::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::manifest::{ManifestColumn, ManifestExtension, ManifestIndex};
    use serde_json::json;

    fn fixture() -> (CatalogManifest, SelectPlanRequest) {
        let table = ManifestTable {
            schema: "clinic".into(),
            table: "studies".into(),
            message_name: "Study".into(),
            required_scope: "pacs:studies:read".into(),
            columns: vec![
                ManifestColumn {
                    column_name: "tenant_id".into(),
                    ..Default::default()
                },
                ManifestColumn {
                    field_name: "patientName".into(),
                    column_name: "patient_name".into(),
                    sql_type: "VARCHAR(255)".into(),
                    ..Default::default()
                },
                ManifestColumn {
                    column_name: "other_name".into(),
                    ..Default::default()
                },
            ],
            extensions: vec![ManifestExtension {
                name: "pg_trgm".into(),
                schema: "public".into(),
                ..Default::default()
            }],
            indexes: vec![ManifestIndex {
                name: "patient_name_trgm".into(),
                columns: vec!["patient_name".into()],
                method: "GIN".into(),
                operator_class: "gin_trgm_ops".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let manifest = CatalogManifest {
            tables: vec![table],
            ..Default::default()
        };
        let request = SelectPlanRequest {
            message_type: "Study".into(),
            limit: 10,
            context: RequestContext {
                tenant_id: "tenant-a".into(),
                purpose: "care".into(),
                scopes: vec!["udb:read".into(), "pacs:studies:read".into()],
                ..Default::default()
            },
            filter: json!({"tenant_id":"tenant-a","patientName":{"$ilike":"%Smith%"}}),
            ..Default::default()
        };
        (manifest, request)
    }

    #[test]
    fn explicit_and_annotation_names_resolve_actual_column_without_admitting_sql() {
        let (mut manifest, request) = fixture();
        manifest.tables[0].columns[1].trigram_index = true;
        let requirement = select_pg_trgm_requirements(&manifest, &request)
            .unwrap()
            .remove(0);
        assert_eq!(requirement.column, "patient_name");
        assert_eq!(
            requirement.index_names,
            ["idx_trgm_clinic_studies_patient_name", "patient_name_trgm"]
        );
        let ddl = crate::generation::sql::render_tsvector_indexes(&manifest.tables[0]);
        assert!(ddl.contains(&format!("\"{}\"", requirement.index_names[0])));
        assert!(ddl.contains("USING GIN (\"patient_name\" gin_trgm_ops)"));
        assert!(!build_select_query_plan(&manifest, &request).passed());
        assert!(build_select_logical_read(&manifest, &request).is_err());
    }

    #[test]
    fn anchored_escaped_literals_and_bounded_patterns_keep_shared_policy() {
        let (manifest, mut request) = fixture();
        for pattern in [r"\%Smith%", r"\_Smith", r"\\%Smith", "Smith%"] {
            request.filter = json!({"tenant_id":"tenant-a","patient_name":{"$like":pattern}});
            assert!(
                select_pg_trgm_requirements(&manifest, &request)
                    .unwrap()
                    .is_empty()
            );
            assert!(build_select_query_plan(&manifest, &request).passed());
        }
        for op in ["$like", "$ilike"] {
            request.filter = json!({"tenant_id":"tenant-a","patient_name":{(op):"%Smith%"}});
            assert_eq!(
                select_pg_trgm_requirements(&manifest, &request)
                    .unwrap()
                    .len(),
                1
            );
            assert!(!build_select_query_plan(&manifest, &request).passed());
        }
        // A bare `like` / `ilike` key is read as a field name by the shared
        // filter-column check, so discovery refuses it as the planner does.
        for op in ["like", "ilike"] {
            request.filter = json!({"tenant_id":"tenant-a","patient_name":{(op):"%Smith%"}});
            assert!(
                select_pg_trgm_requirements(&manifest, &request).is_err(),
                "{op}"
            );
            assert!(
                !build_select_query_plan(&manifest, &request).passed(),
                "{op}"
            );
        }
        request.filter = json!({"tenant_id":"tenant-a","patient_name":{"$like":format!("%{}", "é".repeat(128))}});
        assert!(select_pg_trgm_requirements(&manifest, &request).is_err());
    }

    #[test]
    fn annotation_only_and_unnamed_explicit_names_match_generation() {
        let (mut manifest, request) = fixture();
        manifest.tables[0].indexes.clear();
        manifest.tables[0].columns[1].trigram_index = true;
        manifest.tables[0].columns[1].collation = "pg_catalog.C".into();
        let requirement = select_pg_trgm_requirements(&manifest, &request)
            .unwrap()
            .remove(0);
        assert_eq!(
            requirement.index_names,
            ["idx_trgm_clinic_studies_patient_name"]
        );
        assert_eq!(requirement.column_collation, "pg_catalog.C");
        let (mut manifest, request) = fixture();
        manifest.tables[0].indexes[0].name.clear();
        let requirement = select_pg_trgm_requirements(&manifest, &request)
            .unwrap()
            .remove(0);
        assert_eq!(requirement.index_names, ["idx_clinic_studies_patient_name"]);
        let ddl = crate::generation::sql::render_index_impl(
            &manifest.tables[0],
            &manifest.tables[0].indexes[0],
            true,
        );
        assert!(ddl.contains(&format!("\"{}\"", requirement.index_names[0])));
    }

    #[test]
    fn every_or_branch_and_negation_must_be_supported() {
        let (manifest, mut request) = fixture();
        request.filter = json!({"tenant_id":"tenant-a","$or":[
            {"patientName":{"$ilike":"%Smith%"}}, {"other_name":{"$like":"%Jones%"}}
        ]});
        assert!(select_pg_trgm_requirements(&manifest, &request).is_err());
        request.filter =
            json!({"tenant_id":"tenant-a","patient_name":{"$not":{"$like":"%Smith%"}}});
        assert!(select_pg_trgm_requirements(&manifest, &request).is_err());
        request.filter = json!({"tenant_id":"tenant-a","patientName":{"$like":"%Smith%"},"patient_name":{"$like":"%Jones%"}});
        assert!(select_pg_trgm_requirements(&manifest, &request).is_err());
    }

    #[test]
    fn every_pattern_on_the_same_physical_column_remains_available_for_attestation() {
        let (manifest, mut request) = fixture();
        request.filter = json!({"tenant_id":"tenant-a","$or":[
            {"patientName":{"$ilike":"%Smith%"}},
            {"patient_name":{"$like":"%A%"}},
            {"patient_name":{"$ilike":"%Jones%"}},
            {"patient_name":{"$like":"%Jones%"}}
        ]});
        let requirements = select_pg_trgm_requirements(&manifest, &request).unwrap();
        assert_eq!(requirements.len(), 1);
        let patterns = &requirements[0].patterns;
        assert_eq!(patterns.len(), 4);
        assert!(patterns[&(PgTrgmMatch::Like, "%A%".into())].is_empty());
        assert_eq!(patterns[&(PgTrgmMatch::Ilike, "%Smith%".into())], ["Smith"]);
        assert_eq!(patterns[&(PgTrgmMatch::Ilike, "%Jones%".into())], ["Jones"]);
        assert_eq!(patterns[&(PgTrgmMatch::Like, "%Jones%".into())], ["Jones"]);
        assert!(!build_select_query_plan(&manifest, &request).passed());
    }

    #[test]
    fn wrong_index_shapes_and_encryption_are_not_declarations() {
        let (manifest, request) = fixture();
        for change in 0..11 {
            let mut candidate = manifest.clone();
            let table = &mut candidate.tables[0];
            match change {
                0 => table.indexes[0].method = "BTREE".into(),
                1 => table.indexes[0].operator_class = "gin_trgm_ops_fake".into(),
                2 => table.indexes[0].columns.push("tenant_id".into()),
                3 => table.indexes[0].where_clause = "active".into(),
                4 => table.indexes[0].include_columns.push("tenant_id".into()),
                5 => table.indexes[0].columns[0] = "lower(patient_name)".into(),
                6 => table.columns[1].security.is_encrypted = true,
                7 => table.extensions.clear(),
                8 => table.indexes[0].unique = true,
                9 => table.columns[1].sql_type = "TEXT[]".into(),
                _ => table.indexes[0].columns[0] = "patientName".into(),
            }
            assert!(
                select_pg_trgm_requirements(&candidate, &request).is_err(),
                "shape {change}"
            );
        }
    }

    #[test]
    fn project_isolation_requires_mandatory_project_predicate() {
        let (mut manifest, mut request) = fixture();
        manifest.tables[0].columns.push(ManifestColumn {
            column_name: "project_id".into(),
            is_project_column: true,
            ..Default::default()
        });
        request.context.project_id = "project-a".into();
        assert!(select_pg_trgm_requirements(&manifest, &request).is_err());
        request.filter["project_id"] = json!("project-a");
        assert_eq!(
            select_pg_trgm_requirements(&manifest, &request)
                .unwrap()
                .len(),
            1
        );
        assert!(!build_select_query_plan(&manifest, &request).passed());
    }

    #[test]
    fn context_backend_and_mandatory_scope_cannot_be_bypassed() {
        let (manifest, request) = fixture();
        for change in 0..7 {
            let mut candidate = request.clone();
            match change {
                0 => candidate.context.tenant_id.clear(),
                1 => candidate.context.purpose.clear(),
                2 => candidate.context.scopes.retain(|scope| scope != "udb:read"),
                3 => candidate
                    .context
                    .scopes
                    .retain(|scope| scope != "pacs:studies:read"),
                4 => candidate.context.target_backend = "sqlite".into(),
                5 => candidate.context.target_backend = "unknown-sql-backend".into(),
                _ => {
                    candidate.filter = json!({"$or":[{"tenant_id":"tenant-a"},{"patient_name":{"$like":"%Smith%"}}]})
                }
            }
            assert!(
                select_pg_trgm_requirements(&manifest, &candidate).is_err(),
                "scope {change}"
            );
        }
    }

    #[test]
    fn an_attested_column_admits_a_usable_leading_wildcard_only() {
        let (manifest, mut request) = fixture();
        let admitted: BTreeSet<String> = ["patient_name".to_string()].into();
        for op in ["$like", "$ilike"] {
            request.filter = json!({"tenant_id":"tenant-a","patient_name":{(op):"%Smith%"}});
            assert!(!build_select_query_plan(&manifest, &request).passed());
            let plan = build_select_query_plan_admitting(&manifest, &request, &admitted);
            assert!(plan.errors.is_empty(), "{op}: {:?}", plan.errors);
            assert!(plan.sql.contains("LIKE"), "{}", plan.sql);
            // The admission is scoped to that one call.
            assert!(!build_select_query_plan(&manifest, &request).passed());
        }
        // No literal run of 3 letters or digits: the index cannot help.
        request.filter = json!({"tenant_id":"tenant-a","patient_name":{"$like":"%Sm%"}});
        let plan = build_select_query_plan_admitting(&manifest, &request, &admitted);
        assert!(!plan.errors.is_empty());
        // A column that was not attested stays refused.
        request.filter = json!({"tenant_id":"tenant-a","other_name":{"$like":"%Smith%"}});
        let plan = build_select_query_plan_admitting(&manifest, &request, &admitted);
        assert!(!plan.errors.is_empty());
        assert!(
            only_leading_wildcard_refusals(&plan.errors),
            "{:?}",
            plan.errors
        );
        // Other planner rules still apply: the tenant predicate is mandatory.
        request.filter = json!({"patient_name":{"$like":"%Smith%"}});
        let plan = build_select_query_plan_admitting(&manifest, &request, &admitted);
        assert!(
            plan.errors.iter().any(|error| error.contains("tenant")),
            "{:?}",
            plan.errors
        );
    }

    #[test]
    fn declaration_is_not_extractability_or_mutation_permission() {
        let (manifest, mut request) = fixture();
        for pattern in ["%A%", "%AB%", "%---%", "%বাংলা%"] {
            request.filter = json!({"tenant_id":"tenant-a","patient_name":{"$like":pattern}});
            assert_eq!(
                select_pg_trgm_requirements(&manifest, &request)
                    .unwrap()
                    .len(),
                1
            );
            assert!(!build_select_query_plan(&manifest, &request).passed());
            assert!(build_select_logical_read(&manifest, &request).is_err());
            let mut context = request.context.clone();
            context.scopes.push("udb:write".into());
            assert!(
                !build_delete_plan(
                    &manifest,
                    &DeletePlanRequest {
                        context,
                        message_type: "Study".into(),
                        filter: request.filter.clone()
                    }
                )
                .passed()
            );
        }
    }
}
