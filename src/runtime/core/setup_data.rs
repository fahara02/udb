//! Continuation `impl DataBrokerRuntime` block (Phase F split of core.rs).
//!
//! Also home to the per-backend `register_*` functions invoked by
//! `backend::plugins::*` via the U2 plugin loop. These live here (not in
//! `backend/`) so they have descendant-module access to `DataBrokerRuntime`'s
//! private `pg_*`/`redis`/`qdrant_*`/etc. fields (§9.5).
use super::*;
use crate::backend::plugin::RegisterCtx;

/// `BulkUpsert`: audited bulk load. A child module so it reuses this file's
/// private write chokepoints (idempotency claim, row revisions, outbox emit)
/// instead of copying them.
pub(crate) mod bulk_upsert;

fn setup_data_invalid_field(
    field: impl Into<String>,
    description: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::invalid_argument_fields(
        message,
        [(field.into(), description.into())],
    )
}

fn unknown_message_type_status() -> tonic::Status {
    setup_data_invalid_field(
        "message_type",
        "must match a manifest table message type",
        "unknown message_type",
    )
}

/// fix_plan §4.1: manifest-aware lookup failure — an AMBIGUOUS convenience
/// identity (a short name shared by multiple catalog packages) names every
/// candidate FQN so the caller can qualify, instead of a bare "unknown".
fn message_type_lookup_status(
    manifest: &crate::generation::CatalogManifest,
    message_type: &str,
) -> tonic::Status {
    let status = setup_data_invalid_field(
        "message_type",
        "must match exactly one manifest table message type",
        crate::planning::broker::describe_table_lookup_miss(manifest, message_type),
    );
    if status.message().starts_with("unknown message_type") {
        crate::runtime::error_reasons::annotate(
            status,
            crate::runtime::error_reasons::UNKNOWN_MESSAGE_TYPE,
            None,
            None,
        )
    } else {
        status
    }
}

/// GO-005: value equality for a compare-and-swap assertion that treats an
/// integer and its float form as equal. A `google.protobuf.Struct` carries every
/// number as an f64, so a JSON `8` decoded from an INTEGER column must still
/// match an asserted `8.0` — the same int-vs-float trap the chunk-seq round trip
/// hit. Non-numeric values fall back to exact structural equality.
fn json_values_match(have: &JsonValue, want: &JsonValue) -> bool {
    match (have, want) {
        (JsonValue::Number(a), JsonValue::Number(b)) => match (a.as_f64(), b.as_f64()) {
            (Some(x), Some(y)) => x == y,
            _ => a == b,
        },
        _ => have == want,
    }
}

/// Compare-and-swap equality by the column's declared type, so the assertion
/// compares values, not their text: `2026-10-07T09:30:00.120Z` equals
/// `2026-10-07T09:30:00.12+00:00`, NUMERIC `12.50` equals `12.5` (or the
/// number `12.5`), a CHAR(n) value ignores its padding, a UUID ignores case, and
/// a JSON column accepts its document as JSON text. Arrays compare element-wise.
/// Anything that does not parse as the column type falls back to
/// [`json_values_match`].
fn typed_values_match(have: &JsonValue, want: &JsonValue, sql_type: Option<&str>) -> bool {
    use crate::runtime::core::pg_wire::PgDecimal;
    let Some(sql_type) = sql_type.map(|ty| ty.trim().to_ascii_uppercase()) else {
        return json_values_match(have, want);
    };
    if let Some(element) = sql_type.strip_suffix("[]") {
        return match (have, want) {
            (JsonValue::Array(a), JsonValue::Array(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b)
                        .all(|(x, y)| typed_values_match(x, y, Some(element)))
            }
            _ => json_values_match(have, want),
        };
    }
    if have.is_null() || want.is_null() {
        return have.is_null() && want.is_null();
    }
    let base = sql_type
        .split(|c: char| c == '(' || c.is_whitespace())
        .next()
        .unwrap_or_default();
    let as_text = |value: &JsonValue| match value {
        JsonValue::String(text) => Some(text.clone()),
        JsonValue::Number(number) => Some(number.to_string()),
        _ => None,
    };
    match base {
        "NUMERIC" | "DECIMAL" => {
            if let (Ok(a), Ok(b)) = (PgDecimal::from_json(have), PgDecimal::from_json(want)) {
                return a.same_value(&b);
            }
        }
        "TIMESTAMPTZ" => {
            if let (Some(a), Some(b)) = (as_text(have), as_text(want))
                && let (Ok(a), Ok(b)) = (
                    chrono::DateTime::parse_from_rfc3339(a.trim()),
                    chrono::DateTime::parse_from_rfc3339(b.trim()),
                )
            {
                return a == b;
            }
        }
        "TIMESTAMP" if sql_type.contains("WITH TIME ZONE") => {
            if let (Some(a), Some(b)) = (as_text(have), as_text(want))
                && let (Ok(a), Ok(b)) = (
                    chrono::DateTime::parse_from_rfc3339(a.trim()),
                    chrono::DateTime::parse_from_rfc3339(b.trim()),
                )
            {
                return a == b;
            }
        }
        "TIMESTAMP" => {
            let parse = |text: &str| {
                let text = text.trim();
                chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").or_else(|_| {
                    chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                })
            };
            if let (Some(a), Some(b)) = (as_text(have), as_text(want))
                && let (Ok(a), Ok(b)) = (parse(&a), parse(&b))
            {
                return a == b;
            }
        }
        // Integers compare by value: SDKs send 64-bit integers as exact strings
        // ("0") while the read path may hold a JSON number (0).
        "SMALLINT" | "INTEGER" | "INT" | "INT2" | "INT4" | "INT8" | "BIGINT" | "SERIAL"
        | "BIGSERIAL" | "SMALLSERIAL" => {
            if let (Some(a), Some(b)) = (as_text(have), as_text(want))
                && let (Ok(a), Ok(b)) = (a.trim().parse::<i128>(), b.trim().parse::<i128>())
            {
                return a == b;
            }
        }
        "DATE" => {
            let parse = |text: &str| {
                let text = text.trim();
                chrono::NaiveDate::parse_from_str(text.get(..10).unwrap_or(text), "%Y-%m-%d")
            };
            if let (Some(a), Some(b)) = (as_text(have), as_text(want))
                && let (Ok(a), Ok(b)) = (parse(&a), parse(&b))
            {
                return a == b;
            }
        }
        "CHAR" | "CHARACTER" | "BPCHAR" if !sql_type.contains("VARYING") => {
            if let (JsonValue::String(a), JsonValue::String(b)) = (have, want) {
                return a.trim_end_matches(' ') == b.trim_end_matches(' ');
            }
        }
        "UUID" => {
            if let (JsonValue::String(a), JsonValue::String(b)) = (have, want) {
                return a.trim().eq_ignore_ascii_case(b.trim());
            }
        }
        "JSON" | "JSONB" => {
            // A Struct cannot carry a nested JSON document losslessly, so a caller
            // may assert a JSON column with its JSON text.
            if let JsonValue::String(text) = want
                && let Ok(parsed) = serde_json::from_str::<JsonValue>(text)
                && (json_values_match(have, &parsed) || have == &parsed)
            {
                return true;
            }
        }
        _ => {}
    }
    json_values_match(have, want)
}

/// The declared SQL type of the column a CAS field resolves to.
fn cas_column_sql_type<'t>(
    table: Option<&'t crate::generation::ManifestTable>,
    column: &str,
    field: &str,
) -> Option<&'t str> {
    table?
        .columns
        .iter()
        .find(|c| {
            c.column_name.eq_ignore_ascii_case(column) || c.field_name.eq_ignore_ascii_case(field)
        })
        .map(|c| c.sql_type.as_str())
}

fn empty_object_stream_status() -> tonic::Status {
    setup_data_invalid_field(
        "stream",
        "object upload stream must contain at least one chunk",
        "empty object stream",
    )
}

fn unsupported_presign_method_status() -> tonic::Status {
    setup_data_invalid_field(
        "method",
        "presigned URLs support only PUT or GET",
        "presigned URLs support only PUT or GET",
    )
}

fn invalid_part_count_status() -> tonic::Status {
    setup_data_invalid_field(
        "part_count",
        "multipart upload part_count must be positive",
        "part_count must be positive",
    )
}

fn invalid_presign_ttl_status(err: impl std::fmt::Display) -> tonic::Status {
    setup_data_invalid_field(
        "ttl_seconds",
        "must produce a valid presign expiration",
        format!("invalid presign ttl: {err}"),
    )
}

fn setup_data_capability_status(
    backend: impl Into<String>,
    operation: impl Into<String>,
    capability_required: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::capability_status(
        backend,
        operation,
        capability_required,
        message,
    )
}

fn setup_data_internal_status(
    operation: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::internal_status("setup_data", operation, message)
}

/// The scope a Select needs to set `include_deleted`.
pub(crate) const DELETED_READ_SCOPE: &str = "udb:deleted:read";

/// The audit topic (`auth_audit_log.event_type`) of a read that included
/// soft-deleted rows.
pub(crate) const DELETED_READ_AUDIT_TOPIC: &str = "udb.data.deleted_read";

/// Admit an `include_deleted` read before anything else reads the request. The
/// verified caller must hold `udb:deleted:read` (or the `udb:*` / `*` wildcard
/// every data-plane scope check accepts), or the same scope for this one entity:
/// `udb:deleted:read:<package.Message>`, compared with the entity the request
/// resolves to, never with the spelling it used. And the entity must have soft delete:
/// an entity without it is refused by name rather than read as a plain Select.
/// Returns the soft-delete column each returned row carries.
fn admit_include_deleted(
    manifest: &CatalogManifest,
    message_type: &str,
    context: &RequestContext,
) -> Result<String, tonic::Status> {
    let table = resolve_table_for_message(manifest, message_type);
    let entity = table.as_ref().map_or_else(
        |_| message_type.trim().to_string(),
        |table| match table.proto_package.trim() {
            "" => table.message_name.clone(),
            package => format!("{package}.{}", table.message_name),
        },
    );
    let entity_scope = format!("{DELETED_READ_SCOPE}:{entity}");
    let granted = context.scopes.iter().any(|scope| {
        let scope = scope.trim();
        scope == DELETED_READ_SCOPE
            || scope == "udb:*"
            || scope == "*"
            || (table.is_ok() && scope == entity_scope)
    });
    if !granted {
        return Err(crate::runtime::error_reasons::Refusal::new(
            crate::runtime::error_reasons::DELETED_READ_SCOPE_MISSING,
            format!(
                "include_deleted on {message_type} needs scope {DELETED_READ_SCOPE}, or \
                 {DELETED_READ_SCOPE}:<package.Message> for that entity alone"
            ),
        )
        .missing("scope", DELETED_READ_SCOPE)
        .into_status());
    }
    let table = table.map_err(|_| message_type_lookup_status(manifest, message_type))?;
    crate::planning::broker::soft_delete_read_column(table).map_err(|message| {
        setup_data_invalid_field(
            "include_deleted",
            "the entity has no usable soft-delete column, so there are no deleted rows to include",
            message,
        )
    })
}

/// The audit record of one `include_deleted` read: who read (tenant, project,
/// user or service), what (entity and table) and how many rows came back.
fn deleted_read_audit_envelope(
    context: &RequestContext,
    message_type: &str,
    table: &ManifestTable,
    row_count: usize,
) -> JsonValue {
    let actor = if context.user_id.trim().is_empty() {
        context.service_identity.as_str()
    } else {
        context.user_id.as_str()
    };
    serde_json::json!({
        "event_id": uuid::Uuid::new_v4().to_string(),
        "actor": actor,
        "actor_tenant": context.tenant_id,
        "project_id": context.project_id,
        "user_id": context.user_id,
        "service_identity": context.service_identity,
        "purpose": context.purpose,
        "target_resource": message_type,
        "table": format!("{}.{}", table.schema, table.table),
        "operation": "include_deleted_read",
        "outcome": "allowed",
        "row_count": row_count,
        "correlation_id": context.correlation_id,
        "decision_id": context.decision_id,
    })
}

/// bug #8.2 — a `cdc_required` mutation whose change event cannot be durably
/// enqueued. `FAILED_PRECONDITION` with the `cdc_required` field named so the
/// caller learns which contract it violated and why delivery was impossible.
fn cdc_required_undeliverable_status(
    message_type: &str,
    reason: impl std::fmt::Display,
) -> tonic::Status {
    crate::runtime::executor_utils::failed_precondition_fields(
        format!("cdc_required mutation on {message_type} cannot be delivered: {reason}"),
        [("cdc_required".to_string(), reason.to_string())],
    )
}

// Serving callers live in the `#[cfg(not(feature = "qdrant"))]` vector arms;
// the unconditional pin test `setup_data_vector_object_capability_refusals_
// carry_detail` keeps the disabled-path ErrorDetail contract alive even in
// qdrant-on builds — hence allow(dead_code) only there, so a qdrant-off build
// still detects rot if the serving arm disappears.
#[cfg_attr(feature = "qdrant", allow(dead_code))]
fn qdrant_vector_feature_status(operation: &'static str) -> tonic::Status {
    setup_data_capability_status(
        "qdrant",
        operation,
        "qdrant_feature",
        "qdrant/vector feature is not enabled",
    )
}

fn vector_hybrid_qdrant_only_status(backend: &str) -> tonic::Status {
    setup_data_capability_status(
        "qdrant",
        "vector_hybrid_search",
        "qdrant_backend",
        format!("vector hybrid search is only wired for qdrant, not '{backend}'"),
    )
}

// Serving callers live in the `#[cfg(not(any(s3|gcs|azureblob)))]` object
// arms; the pin test keeps the contract alive in object-enabled builds.
#[cfg_attr(
    any(feature = "s3", feature = "gcs", feature = "azureblob"),
    allow(dead_code)
)]
fn no_object_store_feature_status(operation: &'static str) -> tonic::Status {
    setup_data_capability_status(
        "object_store",
        operation,
        "object_store_feature",
        "no object-store feature (s3/gcs/azureblob) is enabled",
    )
}

// Serving callers live in `#[cfg(not(feature = "s3"))]` arms; pin-tested.
#[cfg_attr(feature = "s3", allow(dead_code))]
fn s3_object_feature_status(operation: &'static str) -> tonic::Status {
    setup_data_capability_status(
        "s3",
        operation,
        "s3_feature",
        "s3/object-store feature is not enabled",
    )
}

// Only reachable from the `#[cfg(not(feature = "s3"))]` arms of the object
// put/get dispatch — gate the definition the same way so the default (s3-on)
// build doesn't carry a dead fn.
#[cfg(not(feature = "s3"))]
fn s3_minio_feature_status(operation: &'static str) -> tonic::Status {
    setup_data_capability_status(
        "s3",
        operation,
        "s3_feature",
        "s3/minio feature is not enabled",
    )
}

// Serving callers live in `#[cfg(not(feature = "gcs"))]` arms; pin-tested.
#[cfg_attr(feature = "gcs", allow(dead_code))]
fn gcs_feature_status(operation: &'static str) -> tonic::Status {
    setup_data_capability_status(
        "gcs",
        operation,
        "gcs_feature",
        "gcs feature is not enabled",
    )
}

// Only reachable from the `#[cfg(not(feature = "azureblob"))]` object arms and
// (unlike its siblings) not pin-tested — gate it exactly like its callers.
#[cfg(not(feature = "azureblob"))]
fn azureblob_feature_status(operation: &'static str) -> tonic::Status {
    setup_data_capability_status(
        "azureblob",
        operation,
        "azureblob_feature",
        "azureblob feature is not enabled",
    )
}

fn object_instance_missing_status(
    backend: &'static str,
    operation: &'static str,
    instance: &str,
) -> tonic::Status {
    setup_data_capability_status(
        backend,
        operation,
        "configured_instance",
        format!("{backend} instance '{instance}' is not configured"),
    )
}

fn unsupported_object_backend_status(operation: &'static str, backend: &str) -> tonic::Status {
    setup_data_capability_status(
        backend,
        operation,
        "supported_object_backend",
        format!("unsupported object backend '{backend}'"),
    )
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
fn typed_object_backend_required_status(backend: &str) -> tonic::Status {
    setup_data_capability_status(
        backend,
        "typed_object_rpc",
        "object_store_backend",
        format!(
            "typed object RPCs require an object-store backend, but the \
             store is configured for '{backend}'"
        ),
    )
}

fn manifest_declares_vector_collection(manifest: &CatalogManifest, collection: &str) -> bool {
    manifest
        .stores
        .iter()
        .any(|store| store.store_kind == "vector" && store.resource_name == collection)
}

#[cfg(test)]
mod vector_route_override_tests {
    use super::manifest_declares_vector_collection;
    use crate::generation::CatalogManifest;
    use crate::generation::manifest::ManifestStore;

    #[test]
    fn only_manifest_vector_stores_count_as_declared() {
        // A durable-registry route override applies only to collections the
        // manifest does NOT declare, so a tenant-chosen index resource name can
        // never re-route a declared collection.
        let manifest = CatalogManifest {
            stores: vec![
                ManifestStore {
                    store_kind: "vector".to_string(),
                    backend: "qdrant".to_string(),
                    resource_name: "docs".to_string(),
                    ..ManifestStore::default()
                },
                ManifestStore {
                    store_kind: "object".to_string(),
                    backend: "s3".to_string(),
                    resource_name: "blobs".to_string(),
                    ..ManifestStore::default()
                },
            ],
            ..CatalogManifest::default()
        };
        assert!(manifest_declares_vector_collection(&manifest, "docs"));
        assert!(!manifest_declares_vector_collection(&manifest, "blobs"));
        assert!(!manifest_declares_vector_collection(
            &manifest,
            "tenant_index"
        ));
    }
}

impl DataBrokerRuntime {
    pub(crate) fn record_vector_resource_backend(
        &self,
        project_id: &str,
        collection: &str,
        backend: &str,
        instance: Option<&str>,
    ) {
        let key = vector_route_key(project_id, collection);
        let route = ResolvedBackendSelector {
            backend: backend.to_ascii_lowercase(),
            instance: instance.map(str::to_string),
        };
        if let Ok(mut routes) = self.vector_resource_routes.lock() {
            routes.insert(key, route);
        }
    }

    /// Snapshot of the process-local `EnsureResource` vector routes as
    /// `(project_id, collection, route)`. The hard tenant purge erases the
    /// tenant's points from these ad-hoc collections too (they are not in the
    /// manifest or any service registry).
    pub(crate) fn vector_resource_route_snapshot(
        &self,
    ) -> Vec<(String, String, ResolvedBackendSelector)> {
        let Ok(routes) = self.vector_resource_routes.lock() else {
            return Vec::new();
        };
        routes
            .iter()
            .filter_map(|(key, route)| {
                let (project, collection) = key.split_once(':')?;
                Some((project.to_string(), collection.to_string(), route.clone()))
            })
            .collect()
    }

    /// C3: record an `EnsureResource` vector route DURABLY in the system store
    /// (`udb_vector_resource_routes`), then in the process-local cache. The
    /// durable row is what lets another replica (or this one after a restart)
    /// resolve the collection's backend, and what the hard tenant purge
    /// enumerates. Without a PostgreSQL system store the route stays
    /// process-local (logged), matching every other PG-only system table.
    pub(crate) async fn persist_vector_resource_route(
        &self,
        tenant_id: &str,
        project_id: &str,
        collection: &str,
        backend: &str,
        instance: Option<&str>,
    ) -> Result<(), tonic::Status> {
        self.record_vector_resource_backend(project_id, collection, backend, instance);
        let Some(pool) = self.pg_pool.as_ref() else {
            tracing::warn!(
                project_id,
                collection,
                backend,
                "no PostgreSQL system store configured; the EnsureResource vector route is \
                 kept in process memory only and will not resolve on other replicas"
            );
            return Ok(());
        };
        let rel = crate::runtime::system::SystemCatalogConfig::current()
            .vector_resource_routes_relation();
        sqlx::query(&format!(
            "INSERT INTO {rel} (tenant_id, project_id, collection, backend, instance_name, updated_at) \
             VALUES ($1, $2, $3, $4, $5, NOW()) \
             ON CONFLICT (tenant_id, project_id, collection) DO UPDATE \
             SET backend = EXCLUDED.backend, instance_name = EXCLUDED.instance_name, \
                 updated_at = NOW()"
        ))
        .bind(tenant_id.trim())
        .bind(project_id.trim())
        .bind(collection.trim())
        .bind(backend.trim().to_ascii_lowercase())
        .bind(instance.map(str::trim).unwrap_or_default())
        .execute(pool)
        .await
        .map_err(|err| vector_route_store_status("vector_route_persist", &err))?;
        Ok(())
    }

    /// C3: every durable `EnsureResource` vector route the tenant recorded, as
    /// `(project_id, collection, route)`. Empty without a PostgreSQL system store
    /// (the process-local [`Self::vector_resource_route_snapshot`] still applies).
    pub(crate) async fn persisted_vector_resource_routes_for_tenant(
        &self,
        tenant_id: &str,
    ) -> Result<Vec<(String, String, ResolvedBackendSelector)>, tonic::Status> {
        let Some(pool) = self.pg_pool.as_ref() else {
            return Ok(Vec::new());
        };
        let rel = crate::runtime::system::SystemCatalogConfig::current()
            .vector_resource_routes_relation();
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(&format!(
            "SELECT project_id, collection, backend, instance_name FROM {rel} \
             WHERE tenant_id = $1 ORDER BY project_id, collection"
        ))
        .bind(tenant_id.trim())
        .fetch_all(pool)
        .await
        .map_err(|err| vector_route_store_status("vector_route_list_tenant", &err))?;
        Ok(rows
            .into_iter()
            .map(|(project, collection, backend, instance)| {
                (
                    project,
                    collection,
                    ResolvedBackendSelector {
                        backend: backend.to_ascii_lowercase(),
                        instance: (!instance.trim().is_empty()).then_some(instance),
                    },
                )
            })
            .collect())
    }

    /// C3: read one collection's durable route (load-on-miss for the cache).
    /// The most recently recorded route wins when several tenants of the
    /// project ensured the same collection.
    async fn load_persisted_vector_resource_route(
        &self,
        project_id: &str,
        collection: &str,
    ) -> Result<Option<ResolvedBackendSelector>, tonic::Status> {
        let Some(pool) = self.pg_pool.as_ref() else {
            return Ok(None);
        };
        let rel = crate::runtime::system::SystemCatalogConfig::current()
            .vector_resource_routes_relation();
        let row: Option<(String, String)> = sqlx::query_as(&format!(
            "SELECT backend, instance_name FROM {rel} \
             WHERE project_id = $1 AND collection = $2 \
             ORDER BY updated_at DESC LIMIT 1"
        ))
        .bind(project_id.trim())
        .bind(collection.trim())
        .fetch_optional(pool)
        .await
        .map_err(|err| vector_route_store_status("vector_route_load", &err))?;
        Ok(row.map(|(backend, instance)| ResolvedBackendSelector {
            backend: backend.to_ascii_lowercase(),
            instance: (!instance.trim().is_empty()).then_some(instance),
        }))
    }

    /// Resolve a vector collection's serving route: the process-local cache,
    /// then the manifest, then (C3) the durable `EnsureResource` route table —
    /// a hit there is cached so later calls stay in memory.
    async fn vector_resource_backend(
        &self,
        manifest: &CatalogManifest,
        project_id: &str,
        collection: &str,
    ) -> Result<Option<ResolvedBackendSelector>, tonic::Status> {
        let key = vector_route_key(project_id, collection);
        if let Ok(routes) = self.vector_resource_routes.lock()
            && let Some(route) = routes.get(&key)
        {
            return Ok(Some(route.clone()));
        }
        if let Some(route) = manifest
            .stores
            .iter()
            .find(|store| store.store_kind == "vector" && store.resource_name == collection)
            .map(|store| ResolvedBackendSelector {
                backend: store.backend.to_ascii_lowercase(),
                instance: None,
            })
        {
            return Ok(Some(route));
        }
        let Some(route) = self
            .load_persisted_vector_resource_route(project_id, collection)
            .await?
        else {
            return Ok(None);
        };
        self.record_vector_resource_backend(
            project_id,
            collection,
            &route.backend,
            route.instance.as_deref(),
        );
        Ok(Some(route))
    }

    /// Resolve a collection's serving route, preferring a caller-supplied route
    /// read from a DURABLE registry (e.g. the search-index registry) over the
    /// process-local `EnsureResource` map. The override never re-routes a
    /// manifest-declared collection: the manifest stays authoritative for those,
    /// so a tenant-chosen index `resource_name` cannot hijack a declared
    /// collection onto another backend.
    async fn vector_resource_backend_with_override(
        &self,
        manifest: &CatalogManifest,
        project_id: &str,
        collection: &str,
        route_override: Option<ResolvedBackendSelector>,
    ) -> Result<Option<ResolvedBackendSelector>, tonic::Status> {
        match route_override {
            Some(route) if !manifest_declares_vector_collection(manifest, collection) => {
                Ok(Some(ResolvedBackendSelector {
                    backend: route.backend.to_ascii_lowercase(),
                    instance: route.instance,
                }))
            }
            _ => {
                self.vector_resource_backend(manifest, project_id, collection)
                    .await
            }
        }
    }

    pub async fn try_from_config(config: UdbConfig) -> Result<Self, String> {
        let validation = config.validate();
        if !validation.passed {
            return Err(format!(
                "UDB config validation failed: {}",
                validation.errors.join("; ")
            ));
        }
        Ok(Self::from_config_unchecked(config, false).await)
    }

    /// [`Self::try_from_config`] for a command that only looks: it connects like a
    /// broker and creates no system table anywhere.
    pub(crate) async fn try_from_config_inspecting(config: UdbConfig) -> Result<Self, String> {
        let validation = config.validate();
        if !validation.passed {
            return Err(format!(
                "UDB config validation failed: {}",
                validation.errors.join("; ")
            ));
        }
        Ok(Self::from_config_unchecked(config, true).await)
    }

    pub async fn from_config(config: UdbConfig) -> Self {
        Self::from_config_unchecked(config, false).await
    }

    async fn from_config_unchecked(config: UdbConfig, inspect_only: bool) -> Self {
        let mut runtime = Self {
            inspect_only,
            channels: crate::runtime::channels::ChannelManager::from_settings(&config.channels),
            config: config.clone(),
            ..Self::default()
        };
        let mut report = RuntimeInitReport::default();
        let mut instance_config = effective_backend_instance_config(&config);
        merge_runtime_env_backend_instances(&mut instance_config);
        let app_name = effective_app_name(&config);

        crate::runtime::cdc::CdcConfig::install_global(config.cdc.clone());
        crate::runtime::security::SecurityConfig::install_global(config.security.clone());
        crate::runtime::native_catalog::install_native_services_settings(
            config.native_services.clone(),
        );
        if config.security.allow_header_scopes {
            tracing::warn!(
                "UDB_ALLOW_HEADER_SCOPES is enabled: request scopes are trusted from the \
                 x-scopes header. This is a DEV-ONLY fallback and is rejected by production \
                 validation — do not enable it in production."
            );
        }
        crate::runtime::system::SystemCatalogConfig::install_global(
            crate::runtime::system::SystemCatalogConfig::from_udb_config(&config),
        );

        // U2 step 3: each compiled backend plugin owns its default and named
        // instance registration. `from_config` only drives the inventory.
        {
            let mut ctx = crate::backend::plugin::RegisterCtx {
                config: &config,
                instance_config: &instance_config,
                app_name: &app_name,
                runtime: &mut runtime,
                report: &mut report,
            };
            // Startup probe budget: a configured-but-unreachable / pathologically
            // slow driver connect (e.g. MongoDB's 30s server-selection, a SQL pool
            // acquire-timeout) must not SERIALIZE the whole startup. Bound each
            // backend's registration; on timeout the backend degrades to
            // "unavailable" and the broker keeps going (same fail-open posture as
            // the panic guard below). Override with UDB_BACKEND_STARTUP_PROBE_SECS
            // (0/unset → default). This is why a multi-backend deploy with one slow
            // backend no longer pays that backend's full driver timeout at boot.
            let probe_budget = std::time::Duration::from_secs(
                std::env::var("UDB_BACKEND_STARTUP_PROBE_SECS")
                    .ok()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .filter(|s| *s > 0)
                    .unwrap_or(8),
            );
            // The MANDATORY primary Postgres gets its own, larger floor: it is not
            // an optional backend that may silently degrade — the startup health
            // gate hard-exits (container crash-loop) when its pool is missing. A
            // reachable managed PG (Neon/Supabase serverless cold start + eager
            // min_connections) measured ~16s to register, well over the 8s
            // optional-backend probe, so the short cap would strand it. Floor the
            // primary's budget at DEFAULT_PG_STARTUP_PROBE_SECS; override with
            // UDB_PG_STARTUP_PROBE_SECS, and never go below the general probe.
            const DEFAULT_PG_STARTUP_PROBE_SECS: u64 = 120;
            let pg_probe_budget = std::time::Duration::from_secs(
                std::env::var("UDB_PG_STARTUP_PROBE_SECS")
                    .ok()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .filter(|s| *s > 0)
                    .unwrap_or(DEFAULT_PG_STARTUP_PROBE_SECS),
            )
            .max(probe_budget);
            for plugin in crate::backend::all_plugins() {
                // C4: a backend's startup registration — driver
                // connect / metadata fetch to a configured-but-UNREACHABLE server
                // (MSSQL/MySQL/Cassandra/etc.) — must never abort the whole broker.
                // The register_* error handling already degrades on a returned
                // Err, but a driver that PANICS during connect would unwind past
                // here and take the process down. Isolate each plugin in
                // catch_unwind so a panic degrades to "backend unavailable" and the
                // broker still serves every reachable backend. (A non-unwinding
                // driver abort/OOM is not catchable here and needs the driver-level
                // fix; this closes the panic vector.)
                use futures::FutureExt as _;
                let kind = plugin.kind();
                // Postgres is the mandatory primary the health gate depends on, so
                // it uses the larger pg_probe_budget (see above); the optional
                // backends keep the short probe_budget they were meant for.
                let budget = if kind == crate::backend::BackendKind::Postgres {
                    pg_probe_budget
                } else {
                    probe_budget
                };
                match tokio::time::timeout(
                    budget,
                    std::panic::AssertUnwindSafe(plugin.register(&mut ctx)).catch_unwind(),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        tracing::warn!(
                            backend = ?kind,
                            "backend registration panicked at startup; backend marked unavailable (broker continues)"
                        );
                        ctx.report.warnings.push(format!(
                            "backend {kind:?} registration panicked at startup; backend marked \
                             unavailable (broker continues)"
                        ));
                    }
                    Err(_elapsed) => {
                        // The slow driver future was just cancelled, so it never
                        // logged its own "unavailable" line — announce the bound
                        // here so a degraded backend is never silent.
                        tracing::warn!(
                            backend = ?kind,
                            probe_budget_secs = budget.as_secs(),
                            "backend registration exceeded the startup probe budget; backend marked \
                             unavailable (broker continues — fix connectivity or raise \
                             UDB_BACKEND_STARTUP_PROBE_SECS)"
                        );
                        ctx.report.warnings.push(format!(
                            "backend {kind:?} registration exceeded the {}s startup probe budget; \
                             backend marked unavailable (broker continues — fix connectivity or raise \
                             UDB_BACKEND_STARTUP_PROBE_SECS)",
                            budget.as_secs()
                        ));
                    }
                }
            }
        }
        // Store registration makes "first registered wins" the default SystemStores,
        // which is a non-Postgres store (e.g. redis:default) whenever a cache/other
        // backend registers before Postgres. The PG direct-outbox write path requires
        // the primary Postgres SystemStores to be the default so outbox write-receipts
        // read `outbox_max_seq` from the same store native services write to — promote
        // postgres:primary explicitly before the consistency guard asserts it. When it
        // could not be registered yet, no other store stands in for it: `serve`
        // registers it after provisioning (`ensure_postgres_canonical_store`).
        if runtime.pg_pool.is_some()
            && let Ok(mut stores) = runtime.canonical_stores.lock()
        {
            stores.require_default("postgres", "primary");
        }
        assert_pg_outbox_receipt_store_consistency(&runtime);

        // 3.5: enforce the operator-declared deployment-tier floor now that every
        // store has registered. Fail-closed at boot if any canonical store is
        // below the declared UDB_DEPLOYMENT_TIER.
        assert_deployment_tier_floor(&runtime);

        // S1: all store registration is done; record whether a FULL
        // canonical system store (saga / admin-audit / migration / projection
        // tables) actually registered as the default. If a relational write
        // backend is configured but no full store registered, `udb_system` was
        // not provisioned (`ensure_full_system_store_tables` failed) and the
        // saga/audit/admin RPCs would return `FAILED_PRECONDITION` at request
        // time. Surface it LOUDLY at boot + as a failing readiness fact
        // (`slo::build_readiness_facts`) instead of silently per-RPC.
        report.full_system_store_registered = runtime
            .canonical_stores
            .lock()
            .ok()
            .and_then(|stores| stores.default_full_store())
            .is_some();
        let relational_store_expected = report.postgres_configured
            || report.mysql_configured
            || report.sqlite_configured
            || report.mssql_configured;
        if relational_store_expected && !report.full_system_store_registered {
            tracing::error!(
                "no canonical system store registered despite a relational backend being \
                 configured — udb_system is likely not provisioned \
                 (ensure_full_system_store_tables failed). Saga/audit/admin RPCs will return \
                 FAILED_PRECONDITION until this is fixed."
            );
            report.warnings.push(
                "CRITICAL: no canonical system store registered (udb_system not provisioned?); \
                 saga/audit/admin RPCs return FAILED_PRECONDITION"
                    .to_string(),
            );
        }

        match EncryptionRuntime::from_settings(&config.encryption).await {
            Ok(Some(encryption)) => {
                report.encryption_configured = true;
                runtime.encryption = Some(encryption);
            }
            Ok(None) => {}
            Err(err) => {
                report
                    .warnings
                    .push(format!("field-level encryption disabled: {err}"));
                report.encryption_load_error = Some(err);
            }
        }

        let mut runtime_instances = runtime_backend_instances(&instance_config, &report, &runtime);
        reconcile_dispatch_factories(&mut runtime_instances, &runtime, &mut report.warnings);
        report.backend_instances = runtime_instances.clone();
        runtime.executor_registry = build_executor_registry(&runtime_instances);
        runtime.backend_instances = runtime_instances;
        runtime.report = report;
        runtime
    }

    pub async fn try_from_env() -> Result<Self, String> {
        Self::try_from_config(UdbConfig::from_merged_env()).await
    }

    pub async fn from_env() -> Self {
        Self::from_config(UdbConfig::from_merged_env()).await
    }

    pub async fn select(
        &self,
        manifest: &CatalogManifest,
        request: SelectRequest,
        metadata_context: RequestContext,
    ) -> Result<
        (
            RecordSet,
            Option<crate::runtime::consistency::StaleReadWarning>,
        ),
        tonic::Status,
    > {
        let mut request = request;
        // P-1: keyset pagination engages only for an EXPLICITLY bounded read
        // (`limit > 0` BEFORE the default-limit clamp below), so unbounded selects
        // are unchanged. `page_token` continues an existing walk.
        // A page token continues a walk whatever the limit, or the caller loops on page 1.
        let paginate = request.limit > 0 || !request.page_token.trim().is_empty();
        let page_token = request.page_token.trim().to_string();
        // GAP 16: Prevent unbounded SELECT queries that return millions of rows.
        let default_limit = if self.config.default_limit > 0 {
            self.config.default_limit
        } else {
            100
        };
        let max_limit = if self.config.max_limit > 0 {
            self.config.max_limit
        } else {
            1000
        };
        if request.limit <= 0 {
            request.limit = default_limit;
        } else if request.limit > max_limit {
            request.limit = max_limit;
        }

        let context = merge_context(request.context.as_ref(), metadata_context);
        typed_relational_backend_guard(&context, &self.backend_instances, "select")?;
        let filter = request
            .filter
            .as_ref()
            .map(struct_to_json)
            .unwrap_or(JsonValue::Null);
        if is_join_fusion_message_type(&request.message_type) {
            return self
                .select_join_fusion(manifest, request, context, filter)
                .await;
        }
        // include_deleted: scope and entity are checked before anything reads
        // the request; `deleted_column` is the column that marks a deleted row.
        let deleted_column = if request.include_deleted {
            Some(admit_include_deleted(
                manifest,
                &request.message_type,
                &context,
            )?)
        } else {
            None
        };
        // P-1: when paginating, resolve the physical sort keys, extend them with
        // primary-key tiebreakers for a TOTAL order, decode any incoming cursor,
        // and inject the lexicographic "after" predicate into the filter (reusing
        // the validated wire grammar + tenant/RLS scoping, not new SQL).
        use crate::runtime::core::pagination;
        let mut filter = filter;
        // The verified tenant/project scope fills in what the caller left out
        // (and a different tenant is refused by name) before anything reads the
        // filter: the page-token digest, the plan and the cache key all see the
        // scoped shape.
        if let Ok(scope_table) = resolve_table_for_message(manifest, &request.message_type) {
            crate::runtime::core::scope_autofill::autofill_filter(
                scope_table,
                &mut filter,
                &context,
                crate::runtime::core::scope_autofill::FilterUse::Read,
            )?;
        }
        // W11: route plaintext equality on encrypted columns through the
        // blind index before planning (planner still fails closed on shapes
        // the rewrite cannot express).
        if let Ok(table_for_encryption) = resolve_table_for_message(manifest, &request.message_type)
        {
            filter = self.prepare_filter(table_for_encryption, &filter, &context.tenant_id)?;
        }
        let mut fields = request.fields.clone();
        // include_deleted: every returned row carries the soft-delete column, so
        // a caller can tell a deleted row from a live one even when it named its
        // own `fields` (SELECT * — empty `fields` — already has it).
        if let Some(column) = &deleted_column
            && !fields.is_empty()
            && !fields.iter().any(|field| field == column)
        {
            fields.push(column.clone());
        }
        // #5: an include_revision read must carry every primary-key column in its
        // projection so each returned row can be keyed against the revision map (a
        // SELECT * — empty `fields` — already has them). Mirrors the pagination
        // cursor-key injection below. `revision_pk_columns` is the ordered PK used
        // to rebuild each row's revision key after the rows come back.
        let revision_pk_columns: Vec<String> = if request.include_revision {
            match resolve_table_for_message(manifest, &request.message_type) {
                Ok(table) => {
                    if !fields.is_empty() {
                        for pk in &table.primary_key {
                            if !fields.iter().any(|field| field == pk) {
                                fields.push(pk.clone());
                            }
                        }
                    }
                    table.primary_key.clone()
                }
                Err(_) => Vec::new(),
            }
        } else {
            Vec::new()
        };
        // P-1 / #7: `cursor_keys` carries the total-order keys, `page_query_digest`
        // the versioned digest of the query SHAPE (normalized filter, resolved sort,
        // caller projection) that minted the token. Both are set together (Some) iff
        // paginating, so a next-token is bound to the exact query it walks and a
        // token from a different filter/sort/projection is refused on decode.
        // The filter an `include_total` count runs on: scoped and rewritten, but
        // without the page cursor, so the total covers every matching row.
        let total_filter = filter.clone();
        let (cursor_keys, page_query_digest): (Option<Vec<pagination::CursorKey>>, Option<String>) =
            if paginate {
                let table_for_keys = resolve_table_for_message(manifest, &request.message_type)
                    .map_err(|_| message_type_lookup_status(manifest, &request.message_type))?;
                let resolver = crate::planning::broker::column_resolver(table_for_keys);
                let resolved_sort: Vec<(String, bool)> = request
                    .sort
                    .iter()
                    .map(|s| {
                        (
                            crate::planning::broker::resolve_column(&resolver, &s.field),
                            s.descending,
                        )
                    })
                    .collect();
                // A cursor is built from the row a client receives, so a key the client
                // sees masked or as ciphertext cannot continue a walk.
                let can_read_pii = context.scopes.iter().any(|scope| scope == "udb:pii:read");
                for (column, _) in &resolved_sort {
                    let unreadable = table_for_keys.columns.iter().any(|candidate| {
                        candidate.column_name == *column
                            && (crate::runtime::executor_utils::is_encrypted_column(candidate)
                                || ((candidate.security.is_pii || candidate.security.mask_in_logs)
                                    && !can_read_pii))
                    });
                    if unreadable {
                        return Err(setup_data_invalid_field(
                            "sort",
                            "a paged read cannot sort by an encrypted or masked column",
                            format!(
                                "a paged read cannot sort by encrypted or masked column {column}"
                            ),
                        ));
                    }
                }
                // NULL-aware keyset: a NOT NULL / primary-key sort column needs no
                // NULL branches in the cursor predicate.
                let keys = pagination::with_nullability(
                    pagination::total_order_keys(&resolved_sort, &table_for_keys.primary_key),
                    |column| {
                        table_for_keys
                            .columns
                            .iter()
                            .any(|c| c.column_name == column && (c.not_null || c.is_primary))
                    },
                );
                // #7: digest the query shape from the NORMALIZED base filter (BEFORE
                // the cursor predicate is injected below — otherwise the digest would
                // depend on which page we are on), the resolved sort, and the caller's
                // projection. A continuation request reproduces this exact digest only
                // when the query is unchanged.
                let query_digest = pagination::query_digest(
                    &crate::planning::broker::normalize_filter_keys(&resolver, &filter),
                    &resolved_sort,
                    &request.fields,
                );
                // The cursor + next-token need every key column present in the row, so
                // force them into an explicit projection (SELECT * already has them).
                if !fields.is_empty() {
                    for key in &keys {
                        if !fields.iter().any(|f| f == &key.column) {
                            fields.push(key.column.clone());
                        }
                    }
                }
                if !page_token.is_empty() {
                    let decoded = pagination::decode_page_token(
                        &page_token,
                        &context.tenant_id,
                        &request.message_type,
                        &query_digest,
                    )
                    .map_err(|msg| setup_data_invalid_field("page_token", &msg, &msg))?;
                    let values = pagination::cursor_values_for_keys(&keys, &decoded)
                        .map_err(|msg| setup_data_invalid_field("page_token", &msg, &msg))?;
                    let cursor_pred = pagination::build_cursor_predicate(&keys, &values);
                    filter = match filter {
                        JsonValue::Null => cursor_pred,
                        existing => serde_json::json!({ "$and": [existing, cursor_pred] }),
                    };
                }
                (Some(keys), Some(query_digest))
            } else {
                (None, None)
            };
        // The SQL sort is the total-order keys when paginating, else the caller's.
        let sort = match &cursor_keys {
            Some(keys) => keys
                .iter()
                .map(|key| SortSpec {
                    field: key.column.clone(),
                    descending: key.descending,
                })
                .collect::<Vec<_>>(),
            None => {
                let mut sort = request
                    .sort
                    .iter()
                    .map(|sort| SortSpec {
                        field: sort.field.clone(),
                        descending: sort.descending,
                    })
                    .collect::<Vec<_>>();
                // A read always has a total order: the primary key breaks ties
                // after the caller's sort (or orders the whole read when none was
                // given), so repeating a query returns rows in the same order and
                // a truncated page is the same page every time.
                if let Ok(order_table) = resolve_table_for_message(manifest, &request.message_type)
                {
                    let resolver = crate::planning::broker::column_resolver(order_table);
                    for pk in &order_table.primary_key {
                        if !sort.iter().any(|existing| {
                            crate::planning::broker::resolve_column(&resolver, &existing.field)
                                == *pk
                        }) {
                            sort.push(SortSpec {
                                field: pk.clone(),
                                descending: false,
                            });
                        }
                    }
                }
                sort
            }
        };
        let plan_request = SelectPlanRequest {
            context: context.clone(),
            message_type: request.message_type.clone(),
            filter: filter.clone(),
            fields: fields.clone(),
            limit: request.limit,
            sort,
            include_deleted: request.include_deleted,
        };
        let mut plan = build_select_query_plan(manifest, &plan_request);
        // A leading-wildcard LIKE/ILIKE is served only when the live connection
        // proves a trigram GIN index for that column; otherwise it stays refused.
        let mut trigram_columns = std::collections::BTreeSet::new();
        if crate::planning::broker::only_leading_wildcard_refusals(&plan.errors) {
            let table = resolve_table_for_message(manifest, &request.message_type)
                .map_err(|_| message_type_lookup_status(manifest, &request.message_type))?;
            let routed = self
                .pg_select_pool_for_table_routed(table, &context)
                .await?;
            trigram_columns = crate::runtime::core::trigram_admission::admitted_columns(
                &routed.pool(),
                manifest,
                &plan_request,
            )
            .await;
            if !trigram_columns.is_empty() {
                plan = crate::planning::broker::build_select_query_plan_admitting(
                    manifest,
                    &plan_request,
                    &trigram_columns,
                );
            }
        }
        reject_plan(&plan.errors)?;
        let bypass_read = request
            .cache
            .as_ref()
            .map(|cache| cache.bypass_read)
            .unwrap_or(false);
        let bypass_write = request
            .cache
            .as_ref()
            .map(|cache| cache.bypass_write)
            .unwrap_or(false);
        // Only compute the read cache key (filter JSON serialize + SHA256) when the
        // cache will actually be consulted (read) or populated (write). When both are
        // bypassed the key is pure waste, so skip the hashing entirely.
        // `limit`/`sort` are part of the read cache identity (X-1).
        let sort_repr = request
            .sort
            .iter()
            .map(|sort| format!("{}:{}", sort.field, sort.descending))
            .collect::<Vec<_>>()
            .join(",");
        let cache_key = if bypass_read && bypass_write {
            None
        } else {
            Some(cache_key(
                "select",
                &crate::runtime::executor_utils::cache_message_identity(
                    manifest,
                    &request.message_type,
                ),
                &context,
                &manifest.checksum_sha256,
                &filter,
                &request.fields,
                request.limit,
                &sort_repr,
            ))
        };
        // 03.2.1.2: capture the typed stale-read warning side-channel (the proto
        // `RecordSet` cannot carry it) so the handler can emit the response header.
        // Enforced BEFORE the cache-hit return (X-2): a cache hit must not skip the
        // consistency fence or silently drop the stale-read warning. The fence
        // needs only `context`, so it runs ahead of table/pool resolution.
        let fence_warning = self
            .enforce_read_fence(
                &context,
                "postgres",
                if context.target_instance.trim().is_empty() {
                    "selected"
                } else {
                    context.target_instance.trim()
                },
            )
            .await?;
        // P-1: paginated reads skip the read cache — a cache hit returns
        // `cached_record_set` with no next_page_token, which would break the walk.
        let table = resolve_table_for_message(manifest, &request.message_type)
            .map_err(|_| message_type_lookup_status(manifest, &request.message_type))?;
        // A default read leaves out protected columns; say which, so a caller
        // can tell "left out" from "empty".
        let omitted_fields = if request.fields.is_empty() {
            crate::planning::broker::default_projection_omits(table)
        } else {
            Vec::new()
        };
        if !bypass_read
            && !paginate
            // #5: an include_revision read skips the record cache — a cached
            // RecordSet carries no per-row revisions, so serving it would drop the
            // tokens the caller asked for (mirrors the paginated-read cache skip).
            && !request.include_revision
            // include_total: a cached RecordSet carries no count.
            && !request.include_total
            // include_deleted: the cache key does not know about deleted rows,
            // and every such read must reach the audit log.
            && !request.include_deleted
            // Read-your-writes: a read that must see the primary (strong /
            // primary consistency, a primary routing policy, or a read fence the
            // replicas have not reached) is never answered from the cache.
            && !read_must_see_primary(&context)
            && let Some(cache_key) = cache_key.as_deref()
            && let Some(cached) = self
                .cache_get_fresh(cache_key, &manifest.checksum_sha256, &context)
                .await
        {
            let mut cached = cached_record_set(cached, table, &context);
            cached.has_more = (cached.records_json.len() as i32) >= request.limit;
            cached.omitted_fields = omitted_fields;
            return Ok((cached, fence_warning));
        }

        let routed_pool = self
            .pg_select_pool_for_table_routed(table, &context)
            .await?;
        let routed_warning = routed_pool.warning().cloned();
        let pool = routed_pool.pool();
        let stale_warning = routed_warning.or(fence_warning);
        // READ path: ONE pooled connection, ONE transaction. `install_context`
        // opens it and installs the RLS context as transaction-local settings
        // in the same round trip; the SELECT (and COUNT) run in it; its COMMIT
        // ends the context too, so no pool user can inherit it. Same keys and
        // values as the write path, so RLS isolation is byte-identical.
        let conn = pool.acquire().await.map_err(|e| {
            setup_data_internal_status(
                "select_connection_acquire",
                format!("PG connection acquire failed: {e}"),
            )
        })?;
        let mut conn = PgRequestConnection::new(conn);
        conn.install_context(&context).await?;
        // 2.4 merge: prefer the bridged neutral-IR emission (live row parity is
        // pinned by the planner/IR A-B oracle); the planner SQL stays as the
        // fallback for planner-only filter shapes neutral IR cannot represent.
        let bridged = bridged_pg_select_statement(manifest, &plan_request);
        // X-3: bind from the NORMALIZED filter (physical column keys), matching
        // what the planner compiled into `plan.sql`. The runtime filter carries
        // proto FIELD names, and BTreeMap iteration is lexical — so an alias whose
        // `field_name` and `column_name` sort differently made `plan.parameter_columns`
        // (normalized order) disagree with the raw-filter value order, binding the
        // wrong value to the wrong column. The bridged path binds its own params
        // and is unaffected.
        let normalized_filter = crate::planning::broker::normalize_filter_keys(
            &crate::planning::broker::column_resolver(table),
            &filter,
        );
        let mut values = filter_bind_values(&normalized_filter);
        // Planner-path only (the bridged arm binds its own compiled params): the
        // fallback SQL carries the verified tenant/project predicates the plan
        // appended after the caller's filter; bind their values last.
        values.extend(
            plan.context_parameter_values
                .iter()
                .map(|value| JsonValue::String(value.clone())),
        );
        let query = match bridged.as_ref() {
            Some(stmt) => bind_typed_generic_pg_params(
                sqlx::query(&stmt.sql),
                &stmt.params,
                Some(&stmt.param_types),
            )?,
            None => bind_values(
                sqlx::query(&plan.sql),
                table,
                &plan.parameter_columns,
                &values,
            )?,
        };
        // Capture the SELECT result WITHOUT early-`?`-returning, so the reset
        // below runs unconditionally even on query failure (leak-safety).
        let rows_result = query
            .fetch_all(conn.connection_mut()?)
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("select_query", &err)
            });
        // include_total: COUNT the same scoped filter (no page cursor, no sort,
        // no limit) on the same connection, under the same RLS settings.
        let total_result = if request.include_total && rows_result.is_ok() {
            Some(
                self.exact_select_total(
                    manifest,
                    table,
                    &plan_request,
                    &total_filter,
                    &trigram_columns,
                    conn.connection_mut()?,
                )
                .await,
            )
        } else {
            None
        };
        // The read's COMMIT runs after the answer: the connection reaches the
        // pool only after it completes. Cancellation during set/query/count and
        // every early `?` discard the open transaction.
        conn.release_in_background(&context);
        let rows = rows_result?;
        let exact_total = total_result.transpose()?;
        let mut record_set = rows_to_record_set(
            rows,
            Some(table),
            crate::runtime::core::PiiMasking::ClientVisible,
            &context,
            self.encryption.as_ref(),
            &self.encryption_metrics,
        )?;
        // A full page means more rows may match: the caller sees the truncation
        // instead of mistaking the default 100-row cap for the whole result.
        record_set.omitted_fields = omitted_fields;
        record_set.has_more = (record_set.records_json.len() as i32) >= request.limit;
        if let Some(total) = exact_total {
            record_set.exact_total = total;
        }
        // P-1: mint next_page_token when this is a FULL page (more rows may exist).
        // An empty token signals the last page (AIP-158), so a full page whose
        // last row has a NULL sort key is refused rather than silently ending the
        // walk (a keyset cursor cannot address a position past NULL). Paginated
        // reads never touch the read cache (below), so a cache hit can't drop the
        // cursor.
        if let Some(keys) = &cursor_keys
            && (record_set.records_json.len() as i32) >= request.limit
            && let Some(last) = record_set.records_json.last()
            && let Ok(JsonValue::Object(row)) = serde_json::from_slice::<JsonValue>(last)
        {
            let cursor = pagination::next_page_cursor(keys, &row)
                .map_err(|msg| setup_data_invalid_field("sort", &msg, &msg))?;
            record_set.next_page_token = pagination::encode_page_token(
                &context.tenant_id,
                &request.message_type,
                page_query_digest.as_deref().unwrap_or_default(),
                &cursor,
            );
        }
        // #5: surface each returned row's opaque revision when the caller asked for
        // it. One batched lookup keyed on the salted revision keys of the returned
        // primary keys; a row with no revision entry (never mutated since tracking
        // was enabled) gets an empty slot. The output is index-aligned with
        // `records_json`, so a client can pair a row with its CAS token.
        if request.include_revision {
            let config = crate::runtime::system::SystemCatalogConfig::current();
            let mut revision_keys: Vec<String> = Vec::with_capacity(record_set.records_json.len());
            let mut per_row_key: Vec<Option<String>> =
                Vec::with_capacity(record_set.records_json.len());
            for bytes in &record_set.records_json {
                let row: JsonValue = serde_json::from_slice(bytes).unwrap_or(JsonValue::Null);
                let pk_values: Vec<JsonValue> = revision_pk_columns
                    .iter()
                    .map(|col| row.get(col).cloned().unwrap_or(JsonValue::Null))
                    .collect();
                if revision_pk_columns.is_empty() || pk_values.iter().any(JsonValue::is_null) {
                    per_row_key.push(None);
                } else {
                    let key = row_revision_key(
                        &context.tenant_id,
                        &context.project_id,
                        &request.message_type,
                        &pk_tuple_canonical(&pk_values),
                    );
                    per_row_key.push(Some(key.clone()));
                    revision_keys.push(key);
                }
            }
            let revisions = self.load_row_revisions(&config, &revision_keys).await?;
            record_set.record_revisions = per_row_key
                .into_iter()
                .map(|key| {
                    key.and_then(|key| revisions.get(&key).map(i64::to_string))
                        .unwrap_or_default()
                })
                .collect();
        }
        if !bypass_write
            && !paginate
            // #5: never populate the record cache from an include_revision read —
            // the entry would carry revisions a later plain read never asked for.
            && !request.include_revision
            // include_deleted: never let a plain read be answered with deleted rows.
            && !request.include_deleted
            && let Some(cache_key) = cache_key.as_deref()
        {
            let ttl = request
                .cache
                .as_ref()
                .map(|cache| cache.ttl_seconds)
                .filter(|ttl| *ttl > 0)
                .unwrap_or(300) as u64;
            let _ = self
                .cache_set_stamped_from_pool(
                    cache_key,
                    &record_set.records_json,
                    ttl,
                    &manifest.checksum_sha256,
                    &pool,
                )
                .await;
        }
        // include_deleted: no rows leave without their audit record.
        if request.include_deleted {
            self.audit_deleted_read(
                &context,
                &request.message_type,
                table,
                record_set.records_json.len(),
            )
            .await?;
        }
        Ok((record_set, stale_warning))
    }

    /// Write the audit record of an `include_deleted` read to the durable audit
    /// log before its rows are returned. A record that cannot be written refuses
    /// the read (retryable): deleted rows are never returned unrecorded.
    async fn audit_deleted_read(
        &self,
        context: &RequestContext,
        message_type: &str,
        table: &ManifestTable,
        row_count: usize,
    ) -> Result<(), tonic::Status> {
        let refused = |detail: &str| {
            tracing::error!(
                error = %detail,
                message_type,
                "include_deleted read refused: its audit record failed"
            );
            crate::runtime::executor_utils::retryable_status(
                "postgres",
                "deleted_read_audit",
                1_000,
                "a read that includes deleted rows cannot return them without its audit record",
            )
        };
        let Some(pool) = self.pg_pool.as_ref() else {
            return Err(refused("no audit database"));
        };
        let envelope = deleted_read_audit_envelope(context, message_type, table, row_count);
        crate::runtime::service::cross_tenant_read::record_privileged_read(
            pool,
            DELETED_READ_AUDIT_TOPIC,
            envelope,
        )
        .await
        .map_err(|err| refused(&err))
    }

    pub(crate) async fn select_join_fusion(
        &self,
        manifest: &CatalogManifest,
        request: SelectRequest,
        context: RequestContext,
        filter: JsonValue,
    ) -> Result<
        (
            RecordSet,
            Option<crate::runtime::consistency::StaleReadWarning>,
        ),
        tonic::Status,
    > {
        if request.include_deleted {
            return Err(setup_data_invalid_field(
                "include_deleted",
                "a join read cannot include deleted rows",
                "a join read cannot include deleted rows; read one table to include them",
            ));
        }
        if !request.sort.is_empty()
            || !request.page_token.trim().is_empty()
            || request.include_total
        {
            return Err(setup_data_invalid_field(
                "message_type",
                "a join read has no sort, page token or total",
                "a join read has no sort, page token or total; read one table to use them",
            ));
        }
        let plan = build_join_fusion_sql(manifest, &request, &context, &filter)?;
        let mut query = sqlx::query(&plan.sql);
        for (column, value) in &plan.bindings {
            query = bind_one(query, Some(column), value)?;
        }
        let primary_required = context.requires_primary_read()
            || super::accessors::read_fence_requires_primary(&context);
        let routed_pool = self.pg_read_pool_routed(&context, primary_required).await?;
        let routed_warning = routed_pool.warning().cloned();
        let pool = routed_pool.pool();
        // 03.2.1.3: same typed stale-read warning side-channel as `select`.
        let fence_warning = self
            .enforce_read_fence(
                &context,
                "postgres",
                if context.target_instance.trim().is_empty() {
                    "selected"
                } else {
                    context.target_instance.trim()
                },
            )
            .await?;
        let stale_warning = routed_warning.or(fence_warning);
        // READ path (see `select`): one pooled connection, one transaction
        // carrying the RLS context; its COMMIT ends the context.
        let conn = pool.acquire().await.map_err(|e| {
            setup_data_internal_status(
                "join_connection_acquire",
                format!("PG connection acquire failed: {e}"),
            )
        })?;
        let mut conn = PgRequestConnection::new(conn);
        conn.install_context(&context).await?;
        // Capture the SELECT result WITHOUT early-`?`-returning so the reset
        // runs unconditionally even on query failure (leak-safety).
        let rows_result = query
            .fetch_all(conn.connection_mut()?)
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("join_query", &err)
            });
        conn.release_in_background(&context);
        let mut rows = rows_result?;
        let limit = usize::try_from(request.limit).unwrap_or_default();
        let has_more = limit > 0 && rows.len() > limit;
        if has_more {
            rows.truncate(limit);
        }
        let mut record_set = rows_to_record_set(
            rows,
            None,
            // Fused rows carry `{Message}__{column}` aliases, so the plan hands
            // back the mask set already in those names. Passing `&[]` here used
            // to return every PII column of every joined table in clear text.
            crate::runtime::core::PiiMasking::ClientVisibleAliased(&plan.masked_columns),
            &context,
            self.encryption.as_ref(),
            &self.encryption_metrics,
        )?;
        record_set.has_more = has_more;
        Ok((record_set, stale_warning))
    }

    /// `SELECT COUNT(*)` over exactly the rows a read's filter matches (scope
    /// and soft-delete predicates included, page cursor excluded), for
    /// `SelectRequest.include_total`. Runs on the read's own connection so the
    /// same RLS settings apply.
    async fn exact_select_total(
        &self,
        manifest: &CatalogManifest,
        table: &crate::generation::ManifestTable,
        plan_request: &SelectPlanRequest,
        total_filter: &JsonValue,
        trigram_columns: &std::collections::BTreeSet<String>,
        conn: &mut sqlx::PgConnection,
    ) -> Result<i64, tonic::Status> {
        let count_request = SelectPlanRequest {
            filter: total_filter.clone(),
            fields: Vec::new(),
            limit: 0,
            sort: Vec::new(),
            ..plan_request.clone()
        };
        let plan = crate::planning::broker::build_select_query_plan_admitting(
            manifest,
            &count_request,
            trigram_columns,
        );
        reject_plan(&plan.errors)?;
        let normalized = crate::planning::broker::normalize_filter_keys(
            &crate::planning::broker::column_resolver(table),
            total_filter,
        );
        let mut values = filter_bind_values(&normalized);
        values.extend(
            plan.context_parameter_values
                .iter()
                .map(|value| JsonValue::String(value.clone())),
        );
        let sql = format!("SELECT COUNT(*) FROM ({}) AS udb_total", plan.sql);
        let row = bind_values(sqlx::query(&sql), table, &plan.parameter_columns, &values)?
            .fetch_one(&mut *conn)
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "select total count failed",
                    &err,
                )
            })?;
        row.try_get::<i64, _>(0).map_err(|err| {
            setup_data_internal_status("select_total", format!("count decode failed: {err}"))
        })
    }

    pub async fn upsert(
        &self,
        manifest: &CatalogManifest,
        request: UpsertRequest,
        metadata_context: RequestContext,
    ) -> Result<MutationResponse, tonic::Status> {
        self.upsert_impl(manifest, request, metadata_context, false)
            .await
    }

    pub async fn insert(
        &self,
        manifest: &CatalogManifest,
        request: UpsertRequest,
        metadata_context: RequestContext,
    ) -> Result<MutationResponse, tonic::Status> {
        self.upsert_impl(manifest, request, metadata_context, true)
            .await
    }

    async fn upsert_impl(
        &self,
        manifest: &CatalogManifest,
        request: UpsertRequest,
        metadata_context: RequestContext,
        insert_only: bool,
    ) -> Result<MutationResponse, tonic::Status> {
        if insert_only {
            if request.skip_unchanged {
                return Err(setup_data_invalid_field(
                    "skip_unchanged",
                    "must be false for Insert",
                    "Insert creates a new row and has none to compare; use Upsert",
                ));
            }
            if !request.conflict_fields.is_empty() {
                return Err(setup_data_invalid_field(
                    "conflict_fields",
                    "must be empty for Insert",
                    "Insert refuses conflict replacement",
                ));
            }
            if request
                .expected
                .as_ref()
                .is_some_and(|expected| !expected.fields.is_empty())
            {
                return Err(setup_data_invalid_field(
                    "expected",
                    "must be empty for Insert",
                    "Insert creates a new row and does not compare an existing row",
                ));
            }
        }
        let context = merge_context(request.context.as_ref(), metadata_context);
        let operation = if insert_only { "insert" } else { "upsert" };
        typed_relational_backend_guard(&context, &self.backend_instances, operation)?;
        let mut record = upsert_record_json(&request)?;
        if let Ok(scope_table) = resolve_table_for_message(manifest, &request.message_type) {
            crate::runtime::core::scope_autofill::autofill_record(
                scope_table,
                &mut record,
                &context,
            )?;
        }
        let plan_request = UpsertPlanRequest {
            context: context.clone(),
            message_type: request.message_type.clone(),
            record: record.clone(),
            conflict_fields: request.conflict_fields.clone(),
            insert_only,
            return_record: request.return_record,
            bypass_cache_write: request
                .cache
                .as_ref()
                .map(|cache| cache.bypass_write)
                .unwrap_or(false),
        };
        let plan = build_upsert_plan(manifest, &plan_request);
        reject_plan(&plan.errors)?;
        let pool = self.pg_pool()?;
        let mut tx = pool.begin().await.map_err(|e| {
            setup_data_internal_status(
                "upsert_transaction_begin",
                format!("PG transaction begin failed: {e}"),
            )
        })?;
        set_request_local_settings(&mut tx, &context).await?;
        // gate 25 (lock-fencing-at-commit): when the caller supplied a lock_name +
        // fencing_token, validate the token against the LockService's durable row
        // in THIS tx BEFORE any dedup/write/CDC work — a stale token (a writer that
        // outlived its lease) is fenced off fail-closed with zero side effect. No-op
        // when lock_name is empty (the hot-path majority).
        self.enforce_fencing_token_in_tx(
            &mut tx,
            &context.tenant_id,
            &request.lock_name,
            request.fencing_token,
        )
        .await?;
        // KEYSTONE (lane 05): keyed-only durable dedup. Fires ONLY when an
        // idempotency_key is supplied — keyless writes (the hot-path majority)
        // take zero extra SQL and zero behavioral change. The claim runs in THIS
        // write tx, so a dedup-store failure aborts the whole write (fail-closed).
        let dedup_ctx = {
            let key = idempotency_key_for_dedup(&request.idempotency_key)?;
            if let Some(key) = key {
                let config = crate::runtime::system::SystemCatalogConfig::current();
                let dedup_key = idempotency_dedup_key(
                    &context.tenant_id,
                    &context.project_id,
                    &request.message_type,
                    operation,
                    key,
                );
                // #6: bind the claim to the authoritative inputs (record + conflict
                // target + expected precondition) so a key reused with different
                // inputs is a conflict, not a bogus replay.
                let request_hash = if insert_only {
                    idempotency_request_hash_relational_write(operation, &request, &record)
                } else {
                    idempotency_request_hash_upsert(&request, &record)
                };
                let claim = claim_idempotency_key_in_tx(
                    &mut tx,
                    &config,
                    &dedup_key,
                    &context.tenant_id,
                    &context.project_id,
                    &request.message_type,
                    operation,
                    &request_hash,
                )
                .await?;
                if !claim.fresh {
                    // Replay OR conflict: do NOT run the write. Drop the tx (rolls
                    // back the dedup re-read). If the first writer's stored hash
                    // differs from THIS request's hash, the key was reused with
                    // different inputs — refuse (non-disclosing). Otherwise return
                    // the stored original response. A legacy row with no stored hash
                    // (pre-upgrade) is replayed best-effort.
                    drop(tx);
                    if let Some(prior_hash) = claim.prior_request_hash.as_deref()
                        && prior_hash != request_hash
                    {
                        return Err(idempotency_request_mismatch_status());
                    }
                    return mutation_response_from_idempotency_json_for_claim(
                        &claim.prior_response_json,
                        &context.tenant_id,
                        &context.project_id,
                        &request.message_type,
                    );
                }
                Some(IdempotencyPersistContext {
                    config,
                    dedup_key,
                    tenant_id: context.tenant_id.clone(),
                    project_id: context.project_id.clone(),
                    message_type: request.message_type.clone(),
                    operation,
                })
            } else {
                None
            }
        };
        let table = resolve_table_for_message(manifest, &request.message_type)
            .map_err(|_| message_type_lookup_status(manifest, &request.message_type))?;
        // #117: rewrite proto `field_name` record keys to physical `column_name`s
        // so encryption + binding (keyed by `plan.parameter_columns`, which the
        // planner already resolved) find each value.
        let record = crate::broker::normalize_record_keys(table, &record);
        // Refuse planted ciphertext / caller-chosen blind-index tokens before
        // the encryptor (which skips already-encrypted-looking values) sees them.
        crate::runtime::executor_utils::validate_client_encrypted_write(&table.columns, &record)?;
        // A JSON string stays as sent, so PostgreSQL parses the caller's exact text and
        // keeps number precision that a parsed value would lose.
        let record = crate::runtime::executor_utils::canonical_record(
            table,
            &record,
            crate::runtime::executor_utils::JsonText::AsSent,
        )?;
        // GO-005 (compare-and-swap): when the caller asserts an `expected`
        // column=value precondition, evaluate it in THIS write tx — after the
        // tenant/RLS GUCs are installed (line above) and holding a row lock — so
        // two racing writers with the same expected version cannot both commit.
        // A mismatch or absent row returns FAILED_PRECONDITION and mutates
        // nothing (no projection/CDC/outbox, since we return before the write).
        // No-op (zero extra SQL) when `expected` is unset — the hot path.
        self.enforce_upsert_precondition(&mut tx, table, &request, &record, &context)
            .await?;
        if request.skip_unchanged {
            let resolver = crate::planning::broker::column_resolver(table);
            let key_columns: Vec<String> = if request.conflict_fields.is_empty() {
                table.primary_key.clone()
            } else {
                request
                    .conflict_fields
                    .iter()
                    .map(|field| crate::planning::broker::resolve_column(&resolver, field))
                    .collect()
            };
            let key_values = record_values(&record, &key_columns)?;
            if let Some(row) = self
                .unchanged_row(&mut tx, table, &key_columns, &key_values, &record, &context)
                .await?
            {
                return self
                    .finish_unchanged_write(
                        tx,
                        manifest,
                        table,
                        &request.message_type,
                        &context,
                        UnchangedWrite {
                            row,
                            identity: record,
                            identity_fields: &request.conflict_fields,
                            key_columns,
                            key_values,
                            return_record: request.return_record,
                            dedup: dedup_ctx,
                        },
                    )
                    .await;
            }
        }
        let encrypted_record = self.encrypt_record_for_table(table, &record)?;
        // 2.4 merge: lower the ALREADY key-normalized, encrypted record so the
        // compiled parameter values match what the planner path binds; the
        // planner SQL stays as the fallback for conflict/record shapes neutral
        // IR cannot represent (live row parity pinned by the A-B oracle).
        let bridged = bridged_pg_upsert_statement(
            manifest,
            &UpsertPlanRequest {
                record: encrypted_record.clone(),
                ..plan_request.clone()
            },
        );
        // The planner path binds JSON itself, and its columns must include what the
        // encryptor added: the blind index is not in the plaintext record.
        let planner_record = if bridged.is_none() {
            crate::runtime::executor_utils::json_column_strings_parsed(table, &encrypted_record)?
        } else {
            encrypted_record.clone()
        };
        let plan = if bridged.is_none() {
            build_upsert_plan(
                manifest,
                &UpsertPlanRequest {
                    record: planner_record.clone(),
                    ..plan_request.clone()
                },
            )
        } else {
            plan
        };
        let values = record_values(&planner_record, &plan.parameter_columns)?;
        let query = match bridged.as_ref() {
            Some(stmt) => bind_typed_generic_pg_params(
                sqlx::query(&stmt.sql),
                &stmt.params,
                Some(&stmt.param_types),
            )?,
            None => bind_values(
                sqlx::query(&plan.sql),
                table,
                &plan.parameter_columns,
                &values,
            )?,
        };

        let (affected_rows, record_json) = if request.return_record {
            let row = query.fetch_optional(&mut *tx).await.map_err(|err| {
                tracing::error!(
                    sql = %plan.sql,
                    message_type = %request.message_type,
                    tenant_id = %context.tenant_id,
                    cause = %crate::runtime::executor_utils::sqlx_error_log_summary(&err),
                    "PostgreSQL upsert statement failed"
                );
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "PostgreSQL upsert failed",
                    &err,
                )
            })?;
            match row {
                Some(row) => {
                    let record_set = rows_to_record_set(
                        vec![row],
                        Some(table),
                        crate::runtime::core::PiiMasking::ClientVisible,
                        &context,
                        self.encryption.as_ref(),
                        &self.encryption_metrics,
                    )?;
                    (1, returned_record_json_or_status(&record_set.records_json)?)
                }
                None => (0, Vec::new()),
            }
        } else {
            let result = query.execute(&mut *tx).await.map_err(|err| {
                tracing::error!(
                    sql = %plan.sql,
                    message_type = %request.message_type,
                    tenant_id = %context.tenant_id,
                    cause = %crate::runtime::executor_utils::sqlx_error_log_summary(&err),
                    "PostgreSQL upsert statement failed"
                );
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "PostgreSQL upsert failed",
                    &err,
                )
            })?;
            (result.rows_affected() as i64, Vec::new())
        };
        // A guarded DO UPDATE that touched 0 rows means the conflict target is a
        // row owned by another tenant/project: refuse (the tx, including any
        // idempotency claim, rolls back on drop) rather than report success.
        let executed_sql = bridged
            .as_ref()
            .map(|stmt| stmt.sql.as_str())
            .unwrap_or(plan.sql.as_str());
        if let Some(status) = upsert_scope_guard_refusal(executed_sql, affected_rows) {
            return Err(status);
        }
        let mut projection_task_ids = Vec::new();
        // #5: opaque revision of the upserted row after the write (empty when the
        // upsert was a no-op — 0 affected). Bumped in THIS tx so it commits atomically.
        let mut row_revision = String::new();
        if affected_rows > 0 {
            let projection_plans =
                crate::runtime::projection::ProjectionPlan::from_manifest(manifest);
            // A partial upsert keeps the row's other columns, so a projection built from
            // the record alone would lose them. Project the row as stored.
            let stored_row = upsert_projection_source_row(
                &mut tx,
                table,
                &projection_plans,
                &request.message_type,
                &encrypted_record,
            )
            .await?;
            projection_task_ids =
                crate::runtime::projection::ProjectionEngine::enqueue_write_tasks_tx(
                    &mut tx,
                    &crate::runtime::system::SystemCatalogConfig::current(),
                    crate::runtime::projection::task_project_id(&context.project_id),
                    &request.message_type,
                    "upsert",
                    // The ENCRYPTED record — the bytes the row holds — so a
                    // projection never receives an encrypted column in
                    // plaintext, and live writes agree with replay (which
                    // reads the stored row back).
                    stored_row.as_ref().unwrap_or(&encrypted_record),
                    &projection_plans,
                )
                .await
                .map_err(|err| {
                    setup_data_internal_status(
                        "upsert_projection_task_enqueue",
                        format!("projection task enqueue failed: {err}"),
                    )
                })?;
            // mutations→CDC: emit a transactional-outbox change event for
            // CDC-enabled entities IN THE SAME TX, so a real mutation flows
            // outbox→tailer→Kafka/journal→PublishCDC subscribers (not only the
            // explicit EnqueueOutboxEvent path). Atomic with the write.
            self.emit_cdc_outbox_on_mutation(
                &mut tx,
                manifest,
                &request.message_type,
                "upsert",
                &encrypted_record,
                &context,
            )
            .await?;
            // #5: bump the row's opaque revision in the SAME tx and surface it on
            // the response. Keyed by the (normalized, column-keyed) primary key of
            // the record we just wrote — the exact tuple a later conditional
            // Update/Delete or an include_revision Select will look up.
            let mut pk_values = record_values(&record, &table.primary_key)?;
            // A database-assigned key, or a conflict on another unique key: the record does
            // not name the row, so find it. A brand-new row without a key has no revision
            // yet; bumping an all-NULL key would share one revision across every such row.
            if pk_values.iter().any(JsonValue::is_null) && !request.conflict_fields.is_empty() {
                let conflict_columns: Vec<String> = request
                    .conflict_fields
                    .iter()
                    .map(|field| {
                        crate::planning::broker::resolve_column(
                            &crate::planning::broker::column_resolver(table),
                            field,
                        )
                    })
                    .collect();
                if let Ok(conflict_values) = record_values(&record, &conflict_columns)
                    && let Some(row) = self
                        .read_locked_row_json(
                            &mut tx,
                            table,
                            &conflict_columns,
                            &conflict_values,
                            &context,
                        )
                        .await?
                {
                    pk_values = table
                        .primary_key
                        .iter()
                        .map(|column| row.get(column).cloned().unwrap_or(JsonValue::Null))
                        .collect();
                }
            }
            if !pk_values.is_empty() && !pk_values.iter().any(JsonValue::is_null) {
                let revision = bump_row_revision_in_tx(
                    &mut tx,
                    &crate::runtime::system::SystemCatalogConfig::current(),
                    &context.tenant_id,
                    &context.project_id,
                    &request.message_type,
                    &pk_values,
                )
                .await?;
                row_revision = revision.to_string();
            }
        }
        // NW1-3e: route through SystemStores trait.
        let receipt = match self.default_system_stores_clone() {
            Some(store) => {
                crate::runtime::consistency_fence::build_write_receipt(
                    store.as_ref(),
                    &manifest.checksum_sha256,
                    projection_task_ids,
                )
                .await
            }
            None => crate::runtime::consistency::WriteReceipt {
                source_lsn: String::new(),
                outbox_seq: 0,
                projection_task_ids,
                manifest_checksum: manifest.checksum_sha256.clone(),
                written_at_unix_ms: unix_millis(),
            },
        };
        let write_receipt_json = write_receipt_json_or_status(&receipt)?;
        // The resource_uri names the row this upsert TOUCHED. A database-assigned
        // primary key (BIGSERIAL/SERIAL) cannot be carried on the request record —
        // it exists only after the write — so when the caller asked for the row
        // back, resolve identity from the RETURNED row; otherwise fall back to the
        // request record. The caller's conflict_fields declare the identity when
        // the id/*_id heuristic alone would be ambiguous (≥2 *_id columns).
        let resource_identity_source = upsert_resource_identity_source(&record, &record_json);
        let resource_uri = mutation_response_resource_uri_or_fallback(
            &context,
            &request.message_type,
            table,
            &resource_identity_source,
            &plan.resource_uri,
            dedup_ctx.is_some(),
            &request.conflict_fields,
        )?;
        let response = MutationResponse {
            mutation_id: Uuid::new_v4().to_string(),
            resource_uri,
            checksum_sha256: checksum_json(&record),
            record_json,
            affected_rows,
            // Fresh path only — the duplicate path returned early in the dedup
            // block above, so `false` here is now truthful.
            was_duplicate: false,
            write_receipt_json,
            write_receipt: Some(receipt.to_proto()),
            // #5: opaque revision of the upserted row (empty on a 0-affected no-op).
            revision: row_revision,
            ..MutationResponse::default()
        };
        // KEYSTONE (lane 05): persist the first writer's response summary into the
        // dedup row IN THE SAME TX, so a replay returns the original body (not an
        // empty one). Keyed writes only.
        if let Some(dedup_ctx) = dedup_ctx.as_ref() {
            persist_idempotency_response_in_tx(&mut tx, dedup_ctx, &response).await?;
        }
        tx.commit().await.map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "PostgreSQL upsert commit failed",
                &err,
            )
        })?;

        let _ = self
            .cache_delete_pattern(&cache_invalidation_pattern(
                "select",
                &crate::runtime::executor_utils::cache_message_identity(
                    manifest,
                    &request.message_type,
                ),
            ))
            .await;
        // F-1: audit the committed mutation to the configured sink — but only when
        // it changed something; a 0-affected write must never be recorded as a
        // mutation (audit integrity — see build_audit_event).
        if let Some(event) = crate::planning::broker::build_audit_event(
            &context,
            "upsert",
            &response.resource_uri,
            &manifest.checksum_sha256,
            response.affected_rows,
        ) {
            crate::runtime::core::audit::emit_audit(
                &self.config.audit_sink,
                &event,
                self.pg_pool.as_ref(),
            );
        }
        Ok(response)
    }

    /// GO-005: evaluate an optional compare-and-swap precondition for an upsert.
    ///
    /// Returns `Ok(())` immediately when `request.expected` is unset/empty, so
    /// the hot path pays zero extra SQL. Otherwise it locates the target row by
    /// the SAME key the upsert conflicts on — the caller's `conflict_fields`,
    /// else the manifest primary key — locks it `FOR UPDATE` inside the caller's
    /// write transaction (so concurrent CAS writers serialize on the row and the
    /// already-installed tenant/RLS GUCs still apply), decrypts it, and asserts
    /// each `expected` field equals the current value. A missing row or any
    /// mismatch is a `FAILED_PRECONDITION`; the caller returns before the write,
    /// so nothing is mutated, projected, or emitted to the CDC outbox.
    pub(super) async fn enforce_upsert_precondition(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table: &ManifestTable,
        request: &UpsertRequest,
        normalized_record: &JsonValue,
        context: &RequestContext,
    ) -> Result<(), tonic::Status> {
        let expected = match request
            .expected
            .as_ref()
            .filter(|expected| !expected.fields.is_empty())
        {
            Some(expected) => expected,
            None => return Ok(()),
        };
        let resolver = crate::planning::broker::column_resolver(table);
        // The precondition key mirrors the upsert conflict target so it locks the
        // exact row the write would touch.
        let key_columns: Vec<String> = if request.conflict_fields.is_empty() {
            table.primary_key.clone()
        } else {
            request
                .conflict_fields
                .iter()
                .map(|field| crate::planning::broker::resolve_column(&resolver, field))
                .collect()
        };
        if key_columns.is_empty() {
            return Err(crate::runtime::executor_utils::failed_precondition_fields(
                "compare-and-swap precondition requires conflict_fields or a manifest primary key",
                [(
                    "expected".to_string(),
                    "no key columns are available to locate the current row".to_string(),
                )],
            ));
        }
        let key_values = record_values(normalized_record, &key_columns)?;
        self.enforce_cas_precondition(tx, table, expected, &key_columns, &key_values, context)
            .await
    }

    /// Evaluate an optional compare-and-swap precondition for UPDATE or DELETE.
    /// Unset/empty `expected` returns immediately. Otherwise the mutation filter
    /// must pin by equality EVERY primary-key column, or every column of a
    /// declared (non-partial) unique key, so the precondition targets exactly one
    /// row (see [`conditional_mutation_key`]); that row is locked `FOR UPDATE` and
    /// each `expected` field asserted, identically to the upsert CAS. On mismatch
    /// or a missing row the caller returns before the mutation, so nothing is
    /// changed.
    pub(crate) async fn enforce_conditional_mutation_precondition(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table: &ManifestTable,
        expected: &prost_types::Struct,
        normalized_filter: &JsonValue,
        context: &RequestContext,
    ) -> Result<(), tonic::Status> {
        let (key_columns, key_values) = conditional_mutation_key(table, normalized_filter)?;
        self.enforce_cas_precondition(tx, table, expected, &key_columns, &key_values, context)
            .await
    }

    /// Shared compare-and-swap core (upsert + conditional update/delete): locate the row
    /// by `key_columns = key_values` with `FOR UPDATE` inside the caller's tx,
    /// decrypt it, and assert each `expected` field equals the current value.
    /// `FAILED_PRECONDITION` on a missing row or any mismatch.
    pub(crate) async fn enforce_cas_precondition(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table: &ManifestTable,
        expected: &prost_types::Struct,
        key_columns: &[String],
        key_values: &[JsonValue],
        context: &RequestContext,
    ) -> Result<(), tonic::Status> {
        let resolver = crate::planning::broker::column_resolver(table);
        // FOR UPDATE takes the row lock that serializes racing CAS writers. The
        // lookup is scoped to the caller's tenant/project, so another tenant's
        // row is indistinguishable from an absent one (no existence/value
        // oracle) and is never locked.
        let (sql, bind_columns, bind_row_values) =
            scoped_locked_row_lookup(table, key_columns, key_values, context);
        let query = bind_values(sqlx::query(&sql), table, &bind_columns, &bind_row_values)?;
        let row = query.fetch_optional(&mut **tx).await.map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "compare-and-swap precondition read failed",
                &err,
            )
        })?;
        let Some(row) = row else {
            return Err(crate::runtime::error_reasons::annotate(
                crate::runtime::executor_utils::failed_precondition_fields(
                    "compare-and-swap precondition failed: the target row does not exist",
                    [(
                        "expected".to_string(),
                        "no row matches the compare-and-swap key".to_string(),
                    )],
                ),
                crate::runtime::error_reasons::CAS_ROW_MISSING,
                None,
                None,
            ));
        };
        // Decrypt so the assertion compares plaintext, matching what the caller
        // supplied — encrypted-at-rest columns are handled transparently here.
        let record_set = rows_to_record_set(
            vec![row],
            Some(table),
            // Internal comparison against stored state: masking here would fail
            // every compare-and-swap on a PII column. Never returned to a client.
            crate::runtime::core::PiiMasking::InternalUnmasked,
            context,
            self.encryption.as_ref(),
            &self.encryption_metrics,
        )?;
        let current: JsonValue = record_set
            .records_json
            .first()
            .map(|bytes| serde_json::from_slice(bytes).unwrap_or(JsonValue::Null))
            .unwrap_or(JsonValue::Null);
        let current = current.as_object();
        let expected_json = crate::runtime::executor_utils::struct_to_json(expected);
        if let Some(expected_obj) = expected_json.as_object() {
            for (field, want) in expected_obj {
                // The decrypted row is keyed by physical column name; resolve the
                // caller's field name and fall back to the raw key for callers
                // that assert on a column name directly.
                let column = crate::planning::broker::resolve_column(&resolver, field);
                let have = current
                    .and_then(|obj| obj.get(&column).or_else(|| obj.get(field)))
                    .unwrap_or(&JsonValue::Null);
                let sql_type = cas_column_sql_type(Some(table), &column, field);
                if !typed_values_match(have, want, sql_type) {
                    return Err(crate::runtime::error_reasons::annotate(
                        crate::runtime::executor_utils::failed_precondition_fields(
                            "compare-and-swap precondition failed: a field did not match the current row",
                            [(
                                field.clone(),
                                "the current value differs from the expected value".to_string(),
                            )],
                        ),
                        crate::runtime::error_reasons::CAS_CONFLICT,
                        None,
                        None,
                    ));
                }
            }
        }
        Ok(())
    }

    /// The current row, locked, when a write of `wanted` would change nothing in it.
    ///
    /// Compared by column type, like `expected`. Columns the write would not
    /// touch (server-owned ones, those fixed at insert, the scope columns of the
    /// lookup) do not count. `None` means "write as usual": no such row, a
    /// soft-deleted one (the write would revive it), or a value that differs or
    /// cannot be compared.
    pub(super) async fn unchanged_row(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table: &ManifestTable,
        key_columns: &[String],
        key_values: &[JsonValue],
        wanted: &JsonValue,
        context: &RequestContext,
    ) -> Result<Option<JsonValue>, tonic::Status> {
        if key_columns.is_empty() || key_values.iter().any(JsonValue::is_null) {
            return Ok(None);
        }
        let Some(row) = self
            .read_locked_row_json(tx, table, key_columns, key_values, context)
            .await?
        else {
            return Ok(None);
        };
        Ok(row_already_holds(table, &row, wanted).then_some(row))
    }

    /// [`Self::unchanged_row`] for an update: the filter must be exactly one key,
    /// because a further condition would have to be judged here a second time.
    /// The update is planned first, so its refusals (unknown column, missing
    /// scope) stay the same whether or not the row would change.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) async fn unchanged_update_row(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        message_type: &str,
        filter: &JsonValue,
        changes: &JsonValue,
        increments: &[(String, f64)],
        context: &RequestContext,
    ) -> Result<Option<(Vec<String>, Vec<JsonValue>, JsonValue)>, tonic::Status> {
        if !increments.is_empty() {
            return Err(setup_data_invalid_field(
                "skip_unchanged",
                "cannot be combined with increments",
                "skip_unchanged compares fixed values; an increment always changes the row",
            ));
        }
        let plan = crate::planning::broker::build_update_plan(
            manifest,
            &crate::planning::broker::UpdatePlanRequest {
                context: context.clone(),
                message_type: message_type.to_string(),
                filter: filter.clone(),
                changes: changes.clone(),
                increments: Vec::new(),
                return_record: false,
            },
        );
        reject_plan(&plan.errors)?;
        let table = resolve_table_for_message(manifest, message_type)
            .map_err(|_| message_type_lookup_status(manifest, message_type))?;
        let resolver = crate::planning::broker::column_resolver(table);
        let normalized_filter = crate::planning::broker::normalize_filter_keys(&resolver, filter);
        let (key_columns, key_values) = conditional_mutation_key(table, &normalized_filter)?;
        if let Some(extra) = filter_column_beyond_key(table, &normalized_filter, &key_columns) {
            return Err(setup_data_invalid_field(
                "skip_unchanged",
                "needs a filter that is exactly the primary key or a declared unique key",
                format!(
                    "skip_unchanged needs a filter of exactly one key; `{extra}` is a further condition"
                ),
            ));
        }
        let wanted = crate::broker::normalize_record_keys(table, changes);
        crate::runtime::executor_utils::validate_client_encrypted_write(&table.columns, &wanted)?;
        Ok(self
            .unchanged_row(tx, table, &key_columns, &key_values, &wanted, context)
            .await?
            .map(|row| (key_columns, key_values, row)))
    }

    /// Answer a write that changed nothing. The transaction only commits the
    /// idempotency receipt, so no cache, projection, event or audit work follows.
    async fn finish_unchanged_write(
        &self,
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        table: &ManifestTable,
        message_type: &str,
        context: &RequestContext,
        write: UnchangedWrite<'_>,
    ) -> Result<MutationResponse, tonic::Status> {
        let record_json = if write.return_record {
            // Read again for the caller: the comparison saw unmasked values.
            let (sql, columns, values) =
                scoped_locked_row_lookup(table, &write.key_columns, &write.key_values, context);
            let row = bind_values(sqlx::query(&sql), table, &columns, &values)?
                .fetch_one(&mut *tx)
                .await
                .map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "unchanged row read failed",
                        &err,
                    )
                })?;
            let record_set = rows_to_record_set(
                vec![row],
                Some(table),
                crate::runtime::core::PiiMasking::ClientVisible,
                context,
                self.encryption.as_ref(),
                &self.encryption_metrics,
            )?;
            returned_record_json_or_status(&record_set.records_json)?
        } else {
            Vec::new()
        };
        let key: Vec<JsonValue> = table
            .primary_key
            .iter()
            .map(|column| write.row.get(column).cloned().unwrap_or(JsonValue::Null))
            .collect();
        let revision = if key.is_empty() || key.iter().any(JsonValue::is_null) {
            None
        } else {
            let config = crate::runtime::system::SystemCatalogConfig::current();
            let revision_key = row_revision_key(
                &context.tenant_id,
                &context.project_id,
                message_type,
                &pk_tuple_canonical(&key),
            );
            sqlx::query_scalar::<_, i64>(&format!(
                "SELECT revision FROM {} WHERE revision_key = $1",
                config.row_revisions_relation()
            ))
            .bind(&revision_key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| row_revision_store_status("row_revision_lookup", &err))?
        };
        let receipt = match self.default_system_stores_clone() {
            Some(store) => {
                crate::runtime::consistency_fence::build_write_receipt(
                    store.as_ref(),
                    &manifest.checksum_sha256,
                    Vec::new(),
                )
                .await
            }
            None => crate::runtime::consistency::WriteReceipt {
                source_lsn: String::new(),
                outbox_seq: 0,
                projection_task_ids: Vec::new(),
                manifest_checksum: manifest.checksum_sha256.clone(),
                written_at_unix_ms: unix_millis(),
            },
        };
        let resource_uri = mutation_response_resource_uri_or_fallback(
            context,
            message_type,
            table,
            &write.identity,
            &format!("sql://{}/{}", table.schema, table.table),
            write.dedup.is_some(),
            write.identity_fields,
        )?;
        let response = MutationResponse {
            mutation_id: Uuid::new_v4().to_string(),
            resource_uri,
            record_json,
            write_receipt_json: write_receipt_json_or_status(&receipt)?,
            write_receipt: Some(receipt.to_proto()),
            revision: revision.map(|value| value.to_string()).unwrap_or_default(),
            unchanged: true,
            ..MutationResponse::default()
        };
        if let Some(dedup) = write.dedup.as_ref() {
            persist_idempotency_response_in_tx(&mut tx, dedup, &response).await?;
        }
        tx.commit().await.map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "PostgreSQL commit of an unchanged write failed",
                &err,
            )
        })?;
        Ok(response)
    }

    /// gate 25 (lock-fencing-at-commit): validate a caller's `fencing_token` for
    /// `lock_name` against the LockService's durable lock row, IN THE CALLER'S
    /// write transaction. No-op when `lock_name` is empty (fencing not requested).
    ///
    /// The decision reuses the LockService's own `ensure_fencing_token_fresh`
    /// (re-exported, so no lock logic is duplicated here); this method only does a
    /// tenant-scoped read of the durable row the LockService owns. The row is read
    /// `FOR UPDATE`, so a concurrent re-grant that bumps the token cannot commit
    /// between our read and our commit — closing the token TOCTOU that fencing
    /// exists to prevent (a stale writer that outlived its lease). A stale token
    /// OR a lapsed/released lease is rejected fail-closed; because this runs BEFORE
    /// the write/CDC/audit/idempotency work, a rejection rolls the tx back with no
    /// side effect. The lock table is resolved from the native-service manifest, so
    /// the schema/table/column names stay single-sourced (no hardcoded lock DDL).
    async fn enforce_fencing_token_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        tenant_id: &str,
        lock_name: &str,
        fencing_token: i64,
    ) -> Result<(), tonic::Status> {
        let lock_name = lock_name.trim();
        if lock_name.is_empty() {
            return Ok(());
        }
        let native = crate::runtime::native_catalog::native_service_manifest().map_err(|err| {
            setup_data_internal_status(
                "fencing_lock_manifest",
                format!("native-service manifest unavailable for lock fencing: {err}"),
            )
        })?;
        let lock_table =
            resolve_table_for_message(native, crate::runtime::service::lock_service::LOCK_MSG)
                .map_err(|_| {
                    setup_data_internal_status(
                        "fencing_lock_table",
                        "the LockService entity is not present in the native manifest",
                    )
                })?;
        // Newest acquisition wins (one live row per (tenant, lock_name)); FOR UPDATE
        // serializes against a concurrent re-grant that would bump the token.
        let sql = format!(
            "SELECT fencing_token, status, expires_at \
             FROM \"{schema}\".\"{table}\" \
             WHERE tenant_id = $1 AND lock_name = $2 \
             ORDER BY acquired_at DESC LIMIT 1 FOR UPDATE",
            schema = lock_table.schema,
            table = lock_table.table,
        );
        let row: Option<(i64, String, Option<chrono::DateTime<chrono::Utc>>)> =
            sqlx::query_as(&sql)
                .bind(tenant_id)
                .bind(lock_name)
                .fetch_optional(&mut **tx)
                .await
                .map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "lock fencing read failed",
                        &err,
                    )
                })?;
        let Some((stored_token, status, expires_at)) = row else {
            return Err(fencing_lock_absent_status(lock_name));
        };
        // Lease liveness: a released/expired lease means the writer outlived its
        // lease and must be fenced even if no newer holder has bumped the token yet.
        let lapsed = expires_at
            .map(|expires| expires <= chrono::Utc::now())
            .unwrap_or(true);
        if status != "HELD" || lapsed {
            return Err(fencing_lease_lost_status(lock_name));
        }
        crate::runtime::service::lock_service::ensure_fencing_token_fresh(
            fencing_token,
            stored_token,
        )
    }

    /// BeginTx writes must invalidate the same opaque revision as unary writes,
    /// in their existing SQL transaction. Otherwise a pre-transaction token can
    /// overwrite a newly committed value, despite passing the revision guard.
    pub(super) async fn bump_tx_row_revision(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        mutation: &Mutation,
        context: &RequestContext,
    ) -> Result<(), tonic::Status> {
        let operation = mutation.operation.to_ascii_lowercase();
        if !matches!(operation.as_str(), "upsert" | "insert" | "update") {
            return Ok(());
        }
        let table = resolve_table_for_message(manifest, &mutation.message_type)
            .map_err(|_| message_type_lookup_status(manifest, &mutation.message_type))?;
        let pk_values = if operation == "update" {
            let filter = mutation
                .filter
                .as_ref()
                .map(struct_to_json)
                .unwrap_or(JsonValue::Null);
            let filter = self.prepare_filter(table, &filter, &context.tenant_id)?;
            let normalized = crate::planning::broker::normalize_filter_keys(
                &crate::planning::broker::column_resolver(table),
                &filter,
            );
            // Unary range updates also leave the single-row revision unset.
            let Ok(values) = pk_equality_values_from_filter(&normalized, &table.primary_key) else {
                return Ok(());
            };
            values
        } else {
            let record = mutation_record_json(mutation)?;
            let normalized = crate::broker::normalize_record_keys(table, &record);
            record_values(&normalized, &table.primary_key)?
        };
        bump_row_revision_in_tx(
            tx,
            &crate::runtime::system::SystemCatalogConfig::current(),
            &context.tenant_id,
            &context.project_id,
            &mutation.message_type,
            &pk_values,
        )
        .await?;
        Ok(())
    }

    /// #5: batch-load opaque revisions for a set of revision keys, keyed by
    /// `revision_key`. Runs on the pool directly — no RLS/tenant GUCs are needed
    /// because each key is a salted hash of (tenant, project, message_type, PK), so
    /// a caller can only ever match keys it is already scoped to compute.
    async fn load_row_revisions(
        &self,
        config: &crate::runtime::system::SystemCatalogConfig,
        revision_keys: &[String],
    ) -> Result<std::collections::HashMap<String, i64>, tonic::Status> {
        if revision_keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let pool = self.pg_pool()?;
        let rel = config.row_revisions_relation();
        let sql = format!("SELECT revision_key, revision FROM {rel} WHERE revision_key = ANY($1)");
        let rows: Vec<(String, i64)> = sqlx::query_as(&sql)
            .bind(revision_keys.to_vec())
            .fetch_all(pool)
            .await
            .map_err(|err| row_revision_store_status("row_revision_lookup", &err))?;
        Ok(rows.into_iter().collect())
    }

    /// mutations→CDC: emit a transactional
    /// outbox change event for a CDC-enabled entity, IN THE GIVEN TX so it is
    /// atomic with the data write. No-op when the entity has no `cdc_topic`, or
    /// when a tenant-scoped (`udb.*`) topic has no tenant to scope the event to
    /// (it could never reach a tenant-scoped subscriber). The envelope carries a
    /// top-level `tenant_id`/`project_id` so `stream_cdc`'s scope filter admits it,
    /// and the operation + record so subscribers see the change. A DB failure here
    /// rolls back the whole mutation (transactional-outbox atomicity).
    pub(crate) async fn emit_cdc_outbox_on_mutation(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        message_type: &str,
        operation: &str,
        record: &JsonValue,
        context: &RequestContext,
    ) -> Result<(), tonic::Status> {
        // Best-effort delivery (the historical default): the CDC-disabled /
        // no-cdc_topic / no-tenant cases skip silently. `cdc_required = false`
        // preserves the exact behaviour every existing caller relied on.
        self.emit_cdc_outbox_on_mutation_checked(
            tx,
            manifest,
            message_type,
            operation,
            record,
            context,
            false,
        )
        .await
    }

    /// Required-delivery variant of [`Self::emit_cdc_outbox_on_mutation`] (bug
    /// #8.2). Identical, except that when `cdc_required` is true a change event
    /// that CANNOT be durably enqueued FAILS CLOSED with `FAILED_PRECONDITION`
    /// (aborting the caller's tx) instead of skipping: CDC delivery disabled, the
    /// entity declaring no `cdc_topic`, or a tenant-scoped topic with no tenant to
    /// route to. The outbox INSERT failure already errors in BOTH modes
    /// (transactional-outbox atomicity), so the enqueue itself is unconditionally
    /// fail-closed once we reach it.
    pub(crate) async fn emit_cdc_outbox_on_mutation_checked(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        message_type: &str,
        operation: &str,
        record: &JsonValue,
        context: &RequestContext,
        cdc_required: bool,
    ) -> Result<(), tonic::Status> {
        self.emit_cdc_outbox_event_checked(
            tx,
            manifest,
            message_type,
            operation,
            record,
            context,
            cdc_required,
            None,
        )
        .await
        .map(|_| ())
    }

    /// The shared body of the mutation change-event emitters. `document_id`
    /// overrides the partition key / `document_id` (a `BulkUpsert` batch event
    /// is keyed by its batch id, not by a row's primary key); `None` keeps the
    /// record's first primary-key value. Returns the event id when an event was
    /// enqueued, `None` when the best-effort cases skipped it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn emit_cdc_outbox_event_checked(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        message_type: &str,
        operation: &str,
        record: &JsonValue,
        context: &RequestContext,
        cdc_required: bool,
        document_id: Option<&str>,
    ) -> Result<Option<Uuid>, tonic::Status> {
        // Resolve via the SAME index the mutation used (case-insensitive, full or
        // leaf message name) so the emit gate matches exactly what was written —
        // an exact `==` missed the entity and silently skipped the event.
        let table = resolve_table_for_message(manifest, message_type)
            .map_err(|_| message_type_lookup_status(manifest, message_type))?;
        let topic = table.cdc_topic.trim();
        if topic.is_empty() {
            if cdc_required {
                return Err(cdc_required_undeliverable_status(
                    message_type,
                    "the entity declares no cdc_topic, so no change event can be delivered",
                ));
            }
            return Ok(None);
        }
        // When CDC delivery is disabled (UDB_CDC_ENABLED=false) nothing drains the
        // outbox — neither the Kafka tailer nor the in-process stream both live on
        // the tailer-fed broadcast — so writing the row would only accumulate
        // unbounded `outbox_events` with no consumer. Skip the write entirely; the
        // operator has opted out of change-event delivery. A `cdc_required`
        // mutation cannot tolerate that opt-out, so it fails closed instead.
        if !crate::runtime::cdc::cdc_delivery_enabled() {
            if cdc_required {
                return Err(cdc_required_undeliverable_status(
                    message_type,
                    "CDC delivery is disabled (UDB_CDC_ENABLED=false); a cdc_required mutation cannot be honoured",
                ));
            }
            return Ok(None);
        }
        // Tenant-scoped topics can't reach a subscriber without a tenant; skip
        // (or fail closed when the caller requires delivery).
        if crate::runtime::cdc::tenant_scoped_topic(topic) && context.tenant_id.trim().is_empty() {
            if cdc_required {
                return Err(cdc_required_undeliverable_status(
                    message_type,
                    "tenant-scoped topic has no tenant_id to route the change event to",
                ));
            }
            tracing::debug!(
                topic,
                message_type,
                "[cdc] skip mutation event: tenant-scoped topic with no tenant_id"
            );
            return Ok(None);
        }
        // Partition key = the record's first primary-key value (column-keyed at this
        // point), falling back to a fresh id so the row is always partitionable.
        let partition_key = match document_id {
            Some(document_id) => document_id.to_string(),
            None => table
                .primary_key
                .first()
                .and_then(|pk| record.get(pk.as_str()))
                .map(crate::runtime::executor_utils::json_scalar_to_string)
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| Uuid::new_v4().to_string()),
        };
        let event_id = Uuid::new_v4();
        // Bug #8.3/#8.4: the correlation_id MUST be the caller's verified
        // correlation_id, NOT the partition key (which is the record PK) — the old
        // code fabricated correlation from the PK, destroying request tracing. The
        // partition key is the `document_id`. The envelope also carries the verified
        // actor/trace attribution (user_id / service_identity / purpose /
        // decision_id) so downstream CDC consumers and the audit trail see WHO/WHY,
        // not just tenant/project. Empty fields are omitted by falling back to the
        // stamped context values (already verified, never body-supplied).
        let correlation_id = if context.correlation_id.trim().is_empty() {
            partition_key.clone()
        } else {
            context.correlation_id.clone()
        };
        // A shared (global) table's row belongs to no tenant: its change event
        // carries the reserved shared marker instead of the writer's tenant, so
        // every tenant's subscribers and cache namespaces see it, not only the
        // platform writer's. The writer stays attributed via user_id /
        // service_identity / decision_id.
        let envelope_tenant = mutation_event_tenant(table, &context.tenant_id);
        let mut envelope = serde_json::json!({
            "event_id": event_id.to_string(),
            "event_type": topic,
            "topic": topic,
            "tenant_id": envelope_tenant,
            "project_id": context.project_id,
            "operation": operation,
            "message_type": message_type,
            "document_id": partition_key,
            "correlation_id": correlation_id,
            "user_id": context.user_id,
            "service_identity": context.service_identity,
            "purpose": context.purpose,
            "decision_id": context.decision_id,
            "occurred_at": chrono::Utc::now().to_rfc3339(),
        });
        // The manifest CDC redaction the explicit EnqueueOutboxEvent path
        // applies runs on mutation events too, so a PII/encrypted column never
        // reaches Kafka, the journal, LiveQuery or webhooks in the clear. Only
        // the record is redacted (wrapped as `payload`); the envelope's routing
        // fields stay intact, and the redaction annotations ride at top level.
        let redacted = crate::runtime::cdc::apply_manifest_cdc_redaction(
            manifest,
            message_type,
            topic,
            None,
            serde_json::json!({ "payload": record }),
            self.config.cdc.redaction_mode,
            self.config.cdc.redaction_version,
        );
        if let (Some(target), serde_json::Value::Object(redacted)) =
            (envelope.as_object_mut(), redacted)
        {
            target.extend(redacted);
        }
        let outbox_relation = self.config.cdc.outbox_relation();
        crate::runtime::cdc::insert_outbox_row(
            &mut **tx,
            &outbox_relation,
            event_id,
            topic,
            &partition_key,
            &envelope,
        )
        .await
        .map_err(|err| {
            setup_data_internal_status("cdc_outbox_emit", format!("CDC outbox emit failed: {err}"))
        })?;
        Ok(Some(event_id))
    }

    /// `pub(crate)`: takes `MutationGuards`, which is crate-private, so this was
    /// never callable from outside the crate — the `pub` only tripped the
    /// private-interface lint.
    pub(crate) async fn delete(
        &self,
        manifest: &CatalogManifest,
        message_type: &str,
        filter: JsonValue,
        context: RequestContext,
        idempotency_key: String,
        // G-2: optional compare-and-swap precondition — delete only if the
        // primary-key-identified row still equals these fields.
        expected: Option<prost_types::Struct>,
        // #5 + gate 25: optional opaque-revision precondition and lock-fencing.
        guards: MutationGuards,
    ) -> Result<MutationResponse, tonic::Status> {
        typed_relational_backend_guard(&context, &self.backend_instances, "delete")?;
        let mut filter = filter;
        if let Ok(scope_table) = resolve_table_for_message(manifest, message_type) {
            crate::runtime::core::scope_autofill::autofill_filter(
                scope_table,
                &mut filter,
                &context,
                crate::runtime::core::scope_autofill::FilterUse::Write,
            )?;
        }
        let filter = match resolve_table_for_message(manifest, message_type) {
            Ok(table_for_encryption) => {
                self.prepare_filter(table_for_encryption, &filter, &context.tenant_id)?
            }
            Err(_) => filter,
        };
        let plan_request = DeletePlanRequest {
            context: context.clone(),
            message_type: message_type.to_string(),
            filter: filter.clone(),
        };
        let plan = build_delete_plan(manifest, &plan_request);
        reject_plan(&plan.errors)?;
        let pool = self.pg_pool()?;
        let table = resolve_table_for_message(manifest, message_type)
            .map_err(|_| message_type_lookup_status(manifest, message_type))?;
        // 2.4 merge: prefer the bridged neutral-IR emission; the planner SQL
        // stays as the fallback for planner-only filter shapes (live row parity
        // pinned by the A-B oracle).
        let bridged = bridged_pg_delete_statement(manifest, &plan_request);
        // X-3: bind from the NORMALIZED filter (physical column keys), matching
        // what the planner compiled into `plan.sql`. The runtime filter carries
        // proto FIELD names, and BTreeMap iteration is lexical — so an alias whose
        // `field_name` and `column_name` sort differently made `plan.parameter_columns`
        // (normalized order) disagree with the raw-filter value order, binding the
        // wrong value to the wrong column. The bridged path binds its own params
        // and is unaffected.
        let normalized_filter = crate::planning::broker::normalize_filter_keys(
            &crate::planning::broker::column_resolver(table),
            &filter,
        );
        let mut values = filter_bind_values(&normalized_filter);
        // Planner-path only (the bridged arm binds its own compiled params): the
        // bridged emitter DECLINES every soft-delete table, so those deletes
        // always land on `plan.sql`. Bind the verified tenant/project values the
        // plan appended, or a filter naming a foreign tenant would tombstone
        // that tenant's row.
        values.extend(
            plan.context_parameter_values
                .iter()
                .map(|value| JsonValue::String(value.clone())),
        );
        // Every removed row is reported by its own identity: a range delete's filter does not
        // say which rows went.
        let delete_sql = delete_sql_returning_identity(
            bridged
                .as_ref()
                .map_or(plan.sql.as_str(), |stmt| stmt.sql.as_str()),
            table,
        );
        let query = match bridged.as_ref() {
            Some(stmt) => bind_typed_generic_pg_params(
                sqlx::query(&delete_sql),
                &stmt.params,
                Some(&stmt.param_types),
            )?,
            None => bind_values(
                sqlx::query(&delete_sql),
                table,
                &plan.parameter_columns,
                &values,
            )?,
        };
        let mut tx = pool.begin().await.map_err(|e| {
            setup_data_internal_status(
                "delete_transaction_begin",
                format!("PG transaction begin failed: {e}"),
            )
        })?;
        set_request_local_settings(&mut tx, &context).await?;
        // gate 25 (lock-fencing-at-commit): validate the fencing token (if any)
        // BEFORE the dedup claim/CAS/delete, so a fenced writer rolls the tx back
        // with no dedup/delete/CDC/audit side effect. No-op when lock_name is empty.
        self.enforce_fencing_token_in_tx(
            &mut tx,
            &context.tenant_id,
            &guards.lock_name,
            guards.fencing_token,
        )
        .await?;
        // #1: the idempotency claim runs FIRST — BEFORE the CAS precondition and
        // the delete — matching the Upsert ordering. A non-fresh claim takes the
        // replay/conflict path, so a response-loss retry AFTER the row was already
        // deleted returns the stored response instead of a spurious
        // FAILED_PRECONDITION. Only a FRESH claim proceeds to the precondition; a
        // precondition failure below drops the tx, which rolls back this fresh claim
        // (same-tx atomicity), so a failed attempt does not burn the key.
        // KEYSTONE (lane 05): keyed-only durable dedup, same-tx, fail-closed.
        // Keyless deletes are unaffected.
        let dedup_ctx = {
            let key = idempotency_key_for_dedup(&idempotency_key)?;
            if let Some(key) = key {
                let config = crate::runtime::system::SystemCatalogConfig::current();
                let dedup_key = idempotency_dedup_key(
                    &context.tenant_id,
                    &context.project_id,
                    message_type,
                    "delete",
                    key,
                );
                // #6: bind the claim to the authoritative inputs (normalized filter
                // + expected precondition).
                let request_hash =
                    idempotency_request_hash_delete(&normalized_filter, expected.as_ref(), &guards);
                let claim = claim_idempotency_key_in_tx(
                    &mut tx,
                    &config,
                    &dedup_key,
                    &context.tenant_id,
                    &context.project_id,
                    message_type,
                    "delete",
                    &request_hash,
                )
                .await?;
                if !claim.fresh {
                    drop(tx);
                    if let Some(prior_hash) = claim.prior_request_hash.as_deref()
                        && prior_hash != request_hash
                    {
                        return Err(idempotency_request_mismatch_status());
                    }
                    return mutation_response_from_idempotency_json_for_claim(
                        &claim.prior_response_json,
                        &context.tenant_id,
                        &context.project_id,
                        message_type,
                    );
                }
                Some(IdempotencyPersistContext {
                    config,
                    dedup_key,
                    tenant_id: context.tenant_id.clone(),
                    project_id: context.project_id.clone(),
                    message_type: message_type.to_string(),
                    operation: "delete",
                })
            } else {
                None
            }
        };
        // G-2: enforce the compare-and-swap precondition (if any) AFTER a fresh
        // claim but BEFORE the delete, so a stale precondition fails fast and the
        // tx rolls back with nothing removed — and the fresh claim rolls back with
        // it. Uses the normalized filter so key columns resolve to physical names.
        if let Some(expected) = expected
            .as_ref()
            .filter(|expected| !expected.fields.is_empty())
        {
            self.enforce_conditional_mutation_precondition(
                &mut tx,
                table,
                expected,
                &normalized_filter,
                &context,
            )
            .await?;
        }
        // #5: opaque-revision precondition (if any), AFTER a fresh claim but BEFORE
        // the delete. Requires the filter to pin every primary-key column by
        // equality (single row) — the same single-row boundary as the field-map
        // CAS — so the revision assertion targets exactly one row. Mismatch / an
        // untracked row rolls the tx back with nothing removed.
        if !guards.expected_revision.trim().is_empty() {
            let pk_values = pk_equality_values_from_filter(&normalized_filter, &table.primary_key)?;
            enforce_expected_revision_in_tx(
                &mut tx,
                &crate::runtime::system::SystemCatalogConfig::current(),
                &context.tenant_id,
                &context.project_id,
                message_type,
                &pk_values,
                &guards.expected_revision,
            )
            .await?;
        }
        let (affected_rows, removed) = if deleted_row_identity_columns(table).is_empty() {
            let result = query.execute(&mut *tx).await.map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("delete_query", &err)
            })?;
            let affected = result.rows_affected();
            (affected, deleted_row_events(table, &[], &filter, affected)?)
        } else {
            let rows = query.fetch_all(&mut *tx).await.map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("delete_query", &err)
            })?;
            let affected = rows.len() as u64;
            (
                affected,
                deleted_row_events(table, &rows, &filter, affected)?,
            )
        };
        enforce_require_affected(guards.require_affected, affected_rows)?;
        let mut projection_task_ids = Vec::new();
        if affected_rows > 0 {
            let projection_plans =
                crate::runtime::projection::ProjectionPlan::from_manifest(manifest);
            for row in &removed {
                projection_task_ids.extend(
                    crate::runtime::projection::ProjectionEngine::enqueue_write_tasks_tx(
                        &mut tx,
                        &crate::runtime::system::SystemCatalogConfig::current(),
                        crate::runtime::projection::task_project_id(&context.project_id),
                        message_type,
                        "delete",
                        // The row's identity plus the VERIFIED tenant the delete ran
                        // under, so the worker removes exactly this tenant's record.
                        &crate::runtime::projection::scoped_delete_payload(
                            manifest,
                            message_type,
                            row,
                            &context.tenant_id,
                        ),
                        &projection_plans,
                    )
                    .await
                    .map_err(|err| {
                        setup_data_internal_status(
                            "delete_projection_task_enqueue",
                            format!("projection task enqueue failed: {err}"),
                        )
                    })?,
                );
                // mutations→CDC: one delete change event per removed row, in the same tx.
                self.emit_cdc_outbox_on_mutation(
                    &mut tx,
                    manifest,
                    message_type,
                    "delete",
                    row,
                    &context,
                )
                .await?;
            }
        }
        // NW1-3e: route through SystemStores trait.
        let receipt = match self.default_system_stores_clone() {
            Some(store) => {
                crate::runtime::consistency_fence::build_write_receipt(
                    store.as_ref(),
                    &manifest.checksum_sha256,
                    projection_task_ids,
                )
                .await
            }
            None => crate::runtime::consistency::WriteReceipt {
                source_lsn: String::new(),
                outbox_seq: 0,
                projection_task_ids,
                manifest_checksum: manifest.checksum_sha256.clone(),
                written_at_unix_ms: unix_millis(),
            },
        };
        let write_receipt_json = write_receipt_json_or_status(&receipt)?;
        let resource_uri = mutation_response_resource_uri_or_fallback(
            &context,
            message_type,
            table,
            &filter,
            &plan.resource_uri,
            dedup_ctx.is_some(),
            &[],
        )?;
        let response = MutationResponse {
            mutation_id: Uuid::new_v4().to_string(),
            resource_uri,
            affected_rows: affected_rows as i64,
            // Fresh path only — a replayed keyed delete returned early above with
            // was_duplicate=true, so the default `false` here is truthful.
            was_duplicate: false,
            write_receipt_json,
            write_receipt: Some(receipt.to_proto()),
            ..MutationResponse::default()
        };
        // KEYSTONE (lane 05): persist the first writer's response summary in-tx so
        // a replay returns the original body. Keyed deletes only.
        if let Some(dedup_ctx) = dedup_ctx.as_ref() {
            persist_idempotency_response_in_tx(&mut tx, dedup_ctx, &response).await?;
        }
        tx.commit().await.map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "PostgreSQL delete commit failed",
                &err,
            )
        })?;
        let _ = self
            .cache_delete_pattern(&cache_invalidation_pattern(
                "select",
                &crate::runtime::executor_utils::cache_message_identity(manifest, message_type),
            ))
            .await;
        // F-1: audit the committed delete — only when it removed something; a
        // 0-affected delete is not a mutation (audit integrity).
        if let Some(event) = crate::planning::broker::build_audit_event(
            &context,
            "delete",
            &response.resource_uri,
            &manifest.checksum_sha256,
            response.affected_rows,
        ) {
            crate::runtime::core::audit::emit_audit(
                &self.config.audit_sink,
                &event,
                self.pg_pool.as_ref(),
            );
        }
        Ok(response)
    }

    /// Partial update (W7): SET the named columns and/or apply atomic
    /// increments on the rows matched by `filter` — one UPDATE statement, no
    /// full-record resend, no read-modify-write counter window. Shares the
    /// delete/upsert machinery end to end: planner isolation checks, typed
    /// binds, CAS precondition, keyed idempotent replay, projection enqueue,
    /// CDC outbox, consistency receipt, cache invalidation, audit emission.
    #[allow(clippy::too_many_arguments)]
    /// Shared core of a partial UPDATE inside an ALREADY-OPEN PG transaction:
    /// plan → bind → execute (RETURNING when projections exist or a record is
    /// wanted) → enqueue projection tasks (each post-update row as an `upsert`)
    /// → emit the CDC change event. Both the unary [`update`](Self::update) and
    /// the `BeginTx` `update` operation call this, so the two write paths cannot
    /// diverge on the post-write side-effects (side-effect parity).
    ///
    /// `filter` MUST already be encryption-rewritten by the caller (via
    /// `rewrite_encrypted_equality_filters`); the helper does not re-apply it,
    /// as that rewrite is not idempotent. Returns
    /// `(affected_rows, record_json, projection_task_ids)`; `record_json` is
    /// empty unless `return_record` is set. Runs no CAS / idempotency / commit —
    /// those stay with the caller that owns the transaction lifecycle.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_update_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        message_type: &str,
        filter: &JsonValue,
        changes: &JsonValue,
        increments: &[(String, f64)],
        context: &RequestContext,
        return_record: bool,
    ) -> Result<(i64, Vec<u8>, Vec<String>), tonic::Status> {
        // Best-effort CDC (the historical default): `cdc_required = false`.
        self.execute_update_in_tx_checked(
            tx,
            manifest,
            message_type,
            filter,
            changes,
            increments,
            context,
            return_record,
            false,
        )
        .await
    }

    /// Required-CDC-delivery variant of [`Self::execute_update_in_tx`] (bug
    /// #8.2). When `cdc_required` is true, an update whose change event cannot be
    /// durably enqueued fails closed via
    /// [`Self::emit_cdc_outbox_on_mutation_checked`]; otherwise identical.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_update_in_tx_checked(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        message_type: &str,
        filter: &JsonValue,
        changes: &JsonValue,
        increments: &[(String, f64)],
        context: &RequestContext,
        return_record: bool,
        cdc_required: bool,
    ) -> Result<(i64, Vec<u8>, Vec<String>), tonic::Status> {
        // Projection targets re-materialize from the task's source_payload, so an
        // update that feeds projections must return the post-update rows: plan
        // RETURNING whenever this message type has projection targets, not only
        // when the caller asked for the record back.
        let projection_plans = crate::runtime::projection::ProjectionPlan::from_manifest(manifest);
        let has_projections = projection_plans.iter().any(|plan| {
            crate::runtime::projection::message_type_matches(&plan.message_type, message_type)
        });
        // A range update names no single key, so only the changed rows themselves can say
        // whose revision moved. Left unmoved, a stale expected_revision would still pass.
        let range_update = match resolve_table_for_message(manifest, message_type) {
            Ok(table) => pk_equality_values_from_filter(
                &crate::planning::broker::normalize_filter_keys(
                    &crate::planning::broker::column_resolver(table),
                    filter,
                ),
                &table.primary_key,
            )
            .is_err(),
            Err(_) => false,
        };
        // A change event carries the whole row, which a filtered subscriber needs to judge.
        let has_change_events = resolve_table_for_message(manifest, message_type)
            .is_ok_and(|table| !table.cdc_topic.trim().is_empty());
        let need_rows = return_record || has_projections || range_update || has_change_events;
        // Encrypt BEFORE planning, exactly as the upsert path does: the plan's
        // SET list, the bound values and the CDC change event must all carry the
        // ciphertext (and the refreshed blind-index token), never the caller's
        // plaintext. An unknown message type falls through to the plan's own
        // rejection below.
        let encrypted_changes;
        let changes: &JsonValue = match resolve_table_for_message(manifest, message_type) {
            Ok(table) => {
                // Caller-supplied changes: refuse planted ciphertext /
                // blind-index tokens before encrypting.
                crate::runtime::executor_utils::validate_client_encrypted_write(
                    &table.columns,
                    &crate::broker::normalize_record_keys(table, changes),
                )?;
                // A string for a JSON column is JSON text, as on Upsert and Insert.
                let parsed_changes =
                    crate::runtime::executor_utils::json_column_strings_parsed(table, changes)?;
                encrypted_changes = self.encrypt_update_changes(table, &parsed_changes, context)?;
                &encrypted_changes
            }
            Err(_) => changes,
        };
        let plan_request = crate::planning::broker::UpdatePlanRequest {
            context: context.clone(),
            message_type: message_type.to_string(),
            filter: filter.clone(),
            changes: changes.clone(),
            increments: increments.to_vec(),
            return_record: need_rows,
        };
        let plan = crate::planning::broker::build_update_plan(manifest, &plan_request);
        reject_plan(&plan.errors)?;
        let table = resolve_table_for_message(manifest, message_type)
            .map_err(|_| message_type_lookup_status(manifest, message_type))?;
        let resolver = crate::planning::broker::column_resolver(table);
        let normalized_filter = crate::planning::broker::normalize_filter_keys(&resolver, filter);
        // Bind order is the plan's contract: changes (sorted by physical
        // column — the same normalized_update_changes the planner used), then
        // increments in request order, then the filter values.
        let mut bind_errors = Vec::new();
        let ordered_changes = crate::planning::broker::normalized_update_changes(
            changes,
            &resolver,
            &mut bind_errors,
        );
        if !bind_errors.is_empty() {
            // Unreachable after reject_plan, but never bind on a divergent view.
            return Err(setup_data_invalid_field(
                "changes",
                bind_errors.join("; "),
                "update changes rejected",
            ));
        }
        let empty = serde_json::Map::new();
        let changes_object = changes.as_object().unwrap_or(&empty);
        let mut values: Vec<JsonValue> = ordered_changes
            .iter()
            .map(|(_, raw_key)| {
                changes_object
                    .get(raw_key)
                    .cloned()
                    .unwrap_or(JsonValue::Null)
            })
            .collect();
        if increments.iter().any(|(_, delta)| !delta.is_finite()) {
            return Err(setup_data_invalid_field(
                "increments",
                "an increment must be a finite number",
                "an increment must be a finite number",
            ));
        }
        values.extend(increments.iter().map(|(_, delta)| serde_json::json!(delta)));
        values.extend(filter_bind_values(&normalized_filter));
        // The plan appends VERIFIED tenant/project isolation predicates beyond
        // the change/increment/filter values, and hands back exactly the values
        // to bind for them in placeholder order, so a foreign tenant or project
        // in the caller's filter matches 0 rows. Binding these is not optional —
        // the plan's SQL already references the placeholders. (The old
        // `len() == values.len() + 1` guard silently bound nothing whenever the
        // count did not match.)
        values.extend(
            plan.context_parameter_values
                .iter()
                .map(|value| JsonValue::String(value.clone())),
        );
        let query = bind_values(
            sqlx::query(&plan.sql),
            table,
            &plan.parameter_columns,
            &values,
        )?;

        let (affected_rows, record_json, stored_rows_json) = if need_rows {
            let rows = query.fetch_all(&mut **tx).await.map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "PostgreSQL update failed",
                    &err,
                )
            })?;
            if rows.is_empty() {
                (0, Vec::new(), Vec::new())
            } else {
                // The projection tasks below carry the rows EXACTLY as the DB
                // holds them (D1): read the stored values straight off the
                // RETURNING rows BEFORE decryption. Re-encrypting the decrypted
                // rows would mint a fresh nonce, so projection targets would
                // hold different ciphertext than the source row (and than
                // replay, which reads the stored row back).
                let stored_rows_json = stored_row_values(&rows)?;
                if range_update {
                    for row in &stored_rows_json {
                        let key: Vec<JsonValue> = table
                            .primary_key
                            .iter()
                            .map(|column| row.get(column).cloned().unwrap_or(JsonValue::Null))
                            .collect();
                        if table.primary_key.is_empty() || key.iter().any(JsonValue::is_null) {
                            continue;
                        }
                        bump_row_revision_in_tx(
                            tx,
                            &crate::runtime::system::SystemCatalogConfig::current(),
                            &context.tenant_id,
                            &context.project_id,
                            message_type,
                            &key,
                        )
                        .await?;
                    }
                }
                // Decode ONCE, unmasked, for the caller's returned record. The
                // caller's returned record is masked separately.
                let record_set = rows_to_record_set(
                    rows,
                    Some(table),
                    crate::runtime::core::PiiMasking::InternalUnmasked,
                    context,
                    self.encryption.as_ref(),
                    &self.encryption_metrics,
                )?;
                let updated_rows_json = record_set
                    .records_json
                    .iter()
                    .map(|bytes| serde_json::from_slice::<JsonValue>(bytes))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|err| {
                        setup_data_internal_status(
                            "update_projection_row_decode",
                            format!("updated row decode failed: {err}"),
                        )
                    })?;
                let record_json = if return_record {
                    let masked: Vec<Vec<u8>> = updated_rows_json
                        .iter()
                        .map(|row| {
                            let mut record = row.as_object().cloned().unwrap_or_default();
                            crate::runtime::core::mask_record_for_client(
                                table,
                                context,
                                &mut record,
                            );
                            serde_json::to_vec(&JsonValue::Object(record))
                        })
                        .collect::<Result<_, _>>()
                        .map_err(|err| {
                            setup_data_internal_status(
                                "update_returned_record_encode",
                                format!("returned record encode failed: {err}"),
                            )
                        })?;
                    returned_record_json_or_status(&masked)?
                } else {
                    Vec::new()
                };
                (
                    record_set.records_json.len() as i64,
                    record_json,
                    stored_rows_json,
                )
            }
        } else {
            let result = query.execute(&mut **tx).await.map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status(
                    "PostgreSQL update failed",
                    &err,
                )
            })?;
            (result.rows_affected() as i64, Vec::new(), Vec::new())
        };

        let mut projection_task_ids = Vec::new();
        if affected_rows > 0 {
            // Projection tasks know two operations, 'upsert' and 'delete'; an
            // update enqueues each POST-UPDATE row as an 'upsert' task (the table
            // CHECK enforces that pair and the worker projects source_payload
            // verbatim).
            for row_json in &stored_rows_json {
                projection_task_ids.extend(
                    crate::runtime::projection::ProjectionEngine::enqueue_write_tasks_tx(
                        &mut *tx,
                        &crate::runtime::system::SystemCatalogConfig::current(),
                        crate::runtime::projection::task_project_id(&context.project_id),
                        message_type,
                        "upsert",
                        // The stored (still-encrypted, column-keyed) row as
                        // RETURNING produced it: the same bytes the DB holds,
                        // so no projection target holds plaintext and live
                        // agrees with replay byte for byte.
                        row_json,
                        &projection_plans,
                    )
                    .await
                    .map_err(|err| {
                        setup_data_internal_status(
                            "update_projection_task_enqueue",
                            format!("projection task enqueue failed: {err}"),
                        )
                    })?,
                );
            }
            projection_task_ids.sort();
            projection_task_ids.dedup();
            // CDC change event carries the row identity AND the delta so
            // consumers see what changed without a read-back.
            let mut cdc_payload = serde_json::json!({
                "filter": filter,
                "changes": changes,
                "increments": increments
                    .iter()
                    .map(|(column, delta)| serde_json::json!({"column": column, "delta": delta}))
                    .collect::<Vec<_>>(),
            });
            // The event's partition key is the row's first primary-key value, so a change
            // to one row stays ordered with that row's other events.
            for column in &table.primary_key {
                let pinned = normalized_filter
                    .get(column)
                    .filter(|value| !value.is_object() && !value.is_null())
                    .cloned();
                if let Some(value) = pinned {
                    cdc_payload[column.as_str()] = value;
                }
            }
            // One event per changed row, so each stays ordered with that row's others.
            let events: Vec<JsonValue> = if stored_rows_json.is_empty() {
                vec![cdc_payload]
            } else {
                stored_rows_json
                    .iter()
                    .map(|row| {
                        let mut event = cdc_payload.clone();
                        for column in &table.primary_key {
                            if let Some(value) = row.get(column) {
                                event[column.as_str()] = value.clone();
                            }
                        }
                        event["row"] = row.clone();
                        event
                    })
                    .collect()
            };
            for event in &events {
                self.emit_cdc_outbox_on_mutation_checked(
                    &mut *tx,
                    manifest,
                    message_type,
                    "update",
                    event,
                    context,
                    cdc_required,
                )
                .await?;
            }
        }
        Ok((affected_rows, record_json, projection_task_ids))
    }

    #[allow(clippy::too_many_arguments)]
    /// `pub(crate)` for the same reason as [`Self::delete`] — see there.
    pub(crate) async fn update(
        &self,
        manifest: &CatalogManifest,
        message_type: &str,
        filter: JsonValue,
        changes: JsonValue,
        increments: Vec<(String, f64)>,
        context: RequestContext,
        idempotency_key: String,
        expected: Option<prost_types::Struct>,
        return_record: bool,
        // #5 + gate 25: optional opaque-revision precondition and lock-fencing.
        guards: MutationGuards,
    ) -> Result<MutationResponse, tonic::Status> {
        typed_relational_backend_guard(&context, &self.backend_instances, "update")?;
        let mut filter = filter;
        if let Ok(scope_table) = resolve_table_for_message(manifest, message_type) {
            crate::runtime::core::scope_autofill::autofill_filter(
                scope_table,
                &mut filter,
                &context,
                crate::runtime::core::scope_autofill::FilterUse::Write,
            )?;
        }
        let filter = match resolve_table_for_message(manifest, message_type) {
            Ok(table_for_encryption) => {
                self.prepare_filter(table_for_encryption, &filter, &context.tenant_id)?
            }
            Err(_) => filter,
        };
        let pool = self.pg_pool()?;
        let table = resolve_table_for_message(manifest, message_type)
            .map_err(|_| message_type_lookup_status(manifest, message_type))?;
        let resolver = crate::planning::broker::column_resolver(table);
        let normalized_filter = crate::planning::broker::normalize_filter_keys(&resolver, &filter);

        let mut tx = pool.begin().await.map_err(|e| {
            setup_data_internal_status(
                "update_transaction_begin",
                format!("PG transaction begin failed: {e}"),
            )
        })?;
        set_request_local_settings(&mut tx, &context).await?;
        // gate 25 (lock-fencing-at-commit): validate the fencing token (if any)
        // BEFORE the dedup claim/CAS/write. No-op when lock_name is empty.
        self.enforce_fencing_token_in_tx(
            &mut tx,
            &context.tenant_id,
            &guards.lock_name,
            guards.fencing_token,
        )
        .await?;
        // #1: the idempotency claim runs FIRST — BEFORE the CAS precondition and
        // the update — matching Upsert. A non-fresh claim takes the replay/conflict
        // path (a response-loss retry AFTER the row already changed returns the
        // stored response, not a spurious FAILED_PRECONDITION); only a FRESH claim
        // proceeds to the precondition, and a precondition failure drops the tx,
        // rolling back the fresh claim (same-tx atomicity).
        // Keyed-only durable dedup, same-tx, fail-closed (lane 05).
        let dedup_ctx = {
            let key = idempotency_key_for_dedup(&idempotency_key)?;
            if let Some(key) = key {
                let config = crate::runtime::system::SystemCatalogConfig::current();
                let dedup_key = idempotency_dedup_key(
                    &context.tenant_id,
                    &context.project_id,
                    message_type,
                    "update",
                    key,
                );
                // #6: bind the claim to the authoritative inputs (normalized filter
                // + changes/mask + increments + expected precondition).
                let request_hash = idempotency_request_hash_update(
                    &normalized_filter,
                    &changes,
                    &increments,
                    expected.as_ref(),
                    &guards,
                );
                let claim = claim_idempotency_key_in_tx(
                    &mut tx,
                    &config,
                    &dedup_key,
                    &context.tenant_id,
                    &context.project_id,
                    message_type,
                    "update",
                    &request_hash,
                )
                .await?;
                if !claim.fresh {
                    drop(tx);
                    if let Some(prior_hash) = claim.prior_request_hash.as_deref()
                        && prior_hash != request_hash
                    {
                        return Err(idempotency_request_mismatch_status());
                    }
                    return mutation_response_from_idempotency_json_for_claim(
                        &claim.prior_response_json,
                        &context.tenant_id,
                        &context.project_id,
                        message_type,
                    );
                }
                Some(IdempotencyPersistContext {
                    config,
                    dedup_key,
                    tenant_id: context.tenant_id.clone(),
                    project_id: context.project_id.clone(),
                    message_type: message_type.to_string(),
                    operation: "update",
                })
            } else {
                None
            }
        };
        // CAS precondition AFTER a fresh claim but BEFORE the write — a stale
        // precondition fails fast with nothing written, and the fresh claim rolls
        // back with the tx. Row located by primary key from the normalized filter
        // (same as delete).
        if let Some(expected) = expected
            .as_ref()
            .filter(|expected| !expected.fields.is_empty())
        {
            self.enforce_conditional_mutation_precondition(
                &mut tx,
                table,
                expected,
                &normalized_filter,
                &context,
            )
            .await?;
        }
        // #5: opaque-revision precondition (if any) — same single-row (PK-pinned)
        // boundary as the field-map CAS. Located by primary key from the normalized
        // filter; a mismatch / untracked row rolls the tx back with nothing written.
        if !guards.expected_revision.trim().is_empty() {
            let pk_values = pk_equality_values_from_filter(&normalized_filter, &table.primary_key)?;
            enforce_expected_revision_in_tx(
                &mut tx,
                &crate::runtime::system::SystemCatalogConfig::current(),
                &context.tenant_id,
                &context.project_id,
                message_type,
                &pk_values,
                &guards.expected_revision,
            )
            .await?;
        }
        if guards.skip_unchanged
            && let Some((key_columns, key_values, row)) = self
                .unchanged_update_row(
                    &mut tx,
                    manifest,
                    message_type,
                    &filter,
                    &changes,
                    &increments,
                    &context,
                )
                .await?
        {
            enforce_require_affected(guards.require_affected, 1)?;
            return self
                .finish_unchanged_write(
                    tx,
                    manifest,
                    table,
                    message_type,
                    &context,
                    UnchangedWrite {
                        row,
                        identity: filter,
                        identity_fields: &[],
                        key_columns,
                        key_values,
                        return_record,
                        dedup: dedup_ctx,
                    },
                )
                .await;
        }
        // Plan → bind → execute → projection enqueue → CDC emit, shared verbatim
        // with the BeginTx `update` operation so neither path can drift on the
        // post-write side-effects.
        let (affected_rows, record_json, projection_task_ids) = self
            .execute_update_in_tx(
                &mut tx,
                manifest,
                message_type,
                &filter,
                &changes,
                &increments,
                &context,
                return_record,
            )
            .await?;
        // Before commit: a count mismatch drops the uncommitted transaction, so
        // the rows, their projection tasks and the change event all roll back.
        enforce_require_affected(guards.require_affected, affected_rows.max(0) as u64)?;
        // #5: bump + surface the opaque revision for a SINGLE-ROW (primary-key
        // pinned) update. Revision is a single-row optimistic-concurrency primitive
        // (like the CAS above), so a multi-row range update leaves it empty and
        // untracked — `pk_equality_values_from_filter` returns Err there, which we
        // treat as "not single-row" and skip (never surface a partial/ambiguous
        // token). A revision-tracked update ALWAYS resolves to one row when
        // expected_revision was asserted (that path required the pinned filter).
        let mut row_revision = String::new();
        if affected_rows > 0
            && let Ok(pk_values) =
                pk_equality_values_from_filter(&normalized_filter, &table.primary_key)
        {
            let revision = bump_row_revision_in_tx(
                &mut tx,
                &crate::runtime::system::SystemCatalogConfig::current(),
                &context.tenant_id,
                &context.project_id,
                message_type,
                &pk_values,
            )
            .await?;
            row_revision = revision.to_string();
        }
        let receipt = match self.default_system_stores_clone() {
            Some(store) => {
                crate::runtime::consistency_fence::build_write_receipt(
                    store.as_ref(),
                    &manifest.checksum_sha256,
                    projection_task_ids,
                )
                .await
            }
            None => crate::runtime::consistency::WriteReceipt {
                source_lsn: String::new(),
                outbox_seq: 0,
                projection_task_ids,
                manifest_checksum: manifest.checksum_sha256.clone(),
                written_at_unix_ms: unix_millis(),
            },
        };
        let write_receipt_json = write_receipt_json_or_status(&receipt)?;
        // Plan-level resource URI (sql://schema/table) — the plan is now built
        // inside `execute_update_in_tx`, so recompute the same value here.
        let plan_resource_uri = format!("sql://{}/{}", table.schema, table.table);
        let resource_uri = mutation_response_resource_uri_or_fallback(
            &context,
            message_type,
            table,
            &filter,
            &plan_resource_uri,
            dedup_ctx.is_some(),
            &[],
        )?;
        let response = MutationResponse {
            mutation_id: Uuid::new_v4().to_string(),
            resource_uri,
            affected_rows,
            was_duplicate: false,
            record_json,
            write_receipt_json,
            write_receipt: Some(receipt.to_proto()),
            // #5: bumped revision for a single-row update; empty for multi-row.
            revision: row_revision,
            ..MutationResponse::default()
        };
        if let Some(dedup_ctx) = dedup_ctx.as_ref() {
            persist_idempotency_response_in_tx(&mut tx, dedup_ctx, &response).await?;
        }
        tx.commit().await.map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "PostgreSQL update commit failed",
                &err,
            )
        })?;
        let _ = self
            .cache_delete_pattern(&cache_invalidation_pattern(
                "select",
                &crate::runtime::executor_utils::cache_message_identity(manifest, message_type),
            ))
            .await;
        // Audit the committed update — only when it changed a row. A filter that
        // matched nothing (e.g. the `col = NULL` trap) is a no-op, not a mutation,
        // and must not appear in the audit log as a write (audit integrity).
        if let Some(event) = crate::planning::broker::build_audit_event(
            &context,
            "update",
            &response.resource_uri,
            &manifest.checksum_sha256,
            response.affected_rows,
        ) {
            crate::runtime::core::audit::emit_audit(
                &self.config.audit_sink,
                &event,
                self.pg_pool.as_ref(),
            );
        }
        Ok(response)
    }

    /// gate 23 — bounded, tenant-scoped, request-hash-idempotent bulk
    /// compare-and-swap. One write transaction applies a bounded batch of
    /// single-row conditional updates: each item targets exactly one row (its
    /// `filter` must pin the full primary key), and is applied only if BOTH its
    /// optional opaque-revision precondition (#5) and its optional field-map CAS
    /// (`expected`) hold. A per-item precondition MISMATCH is COUNTED as a conflict
    /// (not a batch error), so the batch is safe to retry after a partial failure —
    /// reuse `idempotency_key` and the durable dedup machinery replays the original
    /// counts instead of re-applying. Every applied row keeps the unary Update
    /// path's projection + CDC-outbox side effects (via `execute_update_in_tx`) and
    /// bumps its opaque revision; the batch emits one audit event on commit.
    pub async fn bulk_cas(
        &self,
        manifest: &CatalogManifest,
        request: crate::proto::BulkCasRequest,
        metadata_context: RequestContext,
    ) -> Result<crate::proto::BulkCasResponse, tonic::Status> {
        let context = merge_context(request.context.as_ref(), metadata_context);
        typed_relational_backend_guard(&context, &self.backend_instances, "bulk_cas")?;
        // Bound the batch: clamp the caller's explicit ceiling to the server max,
        // then reject an over-ceiling or empty batch fail-closed BEFORE any work.
        let ceiling = bulk_cas_effective_ceiling(request.max_rows);
        if request.items.is_empty() {
            return Err(setup_data_invalid_field(
                "items",
                "must contain at least one item",
                "bulk CAS requires at least one item",
            ));
        }
        if request.items.len() > ceiling {
            return Err(setup_data_invalid_field(
                "items",
                format!("must not exceed the {ceiling}-row ceiling"),
                format!(
                    "bulk CAS batch of {} exceeds the {ceiling}-row ceiling",
                    request.items.len()
                ),
            ));
        }
        // Every item must actually write something (changes and/or increments) —
        // a pure assertion has no place in a MUTATION batch. Fail fast + bounded.
        for (index, item) in request.items.iter().enumerate() {
            let has_changes = item
                .changes
                .as_ref()
                .map(|changes| !changes.fields.is_empty())
                .unwrap_or(false);
            if !has_changes && item.increments.is_empty() {
                return Err(setup_data_invalid_field(
                    "items",
                    "each item must set at least one column or increment",
                    format!("bulk CAS item {index} has neither changes nor increments"),
                ));
            }
        }
        let table = resolve_table_for_message(manifest, &request.message_type)
            .map_err(|_| message_type_lookup_status(manifest, &request.message_type))?;
        let resolver = crate::planning::broker::column_resolver(table);
        let config = crate::runtime::system::SystemCatalogConfig::current();
        let pool = self.pg_pool()?;
        let mut tx = pool.begin().await.map_err(|e| {
            setup_data_internal_status(
                "bulk_cas_transaction_begin",
                format!("PG transaction begin failed: {e}"),
            )
        })?;
        set_request_local_settings(&mut tx, &context).await?;
        // Whole-batch durable idempotency (reuses the keyed-mutation dedup claim).
        let dedup_ctx = {
            let key = idempotency_key_for_dedup(&request.idempotency_key)?;
            if let Some(key) = key {
                let dedup_key = idempotency_dedup_key(
                    &context.tenant_id,
                    &context.project_id,
                    &request.message_type,
                    "bulk_cas",
                    key,
                );
                let request_hash =
                    idempotency_request_hash_bulk_cas(&request.message_type, &request.items);
                let claim = claim_idempotency_key_in_tx(
                    &mut tx,
                    &config,
                    &dedup_key,
                    &context.tenant_id,
                    &context.project_id,
                    &request.message_type,
                    "bulk_cas",
                    &request_hash,
                )
                .await?;
                if !claim.fresh {
                    drop(tx);
                    if let Some(prior_hash) = claim.prior_request_hash.as_deref()
                        && prior_hash != request_hash
                    {
                        return Err(idempotency_request_mismatch_status());
                    }
                    return bulk_cas_response_from_idempotency_json(&claim.prior_response_json);
                }
                Some(IdempotencyPersistContext {
                    config: config.clone(),
                    dedup_key,
                    tenant_id: context.tenant_id.clone(),
                    project_id: context.project_id.clone(),
                    message_type: request.message_type.clone(),
                    operation: "bulk_cas",
                })
            } else {
                None
            }
        };
        let mut results: Vec<crate::proto::BulkCasItemResult> =
            Vec::with_capacity(request.items.len());
        let mut matched = 0i32;
        let mut changed = 0i32;
        let mut conflicted = 0i32;
        let mut projection_task_ids: Vec<String> = Vec::new();
        for item in &request.items {
            let filter_json = item
                .filter
                .as_ref()
                .map(struct_to_json)
                .unwrap_or(JsonValue::Null);
            let mut filter_json = filter_json;
            crate::runtime::core::scope_autofill::autofill_filter(
                table,
                &mut filter_json,
                &context,
                crate::runtime::core::scope_autofill::FilterUse::Write,
            )?;
            let filter = self.prepare_filter(table, &filter_json, &context.tenant_id)?;
            let normalized_filter =
                crate::planning::broker::normalize_filter_keys(&resolver, &filter);
            // Single-row addressing: every PK column pinned by equality.
            let pk_values = pk_equality_values_from_filter(&normalized_filter, &table.primary_key)?;
            let mut item_result = crate::proto::BulkCasItemResult::default();
            // Lock + read the target row so the CAS eval and the write are atomic.
            let row = self
                .read_locked_row_json(&mut tx, table, &table.primary_key, &pk_values, &context)
                .await?;
            match row {
                None => {
                    conflicted += 1;
                    item_result.conflicted = true;
                }
                Some(row_json) => {
                    matched += 1;
                    item_result.matched = true;
                    let field_ok = bulk_cas_field_precondition_holds(
                        &row_json,
                        item.expected.as_ref(),
                        &resolver,
                        Some(table),
                    );
                    let revision_ok = if item.expected_revision.trim().is_empty() {
                        true
                    } else {
                        check_expected_revision_in_tx(
                            &mut tx,
                            &config,
                            &context.tenant_id,
                            &context.project_id,
                            &request.message_type,
                            &pk_values,
                            &item.expected_revision,
                        )
                        .await?
                    };
                    if field_ok && revision_ok {
                        let changes_json = item
                            .changes
                            .as_ref()
                            .map(struct_to_json)
                            .unwrap_or_else(|| serde_json::json!({}));
                        let increments: Vec<(String, f64)> = item
                            .increments
                            .iter()
                            .map(|inc| (inc.column.clone(), inc.delta))
                            .collect();
                        let (affected, _record_json, task_ids) = self
                            .execute_update_in_tx(
                                &mut tx,
                                manifest,
                                &request.message_type,
                                &filter,
                                &changes_json,
                                &increments,
                                &context,
                                false,
                            )
                            .await?;
                        projection_task_ids.extend(task_ids);
                        if affected > 0 {
                            let revision = bump_row_revision_in_tx(
                                &mut tx,
                                &config,
                                &context.tenant_id,
                                &context.project_id,
                                &request.message_type,
                                &pk_values,
                            )
                            .await?;
                            item_result.revision = revision.to_string();
                            changed += 1;
                            item_result.changed = true;
                        } else {
                            // The scoped update matched nothing (e.g. the caller's
                            // filter names a tenant/project outside its scope):
                            // nothing changed, so never report `changed`.
                            conflicted += 1;
                            item_result.conflicted = true;
                        }
                    } else {
                        conflicted += 1;
                        item_result.conflicted = true;
                    }
                }
            }
            results.push(item_result);
        }
        projection_task_ids.sort();
        projection_task_ids.dedup();
        let receipt = match self.default_system_stores_clone() {
            Some(store) => {
                crate::runtime::consistency_fence::build_write_receipt(
                    store.as_ref(),
                    &manifest.checksum_sha256,
                    projection_task_ids,
                )
                .await
            }
            None => crate::runtime::consistency::WriteReceipt {
                source_lsn: String::new(),
                outbox_seq: 0,
                projection_task_ids,
                manifest_checksum: manifest.checksum_sha256.clone(),
                written_at_unix_ms: unix_millis(),
            },
        };
        let write_receipt_json = write_receipt_json_or_status(&receipt)?;
        // Persist the batch's counts into the dedup row (in-tx) so a keyed retry
        // replays the original counts instead of re-applying (request-hash idempotent).
        if let Some(dedup_ctx) = dedup_ctx.as_ref() {
            persist_bulk_cas_idempotency_in_tx(
                &mut tx,
                dedup_ctx,
                matched,
                changed,
                conflicted,
                &write_receipt_json,
                &results,
            )
            .await?;
        }
        tx.commit().await.map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "PostgreSQL bulk CAS commit failed",
                &err,
            )
        })?;
        let _ = self
            .cache_delete_pattern(&cache_invalidation_pattern(
                "select",
                &crate::runtime::executor_utils::cache_message_identity(
                    manifest,
                    &request.message_type,
                ),
            ))
            .await;
        // One audit event for the committed batch (the resource is the table) —
        // only when the batch changed at least one row (audit integrity).
        if let Some(event) = crate::planning::broker::build_audit_event(
            &context,
            "bulk_cas",
            &format!("sql://{}/{}", table.schema, table.table),
            &manifest.checksum_sha256,
            i64::from(changed),
        ) {
            crate::runtime::core::audit::emit_audit(
                &self.config.audit_sink,
                &event,
                self.pg_pool.as_ref(),
            );
        }
        Ok(crate::proto::BulkCasResponse {
            matched,
            changed,
            conflicted,
            write_receipt_json,
            results,
        })
    }

    /// gate 23 helper: lock (`FOR UPDATE`) and read a single row by its primary key
    /// inside the caller's tx, returning the DECRYPTED row JSON (or `None` when no
    /// row matches). Shares the row-read + decrypt shape of `enforce_cas_precondition`
    /// but never errors on a "missing row" — the bulk path COUNTS that as a conflict.
    async fn read_locked_row_json(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table: &ManifestTable,
        key_columns: &[String],
        key_values: &[JsonValue],
        context: &RequestContext,
    ) -> Result<Option<JsonValue>, tonic::Status> {
        // Scoped to the caller's tenant/project: a foreign row reads as absent
        // (counted as a conflict) and is never locked.
        let (sql, bind_columns, bind_row_values) =
            scoped_locked_row_lookup(table, key_columns, key_values, context);
        let query = bind_values(sqlx::query(&sql), table, &bind_columns, &bind_row_values)?;
        let row = query.fetch_optional(&mut **tx).await.map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("bulk CAS row read failed", &err)
        })?;
        let Some(row) = row else {
            return Ok(None);
        };
        let record_set = rows_to_record_set(
            vec![row],
            Some(table),
            // Bulk CAS precondition: same internal-comparison contract as the
            // single-row CAS above.
            crate::runtime::core::PiiMasking::InternalUnmasked,
            context,
            self.encryption.as_ref(),
            &self.encryption_metrics,
        )?;
        let json = record_set
            .records_json
            .first()
            .map(|bytes| serde_json::from_slice(bytes).unwrap_or(JsonValue::Null))
            .unwrap_or(JsonValue::Null);
        Ok(Some(json))
    }

    pub async fn vector_search(
        &self,
        manifest: &CatalogManifest,
        request: VectorSearchRequest,
        metadata_context: RequestContext,
    ) -> Result<VectorSet, tonic::Status> {
        self.vector_search_routed(manifest, request, metadata_context, None)
            .await
    }

    /// [`Self::vector_search`] with an explicit serving route for a collection
    /// that is not declared in the manifest. Native services that own a durable
    /// collection registry (the search-index registry) pass the route they read
    /// from it, so a search works after a restart and on every replica instead of
    /// depending on the in-memory `EnsureResource` route map. The tenant, scope
    /// and filter plan checks run exactly as for a declared collection; only the
    /// unknown-collection error is waived for a routed collection.
    pub(crate) async fn vector_search_routed(
        &self,
        manifest: &CatalogManifest,
        request: VectorSearchRequest,
        metadata_context: RequestContext,
        route_override: Option<ResolvedBackendSelector>,
    ) -> Result<VectorSet, tonic::Status> {
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (manifest, request, metadata_context, route_override);
            return Err(qdrant_vector_feature_status("vector_search"));
        }
        #[cfg(feature = "qdrant")]
        {
            let context = merge_context(request.context.as_ref(), metadata_context);
            let filter = request
                .filter
                .as_ref()
                .map(struct_to_json)
                .unwrap_or(JsonValue::Null);
            let plan = build_vector_search_plan(
                manifest,
                &VectorSearchPlanRequest {
                    context: context.clone(),
                    collection: request.collection.clone(),
                    vector_dimension: request.vector.len(),
                    filter: filter.clone(),
                    limit: request.limit,
                },
            );
            let route = self
                .vector_resource_backend_with_override(
                    manifest,
                    &context.project_id,
                    &request.collection,
                    route_override,
                )
                .await?;
            reject_vector_plan_errors(&plan.errors, route.is_some())?;
            let target = route.unwrap_or_else(|| ResolvedBackendSelector {
                backend: plan.backend.to_ascii_lowercase(),
                instance: None,
            });
            let target_instance = if context.target_instance.trim().is_empty() {
                target.instance.as_deref().or_else(|| {
                    self.choose_instance_name_for_project(
                        &target.backend,
                        false,
                        &context.project_id,
                    )
                })
            } else {
                Some(context.target_instance.as_str())
            };
            // 03.3.3.1: honour the read fence before vector dispatch. Vector
            // backends are projection-backed, so the projection-task fence is the
            // meaningful component. Empty fences short-circuit; a hard-fail mode
            // errors; a soft stale warning is discarded (no warning channel on the
            // VectorSet response).
            let _ = self
                .enforce_read_fence(
                    &context,
                    &target.backend,
                    target_instance.unwrap_or("selected"),
                )
                .await?;
            if target.backend == "qdrant" {
                let qdrant =
                    self.qdrant_for_instance_for_project(target_instance, &context.project_id)?;
                // C7: AND the tenant/project scope into the Qdrant filter so a
                // direct vector search cannot read another tenant's points in a
                // shared collection. Mirrors the write-side payload stamp.
                let scoped_filter =
                    qdrant_and_tenant_filter(filter, &context.tenant_id, &context.project_id);
                qdrant.search(&request, scoped_filter).await
            } else {
                // F2: the ES/Weaviate/Pinecone dispatch translates request.filter
                // per-backend but never sees the CONTEXT tenant, so forwarding the
                // raw request read every tenant's points in a shared collection.
                // Merge the tenant/project scope into the neutral filter Struct
                // first — the same scope the qdrant branch ANDs in.
                let mut scoped_request = request.clone();
                scoped_request.filter =
                    scoped_generic_vector_filter(filter, &context.tenant_id, &context.project_id);
                self.vector_search_dispatch_target(
                    &target.backend,
                    target_instance,
                    &context.project_id,
                    &scoped_request,
                )
                .await
            }
        }
    }

    pub async fn vector_hybrid_search(
        &self,
        manifest: &CatalogManifest,
        request: VectorHybridSearchRequest,
        metadata_context: RequestContext,
    ) -> Result<VectorSet, tonic::Status> {
        self.vector_hybrid_search_routed(manifest, request, metadata_context, None)
            .await
    }

    /// [`Self::vector_hybrid_search`] with an explicit serving route for a
    /// manifest-undeclared collection (see [`Self::vector_search_routed`]).
    pub(crate) async fn vector_hybrid_search_routed(
        &self,
        manifest: &CatalogManifest,
        request: VectorHybridSearchRequest,
        metadata_context: RequestContext,
        route_override: Option<ResolvedBackendSelector>,
    ) -> Result<VectorSet, tonic::Status> {
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (manifest, request, metadata_context, route_override);
            return Err(qdrant_vector_feature_status("vector_hybrid_search"));
        }
        #[cfg(feature = "qdrant")]
        {
            // Re-use the dense vector plan for validation (collection, dimension, tenant checks).
            let context = merge_context(request.context.as_ref(), metadata_context);
            let filter = request
                .filter
                .as_ref()
                .map(struct_to_json)
                .unwrap_or(JsonValue::Null);
            let plan = build_vector_search_plan(
                manifest,
                &VectorSearchPlanRequest {
                    context: context.clone(),
                    collection: request.collection.clone(),
                    vector_dimension: request.vector.len(),
                    filter: filter.clone(),
                    limit: request.limit,
                },
            );
            // A routed (manifest-undeclared) collection waives only the
            // unknown-collection error; tenant/scope/filter checks still apply.
            let route = self
                .vector_resource_backend_with_override(
                    manifest,
                    &context.project_id,
                    &request.collection,
                    route_override,
                )
                .await?;
            reject_vector_plan_errors(&plan.errors, route.is_some())?;
            let backend = route
                .as_ref()
                .map(|route| route.backend.clone())
                .unwrap_or_else(|| plan.backend.clone());
            if !backend.trim().is_empty() && !backend.eq_ignore_ascii_case("qdrant") {
                return Err(vector_hybrid_qdrant_only_status(&backend));
            }
            let route_instance = route.as_ref().and_then(|route| route.instance.as_deref());
            let target_instance = if context.target_instance.trim().is_empty() {
                route_instance.or_else(|| {
                    self.choose_instance_name_for_project("qdrant", false, &context.project_id)
                })
            } else {
                Some(context.target_instance.as_str())
            };

            // 03.3.4.1: honour the read fence before hybrid vector dispatch (same
            // projection-task fence semantics as `vector_search`). Empty fences
            // short-circuit; a hard-fail mode errors; a soft stale warning is
            // discarded (no warning channel on the VectorSet response).
            let _ = self
                .enforce_read_fence(&context, "qdrant", target_instance.unwrap_or("selected"))
                .await?;

            // F1: AND the tenant/project scope into the hybrid filter. The dense
            // `vector_search` path already scopes (C7), but the hybrid and
            // empty-text legs previously forwarded the RAW caller filter, reading
            // across tenants in a shared collection. Scope ONCE, use on both legs.
            let scoped_filter =
                qdrant_and_tenant_filter(filter, &context.tenant_id, &context.project_id);

            // Postgres full-text hybrid: when the collection's projection declares
            // `fts_columns`, the text leg is Postgres FTS over the projection's
            // source table (verified-tenant scoped) instead of a local re-rank of
            // the dense candidates, RRF-fused with the Qdrant kNN leg.
            if !request.text_query.trim().is_empty()
                && let Some(source) =
                    crate::runtime::executors::qdrant::pg_fts_hybrid::PgFtsHybridSource::for_collection(
                        manifest,
                        &request.collection,
                    )
                    .map_err(|message| {
                        crate::runtime::executor_utils::failed_precondition_fields(
                            format!("vector hybrid full-text source refused: {message}"),
                            [("collection", message)],
                        )
                    })?
            {
                let qdrant =
                    self.qdrant_for_instance_for_project(target_instance, &context.project_id)?;
                return self
                    .vector_hybrid_search_pg_fts(&source, &request, &context, qdrant, scoped_filter)
                    .await;
            }

            // When text_query is empty, delegate to standard dense search.
            if request.text_query.trim().is_empty() {
                let dense = VectorSearchRequest {
                    context: request.context.clone(),
                    collection: request.collection,
                    vector: request.vector,
                    filter: request.filter,
                    limit: request.limit,
                    score_threshold: 0.0,
                    with_payload: request.with_payload,
                    with_vector: request.with_vector,
                    vector_name: request.vector_name,
                    quantization_rescore: request.quantization_rescore,
                };
                return self
                    .qdrant_for_instance_for_project(target_instance, &context.project_id)?
                    .search(&dense, scoped_filter)
                    .await;
            }

            // Full hybrid: Qdrant native RRF with local lexical re-ranking fallback.
            self.qdrant_for_instance_for_project(target_instance, &context.project_id)?
                .hybrid_search(&request, scoped_filter)
                .await
        }
    }

    pub async fn vector_upsert(
        &self,
        manifest: &CatalogManifest,
        request: VectorUpsertRequest,
        metadata_context: RequestContext,
    ) -> Result<MutationResponse, tonic::Status> {
        self.vector_upsert_checked(manifest, request, metadata_context, None, true)
            .await
    }

    /// [`Self::vector_upsert`] with an explicit serving route for a
    /// manifest-undeclared collection (see [`Self::vector_search_routed`]).
    pub(crate) async fn vector_upsert_routed(
        &self,
        manifest: &CatalogManifest,
        request: VectorUpsertRequest,
        metadata_context: RequestContext,
        route_override: Option<ResolvedBackendSelector>,
    ) -> Result<MutationResponse, tonic::Status> {
        self.vector_upsert_checked(manifest, request, metadata_context, route_override, false)
            .await
    }

    /// `check_owner` is for point ids a caller chose: an upsert replaces the point
    /// of that id whoever it belongs to. The broker's own workers derive their ids
    /// and skip the lookup.
    async fn vector_upsert_checked(
        &self,
        manifest: &CatalogManifest,
        request: VectorUpsertRequest,
        metadata_context: RequestContext,
        route_override: Option<ResolvedBackendSelector>,
        check_owner: bool,
    ) -> Result<MutationResponse, tonic::Status> {
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (
                manifest,
                request,
                metadata_context,
                route_override,
                check_owner,
            );
            return Err(qdrant_vector_feature_status("vector_upsert"));
        }
        #[cfg(feature = "qdrant")]
        {
            let context = merge_context(request.context.as_ref(), metadata_context);
            let payloads = request
                .points
                .iter()
                .map(|point| {
                    point
                        .payload
                        .as_ref()
                        .map(struct_to_json)
                        .unwrap_or(JsonValue::Null)
                })
                .collect::<Vec<_>>();
            let dimensions = request
                .points
                .iter()
                .map(|point| point.vector.len())
                .collect::<Vec<_>>();
            let plan = build_vector_upsert_plan(
                manifest,
                &VectorUpsertPlanRequest {
                    context: context.clone(),
                    collection: request.collection.clone(),
                    point_dimensions: dimensions,
                    payloads,
                },
            );
            let route = self
                .vector_resource_backend_with_override(
                    manifest,
                    &context.project_id,
                    &request.collection,
                    route_override,
                )
                .await?;
            reject_vector_plan_errors(&plan.errors, route.is_some())?;
            let target = route.unwrap_or_else(|| ResolvedBackendSelector {
                backend: plan.backend.to_ascii_lowercase(),
                instance: None,
            });
            let target_instance = if context.target_instance.trim().is_empty() {
                target.instance.as_deref().or_else(|| {
                    self.choose_instance_name_for_project(
                        &target.backend,
                        true,
                        &context.project_id,
                    )
                })
            } else {
                Some(context.target_instance.as_str())
            };
            // C7: stamp `_tenant_id`/`_project_id` into every point payload before
            // dispatch — for ALL vector backends, Qdrant included. The direct
            // Qdrant RPC does NOT stamp on its own (the executor writes the payload
            // verbatim), so hoisting the stamp ABOVE the backend split is what
            // actually enforces tenant isolation on a shared collection; it pairs
            // with the search-side tenant filter so writes and reads agree.
            let stamped = stamp_generic_vector_point_payloads(
                &request,
                &context.tenant_id,
                &context.project_id,
            );
            if check_owner && !context.tenant_id.trim().is_empty() {
                self.refuse_points_of_another_tenant(
                    &target.backend,
                    target_instance,
                    &context,
                    &stamped,
                )
                .await?;
            }
            if target.backend == "qdrant" {
                let qdrant =
                    self.qdrant_for_instance_for_project(target_instance, &context.project_id)?;
                qdrant.upsert(&stamped).await?;
            } else {
                self.vector_upsert_dispatch_target(
                    &target.backend,
                    target_instance,
                    &context.project_id,
                    &stamped,
                )
                .await?;
            }
            Ok(MutationResponse {
                mutation_id: Uuid::new_v4().to_string(),
                resource_uri: format!("vector://{}", request.collection),
                affected_rows: request.points.len() as i64,
                ..MutationResponse::default()
            })
        }
    }

    async fn vector_search_dispatch_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
        request: &VectorSearchRequest,
    ) -> Result<VectorSet, tonic::Status> {
        use crate::runtime::executors::SearchExecutor;
        let namespace = pinecone_namespace(project_id);
        // Validate/translate the filter before touching the backend.
        let mut spec = vector_search_dispatch_spec_scoped(backend, request, None, &namespace)?;
        let executor = self.resolve_dispatch_executor(
            backend,
            instance,
            false,
            tonic::Code::FailedPrecondition,
            None,
        )?;
        if backend == "weaviate" {
            // GraphQL needs every returned property named; read the class schema
            // so the hit carries its full payload. A failed schema read keeps the
            // isolation-key-only selection rather than failing the search.
            let schema_spec = serde_json::json!({
                "method": "GET",
                "path": format!(
                    "/v1/schema/{}",
                    vector_weaviate_class_name(&request.collection)
                ),
            })
            .to_string();
            match SearchExecutor::search(&executor, &schema_spec).await {
                Ok(raw_schema) => {
                    let schema: JsonValue =
                        serde_json::from_str(&raw_schema).unwrap_or(JsonValue::Null);
                    // C5: the tenant/project scope is an `Equal` on these
                    // properties. Under `word` tokenization (Weaviate's default
                    // for a class auto-created by a write, not `EnsureResource`)
                    // `acme` matches `acme-eu`, so the scoped search would leak
                    // across tenants. Weaviate cannot change a property's
                    // tokenization in place: refuse instead of serving.
                    let word_tokenized = weaviate_word_tokenized_scope_properties(&schema);
                    if !word_tokenized.is_empty() {
                        return Err(setup_data_capability_status(
                            "weaviate",
                            "vector_search",
                            "weaviate_field_tokenized_scope",
                            format!(
                                "Weaviate class '{}' declares the scope properties [{}] with `word` tokenization, so a tenant-scoped filter would also match other tenants sharing a token; recreate the class through EnsureResource (which declares them `tokenization: field`) and re-index before searching it",
                                vector_weaviate_class_name(&request.collection),
                                word_tokenized.join(", ")
                            ),
                        ));
                    }
                    let properties = weaviate_selectable_properties(&schema);
                    spec = vector_search_dispatch_spec_scoped(
                        backend,
                        request,
                        Some(&properties),
                        &namespace,
                    )?;
                }
                Err(err) => tracing::warn!(
                    collection = %request.collection,
                    error = %err,
                    "weaviate class schema read failed; returning isolation keys only"
                ),
            }
        }
        let raw = SearchExecutor::search(&executor, &spec).await?;
        // Vector arm: ES scores carry the `+ 1.0` cosine offset, so normalize back.
        parse_vector_search_response_for_collection(backend, &raw, true, &request.collection)
    }

    /// Execute a mediated FULL-TEXT-ONLY (lexical, no query vector) search
    /// (`SEARCH_MODE_TEXT`). The query text is threaded as a plain argument
    /// because `VectorSearchRequest` carries no text field and this path must not
    /// require a proto change — `request.vector` is empty. The tenant scope in
    /// `request.filter` is the SECURITY boundary and is AND'd into the generated
    /// backend query (see [`text_search_dispatch_spec`]). Only Elasticsearch is
    /// wired (BM25 `multi_match` over the stamped `payload.*`); every other
    /// backend — including Qdrant text-only, whose lexical match needs a payload
    /// full-text field index that may be absent — fails closed with a typed
    /// capability error. `backend` is the index's authoritative backend (validated
    /// at `CreateIndex`); a registered route only overrides the target instance.
    pub async fn vector_text_search(
        &self,
        manifest: &CatalogManifest,
        backend: &str,
        request: VectorSearchRequest,
        query_text: String,
        metadata_context: RequestContext,
    ) -> Result<VectorSet, tonic::Status> {
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (manifest, backend, request, query_text, metadata_context);
            return Err(qdrant_vector_feature_status("vector_text_search"));
        }
        #[cfg(feature = "qdrant")]
        {
            let backend = backend.to_ascii_lowercase();
            let context = merge_context(request.context.as_ref(), metadata_context);
            // Full-text-only carries NO query vector, so the vector-dimension plan
            // check is intentionally bypassed (a 0-length vector would otherwise
            // trip "dimension mismatch"); the tenant filter still governs. Resolve
            // only the target instance (route override → project default) — the
            // index backend is authoritative.
            let route = self
                .vector_resource_backend(manifest, &context.project_id, &request.collection)
                .await?;
            let route_instance = route.as_ref().and_then(|route| route.instance.as_deref());
            let target_instance = if context.target_instance.trim().is_empty() {
                route_instance.or_else(|| {
                    self.choose_instance_name_for_project(&backend, false, &context.project_id)
                })
            } else {
                Some(context.target_instance.as_str())
            };
            // Honour the read fence before dispatch (same projection-task fence
            // semantics as `vector_search`).
            let _ = self
                .enforce_read_fence(&context, &backend, target_instance.unwrap_or("selected"))
                .await?;
            // The plan is bypassed here, so enforce its tenant requirement
            // directly, then AND the context tenant/project around the caller
            // filter exactly as the dense arm does.
            if context.tenant_id.trim().is_empty() {
                reject_plan(&["tenant_id is required".to_string()])?;
            }
            let caller_filter = request
                .filter
                .as_ref()
                .map(struct_to_json)
                .unwrap_or(JsonValue::Null);
            let mut scoped_request = request.clone();
            scoped_request.filter = scoped_generic_vector_filter(
                caller_filter,
                &context.tenant_id,
                &context.project_id,
            );
            self.text_search_dispatch_target(
                &backend,
                target_instance,
                &scoped_request,
                &query_text,
            )
            .await
        }
    }

    async fn text_search_dispatch_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        request: &VectorSearchRequest,
        query_text: &str,
    ) -> Result<VectorSet, tonic::Status> {
        use crate::runtime::executors::SearchExecutor;
        let spec = text_search_dispatch_spec(backend, request, query_text)?;
        let executor = self.resolve_dispatch_executor(
            backend,
            instance,
            false,
            tonic::Code::FailedPrecondition,
            None,
        )?;
        let raw = SearchExecutor::search(&executor, &spec).await?;
        // Text arm: ES `_score` is BM25 relevance (no cosine offset), so it is
        // passed through unchanged.
        parse_vector_search_response(backend, &raw, false)
    }

    /// Refuses an upsert whose point id is already held by another tenant (or is
    /// shared by all). A point without an owner predates the owner stamp and may be
    /// claimed.
    #[cfg(feature = "qdrant")]
    async fn refuse_points_of_another_tenant(
        &self,
        backend: &str,
        instance: Option<&str>,
        context: &RequestContext,
        request: &VectorUpsertRequest,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::executors::QueryExecutor;
        let own = context.tenant_id.trim();
        let taken = || {
            crate::runtime::executor_utils::policy_status_with_code(
                tonic::Code::PermissionDenied,
                "vector_upsert",
                "vector_point_of_another_tenant",
                "a point id in this request is already used by another tenant; choose ids that \
                 are unique across tenants, for example by adding your tenant id",
            )
        };
        if request.points.is_empty() {
            return Ok(());
        }
        if backend == "qdrant" {
            let ids: Vec<String> = request.points.iter().map(|p| p.id.clone()).collect();
            let foreign = serde_json::json!({ "must_not": [
                { "key": "_tenant_id", "match": { "value": own } },
                { "is_empty": { "key": "_tenant_id" } }
            ] });
            let qdrant = self.qdrant_for_instance_for_project(instance, &context.project_id)?;
            return match qdrant
                .points_by_ids(&request.collection, &ids, foreign, false, false)
                .await
            {
                Ok(points) if points.is_empty() => Ok(()),
                Ok(_) => Err(taken()),
                // No collection, no points; the upsert reports it itself.
                Err(_)
                    if qdrant
                        .collection_exists(&request.collection)
                        .await
                        .is_err_and(|status| status.code() != tonic::Code::Unavailable) =>
                {
                    Ok(())
                }
                Err(status) => Err(status),
            };
        }
        let executor = self.resolve_dispatch_executor(
            backend,
            instance,
            false,
            tonic::Code::FailedPrecondition,
            None,
        )?;
        for spec in vector_owner_lookup_specs(
            backend,
            &request.collection,
            &request.points,
            &pinecone_namespace(&context.project_id),
        ) {
            let raw = match QueryExecutor::query(&executor, &spec).await {
                Ok(raw) => raw,
                Err(status) if status.code() == tonic::Code::NotFound => continue,
                Err(status) => return Err(status),
            };
            let raw: JsonValue = serde_json::from_str(&raw).map_err(|err| {
                setup_data_internal_status("vector_owner_lookup_decode", err.to_string())
            })?;
            if vector_owners(backend, &raw)
                .iter()
                .any(|owner| owner != own)
            {
                return Err(taken());
            }
        }
        Ok(())
    }

    async fn vector_upsert_dispatch_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
        request: &VectorUpsertRequest,
    ) -> Result<(), tonic::Status> {
        use crate::runtime::executors::MutationExecutor;
        let executor = self.resolve_dispatch_executor(
            backend,
            instance,
            true,
            tonic::Code::FailedPrecondition,
            None,
        )?;
        for point in &request.points {
            let spec = vector_upsert_dispatch_spec_scoped(
                backend,
                &request.collection,
                point,
                &pinecone_namespace(project_id),
            )?;
            let raw = MutationExecutor::mutate(&executor, &spec).await?;
            if backend == "weaviate"
                && let Some(message) = weaviate_batch_errors(&raw)
            {
                return Err(setup_data_internal_status(
                    "vector_upsert_weaviate_batch",
                    format!("weaviate rejected vector point '{}': {message}", point.id),
                ));
            }
        }
        Ok(())
    }

    pub async fn put_object(
        &self,
        manifest: &CatalogManifest,
        mut stream: tonic::Streaming<Chunk>,
        metadata_context: RequestContext,
    ) -> Result<MutationResponse, tonic::Status> {
        // A.6: pull only the FIRST chunk (it carries bucket/key/content-type/
        // context + the first body slice); the remainder of the gRPC stream is
        // forwarded straight into the backing store without buffering the whole
        // object. Size is bounded cumulatively by `UDB_MAX_OBJECT_BYTES`.
        let first = match stream.next().await {
            Some(chunk) => chunk?,
            None => return Err(empty_object_stream_status()),
        };
        self.put_object_with_first(manifest, first, stream, metadata_context)
            .await
    }

    /// `PutObject` with its FIRST chunk already read by the caller. The broker
    /// handler reads the first chunk itself so it can authorize the request
    /// against the chunk's real bucket BEFORE any byte reaches the store, then
    /// hands the chunk and the rest of the stream here.
    pub async fn put_object_with_first(
        &self,
        manifest: &CatalogManifest,
        first: Chunk,
        stream: tonic::Streaming<Chunk>,
        metadata_context: RequestContext,
    ) -> Result<MutationResponse, tonic::Status> {
        #[cfg(not(any(feature = "s3", feature = "gcs", feature = "azureblob")))]
        {
            let _ = (manifest, first, stream, metadata_context);
            return Err(no_object_store_feature_status("put_object"));
        }
        #[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
        {
            let context = merge_context(first.context.as_ref(), metadata_context);
            let plan = build_object_stream_plan(
                manifest,
                &ObjectStreamPlanRequest {
                    context: context.clone(),
                    bucket: first.bucket.clone(),
                    object_key: first.object_key.clone(),
                    method: "PUT".to_string(),
                    chunk_count: 1,
                    // Pre-flight only sees the FIRST chunk, so it cannot know
                    // whether the whole stream ends with `final_chunk=true` — a
                    // multi-chunk PUT (first chunk non-final) would wrongly fail
                    // here. The real terminator is the gRPC stream closing, which
                    // `stream_put_object` consumes; so the whole-stream invariant
                    // is satisfied by construction and must not gate the pre-flight.
                    final_chunk_seen: true,
                    content_type: first.content_type.clone(),
                },
            );
            reject_plan(&plan.errors)?;
            ensure_typed_object_backend(&plan.backend)?;
            let backend = plan.backend.trim().to_ascii_lowercase();
            let bucket = first.bucket.clone();
            // OBJ1/2/3: physically namespace the key by the verified tenant before
            // it reaches the backing store. Every downstream use here is
            // executor-facing; the client-facing `resource_uri` comes from `plan`
            // (unscoped), so the prefix stays an internal storage detail.
            let object_key = tenant_scoped_object_key(&context, &first.object_key);
            let mut request_json =
                object_request_json("put", &bucket, &object_key, &first.content_type);
            // Enforce the object store's `server_side_encryption` annotation on the
            // wire: the S3/MinIO executor honors this flag (SSE-S3/AES-256); GCS
            // and Azure Blob encrypt at rest unconditionally by platform default,
            // so the requirement is satisfied there without an explicit header.
            // Previously the planner computed `requires_server_side_encryption`
            // but nothing consumed it, so the annotation was a silent no-op.
            if plan.requires_server_side_encryption {
                request_json = object_request_json_require_sse(&request_json);
            }
            let max_bytes = crate::runtime::config::max_object_bytes();
            let first_data = first.data;
            let project = context.project_id.clone();

            match backend.as_str() {
                "" | "s3" | "minio" => {
                    #[cfg(feature = "s3")]
                    {
                        let target_instance = if context.target_instance.trim().is_empty() {
                            self.choose_instance_name_for_project("minio", true, &project)
                                .or_else(|| {
                                    self.choose_instance_name_for_project("s3", true, &project)
                                })
                        } else {
                            Some(context.target_instance.as_str())
                        };
                        let client = self
                            .s3_for_instance_for_project(target_instance, &project)?
                            .clone();
                        let executor = crate::runtime::executors::s3::S3Executor(client);
                        stream_put_object(
                            &executor,
                            &request_json,
                            first_data,
                            stream,
                            max_bytes,
                            &backend,
                            &bucket,
                            &object_key,
                        )
                        .await?;
                    }
                    #[cfg(not(feature = "s3"))]
                    return Err(s3_minio_feature_status("put_object"));
                }
                "gcs" => {
                    #[cfg(feature = "gcs")]
                    {
                        let instance = if context.target_instance.trim().is_empty() {
                            "primary"
                        } else {
                            context.target_instance.as_str()
                        };
                        let client = self
                            .gcs_for_instance_for_project(instance, &project)?
                            .ok_or_else(|| {
                                object_instance_missing_status("gcs", "put_object", instance)
                            })?
                            .clone();
                        let executor = crate::runtime::executors::gcs::GcsExecutor::new(client);
                        stream_put_object(
                            &executor,
                            &request_json,
                            first_data,
                            stream,
                            max_bytes,
                            &backend,
                            &bucket,
                            &object_key,
                        )
                        .await?;
                    }
                    #[cfg(not(feature = "gcs"))]
                    return Err(gcs_feature_status("put_object"));
                }
                "azureblob" => {
                    #[cfg(feature = "azureblob")]
                    {
                        let instance = if context.target_instance.trim().is_empty() {
                            "primary"
                        } else {
                            context.target_instance.as_str()
                        };
                        let client = self
                            .azureblob_for_instance_for_project(instance, &project)?
                            .ok_or_else(|| {
                                object_instance_missing_status("azureblob", "put_object", instance)
                            })?
                            .clone();
                        let executor =
                            crate::runtime::executors::azureblob::AzureBlobExecutor::new(client);
                        stream_put_object(
                            &executor,
                            &request_json,
                            first_data,
                            stream,
                            max_bytes,
                            &backend,
                            &bucket,
                            &object_key,
                        )
                        .await?;
                    }
                    #[cfg(not(feature = "azureblob"))]
                    return Err(azureblob_feature_status("put_object"));
                }
                other => {
                    return Err(unsupported_object_backend_status("put_object", other));
                }
            }

            Ok(MutationResponse {
                mutation_id: Uuid::new_v4().to_string(),
                resource_uri: plan.resource_uri,
                affected_rows: 1,
                ..MutationResponse::default()
            })
        }
    }

    pub async fn get_object(
        &self,
        manifest: &CatalogManifest,
        request: crate::proto::ObjectRequest,
        metadata_context: RequestContext,
    ) -> Result<
        std::pin::Pin<
            Box<dyn tokio_stream::Stream<Item = Result<Chunk, tonic::Status>> + Send + 'static>,
        >,
        tonic::Status,
    > {
        #[cfg(not(any(feature = "s3", feature = "gcs", feature = "azureblob")))]
        {
            let _ = (manifest, request, metadata_context);
            return Err(no_object_store_feature_status("get_object"));
        }
        #[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
        {
            let context = merge_context(request.context.as_ref(), metadata_context);
            let plan = build_object_stream_plan(
                manifest,
                &ObjectStreamPlanRequest {
                    context: context.clone(),
                    bucket: request.bucket.clone(),
                    object_key: request.object_key.clone(),
                    method: "GET".to_string(),
                    chunk_count: 1,
                    final_chunk_seen: true,
                    content_type: String::new(),
                },
            );
            reject_plan(&plan.errors)?;
            ensure_typed_object_backend(&plan.backend)?;
            let backend = plan.backend.trim().to_ascii_lowercase();
            // 03.3.2.1: honour the read fence on the object read entrypoint.
            // Empty fences short-circuit (no hot-path cost). A hard-fail mode
            // (Strong/ReadYourWrites, or own un-projected write) propagates as an
            // error; a soft stale warning is discarded — the object response is a
            // byte stream with no warning channel.
            let _ = self
                .enforce_read_fence(
                    &context,
                    &backend,
                    if context.target_instance.trim().is_empty() {
                        "selected"
                    } else {
                        context.target_instance.trim()
                    },
                )
                .await?;
            let bucket = request.bucket.clone();
            let object_key = request.object_key.clone();
            // OBJ1/2/3: read from the tenant-namespaced physical key; the `Chunk`
            // echo keeps the caller's original `object_key` (the prefix is an
            // internal storage detail, not something the client asked for).
            let physical_key = tenant_scoped_object_key(&context, &object_key);
            let request_json = object_request_json("get", &bucket, &physical_key, "");
            let project = context.project_id.clone();

            // A.6: hand back the executor's streaming download wrapped into gRPC
            // `Chunk`s — the body is never fully buffered in UDB.
            let chunk_stream = match backend.as_str() {
                "" | "s3" | "minio" => {
                    #[cfg(feature = "s3")]
                    {
                        use crate::runtime::executors::ObjectExecutor as _;
                        let target_instance = if context.target_instance.trim().is_empty() {
                            self.choose_instance_name_for_project("minio", false, &project)
                                .or_else(|| {
                                    self.choose_instance_name_for_project("s3", false, &project)
                                })
                        } else {
                            Some(context.target_instance.as_str())
                        };
                        let client = self
                            .s3_for_instance_for_project(target_instance, &project)?
                            .clone();
                        let executor = crate::runtime::executors::s3::S3Executor(client);
                        let src = executor.get_object_stream(&request_json).await?;
                        byte_stream_to_chunk_stream(src, bucket, object_key, backend.clone())
                    }
                    #[cfg(not(feature = "s3"))]
                    return Err(s3_minio_feature_status("get_object"));
                }
                "gcs" => {
                    #[cfg(feature = "gcs")]
                    {
                        use crate::runtime::executors::ObjectExecutor as _;
                        let instance = if context.target_instance.trim().is_empty() {
                            "primary"
                        } else {
                            context.target_instance.as_str()
                        };
                        let client = self
                            .gcs_for_instance_for_project(instance, &project)?
                            .ok_or_else(|| {
                                object_instance_missing_status("gcs", "get_object", instance)
                            })?
                            .clone();
                        let executor = crate::runtime::executors::gcs::GcsExecutor::new(client);
                        let src = executor.get_object_stream(&request_json).await?;
                        byte_stream_to_chunk_stream(src, bucket, object_key, backend.clone())
                    }
                    #[cfg(not(feature = "gcs"))]
                    return Err(gcs_feature_status("get_object"));
                }
                "azureblob" => {
                    #[cfg(feature = "azureblob")]
                    {
                        use crate::runtime::executors::ObjectExecutor as _;
                        let instance = if context.target_instance.trim().is_empty() {
                            "primary"
                        } else {
                            context.target_instance.as_str()
                        };
                        let client = self
                            .azureblob_for_instance_for_project(instance, &project)?
                            .ok_or_else(|| {
                                object_instance_missing_status("azureblob", "get_object", instance)
                            })?
                            .clone();
                        let executor =
                            crate::runtime::executors::azureblob::AzureBlobExecutor::new(client);
                        let src = executor.get_object_stream(&request_json).await?;
                        byte_stream_to_chunk_stream(src, bucket, object_key, backend.clone())
                    }
                    #[cfg(not(feature = "azureblob"))]
                    return Err(azureblob_feature_status("get_object"));
                }
                other => {
                    return Err(unsupported_object_backend_status("get_object", other));
                }
            };
            Ok(chunk_stream)
        }
    }

    pub async fn generate_presigned_url(
        &self,
        manifest: &CatalogManifest,
        request: UrlRequest,
        metadata_context: RequestContext,
    ) -> Result<UrlResponse, tonic::Status> {
        #[cfg(not(feature = "s3"))]
        {
            let _ = (manifest, request, metadata_context);
            return Err(s3_object_feature_status("generate_presigned_url"));
        }
        #[cfg(feature = "s3")]
        {
            let context = merge_context(request.context.as_ref(), metadata_context);
            let decision = evaluate_object_access(
                manifest,
                &ObjectAccessRequest {
                    context: context.clone(),
                    bucket: request.bucket.clone(),
                    object_key: request.object_key.clone(),
                    method: request.method.clone(),
                    presigned: true,
                },
            );
            reject_plan(&decision.errors)?;
            let method = request.method.to_ascii_uppercase();
            if method != "PUT" && method != "GET" {
                return Err(unsupported_presign_method_status());
            }
            // A bucket the manifest binds to Azure Blob / GCS cannot be presigned
            // by the S3 signer: refuse with an explicit capability error.
            ensure_s3_compatible_object_target(
                &manifest_object_backend(manifest, &request.bucket),
                "generate_presigned_url",
            )?;
            let target_instance = if context.target_instance.trim().is_empty() {
                let write = method == "PUT";
                self.choose_instance_name_for_project("minio", write, &context.project_id)
                    .or_else(|| {
                        self.choose_instance_name_for_project("s3", write, &context.project_id)
                    })
            } else {
                Some(context.target_instance.as_str())
            };
            let s3 = self.s3_for_instance_for_project(target_instance, &context.project_id)?;
            let ttl = bounded_ttl(request.ttl_seconds);
            // OBJ1/2/3: the presigned URL must target the tenant-namespaced
            // physical key so a caller cannot mint a URL for another tenant's
            // object by presenting its bucket+key.
            let physical_key = tenant_scoped_object_key(&context, &request.object_key);
            let url = presign_s3_url(
                &s3,
                &request.bucket,
                &physical_key,
                &method,
                &request.content_type,
                ttl,
            )
            .await?;
            Ok(UrlResponse {
                url,
                expires_at_unix: unix_now() + ttl as i64,
            })
        }
    }

    /// Upsert vector points into a collection WITHOUT manifest/policy evaluation
    /// (admin/native path). Ensures the collection exists (creating it at the
    /// given dimension, cosine distance) then upserts. Used by the asset service
    /// to push `EMBED`-step vectors into the configured vector backend.
    pub async fn vector_upsert_backend_target(
        &self,
        instance: Option<&str>,
        project_id: &str,
        collection: &str,
        dimension: i32,
        points: Vec<VectorPointMutation>,
    ) -> Result<(), tonic::Status> {
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (instance, project_id, collection, dimension, points);
            Err(qdrant_vector_feature_status("vector_upsert_backend_target"))
        }
        #[cfg(feature = "qdrant")]
        {
            use crate::generation::manifest::{ManifestStore, ManifestStoreOption};
            let mut vector_names = points
                .iter()
                .map(|point| point.vector_name.trim())
                .filter(|name| !name.is_empty())
                .collect::<Vec<_>>();
            vector_names.sort_unstable();
            vector_names.dedup();
            if !vector_names.is_empty()
                && points
                    .iter()
                    .any(|point| point.vector_name.trim().is_empty())
            {
                return Err(setup_data_invalid_field(
                    "points.vector_name",
                    "one collection upsert cannot mix unnamed and named vector spaces",
                    "mixed unnamed and named vector batch",
                ));
            }
            let project = project_id.trim();
            let project = if project.is_empty() {
                crate::runtime::catalog::DEFAULT_PROJECT_ID
            } else {
                project
            };
            let client = self.qdrant_for_instance_for_project(instance, project)?;
            let store = ManifestStore {
                store_kind: "vector".to_string(),
                backend: "qdrant".to_string(),
                logical_name: collection.to_string(),
                database_name: String::new(),
                namespace: String::new(),
                resource_name: collection.to_string(),
                dsn_env_key: String::new(),
                dsn: String::new(),
                owner_schema: String::new(),
                owner_table: String::new(),
                payload_schema_json: String::new(),
                options: vec![
                    ManifestStoreOption {
                        key: "dimension".to_string(),
                        value: dimension.to_string(),
                    },
                    ManifestStoreOption {
                        key: "distance".to_string(),
                        value: "Cosine".to_string(),
                    },
                    ManifestStoreOption {
                        key: "vector_names_json".to_string(),
                        value: serde_json::to_string(&vector_names).unwrap_or_default(),
                    },
                ],
            };
            client.ensure_collection(&store).await?;
            client
                .upsert(&VectorUpsertRequest {
                    context: None,
                    collection: collection.to_string(),
                    points,
                    idempotency_key: String::new(),
                })
                .await?;
            Ok(())
        }
    }

    /// Enforce the instance's project label before a portable (non-Qdrant)
    /// vector dispatch.
    ///
    /// Each `vector_*_backend_kind_target` resolves Qdrant through
    /// `qdrant_for_instance_for_project`, which refuses an instance labelled for
    /// another project; the portable fallback below it dispatched with no
    /// project at all. Both the backend and the instance arrive from the
    /// caller's request (`vector_backend` / `vector_instance` on an
    /// embedding-model registration), so without this a caller could point a
    /// model at another project's Weaviate or Pinecone instance and create
    /// collections in it or write vectors to it.
    fn ensure_vector_instance_allowed_for_project(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
    ) -> Result<(), tonic::Status> {
        let lowered = backend.to_ascii_lowercase();
        let kind = crate::backend::BackendKind::from_token(&lowered);
        self.ensure_dispatch_instance_allowed_for_project(
            kind.as_ref(),
            &lowered,
            instance,
            project_id,
        )
    }

    pub async fn vector_ensure_backend_kind_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
        collection: &str,
        dimension: i32,
        distance: &str,
        output_dtype: &str,
        vector_names: &[String],
    ) -> Result<(), tonic::Status> {
        if backend.eq_ignore_ascii_case("qdrant") {
            #[cfg(feature = "qdrant")]
            {
                use crate::generation::manifest::{ManifestStore, ManifestStoreOption};
                let project = if project_id.trim().is_empty() {
                    crate::runtime::catalog::DEFAULT_PROJECT_ID
                } else {
                    project_id.trim()
                };
                let client = self.qdrant_for_instance_for_project(instance, project)?;
                let store = ManifestStore {
                    store_kind: "vector".to_string(),
                    backend: "qdrant".to_string(),
                    logical_name: collection.to_string(),
                    resource_name: collection.to_string(),
                    options: vec![
                        ManifestStoreOption {
                            key: "dimension".to_string(),
                            value: dimension.to_string(),
                        },
                        ManifestStoreOption {
                            key: "distance".to_string(),
                            value: distance.to_string(),
                        },
                        ManifestStoreOption {
                            key: "output_dtype".to_string(),
                            value: output_dtype.to_string(),
                        },
                        ManifestStoreOption {
                            key: "vector_names_json".to_string(),
                            value: serde_json::to_string(vector_names).unwrap_or_default(),
                        },
                    ],
                    ..ManifestStore::default()
                };
                return client.ensure_collection(&store).await;
            }
            #[cfg(not(feature = "qdrant"))]
            return Err(qdrant_vector_feature_status(
                "vector_ensure_backend_kind_target",
            ));
        }
        self.ensure_vector_instance_allowed_for_project(backend, instance, project_id)?;
        let spec = serde_json::json!({
            "dimension": dimension,
            "distance": distance,
            "output_dtype": output_dtype,
            "vector_names": vector_names,
        });
        self.ensure_resource_backend_target(
            &backend.to_ascii_lowercase(),
            instance,
            collection,
            &spec.to_string(),
        )
        .await
    }

    pub async fn vector_upsert_existing_backend_kind_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
        collection: &str,
        points: Vec<VectorPointMutation>,
    ) -> Result<(), tonic::Status> {
        if backend.eq_ignore_ascii_case("qdrant") {
            #[cfg(feature = "qdrant")]
            {
                let project = if project_id.trim().is_empty() {
                    crate::runtime::catalog::DEFAULT_PROJECT_ID
                } else {
                    project_id.trim()
                };
                let client = self.qdrant_for_instance_for_project(instance, project)?;
                return client
                    .upsert(&VectorUpsertRequest {
                        context: None,
                        collection: collection.to_string(),
                        points,
                        idempotency_key: String::new(),
                    })
                    .await;
            }
            #[cfg(not(feature = "qdrant"))]
            return Err(qdrant_vector_feature_status(
                "vector_upsert_existing_backend_kind_target",
            ));
        }
        self.ensure_vector_instance_allowed_for_project(backend, instance, project_id)?;
        self.vector_upsert_dispatch_target(
            &backend.to_ascii_lowercase(),
            instance,
            project_id,
            &VectorUpsertRequest {
                context: None,
                collection: collection.to_string(),
                points,
                idempotency_key: String::new(),
            },
        )
        .await
    }

    /// Backend-neutral native vector upsert. Qdrant keeps its collection ensure
    /// path; Elasticsearch/Weaviate/Pinecone reuse the existing typed dispatch.
    pub async fn vector_upsert_backend_kind_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
        collection: &str,
        dimension: i32,
        distance: &str,
        output_dtype: &str,
        points: Vec<VectorPointMutation>,
    ) -> Result<(), tonic::Status> {
        if backend.eq_ignore_ascii_case("qdrant") {
            let mut vector_names = points
                .iter()
                .map(|point| point.vector_name.trim().to_string())
                .filter(|name| !name.is_empty())
                .collect::<Vec<_>>();
            vector_names.sort_unstable();
            vector_names.dedup();
            self.vector_ensure_backend_kind_target(
                backend,
                instance,
                project_id,
                collection,
                dimension,
                distance,
                output_dtype,
                &vector_names,
            )
            .await?;
            return self
                .vector_upsert_existing_backend_kind_target(
                    backend, instance, project_id, collection, points,
                )
                .await;
        }
        self.ensure_vector_instance_allowed_for_project(backend, instance, project_id)?;
        let _ = (dimension, distance, output_dtype);
        self.vector_upsert_dispatch_target(
            &backend.to_ascii_lowercase(),
            instance,
            project_id,
            &VectorUpsertRequest {
                context: None,
                collection: collection.to_string(),
                points,
                idempotency_key: String::new(),
            },
        )
        .await
    }

    pub async fn vector_search_backend_kind_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
        request: &VectorSearchRequest,
    ) -> Result<VectorSet, tonic::Status> {
        if backend.eq_ignore_ascii_case("qdrant") {
            #[cfg(feature = "qdrant")]
            {
                let project = if project_id.trim().is_empty() {
                    crate::runtime::catalog::DEFAULT_PROJECT_ID
                } else {
                    project_id.trim()
                };
                let client = self.qdrant_for_instance_for_project(instance, project)?;
                let filter = request
                    .filter
                    .as_ref()
                    .map(struct_to_json)
                    .unwrap_or(JsonValue::Null);
                return client.search(request, filter).await;
            }
            #[cfg(not(feature = "qdrant"))]
            return Err(qdrant_vector_feature_status(
                "vector_search_backend_kind_target",
            ));
        }
        self.ensure_vector_instance_allowed_for_project(backend, instance, project_id)?;
        self.vector_search_dispatch_target(
            &backend.to_ascii_lowercase(),
            instance,
            project_id,
            request,
        )
        .await
    }

    pub async fn vector_hybrid_backend_kind_target(
        &self,
        backend: &str,
        instance: Option<&str>,
        project_id: &str,
        request: &VectorHybridSearchRequest,
    ) -> Result<VectorSet, tonic::Status> {
        if backend.eq_ignore_ascii_case("qdrant") {
            #[cfg(feature = "qdrant")]
            {
                let project = if project_id.trim().is_empty() {
                    crate::runtime::catalog::DEFAULT_PROJECT_ID
                } else {
                    project_id.trim()
                };
                let client = self.qdrant_for_instance_for_project(instance, project)?;
                let filter = request
                    .filter
                    .as_ref()
                    .map(struct_to_json)
                    .unwrap_or(JsonValue::Null);
                return client.hybrid_search(request, filter).await;
            }
            #[cfg(not(feature = "qdrant"))]
            return Err(qdrant_vector_feature_status(
                "vector_hybrid_backend_kind_target",
            ));
        }
        // Portable stores without a native sparse fusion endpoint still provide
        // the dense candidate stage; callers can request weighted/rerank stages
        // above this seam without silently targeting Qdrant.
        self.vector_search_backend_kind_target(
            backend,
            instance,
            project_id,
            &VectorSearchRequest {
                context: request.context.clone(),
                collection: request.collection.clone(),
                vector: request.vector.clone(),
                filter: request.filter.clone(),
                limit: request.limit,
                score_threshold: 0.0,
                with_payload: request.with_payload,
                with_vector: request.with_vector,
                vector_name: request.vector_name.clone(),
                quantization_rescore: request.quantization_rescore,
            },
        )
        .await
    }

    pub async fn vector_swap_alias_backend_target(
        &self,
        instance: Option<&str>,
        project_id: &str,
        alias: &str,
        collection: &str,
    ) -> Result<(), tonic::Status> {
        #[cfg(feature = "qdrant")]
        {
            let project = if project_id.trim().is_empty() {
                crate::runtime::catalog::DEFAULT_PROJECT_ID
            } else {
                project_id.trim()
            };
            return self
                .qdrant_for_instance_for_project(instance, project)?
                .swap_collection_alias(alias, collection)
                .await;
        }
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (instance, project_id, alias, collection);
            Err(qdrant_vector_feature_status(
                "vector_swap_alias_backend_target",
            ))
        }
    }

    /// Delete vector points by id WITHOUT manifest/policy evaluation (admin/native
    /// path; parity with `vector_upsert_backend_target`). Used by the asset service
    /// to remove an embedding when its pipeline fails. No-op for an empty id set.
    pub async fn vector_delete_backend_target(
        &self,
        instance: Option<&str>,
        project_id: &str,
        collection: &str,
        point_ids: Vec<String>,
    ) -> Result<(), tonic::Status> {
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (instance, project_id, collection, point_ids);
            Err(qdrant_vector_feature_status("vector_delete_backend_target"))
        }
        #[cfg(feature = "qdrant")]
        {
            if point_ids.is_empty() {
                return Ok(());
            }
            let project = project_id.trim();
            let project = if project.is_empty() {
                crate::runtime::catalog::DEFAULT_PROJECT_ID
            } else {
                project
            };
            let client = self.qdrant_for_instance_for_project(instance, project)?;
            client.delete_points(collection, &point_ids).await
        }
    }

    /// Delete every point in a collection whose payload matches `filter`, through
    /// the SAME shared vector seam as [`Self::vector_delete_backend_target`]
    /// (never a second vector client). Used by the embedding source-teardown pass
    /// to erase a deleted source's vectors by their `{_tenant_id, _source}` tags —
    /// retention-independent, so a source whose `udb.embedding.work.v1` journal
    /// events were purged is still fully erased. The caller MUST scope the filter
    /// to a verified tenant (an under-scoped filter could delete another tenant's
    /// vectors); this seam trusts the filter it is given.
    pub async fn vector_delete_by_filter_backend_target(
        &self,
        instance: Option<&str>,
        project_id: &str,
        collection: &str,
        filter: serde_json::Value,
    ) -> Result<(), tonic::Status> {
        #[cfg(not(feature = "qdrant"))]
        {
            let _ = (instance, project_id, collection, filter);
            Err(qdrant_vector_feature_status(
                "vector_delete_by_filter_backend_target",
            ))
        }
        #[cfg(feature = "qdrant")]
        {
            let project = project_id.trim();
            let project = if project.is_empty() {
                crate::runtime::catalog::DEFAULT_PROJECT_ID
            } else {
                project
            };
            let client = self.qdrant_for_instance_for_project(instance, project)?;
            client.delete_by_filter(collection, filter).await
        }
    }

    /// Mint a presigned object URL WITHOUT manifest/policy evaluation — the
    /// admin/native path (mirrors `*_object_backend_target`). Used by the native
    /// storage service, which owns its own bucket. `method` is "PUT" or "GET".
    /// Returns `(url, expires_at_unix)`.
    pub async fn presign_object_backend_target(
        &self,
        backend_target: &str,
        project_id: &str,
        bucket: &str,
        object_key: &str,
        method: &str,
        content_type: &str,
        ttl_seconds: i32,
    ) -> Result<(String, i64), tonic::Status> {
        #[cfg(not(feature = "s3"))]
        {
            let _ = (
                backend_target,
                project_id,
                bucket,
                object_key,
                method,
                content_type,
                ttl_seconds,
            );
            Err(s3_object_feature_status("presign_object_backend_target"))
        }
        #[cfg(feature = "s3")]
        {
            let method = method.to_ascii_uppercase();
            if method != "PUT" && method != "GET" {
                return Err(unsupported_presign_method_status());
            }
            let project = project_id.trim();
            let project = if project.is_empty() {
                crate::runtime::catalog::DEFAULT_PROJECT_ID
            } else {
                project
            };
            let write = method == "PUT";
            let target = backend_target.trim();
            let target_lower = target.to_ascii_lowercase();
            // Presign is wired for S3-compatible stores only: say so explicitly
            // for Azure Blob / GCS instead of misreading the backend name as an
            // S3 instance name and failing with an unrelated lookup error.
            ensure_s3_compatible_object_target(&target_lower, "presign_object_backend_target")?;
            let target_instance = match target_lower.as_str() {
                "" | "minio" => self.choose_instance_name_for_project("minio", write, project),
                "s3" => self.choose_instance_name_for_project("s3", write, project),
                _ => Some(target),
            };
            let s3 = self.s3_for_instance_for_project(target_instance, project)?;
            let ttl = bounded_ttl(ttl_seconds);
            let url = presign_s3_url(&s3, bucket, object_key, &method, content_type, ttl).await?;
            Ok((url, unix_now() + ttl as i64))
        }
    }

    /// Check object presence WITHOUT manifest/policy evaluation — the native
    /// storage finalize path uses this after a presigned upload before marking
    /// metadata ACTIVE. S3/MinIO only; metadata-only deployments skip the check.
    ///
    /// `Ok(None)` = object absent (a bodiless S3 404); `Ok(Some((size, etag)))` =
    /// present, returning the HEAD `content_length` + `e_tag` so the finalize path
    /// can verify a truncated/wrong upload.
    pub async fn object_exists_backend_target(
        &self,
        backend_target: &str,
        project_id: &str,
        bucket: &str,
        object_key: &str,
    ) -> Result<Option<(i64, String)>, tonic::Status> {
        #[cfg(not(feature = "s3"))]
        {
            let _ = (backend_target, project_id, bucket, object_key);
            Err(s3_object_feature_status("object_exists_backend_target"))
        }
        #[cfg(feature = "s3")]
        {
            let project = project_id.trim();
            let project = if project.is_empty() {
                crate::runtime::catalog::DEFAULT_PROJECT_ID
            } else {
                project
            };
            let target = backend_target.trim().to_ascii_lowercase();
            // HEAD is wired for S3-compatible stores only (explicit capability
            // error for Azure Blob / GCS, never a misrouted S3 lookup).
            ensure_s3_compatible_object_target(&target, "object_exists_backend_target")?;
            // Q#7: existence-after-write must HEAD the SAME instance
            // the object was WRITTEN to. PutObject resolves the write instance
            // (`choose_instance_name_for_project(.., write=true, ..)`); resolving a
            // read replica here (`write=false`) can target a different MinIO/S3
            // instance than the upload landed on → spurious not-found / service
            // error on FinalizeUpload. Use the write instance for the HEAD.
            let target_instance = match target.as_str() {
                "" | "minio" => self.choose_instance_name_for_project("minio", true, project),
                "s3" => self.choose_instance_name_for_project("s3", true, project),
                instance => Some(instance),
            };
            let s3 = self.s3_for_instance_for_project(target_instance, project)?;
            match s3.head_object().bucket(bucket).key(object_key).send().await {
                Ok(head) => {
                    // Surface the HEAD size + ETag so FinalizeUpload can verify a
                    // truncated/wrong upload. `content_length`/`e_tag` are optional
                    // on the SDK output; absent → 0 / "".
                    let size = head.content_length().unwrap_or(0);
                    let etag = head.e_tag().unwrap_or_default().to_string();
                    Ok(Some((size, etag)))
                }
                Err(err) => {
                    // S3 answers a HEAD for a missing object (or bucket) with a
                    // BODILESS 404, so the SDK error's Display is a generic
                    // "service error" with NO "NotFound"/"NoSuchKey"/"404" text —
                    // string-matching it misclassifies a plain absent object as a
                    // service failure (the FinalizeUpload bug). The NotFound signal
                    // lives ONLY in the typed service error, so classify on that:
                    // a 404 → not present (Ok(None)); anything else (auth, network,
                    // endpoint) → a real failure.
                    let not_found = err
                        .as_service_error()
                        .map(|svc| svc.is_not_found())
                        .unwrap_or(false);
                    if not_found {
                        Ok(None)
                    } else {
                        Err(crate::runtime::executors::s3::s3_sdk_status(
                            "object head",
                            err,
                        ))
                    }
                }
            }
        }
    }

    pub async fn initiate_multipart_upload(
        &self,
        manifest: &CatalogManifest,
        request: MultipartUploadRequest,
        metadata_context: RequestContext,
    ) -> Result<MultipartUploadResponse, tonic::Status> {
        #[cfg(not(feature = "s3"))]
        {
            let _ = (manifest, request, metadata_context);
            return Err(s3_object_feature_status("initiate_multipart_upload"));
        }
        #[cfg(feature = "s3")]
        {
            let context = merge_context(request.context.as_ref(), metadata_context);
            let decision = evaluate_object_access(
                manifest,
                &ObjectAccessRequest {
                    context: context.clone(),
                    bucket: request.bucket.clone(),
                    object_key: request.object_key.clone(),
                    method: "PUT".to_string(),
                    presigned: true,
                },
            );
            reject_plan(&decision.errors)?;
            if request.part_count <= 0 {
                return Err(invalid_part_count_status());
            }
            if request.part_count > MULTIPART_MAX_PARTS {
                return Err(multipart_too_many_parts_status());
            }
            ensure_s3_compatible_object_target(
                &manifest_object_backend(manifest, &request.bucket),
                "initiate_multipart_upload",
            )?;
            let target_instance = if context.target_instance.trim().is_empty() {
                self.choose_instance_name_for_project("minio", true, &context.project_id)
                    .or_else(|| {
                        self.choose_instance_name_for_project("s3", true, &context.project_id)
                    })
            } else {
                Some(context.target_instance.as_str())
            };
            let s3 = self.s3_for_instance_for_project(target_instance, &context.project_id)?;
            // OBJ1/2/3: every part URL and the upload itself must target the
            // tenant-namespaced physical key so a multipart upload cannot land on
            // (or presign into) another tenant's object.
            let physical_key = tenant_scoped_object_key(&context, &request.object_key);
            let upload = s3
                .create_multipart_upload()
                .bucket(&request.bucket)
                .key(&physical_key)
                .set_content_type(if request.content_type.is_empty() {
                    None
                } else {
                    Some(request.content_type.clone())
                })
                .send()
                .await
                .map_err(|err| {
                    crate::runtime::executors::s3::s3_sdk_status("multipart init", err)
                })?;
            let upload_id = upload.upload_id().unwrap_or_default().to_string();
            let ttl = bounded_ttl(request.ttl_seconds);
            let config = PresigningConfig::expires_in(Duration::from_secs(ttl))
                .map_err(invalid_presign_ttl_status)?;
            let mut part_urls = Vec::new();
            for part_number in 1..=request.part_count {
                let url = s3
                    .upload_part()
                    .bucket(&request.bucket)
                    .key(&physical_key)
                    .upload_id(&upload_id)
                    .part_number(part_number)
                    .presigned(config.clone())
                    .await
                    .map_err(|err| {
                        crate::runtime::executors::s3::s3_sdk_status("part presign", err)
                    })?;
                part_urls.push(url.uri().to_string());
            }
            Ok(MultipartUploadResponse {
                upload_id,
                part_urls,
                expires_at_unix: unix_now() + ttl as i64,
            })
        }
    }

    /// Finish a multipart upload started by [`Self::initiate_multipart_upload`].
    ///
    /// Scoped exactly like initiate: the same object-access policy evaluation,
    /// and the SAME tenant-namespaced physical key, so an `upload_id` belongs to
    /// the key its tenant initiated — another tenant presenting it addresses a
    /// different key and the store answers NoSuchUpload.
    ///
    /// Quota accounting: before assembling, the uploaded part sizes are read back
    /// from the store (ListParts) and summed for the parts being completed. A
    /// total above `UDB_MAX_OBJECT_BYTES` (the same per-object ceiling the
    /// streaming `PutObject` enforces) aborts the upload and refuses, so presigned
    /// parts can no longer assemble an object the broker would never accept.
    pub async fn complete_multipart_upload(
        &self,
        manifest: &CatalogManifest,
        request: crate::proto::CompleteMultipartUploadRequest,
        metadata_context: RequestContext,
    ) -> Result<crate::proto::CompleteMultipartUploadResponse, tonic::Status> {
        #[cfg(not(feature = "s3"))]
        {
            let _ = (manifest, request, metadata_context);
            return Err(s3_object_feature_status("complete_multipart_upload"));
        }
        #[cfg(feature = "s3")]
        {
            let context = merge_context(request.context.as_ref(), metadata_context);
            let decision = evaluate_object_access(
                manifest,
                &ObjectAccessRequest {
                    context: context.clone(),
                    bucket: request.bucket.clone(),
                    object_key: request.object_key.clone(),
                    method: "PUT".to_string(),
                    presigned: true,
                },
            );
            reject_plan(&decision.errors)?;
            validate_multipart_upload_id(&request.upload_id)?;
            validate_completed_parts(&request.parts)?;
            ensure_s3_compatible_object_target(
                &manifest_object_backend(manifest, &request.bucket),
                "complete_multipart_upload",
            )?;
            let target_instance = if context.target_instance.trim().is_empty() {
                self.choose_instance_name_for_project("minio", true, &context.project_id)
                    .or_else(|| {
                        self.choose_instance_name_for_project("s3", true, &context.project_id)
                    })
            } else {
                Some(context.target_instance.as_str())
            };
            let s3 = self.s3_for_instance_for_project(target_instance, &context.project_id)?;
            let physical_key = tenant_scoped_object_key(&context, &request.object_key);
            let uploaded =
                list_multipart_parts(s3, &request.bucket, &physical_key, &request.upload_id)
                    .await?;
            let total = multipart_completed_size(&request.parts, &uploaded)?;
            let max_bytes = crate::runtime::config::max_object_bytes();
            if !multipart_total_within_limit(total, max_bytes) {
                // Release the parts: an over-limit upload can never be completed.
                if let Err(err) = s3
                    .abort_multipart_upload()
                    .bucket(&request.bucket)
                    .key(&physical_key)
                    .upload_id(&request.upload_id)
                    .send()
                    .await
                {
                    tracing::warn!(
                        error = %err,
                        bucket = %request.bucket,
                        "over-limit multipart upload could not be aborted; the store's \
                         incomplete-upload lifecycle must reclaim its parts"
                    );
                }
                return Err(crate::runtime::executor_utils::quota_refusal_status(
                    "s3",
                    "complete_multipart_upload",
                    format!("object exceeds UDB_MAX_OBJECT_BYTES ({max_bytes}): {total} bytes"),
                ));
            }
            let parts = request
                .parts
                .iter()
                .map(|part| {
                    aws_sdk_s3::types::CompletedPart::builder()
                        .part_number(part.part_number)
                        .e_tag(part.etag.trim())
                        .build()
                })
                .collect::<Vec<_>>();
            let completed = aws_sdk_s3::types::CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build();
            let out = s3
                .complete_multipart_upload()
                .bucket(&request.bucket)
                .key(&physical_key)
                .upload_id(&request.upload_id)
                .multipart_upload(completed)
                .send()
                .await
                .map_err(|err| {
                    crate::runtime::executors::s3::s3_sdk_status("multipart complete", err)
                })?;
            Ok(crate::proto::CompleteMultipartUploadResponse {
                resource_uri: decision.resource_uri,
                etag: out.e_tag().unwrap_or_default().to_string(),
                size_bytes: total,
            })
        }
    }

    /// Cancel a multipart upload and release its uploaded parts. Same policy
    /// evaluation and tenant-namespaced key as initiate/complete. An upload the
    /// store no longer knows (already completed/aborted, or never this tenant's)
    /// reports `aborted: false` rather than an error, so a retried abort is safe.
    pub async fn abort_multipart_upload(
        &self,
        manifest: &CatalogManifest,
        request: crate::proto::AbortMultipartUploadRequest,
        metadata_context: RequestContext,
    ) -> Result<crate::proto::AbortMultipartUploadResponse, tonic::Status> {
        #[cfg(not(feature = "s3"))]
        {
            let _ = (manifest, request, metadata_context);
            return Err(s3_object_feature_status("abort_multipart_upload"));
        }
        #[cfg(feature = "s3")]
        {
            let context = merge_context(request.context.as_ref(), metadata_context);
            let decision = evaluate_object_access(
                manifest,
                &ObjectAccessRequest {
                    context: context.clone(),
                    bucket: request.bucket.clone(),
                    object_key: request.object_key.clone(),
                    method: "PUT".to_string(),
                    presigned: true,
                },
            );
            reject_plan(&decision.errors)?;
            validate_multipart_upload_id(&request.upload_id)?;
            ensure_s3_compatible_object_target(
                &manifest_object_backend(manifest, &request.bucket),
                "abort_multipart_upload",
            )?;
            let target_instance = if context.target_instance.trim().is_empty() {
                self.choose_instance_name_for_project("minio", true, &context.project_id)
                    .or_else(|| {
                        self.choose_instance_name_for_project("s3", true, &context.project_id)
                    })
            } else {
                Some(context.target_instance.as_str())
            };
            let s3 = self.s3_for_instance_for_project(target_instance, &context.project_id)?;
            let physical_key = tenant_scoped_object_key(&context, &request.object_key);
            match s3
                .abort_multipart_upload()
                .bucket(&request.bucket)
                .key(&physical_key)
                .upload_id(&request.upload_id)
                .send()
                .await
            {
                Ok(_) => Ok(crate::proto::AbortMultipartUploadResponse { aborted: true }),
                Err(err) => {
                    let no_such_upload = err
                        .as_service_error()
                        .map(|svc| svc.is_no_such_upload())
                        .unwrap_or(false);
                    if no_such_upload {
                        Ok(crate::proto::AbortMultipartUploadResponse { aborted: false })
                    } else {
                        Err(crate::runtime::executors::s3::s3_sdk_status(
                            "multipart abort",
                            err,
                        ))
                    }
                }
            }
        }
    }
}

// ── multipart completion + object-backend capability helpers ──────────────────

/// S3's hard ceiling on parts per multipart upload (part numbers 1..=10000).
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
const MULTIPART_MAX_PARTS: i32 = 10_000;

#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn multipart_too_many_parts_status() -> tonic::Status {
    setup_data_invalid_field(
        "part_count",
        "multipart upload part_count must not exceed 10000",
        "part_count exceeds the 10000-part multipart limit",
    )
}

/// `upload_id` is the store's handle for the upload; blank can never match.
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn validate_multipart_upload_id(upload_id: &str) -> Result<(), tonic::Status> {
    if upload_id.trim().is_empty() {
        return Err(setup_data_invalid_field(
            "upload_id",
            "must be the upload_id returned by InitiateMultipartUpload",
            "upload_id is required",
        ));
    }
    Ok(())
}

/// The completion list must be non-empty, within the part limit, in STRICTLY
/// ascending part-number order (S3's own rule, checked up front for a typed
/// field error instead of a store InvalidPartOrder), and every part must carry
/// the ETag the store returned for it.
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn validate_completed_parts(
    parts: &[crate::proto::MultipartUploadPart],
) -> Result<(), tonic::Status> {
    if parts.is_empty() {
        return Err(setup_data_invalid_field(
            "parts",
            "must list every uploaded part (part_number + etag)",
            "parts is required",
        ));
    }
    if parts.len() > MULTIPART_MAX_PARTS as usize {
        return Err(setup_data_invalid_field(
            "parts",
            "must not exceed 10000 parts",
            "too many parts",
        ));
    }
    let mut previous = 0i32;
    for part in parts {
        if part.part_number < 1 || part.part_number > MULTIPART_MAX_PARTS {
            return Err(setup_data_invalid_field(
                "parts.part_number",
                "must be between 1 and 10000",
                format!("part_number {} is out of range", part.part_number),
            ));
        }
        if part.part_number <= previous {
            return Err(setup_data_invalid_field(
                "parts.part_number",
                "parts must be in strictly ascending part_number order",
                format!(
                    "part_number {} is not greater than the preceding {previous}",
                    part.part_number
                ),
            ));
        }
        if part.etag.trim().is_empty() {
            return Err(setup_data_invalid_field(
                "parts.etag",
                "must be the ETag the object store returned for the part upload",
                format!("part {} has no etag", part.part_number),
            ));
        }
        previous = part.part_number;
    }
    Ok(())
}

/// Byte total of the parts being completed, from the store's own part listing
/// (`uploaded`: part number → (size, etag)). A listed part the store does not
/// have, or whose ETag differs, is refused (FailedPrecondition) — the client
/// must re-upload it, completion cannot paper over it.
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn multipart_completed_size(
    parts: &[crate::proto::MultipartUploadPart],
    uploaded: &std::collections::HashMap<i32, (i64, String)>,
) -> Result<i64, tonic::Status> {
    let normalize = |etag: &str| etag.trim().trim_matches('"').to_ascii_lowercase();
    let mut total = 0i64;
    for part in parts {
        let Some((size, etag)) = uploaded.get(&part.part_number) else {
            return Err(crate::runtime::executor_utils::failed_precondition_fields(
                format!("part {} has not been uploaded", part.part_number),
                [(
                    "parts.part_number",
                    "every listed part must have been uploaded",
                )],
            ));
        };
        if normalize(etag) != normalize(&part.etag) {
            return Err(crate::runtime::executor_utils::failed_precondition_fields(
                format!(
                    "part {} etag does not match the uploaded part",
                    part.part_number
                ),
                [(
                    "parts.etag",
                    "must match the ETag the store returned for the part",
                )],
            ));
        }
        total = total.saturating_add((*size).max(0));
    }
    Ok(total)
}

/// The assembled object must fit the per-object ceiling (`UDB_MAX_OBJECT_BYTES`).
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn multipart_total_within_limit(total: i64, max_bytes: u64) -> bool {
    total >= 0 && (total as u64) <= max_bytes
}

/// Every part the store holds for an upload (ListParts, paginated).
#[cfg(feature = "s3")]
async fn list_multipart_parts(
    s3: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<std::collections::HashMap<i32, (i64, String)>, tonic::Status> {
    let mut parts = std::collections::HashMap::new();
    let mut marker: Option<String> = None;
    loop {
        let mut call = s3.list_parts().bucket(bucket).key(key).upload_id(upload_id);
        if let Some(marker) = marker.as_deref() {
            call = call.part_number_marker(marker);
        }
        let page = call.send().await.map_err(|err| {
            crate::runtime::executors::s3::s3_sdk_status("multipart list parts", err)
        })?;
        for part in page.parts() {
            if let Some(number) = part.part_number() {
                parts.insert(
                    number,
                    (
                        part.size().unwrap_or(0),
                        part.e_tag().unwrap_or_default().to_string(),
                    ),
                );
            }
        }
        let next = page
            .next_part_number_marker()
            .filter(|m| !m.trim().is_empty())
            .map(str::to_string);
        if !page.is_truncated().unwrap_or(false) || next.is_none() || next == marker {
            break;
        }
        marker = next;
    }
    Ok(parts)
}

/// The manifest-declared backend for an object bucket (lowercased); `""` when
/// the bucket has no object-store declaration (the S3/MinIO default).
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn manifest_object_backend(manifest: &CatalogManifest, bucket: &str) -> String {
    manifest
        .stores
        .iter()
        .find(|store| {
            matches!(store.store_kind.as_str(), "object" | "blob" | "storage")
                && store.resource_name == bucket
        })
        .map(|store| store.backend.trim().to_ascii_lowercase())
        .unwrap_or_default()
}

/// Object backends the presign / HEAD / multipart paths are NOT wired for. Those
/// paths sign and probe with the S3 client only; Azure Blob (SAS) and GCS
/// (signed URL / metadata GET) have no implementation here yet.
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn non_s3_object_backend(target: &str) -> Option<&'static str> {
    match target.trim().to_ascii_lowercase().as_str() {
        "azureblob" | "azure" | "azure_blob" => Some("azureblob"),
        "gcs" | "google_cloud_storage" => Some("gcs"),
        _ => None,
    }
}

/// Explicit capability refusal (FailedPrecondition, kind CAPABILITY) for an
/// S3-only object operation aimed at Azure Blob / GCS, instead of misreading the
/// backend name as an S3 instance name and failing with an unrelated error.
/// PutObject / GetObject / DeleteObject do support those backends.
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
fn ensure_s3_compatible_object_target(
    target: &str,
    operation: &'static str,
) -> Result<(), tonic::Status> {
    match non_s3_object_backend(target) {
        None => Ok(()),
        Some(backend) => Err(setup_data_capability_status(
            backend,
            operation,
            "s3_compatible_object_store",
            format!(
                "{operation} is not wired for the {backend} object backend (S3/MinIO only); \
                 use the streaming PutObject/GetObject RPCs for {backend}"
            ),
        )),
    }
}

#[cfg(test)]
mod multipart_and_object_capability_tests {
    use super::*;

    fn part(part_number: i32, etag: &str) -> crate::proto::MultipartUploadPart {
        crate::proto::MultipartUploadPart {
            part_number,
            etag: etag.to_string(),
        }
    }

    #[test]
    fn completed_parts_must_be_ascending_tagged_and_bounded() {
        assert!(validate_completed_parts(&[part(1, "a"), part(2, "b")]).is_ok());
        assert!(validate_completed_parts(&[]).is_err(), "empty list");
        assert!(validate_completed_parts(&[part(2, "a"), part(1, "b")]).is_err());
        assert!(validate_completed_parts(&[part(1, "a"), part(1, "b")]).is_err());
        assert!(validate_completed_parts(&[part(0, "a")]).is_err());
        assert!(validate_completed_parts(&[part(10_001, "a")]).is_err());
        assert!(
            validate_completed_parts(&[part(1, "  ")]).is_err(),
            "etag required"
        );
        let err = validate_completed_parts(&[part(3, "a"), part(2, "b")]).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(validate_multipart_upload_id(" ").is_err());
        assert!(validate_multipart_upload_id("abc").is_ok());
    }

    #[test]
    fn completed_size_sums_store_sizes_and_checks_presence_and_etag() {
        let mut uploaded = std::collections::HashMap::new();
        uploaded.insert(1, (5_242_880i64, "\"AbC\"".to_string()));
        uploaded.insert(2, (100i64, "def".to_string()));
        // ETags compare quote/case-insensitively; sizes come from the store.
        let total = multipart_completed_size(&[part(1, "abc"), part(2, "\"DEF\"")], &uploaded)
            .expect("listed parts complete");
        assert_eq!(total, 5_242_980);
        // Completing a subset charges only that subset.
        assert_eq!(
            multipart_completed_size(&[part(2, "def")], &uploaded).unwrap(),
            100
        );
        let missing = multipart_completed_size(&[part(3, "x")], &uploaded).unwrap_err();
        assert_eq!(missing.code(), tonic::Code::FailedPrecondition);
        let wrong = multipart_completed_size(&[part(1, "zzz")], &uploaded).unwrap_err();
        assert_eq!(wrong.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn multipart_total_respects_the_object_ceiling() {
        assert!(multipart_total_within_limit(100, 100));
        assert!(!multipart_total_within_limit(101, 100));
        assert!(!multipart_total_within_limit(-1, 100));
    }

    #[test]
    fn s3_only_object_paths_refuse_azure_and_gcs_explicitly() {
        for target in ["", "minio", "s3", "minio-primary"] {
            assert!(
                ensure_s3_compatible_object_target(target, "presign").is_ok(),
                "{target} is S3-compatible"
            );
        }
        for (target, backend) in [
            ("azureblob", "azureblob"),
            ("GCS", "gcs"),
            ("azure", "azureblob"),
        ] {
            let err = ensure_s3_compatible_object_target(target, "presign")
                .expect_err("non-S3 backend must be refused explicitly");
            assert_eq!(err.code(), tonic::Code::FailedPrecondition);
            assert!(err.message().contains(backend), "{}", err.message());
            assert!(err.message().contains("S3/MinIO only"));
        }
        assert!(multipart_too_many_parts_status().code() == tonic::Code::InvalidArgument);
    }
}

// ── #5 (opaque row revision / ETag) + gate 25 (lock fencing) shared helpers ────

/// Optional per-mutation guards threaded from the request into the unary
/// Update/Delete paths (Upsert reads them straight off its request). All-default
/// (every field empty/zero) preserves the prior behaviour exactly.
#[derive(Debug, Default, Clone)]
pub(crate) struct MutationGuards {
    /// #5: opaque revision the addressed row must currently hold. Empty = not
    /// asserted (no revision precondition).
    pub(crate) expected_revision: String,
    /// gate 25: advisory-lock name to fence against. Empty = no fencing.
    pub(crate) lock_name: String,
    /// gate 25: the caller's monotonic fencing token for `lock_name`.
    pub(crate) fencing_token: i64,
    /// Exact number of rows the write must change; 0 = not checked.
    pub(crate) require_affected: u32,
    /// Write nothing when the row already holds every value sent (update only).
    pub(crate) skip_unchanged: bool,
}

/// What [`DataBrokerRuntime::finish_unchanged_write`] answers with.
struct UnchangedWrite<'a> {
    /// The current row, unmasked.
    row: JsonValue,
    /// The record or filter that names the row in the answer.
    identity: JsonValue,
    identity_fields: &'a [String],
    key_columns: Vec<String>,
    key_values: Vec<JsonValue>,
    return_record: bool,
    dedup: Option<IdempotencyPersistContext>,
}

/// Whether `row` already holds every value of `wanted` that a write would set.
fn row_already_holds(table: &ManifestTable, row: &JsonValue, wanted: &JsonValue) -> bool {
    let (Some(row), Some(wanted)) = (row.as_object(), wanted.as_object()) else {
        return false;
    };
    let tombstone = table.soft_delete_column.trim().to_ascii_lowercase();
    if table.soft_delete
        && !wanted.contains_key(&tombstone)
        && row.get(&tombstone).is_none_or(|value| !value.is_null())
    {
        return false;
    }
    wanted.iter().all(|(column, want)| {
        if crate::planning::broker::is_server_owned_column(table, column)
            || crate::planning::broker::is_update_excluded_column(table, column)
        {
            return true;
        }
        // A column the read did not return cannot be called equal.
        row.get(column).is_some_and(|have| {
            typed_values_match(have, want, cas_column_sql_type(Some(table), column, column))
        })
    })
}

/// The first condition of `filter` that is neither part of the key nor the
/// caller's own tenant or project.
fn filter_column_beyond_key(
    table: &ManifestTable,
    filter: &JsonValue,
    key_columns: &[String],
) -> Option<String> {
    let scope = [
        crate::generation::sql::resolve_tenant_column(table),
        crate::generation::sql::resolve_project_column(table),
    ];
    filter
        .as_object()?
        .keys()
        .find(|name| {
            !key_columns.contains(name)
                && !scope
                    .iter()
                    .flatten()
                    .any(|column| *column == name.as_str())
        })
        .cloned()
}

/// Whether a read must be served from the primary, and therefore never from
/// the read cache, whose entry may predate the caller's own last write.
fn read_must_see_primary(context: &RequestContext) -> bool {
    context.requires_primary_read()
        || matches!(
            context.routing_policy.to_ascii_lowercase().as_str(),
            "primary" | "write" | "strong"
        )
        || super::accessors::read_fence_requires_primary(context)
}

/// Refuses a write whose row count differs from a non-zero `require_affected`.
/// Called inside the write transaction BEFORE commit, so the `?` rolls the
/// whole write back: nothing is changed, projected or emitted.
pub(super) fn enforce_require_affected(
    require_affected: u32,
    affected: u64,
) -> Result<(), tonic::Status> {
    if require_affected == 0 || affected == u64::from(require_affected) {
        return Ok(());
    }
    Err(crate::runtime::error_reasons::Refusal::new(
        crate::runtime::error_reasons::NO_ROWS_AFFECTED,
        format!(
            "the write matched {affected} row(s) but require_affected is {require_affected}; nothing was changed"
        ),
    )
    .into_status())
}

/// Typed relational data-plane RPCs (Select / Upsert / Update / Delete / BulkCas
/// and BeginTx's relational mutations) execute on the PostgreSQL pool only.
///
/// A caller that targets another SQL engine (`x-udb-target-backend: mysql`,
/// `sqlite`, `mssql`, …) used to be served from the Postgres pool anyway — the
/// planner even compiled filter syntax for the requested dialect and then ran it
/// against Postgres. Refuse explicitly with a typed capability error that names
/// the path that does serve those engines (GenericDispatch over the neutral IR).
///
/// The decision is made on the EFFECTIVE backend, not the raw header string:
/// a `backend:instance` / `backend.instance` selector is split first (a bare
/// `mysql:reporting` used to fall through `from_store_kind` to the Postgres
/// default and be admitted), and a bare `x-udb-target-instance` with no backend
/// resolves through the registered instances — an instance that exists only on
/// a non-Postgres backend is that backend, not Postgres. An empty target, a
/// Postgres target, or an unrecognised hint resolves to the Postgres default
/// exactly as the planner does.
pub(crate) fn typed_relational_backend_guard(
    context: &RequestContext,
    instances: &[RuntimeBackendInstance],
    operation: &'static str,
) -> Result<(), tonic::Status> {
    let Some(effective) = effective_typed_relational_backend(context, instances) else {
        return Ok(());
    };
    Err(crate::runtime::executor_utils::capability_status(
        &effective,
        operation,
        "typed_relational_data_plane",
        format!(
            "typed {operation} executes on PostgreSQL only; the request resolves to backend '{effective}', which is served through GenericDispatch (neutral IR), not the typed data-plane RPCs"
        ),
    ))
}

/// The non-Postgres backend a typed relational request would actually target,
/// or `None` when it resolves to PostgreSQL (the only engine the typed RPCs
/// serve). See [`typed_relational_backend_guard`].
fn effective_typed_relational_backend(
    context: &RequestContext,
    instances: &[RuntimeBackendInstance],
) -> Option<String> {
    let (backend_raw, selector_instance) = split_backend_selector(context.target_backend.trim());
    if !backend_raw.is_empty() {
        return match crate::backend::BackendKind::from_store_kind("sql", backend_raw) {
            Some(crate::backend::BackendKind::Postgres) | None => None,
            Some(other) => Some(other.as_str().to_string()),
        };
    }
    // No backend named: a bare instance name decides. Postgres wins any name
    // shared across backends, the conventional default names (`primary` /
    // `default`, which every backend uses for its own default instance) never
    // identify another engine, and an unregistered name stays on the Postgres
    // path, whose pool resolver reports it.
    let instance = selector_instance
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| context.target_instance.trim());
    if instance.is_empty() || matches!(instance, "primary" | "default") {
        return None;
    }
    let mut named = instances
        .iter()
        .filter(|candidate| candidate.name == instance);
    let first = named.next()?;
    if first.backend == "postgres" || named.any(|candidate| candidate.backend == "postgres") {
        return None;
    }
    Some(first.backend.clone())
}

#[cfg(test)]
mod typed_relational_backend_guard_tests {
    use super::typed_relational_backend_guard;
    use crate::RequestContext;
    use crate::runtime::core::RuntimeBackendInstance;

    fn ctx(target: &str) -> RequestContext {
        RequestContext {
            target_backend: target.to_string(),
            ..RequestContext::default()
        }
    }

    fn instance(name: &str, backend: &str) -> RuntimeBackendInstance {
        RuntimeBackendInstance {
            name: name.to_string(),
            backend: backend.to_string(),
            role: "read_write".to_string(),
            enabled: true,
            configured: true,
            connected: true,
            read_weight: 1,
            write_weight: 1,
            dsn_env: None,
            labels: Default::default(),
            capabilities: Vec::new(),
            healthy: true,
            circuit_open: false,
        }
    }

    #[test]
    fn postgres_or_unset_target_is_admitted() {
        for target in [
            "",
            "postgres",
            "PostgreSQL",
            "unknown-hint",
            "postgres:primary",
        ] {
            assert!(
                typed_relational_backend_guard(&ctx(target), &[], "select").is_ok(),
                "{target}"
            );
        }
    }

    #[test]
    fn other_sql_engines_are_refused_with_a_capability_error() {
        for target in [
            "mysql",
            "sqlite",
            "mssql",
            "mysql:reporting",
            "sqlite.local",
        ] {
            let status = typed_relational_backend_guard(&ctx(target), &[], "upsert")
                .expect_err("non-Postgres typed RPC must be refused");
            assert_eq!(status.code(), tonic::Code::FailedPrecondition);
            assert!(status.message().contains("GenericDispatch"), "{status:?}");
        }
    }

    #[test]
    fn a_bare_instance_resolves_through_the_registry() {
        let instances = [
            instance("primary", "postgres"),
            instance("primary", "mysql"),
            instance("reporting", "mysql"),
        ];
        let by_instance = |name: &str| RequestContext {
            target_instance: name.to_string(),
            ..RequestContext::default()
        };
        // A name only a MySQL instance carries is MySQL, not Postgres.
        let status =
            typed_relational_backend_guard(&by_instance("reporting"), &instances, "select")
                .expect_err("an instance that exists only on MySQL must be refused");
        assert!(status.message().contains("'mysql'"), "{status:?}");
        // A name shared with a Postgres instance stays on Postgres.
        assert!(
            typed_relational_backend_guard(&by_instance("primary"), &instances, "select").is_ok()
        );
        // An unregistered name stays on the Postgres path.
        assert!(typed_relational_backend_guard(&by_instance("nope"), &instances, "select").is_ok());
    }
}

/// Refusal for an upsert whose conflict branch was blocked by the tenant/project
/// scope guard.
///
/// Both upsert emitters guard `ON CONFLICT … DO UPDATE` with the conflicting
/// row's tenant/project, and always emit a DO UPDATE (never DO NOTHING) when a
/// guard applies. An unguarded DO UPDATE affects exactly one row per record, so
/// a DO UPDATE statement that affected 0 rows can only mean the conflict target
/// belongs to another tenant or project. Returns `None` for every other outcome
/// (an insert, a same-scope update, or a DO NOTHING no-op).
pub(crate) fn upsert_scope_guard_refusal(
    executed_sql: &str,
    affected_rows: i64,
) -> Option<tonic::Status> {
    if affected_rows != 0 || !executed_sql.contains(" DO UPDATE SET ") {
        return None;
    }
    Some(crate::runtime::executor_utils::failed_precondition_fields(
        "upsert refused: the conflicting row is not in the caller's tenant/project scope; \
         nothing was written",
        [(
            "record".to_string(),
            "the conflict key identifies a row outside the request scope".to_string(),
        )],
    ))
}

/// The locked single-row lookup shared by compare-and-swap reads (upsert /
/// conditional update/delete CAS, BulkCas): `key_columns = key_values`, ANDed
/// with the verified caller tenant/project when the table declares those
/// columns, `FOR UPDATE`. Returns `(sql, bind_columns, bind_values)`.
///
/// Postgres RLS is not the boundary here (owner connection, no FORCE), so
/// without the scope predicate a caller naming another tenant's key could
/// lock that row and learn whether it exists and whether `expected` matches.
///
/// The verified scope is bound even when the key itself names the tenant or
/// project column (a tenant-in-PK table): the caller-supplied key value stays
/// one predicate and the verified value is ANDed as another, so a key naming a
/// foreign tenant matches nothing and reads exactly like an absent row. The
/// caller's value is never trusted as the scope.
fn scoped_locked_row_lookup(
    table: &ManifestTable,
    key_columns: &[String],
    key_values: &[JsonValue],
    context: &RequestContext,
) -> (String, Vec<String>, Vec<JsonValue>) {
    let mut bind_columns = key_columns.to_vec();
    let mut bind_row_values = key_values.to_vec();
    for (column, value) in [
        (
            crate::generation::sql::resolve_tenant_column(table),
            context.tenant_id.trim(),
        ),
        (
            crate::generation::sql::resolve_project_column(table),
            context.project_id.trim(),
        ),
    ] {
        if let Some(column) = column
            && !value.is_empty()
        {
            bind_columns.push(column.to_string());
            bind_row_values.push(JsonValue::String(value.to_string()));
        }
    }
    let predicate = bind_columns
        .iter()
        .enumerate()
        .map(|(idx, column)| format!("\"{column}\" = ${}", idx + 1))
        .collect::<Vec<_>>()
        .join(" AND ");
    let sql = format!(
        "SELECT * FROM \"{schema}\".\"{table}\" WHERE {predicate} FOR UPDATE",
        schema = table.schema,
        table = table.table,
    );
    (sql, bind_columns, bind_row_values)
}

#[cfg(test)]
mod skip_unchanged_tests {
    use super::{filter_column_beyond_key, row_already_holds};
    use crate::generation::{ManifestColumn, ManifestTable};
    use serde_json::json;

    fn table() -> ManifestTable {
        let column = |name: &str, sql_type: &str| ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            sql_type: sql_type.to_string(),
            is_primary: name == "id",
            is_tenant_column: name == "tenant_id",
            ..ManifestColumn::default()
        };
        ManifestTable {
            primary_key: vec!["id".to_string()],
            columns: vec![
                column("id", "TEXT"),
                column("tenant_id", "TEXT"),
                column("price", "NUMERIC(10,2)"),
                column("seen_at", "TIMESTAMPTZ"),
                column("deleted_at", "TIMESTAMPTZ"),
            ],
            soft_delete: true,
            soft_delete_column: "deleted_at".to_string(),
            ..ManifestTable::default()
        }
    }

    #[test]
    fn values_compare_by_column_type_and_unknown_is_never_equal() {
        let row = json!({
            "id": "w1", "price": 10.5, "seen_at": "2027-01-01T00:00:00+00:00", "deleted_at": null,
        });
        for same in [
            json!({"id": "w1"}),
            json!({"price": "10.50"}),
            json!({"seen_at": "2027-01-01T00:00:00Z"}),
        ] {
            assert!(row_already_holds(&table(), &row, &same), "{same}");
        }
        for differs in [
            json!({"price": 11}),
            json!({"price": null}),
            json!({"not_read": "x"}),
            json!("not a record"),
        ] {
            assert!(!row_already_holds(&table(), &row, &differs), "{differs}");
        }
    }

    #[test]
    fn a_deleted_row_or_one_without_its_marker_is_not_the_same() {
        let wanted = json!({"id": "w1"});
        for row in [
            json!({"id": "w1", "deleted_at": "2027-01-01T00:00:00Z"}),
            json!({"id": "w1"}),
        ] {
            assert!(!row_already_holds(&table(), &row, &wanted), "{row}");
        }
    }

    #[test]
    fn a_condition_beside_the_key_is_named() {
        let key = ["id".to_string()];
        let beyond = |filter| filter_column_beyond_key(&table(), &filter, &key);
        assert_eq!(beyond(json!({"id": "w1", "tenant_id": "t"})), None);
        assert_eq!(
            beyond(json!({"id": "w1", "price": 1})).as_deref(),
            Some("price")
        );
    }
}

#[cfg(test)]
mod scoped_locked_row_lookup_tests {
    use super::scoped_locked_row_lookup;
    use crate::RequestContext;
    use crate::generation::{ManifestColumn, ManifestTable};
    use serde_json::json;

    fn table() -> ManifestTable {
        let column = |name: &str| ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            sql_type: "TEXT".to_string(),
            is_primary: name == "id",
            is_tenant_column: name == "tenant_id",
            is_project_column: name == "project_id",
            ..ManifestColumn::default()
        };
        ManifestTable {
            message_name: "acme.test.v1.Widget".to_string(),
            schema: "public".to_string(),
            table: "widgets".to_string(),
            primary_key: vec!["id".to_string()],
            columns: vec![column("id"), column("tenant_id"), column("project_id")],
            ..ManifestTable::default()
        }
    }

    #[test]
    fn lookup_is_scoped_to_the_verified_tenant_and_project() {
        let context = RequestContext {
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            ..RequestContext::default()
        };
        let (sql, columns, values) =
            scoped_locked_row_lookup(&table(), &["id".to_string()], &[json!("w1")], &context);
        assert_eq!(
            sql,
            "SELECT * FROM \"public\".\"widgets\" WHERE \"id\" = $1 AND \"tenant_id\" = $2 \
             AND \"project_id\" = $3 FOR UPDATE"
        );
        assert_eq!(columns, ["id", "tenant_id", "project_id"]);
        assert_eq!(values, [json!("w1"), json!("tenant-a"), json!("project-a")]);
    }

    #[test]
    fn lookup_without_a_project_context_scopes_tenant_only() {
        let context = RequestContext {
            tenant_id: "tenant-a".to_string(),
            ..RequestContext::default()
        };
        let (sql, columns, _) =
            scoped_locked_row_lookup(&table(), &["id".to_string()], &[json!("w1")], &context);
        assert!(
            sql.ends_with("WHERE \"id\" = $1 AND \"tenant_id\" = $2 FOR UPDATE"),
            "{sql}"
        );
        assert_eq!(columns, ["id", "tenant_id"]);
    }

    #[test]
    fn tenant_in_key_still_binds_the_verified_tenant() {
        // A tenant-in-PK table whose caller key names a foreign tenant: the
        // verified tenant is ANDed as its own predicate, so the lookup can
        // never match the foreign row.
        let context = RequestContext {
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            ..RequestContext::default()
        };
        let (sql, columns, values) = scoped_locked_row_lookup(
            &table(),
            &["id".to_string(), "tenant_id".to_string()],
            &[json!("w1"), json!("tenant-b")],
            &context,
        );
        assert_eq!(
            sql,
            "SELECT * FROM \"public\".\"widgets\" WHERE \"id\" = $1 AND \"tenant_id\" = $2 \
             AND \"tenant_id\" = $3 AND \"project_id\" = $4 FOR UPDATE"
        );
        assert_eq!(columns, ["id", "tenant_id", "tenant_id", "project_id"]);
        assert_eq!(
            values,
            [
                json!("w1"),
                json!("tenant-b"),
                json!("tenant-a"),
                json!("project-a")
            ]
        );
    }
}

#[cfg(test)]
mod upsert_scope_guard_tests {
    use super::upsert_scope_guard_refusal;

    const GUARDED: &str = "INSERT INTO \"public\".\"widgets\" (\"id\", \"tenant_id\") \
        VALUES ($1, $2) ON CONFLICT (\"id\") DO UPDATE SET \"tenant_id\" = EXCLUDED.\"tenant_id\" \
        WHERE \"widgets\".\"tenant_id\" IS NOT DISTINCT FROM EXCLUDED.\"tenant_id\"";

    #[test]
    fn guarded_update_touching_zero_rows_is_refused() {
        let status = upsert_scope_guard_refusal(GUARDED, 0).expect("foreign-scope conflict");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(
            status
                .message()
                .contains("not in the caller's tenant/project scope")
        );
    }

    #[test]
    fn insert_or_same_scope_update_is_not_refused() {
        assert!(upsert_scope_guard_refusal(GUARDED, 1).is_none());
    }

    #[test]
    fn do_nothing_no_op_is_not_refused() {
        let sql = "INSERT INTO \"public\".\"widgets\" (\"id\") VALUES ($1) \
                   ON CONFLICT (\"id\") DO NOTHING";
        assert!(upsert_scope_guard_refusal(sql, 0).is_none());
    }
}

#[cfg(test)]
mod upsert_projection_source_row_tests {
    use super::upsert_needs_stored_row;
    use crate::generation::{ManifestColumn, ManifestTable};
    use crate::runtime::projection::ProjectionPlan;
    use serde_json::json;

    const MESSAGE: &str = "acme.v1.Concept";

    fn column(name: &str, generated: bool) -> ManifestColumn {
        ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            generated,
            ..ManifestColumn::default()
        }
    }

    fn table(primary_key: &[&str]) -> ManifestTable {
        ManifestTable {
            message_name: "Concept".to_string(),
            primary_key: primary_key.iter().map(|key| key.to_string()).collect(),
            columns: vec![
                column("id", false),
                column("state", false),
                column("note", false),
                column("search_text", true),
            ],
            ..ManifestTable::default()
        }
    }

    fn plan(message_type: &str) -> ProjectionPlan {
        ProjectionPlan {
            message_type: message_type.to_string(),
            source_schema: "public".to_string(),
            source_table: "concepts".to_string(),
            primary_key_columns: vec!["id".to_string()],
            manifest_checksum: "sha256:test".to_string(),
            targets: Vec::new(),
        }
    }

    /// The unary Upsert and a BeginTx upsert both ask this: a partial record of
    /// a projected message is projected from the row as stored, so a
    /// `projection_filter` naming a column the record leaves out can judge it.
    #[test]
    fn a_partial_record_of_a_projected_message_needs_the_stored_row() {
        let partial = json!({"id": "c-1", "note": "v2"});
        let full = json!({"id": "c-1", "state": "PUBLISHED", "note": "v2"});
        let plans = [plan(MESSAGE)];
        assert!(upsert_needs_stored_row(
            &table(&["id"]),
            &plans,
            MESSAGE,
            &partial
        ));
        // A generated column is never in the record; its absence is not partial.
        assert!(!upsert_needs_stored_row(
            &table(&["id"]),
            &plans,
            MESSAGE,
            &full
        ));
        // No projection of this message: nothing to project.
        let other = [plan("acme.v1.Other")];
        assert!(!upsert_needs_stored_row(
            &table(&["id"]),
            &other,
            MESSAGE,
            &partial
        ));
        // No primary key to read the row back by.
        assert!(!upsert_needs_stored_row(
            &table(&[]),
            &plans,
            MESSAGE,
            &partial
        ));
    }
}

/// Canonical, type-stable token for a single primary-key value used to build a
/// revision-map key. Integer-valued numbers collapse to `i:<n>` regardless of
/// whether the value arrived as an INTEGER column (`8`) or as a
/// `google.protobuf.Struct` f64 (`8.0`), so the bump-side key (built from the
/// written record) and the read-side key (built from the returned row) never
/// diverge on the int-vs-float trap — the same trap `json_values_match` guards.
fn pk_value_token(value: &JsonValue) -> String {
    match value {
        JsonValue::Number(n) => {
            let f = n.as_f64().unwrap_or(f64::NAN);
            if f.is_finite() && f.fract() == 0.0 && f.abs() < 9.0e15 {
                format!("i:{}", f as i64)
            } else {
                format!("f:{n}")
            }
        }
        JsonValue::String(s) => format!("s:{s}"),
        JsonValue::Bool(b) => format!("b:{b}"),
        JsonValue::Null => "z:".to_string(),
        other => format!("j:{}", canonical_json_string(other)),
    }
}

/// Canonical primary-key-tuple string (NUL-separated so field boundaries cannot
/// shift-collide), used both as the diagnostic `row_key` and as the key material.
fn pk_tuple_canonical(pk_values: &[JsonValue]) -> String {
    pk_values
        .iter()
        .map(pk_value_token)
        .collect::<Vec<_>>()
        .join("\u{0}")
}

/// Salted, tenant+project+message-type-scoped revision key — NEVER the bare PK,
/// so a lookup can only ever match rows the caller is already scoped to, and two
/// tenants sharing a PK value cannot collide. Mirrors `idempotency_dedup_key`.
fn row_revision_key(
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
    pk_canonical: &str,
) -> String {
    crate::runtime::executor_utils::checksum_str(&format!(
        "{tenant_id}\0{project_id}\0{message_type}\0{pk_canonical}"
    ))
}

/// A primary-key tuple as one `text` value. PostgreSQL rejects 0x00 in `text`/`varchar` while DECODING the bind parameter — before any
/// constraint runs — so the NUL separators `pk_tuple_canonical` uses for a
/// COMPOSITE key would abort the write with "invalid byte sequence for encoding
/// UTF8: 0x00" and the fail-closed guard would refuse EVERY multi-column-key
/// mutation. Render each NUL as U+001F UNIT SEPARATOR: legal in `text`, still
/// human-readable, and part boundaries are preserved so distinct composite keys
/// stay distinct. Safe because the sole unique key is the hashed `revision_key`
/// (which keeps the ORIGINAL NUL-joined canonical); `row_key` carries no
/// uniqueness or index, so a different rendering never collides a real row.
fn row_key_text(pk_canonical: &str) -> String {
    pk_canonical.replace('\u{0}', "\u{1f}")
}

/// The row an upsert's projection tasks carry, when it is not the record as
/// written: `Some(row as stored)` for a partial record (one that leaves out a
/// non-generated column) of a projected message whose primary key it names,
/// read back in the write's own transaction; `None` when the record is the
/// row. A partial upsert keeps the row's other columns, so a task built from
/// the record alone would project a row without them, and a
/// `projection_filter` naming one of them could not judge it. The unary Upsert
/// and a BeginTx upsert/insert both go through here, so the two paths project
/// the same row.
pub(crate) async fn upsert_projection_source_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table: &crate::generation::ManifestTable,
    projection_plans: &[crate::runtime::projection::ProjectionPlan],
    message_type: &str,
    encrypted_record: &JsonValue,
) -> Result<Option<JsonValue>, tonic::Status> {
    if !upsert_needs_stored_row(table, projection_plans, message_type, encrypted_record) {
        return Ok(None);
    }
    let key = record_values(encrypted_record, &table.primary_key)?;
    if key.iter().any(JsonValue::is_null) {
        return Ok(None);
    }
    let predicates = table
        .primary_key
        .iter()
        .enumerate()
        .map(|(index, column)| {
            format!(
                "{} = ${}",
                crate::runtime::executor_utils::qi_runtime(column),
                index + 1
            )
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    let sql = format!(
        "SELECT * FROM {}.{} WHERE {predicates}",
        crate::runtime::executor_utils::qi_runtime(&table.schema),
        crate::runtime::executor_utils::qi_runtime(&table.table),
    );
    let mut read = sqlx::query(&sql);
    for (column, value) in table.primary_key.iter().zip(&key) {
        let declared = table
            .columns
            .iter()
            .find(|candidate| candidate.column_name == *column);
        read = bind_one(read, declared, value)?;
    }
    let rows = read.fetch_all(&mut **tx).await.map_err(|err| {
        crate::runtime::executor_utils::sqlx_error_to_status("upsert_projection_row", &err)
    })?;
    Ok(stored_row_values(&rows)?.into_iter().next())
}

/// Whether an upsert's projection tasks need the row as stored rather than the
/// record as written (see [`upsert_projection_source_row`]): the message is
/// projected, the record leaves out a non-generated column, and the table has
/// a primary key to read the row back by.
pub(crate) fn upsert_needs_stored_row(
    table: &crate::generation::ManifestTable,
    projection_plans: &[crate::runtime::projection::ProjectionPlan],
    message_type: &str,
    encrypted_record: &JsonValue,
) -> bool {
    let projects_this_message = projection_plans.iter().any(|plan| {
        crate::runtime::projection::message_type_matches(&plan.message_type, message_type)
    });
    let record_is_partial = table.columns.iter().any(|column| {
        !column.generated && encrypted_record.get(column.column_name.as_str()).is_none()
    });
    projects_this_message && record_is_partial && !table.primary_key.is_empty()
}

/// D1: RETURNING rows rendered EXACTLY as PostgreSQL holds them — column-keyed,
/// encrypted columns left as their stored ciphertext (never decrypted, so never
/// re-encrypted with a fresh nonce). Projection tasks built from these carry the
/// same bytes as the source row and as a replay, which reads the row back.
fn stored_row_values(rows: &[PgRow]) -> Result<Vec<JsonValue>, tonic::Status> {
    rows.iter()
        .map(|row| {
            let columns = row.columns();
            let mut json_row = serde_json::Map::with_capacity(columns.len());
            for (idx, column) in columns.iter().enumerate() {
                json_row.insert(
                    column.name().to_string(),
                    row_value_to_json(row, idx, column.type_info().name())?,
                );
            }
            Ok(JsonValue::Object(json_row))
        })
        .collect()
}

/// #5: bump (or create at 1) the opaque revision of ONE row IN THE CALLER'S write
/// tx, returning the NEW revision. Monotonic (`revision = revision + 1` on
/// conflict), so an opaque token is ABA-safe (never reused or decreased). A SQL
/// failure is surfaced as a retryable, fail-closed error — the mutation cannot
/// commit without the bump, mirroring the idempotency claim's same-tx atomicity.
async fn bump_row_revision_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    config: &crate::runtime::system::SystemCatalogConfig,
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
    pk_values: &[JsonValue],
) -> Result<i64, tonic::Status> {
    let pk_canonical = pk_tuple_canonical(pk_values);
    let revision_key = row_revision_key(tenant_id, project_id, message_type, &pk_canonical);
    let rel = config.row_revisions_relation();
    let sql = format!(
        "INSERT INTO {rel} AS rev \
             (revision_key, tenant_id, project_id, message_type, revision, updated_at) \
         VALUES ($1, $2, $3, $4, 1, NOW()) \
         ON CONFLICT (revision_key) \
         DO UPDATE SET revision = rev.revision + 1, row_key = '', updated_at = NOW() \
         RETURNING revision"
    );
    let revision: i64 = sqlx::query_scalar(&sql)
        .bind(&revision_key)
        .bind(tenant_id)
        .bind(project_id)
        .bind(message_type)
        .fetch_one(&mut **tx)
        .await
        .map_err(|err| row_revision_store_status("row_revision_bump", &err))?;
    Ok(revision)
}

/// Blank the key values an earlier version stored beside a tenant's revisions.
/// They may name a person, and nothing reads them: a revision is found by the
/// hash in `revision_key`, so every counter stays valid. The counters themselves
/// must stay, or an old revision token could match a row created again.
pub(crate) async fn clear_revision_row_keys(
    pool: &sqlx::PgPool,
    tenant_id: &str,
) -> Result<u64, tonic::Status> {
    let rel = crate::runtime::system::SystemCatalogConfig::current().row_revisions_relation();
    let failed = |err: sqlx::Error| row_revision_store_status("row_revision_clear_keys", &err);
    let provisioned: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(&rel)
        .fetch_one(pool)
        .await
        .map_err(failed)?;
    if !provisioned {
        return Ok(0);
    }
    sqlx::query(&format!(
        "UPDATE {rel} SET row_key = '' WHERE tenant_id = $1 AND row_key <> ''"
    ))
    .bind(tenant_id.trim())
    .execute(pool)
    .await
    .map(|done| done.rows_affected())
    .map_err(failed)
}

/// #5: assert a caller's `expected_revision` against the CURRENT opaque revision
/// of the primary-key-identified row, locking the revision row `FOR UPDATE` in the
/// caller's write tx so concurrent CAS writers serialize on it (ABA-safe: the
/// revision only increases, and the loser reads the bumped value and fails). A
/// missing revision entry OR any mismatch is a NON-DISCLOSING `FAILED_PRECONDITION`
/// (it never reveals a foreign row's existence or value).
async fn enforce_expected_revision_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    config: &crate::runtime::system::SystemCatalogConfig,
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
    pk_values: &[JsonValue],
    expected_revision: &str,
) -> Result<(), tonic::Status> {
    let expected: i64 = expected_revision.trim().parse().map_err(|_| {
        setup_data_invalid_field(
            "expected_revision",
            "must be an opaque revision token previously returned by the broker",
            "expected_revision is not a valid revision token",
        )
    })?;
    let pk_canonical = pk_tuple_canonical(pk_values);
    let revision_key = row_revision_key(tenant_id, project_id, message_type, &pk_canonical);
    let rel = config.row_revisions_relation();
    let sql = format!("SELECT revision FROM {rel} WHERE revision_key = $1 FOR UPDATE");
    let current: Option<i64> = sqlx::query_scalar(&sql)
        .bind(&revision_key)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|err| row_revision_store_status("row_revision_cas_read", &err))?;
    match current {
        Some(revision) if revision == expected => Ok(()),
        _ => Err(row_revision_precondition_failed_status()),
    }
}

/// NON-DISCLOSING typed refusal for an `expected_revision` mismatch (#5). Names
/// only the contract violation; never leaks the current revision or row.
fn row_revision_precondition_failed_status() -> tonic::Status {
    crate::runtime::error_reasons::annotate(
        crate::runtime::executor_utils::failed_precondition_fields(
            "revision precondition failed: the row's current revision differs from expected_revision, or the row is not revision-tracked",
            [(
                "expected_revision".to_string(),
                "the current revision differs from the expected revision".to_string(),
            )],
        ),
        crate::runtime::error_reasons::REVISION_CONFLICT,
        None,
        None,
    )
}

/// Fail-closed, retryable status for a revision-store SQL failure. The keyed
/// mutation is refused (never silently skipped) so read-your-writes and CAS
/// callers can retry the SAME request while the tx is dropped fail-closed.
/// C3: the durable vector-route table is unreachable. Retryable: the caller's
/// EnsureResource / vector call can be replayed once the system store is back.
fn vector_route_store_status(operation: &'static str, err: &sqlx::Error) -> tonic::Status {
    tracing::error!(
        error = %err,
        operation,
        "vector resource route store operation failed"
    );
    crate::runtime::executor_utils::retryable_status(
        "postgres",
        operation,
        250,
        "vector resource route store unavailable",
    )
}

fn row_revision_store_status(operation: &'static str, err: &sqlx::Error) -> tonic::Status {
    tracing::error!(
        error = %err,
        operation,
        "row revision store operation failed; mutation refused fail-closed"
    );
    crate::runtime::executor_utils::retryable_status(
        "postgres",
        operation,
        250,
        "row revision store unavailable (fail-closed)",
    )
}

/// gate 25: no durable lock row exists for a caller that asked to be fenced.
/// Fail-closed — a caller presenting a fencing token for a lock that is not held
/// must not be allowed to write (the lease it believes it holds is gone).
fn fencing_lock_absent_status(lock_name: &str) -> tonic::Status {
    crate::runtime::executor_utils::failed_precondition_fields(
        "lock fencing failed: no active lock by that name to fence against",
        [(
            "lock_name".to_string(),
            format!("no durable lock row exists for '{lock_name}' in this tenant"),
        )],
    )
}

/// gate 25: the lock's lease has lapsed or been released — the writer outlived
/// its lease and is fenced off fail-closed.
fn fencing_lease_lost_status(lock_name: &str) -> tonic::Status {
    crate::runtime::executor_utils::failed_precondition_fields(
        "lock fencing failed: the lock lease has lapsed or been released (the writer outlived its lease)",
        [(
            "fencing_token".to_string(),
            format!("the lease for '{lock_name}' is no longer HELD"),
        )],
    )
}

// ── gate 23 (bounded bulk compare-and-swap) helpers ─────────────────────────────

/// Server ceiling on a single bulk-CAS batch — bounds the write tx and the
/// per-request memory. A caller's explicit `max_rows` is clamped INTO this.
const BULK_CAS_MAX_ROWS: usize = 1000;

/// Clamp the caller's explicit row ceiling into `[1, BULK_CAS_MAX_ROWS]`; a
/// non-positive request means "use the server maximum".
fn bulk_cas_effective_ceiling(requested: i32) -> usize {
    if requested <= 0 {
        BULK_CAS_MAX_ROWS
    } else {
        (requested as usize).min(BULK_CAS_MAX_ROWS)
    }
}

/// Canonical authoritative-input hash for a bulk-CAS batch (message type + every
/// item's filter/changes/increments/preconditions), so a keyed retry with the
/// SAME batch replays, and a key reused with a DIFFERENT batch is a conflict.
fn idempotency_request_hash_bulk_cas(
    message_type: &str,
    items: &[crate::proto::BulkCasItem],
) -> String {
    let authoritative = serde_json::json!({
        "message_type": message_type,
        "items": items
            .iter()
            .map(|item| {
                serde_json::json!({
                    "filter": item
                        .filter
                        .as_ref()
                        .map(crate::runtime::executor_utils::struct_to_json)
                        .unwrap_or(JsonValue::Null),
                    "changes": item
                        .changes
                        .as_ref()
                        .map(crate::runtime::executor_utils::struct_to_json)
                        .unwrap_or(JsonValue::Null),
                    "expected_revision": item.expected_revision,
                    "expected": idempotency_expected_json(item.expected.as_ref()),
                    "increments": item
                        .increments
                        .iter()
                        .map(|inc| serde_json::json!([inc.column, inc.delta]))
                        .collect::<Vec<_>>(),
                })
            })
            .collect::<Vec<_>>(),
    });
    idempotency_request_hash("bulk_cas", &authoritative)
}

/// gate 23: NON-erroring opaque-revision precondition check — returns whether it
/// HOLDS, locking the revision row FOR UPDATE. A parse failure IS an error (a
/// malformed token); a "row not tracked" or a mismatch returns `Ok(false)` so the
/// bulk path counts it as a conflict rather than aborting the whole batch.
async fn check_expected_revision_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    config: &crate::runtime::system::SystemCatalogConfig,
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
    pk_values: &[JsonValue],
    expected_revision: &str,
) -> Result<bool, tonic::Status> {
    let expected: i64 = expected_revision.trim().parse().map_err(|_| {
        setup_data_invalid_field(
            "expected_revision",
            "must be an opaque revision token previously returned by the broker",
            "expected_revision is not a valid revision token",
        )
    })?;
    let pk_canonical = pk_tuple_canonical(pk_values);
    let revision_key = row_revision_key(tenant_id, project_id, message_type, &pk_canonical);
    let rel = config.row_revisions_relation();
    let sql = format!("SELECT revision FROM {rel} WHERE revision_key = $1 FOR UPDATE");
    let current: Option<i64> = sqlx::query_scalar(&sql)
        .bind(&revision_key)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|err| row_revision_store_status("row_revision_cas_read", &err))?;
    Ok(current == Some(expected))
}

/// gate 23: evaluate an optional field-map compare-and-swap precondition against
/// an already-read (decrypted) row, returning whether it HOLDS. Empty precondition
/// holds trivially. Reuses the same field resolution + int/float-tolerant value
/// match (`json_values_match`) as `enforce_cas_precondition`.
fn bulk_cas_field_precondition_holds(
    row: &JsonValue,
    expected: Option<&prost_types::Struct>,
    resolver: &std::collections::HashMap<String, String>,
    table: Option<&crate::generation::ManifestTable>,
) -> bool {
    let Some(expected) = expected.filter(|expected| !expected.fields.is_empty()) else {
        return true;
    };
    let current = row.as_object();
    let expected_json = crate::runtime::executor_utils::struct_to_json(expected);
    let Some(expected_obj) = expected_json.as_object() else {
        return true;
    };
    for (field, want) in expected_obj {
        let column = crate::planning::broker::resolve_column(resolver, field);
        let have = current
            .and_then(|obj| obj.get(&column).or_else(|| obj.get(field)))
            .unwrap_or(&JsonValue::Null);
        if !typed_values_match(have, want, cas_column_sql_type(table, &column, field)) {
            return false;
        }
    }
    true
}

/// gate 23: persist the batch's counts into the dedup row (in the caller's tx) so
/// a keyed retry replays them (never re-applies). Stored in the same JSONB
/// `response_json` column the keyed unary mutations use, via the shared persist SQL.
async fn persist_bulk_cas_idempotency_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dedup_ctx: &IdempotencyPersistContext,
    matched: i32,
    changed: i32,
    conflicted: i32,
    write_receipt_json: &str,
    results: &[crate::proto::BulkCasItemResult],
) -> Result<(), tonic::Status> {
    // A replay must be the original answer, per-item outcomes included.
    let summary = serde_json::json!({
        "op": "bulk_cas",
        "matched": matched,
        "changed": changed,
        "conflicted": conflicted,
        "write_receipt_json": write_receipt_json,
        "results": results
            .iter()
            .map(|item| serde_json::json!({
                "matched": item.matched,
                "changed": item.changed,
                "conflicted": item.conflicted,
                "revision": item.revision,
            }))
            .collect::<Vec<_>>(),
    });
    let rel = dedup_ctx.config.idempotency_keys_relation();
    let sql = idempotency_response_persist_sql(&rel);
    let result = sqlx::query(&sql)
        .bind(&summary)
        .bind(&dedup_ctx.dedup_key)
        .bind(&dedup_ctx.tenant_id)
        .bind(&dedup_ctx.project_id)
        .bind(&dedup_ctx.message_type)
        .bind(dedup_ctx.operation)
        .execute(&mut **tx)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "bulk CAS idempotency persist failed",
                &err,
            )
        })?;
    idempotency_response_persist_row_count_status(result.rows_affected())?;
    Ok(())
}

/// gate 23: reconstruct a `BulkCasResponse` (counts only; per-item results are not
/// re-derived on replay) from a replayed dedup `response_json`. A legacy/empty row
/// yields a typed internal error rather than a bogus zero-count success.
fn bulk_cas_response_from_idempotency_json(
    prior: &JsonValue,
) -> Result<crate::proto::BulkCasResponse, tonic::Status> {
    let counts = ["matched", "changed", "conflicted"]
        .iter()
        .map(|field| {
            prior
                .get(field)
                .and_then(JsonValue::as_i64)
                .map(|value| value as i32)
                .ok_or_else(|| {
                    idempotency_replay_response_status(format!("missing bulk CAS count {field}"))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let write_receipt_json = prior
        .get("write_receipt_json")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    Ok(crate::proto::BulkCasResponse {
        matched: counts[0],
        changed: counts[1],
        conflicted: counts[2],
        write_receipt_json,
        results: prior
            .get("results")
            .and_then(JsonValue::as_array)
            .map(|items| {
                items
                    .iter()
                    .map(|item| crate::proto::BulkCasItemResult {
                        matched: item["matched"].as_bool().unwrap_or_default(),
                        changed: item["changed"].as_bool().unwrap_or_default(),
                        conflicted: item["conflicted"].as_bool().unwrap_or_default(),
                        revision: item["revision"].as_str().unwrap_or_default().to_string(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
    })
}

// ── KEYSTONE (lane 05): durable, fail-closed, tenant+project-scoped idempotency
// dedup for keyed data-plane mutations ─────────────────────────────────────────

/// Result of an atomic same-tx idempotency-key claim.
///
/// `fresh == true` means THIS caller inserted the row and owns the write; the
/// caller must run the data write and then persist its response summary into the
/// row before committing. `fresh == false` means the key already existed (a
/// replay): the caller MUST NOT run the write and instead returns the stored
/// `prior_response_json` with `was_duplicate = true`.
struct IdempotencyClaim {
    fresh: bool,
    prior_response_json: JsonValue,
    /// The first writer's canonical request hash (#6). `None` only for a legacy
    /// row written before the `request_hash` column existed; such rows are
    /// replayed best-effort (no mismatch can be proven). For a fresh claim this
    /// is the row we just inserted, so it is never inspected.
    prior_request_hash: Option<String>,
}

struct IdempotencyPersistContext {
    config: crate::runtime::system::SystemCatalogConfig,
    dedup_key: String,
    tenant_id: String,
    project_id: String,
    message_type: String,
    operation: &'static str,
}

/// Per-mutation BeginTx receipts use the unary store and atomic claim, but a
/// distinct operation namespace: a unary write cannot replay part of a tx.
pub(super) enum RelationalTxIdempotency {
    Keyless,
    Fresh(RelationalTxIdempotencyContext),
    Replay {
        mutation_id: String,
        affected_rows: u64,
        unchanged: bool,
    },
}

pub(super) struct RelationalTxIdempotencyContext(IdempotencyPersistContext);

impl RelationalTxIdempotency {
    pub(super) fn is_replay(&self) -> bool {
        matches!(self, Self::Replay { .. })
    }
}

const RELATIONAL_TX_RECEIPT_FORMAT: &str = "relational_tx_v1";

impl DataBrokerRuntime {
    /// Claim before CAS so an identical retry is not rejected by the state its
    /// first execution changed. Keyless mutations issue no dedup SQL.
    pub(super) async fn claim_relational_tx_idempotency(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        manifest: &CatalogManifest,
        mutation: &Mutation,
        operation: &str,
        context: &RequestContext,
    ) -> Result<RelationalTxIdempotency, tonic::Status> {
        let namespace = match operation {
            "upsert" => "begin_tx/upsert",
            "update" => "begin_tx/update",
            "delete" => "begin_tx/delete",
            _ => return Ok(RelationalTxIdempotency::Keyless),
        };
        let Some(key) = idempotency_key_for_dedup(&mutation.idempotency_key)? else {
            return Ok(RelationalTxIdempotency::Keyless);
        };
        let table = resolve_table_for_message(manifest, &mutation.message_type)
            .map_err(|_| message_type_lookup_status(manifest, &mutation.message_type))?;
        let resolver = crate::planning::broker::column_resolver(table);
        let mut authoritative = serde_json::json!({
            "expected": idempotency_expected_json(mutation.expected.as_ref()),
            "require_affected": mutation.require_affected,
            "cdc_required": mutation.cdc_required,
        });
        if mutation.skip_unchanged {
            authoritative["skip_unchanged"] = JsonValue::Bool(true);
        }
        if operation == "upsert" {
            authoritative["record"] =
                crate::broker::normalize_record_keys(table, &mutation_record_json(mutation)?);
            authoritative["conflict_fields"] = JsonValue::from(
                mutation
                    .conflict_fields
                    .iter()
                    .map(|field| crate::planning::broker::resolve_column(&resolver, field))
                    .collect::<Vec<_>>(),
            );
        } else {
            let filter = mutation
                .filter
                .as_ref()
                .map(struct_to_json)
                .unwrap_or(JsonValue::Null);
            let filter = self.prepare_filter(table, &filter, &context.tenant_id)?;
            authoritative["filter"] =
                crate::planning::broker::normalize_filter_keys(&resolver, &filter);
            if operation == "update" {
                let changes = mutation
                    .changes
                    .as_ref()
                    .map(struct_to_json)
                    .unwrap_or(JsonValue::Null);
                authoritative["changes"] = crate::broker::normalize_record_keys(table, &changes);
                authoritative["increments"] = JsonValue::Array(
                    mutation
                        .increments
                        .iter()
                        .map(|increment| {
                            serde_json::json!([
                                crate::planning::broker::resolve_column(
                                    &resolver,
                                    &increment.column
                                ),
                                increment.delta,
                            ])
                        })
                        .collect(),
                );
            }
        }
        let request_hash = idempotency_request_hash(namespace, &authoritative);
        let config = crate::runtime::system::SystemCatalogConfig::current();
        let dedup_key = idempotency_dedup_key(
            &context.tenant_id,
            &context.project_id,
            &mutation.message_type,
            namespace,
            key,
        );
        let claim = claim_idempotency_key_in_tx(
            tx,
            &config,
            &dedup_key,
            &context.tenant_id,
            &context.project_id,
            &mutation.message_type,
            namespace,
            &request_hash,
        )
        .await?;
        if !claim.fresh {
            // This namespace has no legacy receipts: missing fingerprints fail
            // closed instead of replaying an unproven request.
            if claim.prior_request_hash.as_deref() != Some(request_hash.as_str()) {
                return Err(idempotency_request_mismatch_status());
            }
            let prior = &claim.prior_response_json;
            if idempotency_replay_string(prior, "format", false)? != RELATIONAL_TX_RECEIPT_FORMAT {
                return Err(idempotency_replay_response_status(
                    "unexpected transaction receipt format",
                ));
            }
            idempotency_replay_scope_matches_claim(
                prior,
                &context.tenant_id,
                &context.project_id,
                &mutation.message_type,
            )?;
            return Ok(RelationalTxIdempotency::Replay {
                mutation_id: idempotency_replay_mutation_id(prior)?,
                affected_rows: idempotency_replay_i64(prior, "affected_rows")? as u64,
                // Absent in receipts of earlier versions, which had no such write.
                unchanged: prior
                    .get("unchanged")
                    .and_then(JsonValue::as_bool)
                    .unwrap_or(false),
            });
        }
        Ok(RelationalTxIdempotency::Fresh(
            RelationalTxIdempotencyContext(IdempotencyPersistContext {
                config,
                dedup_key,
                tenant_id: context.tenant_id.clone(),
                project_id: context.project_id.clone(),
                message_type: mutation.message_type.clone(),
                operation: namespace,
            }),
        ))
    }
}

pub(super) async fn persist_relational_tx_idempotency(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    claim: &RelationalTxIdempotency,
    mutation_id: &str,
    affected_rows: u64,
    unchanged: bool,
) -> Result<(), tonic::Status> {
    let RelationalTxIdempotency::Fresh(RelationalTxIdempotencyContext(context)) = claim else {
        return Ok(());
    };
    let affected_rows = i64::try_from(affected_rows).map_err(|_| {
        idempotency_replay_response_status("affected_rows exceeds signed integer range")
    })?;
    let mut summary = serde_json::json!({
        "format": RELATIONAL_TX_RECEIPT_FORMAT,
        "tenant_id": context.tenant_id,
        "project_id": context.project_id,
        "message_type": context.message_type,
        "mutation_id": mutation_id,
        "affected_rows": affected_rows,
    });
    if unchanged {
        summary["unchanged"] = JsonValue::Bool(true);
    }
    idempotency_replay_mutation_id(&summary)?;
    persist_idempotency_summary_in_tx(tx, context, &summary).await
}

/// Tenant+project-scoped salted dedup key. Returns the hex SHA-256 of
/// `"{tenant}\0{project}\0{message_type}\0{operation}\0{key}"` — NEVER the bare
/// client key, so two tenants (or projects) reusing `"key-1"` cannot collide
/// (RLS/tenant-scope guardrail), and two mutation RPCs sharing a caller key do
/// not replay each other's response. Mirrors the `checksum_str` hashing already
/// used for receipts.
fn idempotency_dedup_key(
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
    operation: &str,
    key: &str,
) -> String {
    crate::runtime::executor_utils::checksum_str(&format!(
        "{tenant_id}\0{project_id}\0{message_type}\0{operation}\0{key}"
    ))
}

pub(super) fn idempotency_key_for_dedup(key: &str) -> Result<Option<&str>, tonic::Status> {
    if key.is_empty() {
        return Ok(None);
    }
    if key.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return Err(setup_data_invalid_field(
            "idempotency_key",
            "must be empty or contain no whitespace or control characters",
            "idempotency_key must be empty or contain no whitespace or control characters",
        ));
    }
    Ok(Some(key))
}

/// Version tag for the idempotency request hash (#6). Bump to force a
/// conservative mismatch (typed conflict, never a bogus replay) if the set of
/// authoritative inputs covered below ever changes shape.
const IDEMPOTENCY_REQUEST_HASH_VERSION: u32 = 1;

/// Serialize a JSON value with object keys sorted recursively, so structurally
/// equal values produce byte-identical output regardless of key insertion order
/// (robust even if serde_json's `preserve_order` feature is enabled elsewhere in
/// the workspace). Array order is PRESERVED — it is semantic.
fn canonical_json_string(value: &JsonValue) -> String {
    fn canonical(value: &JsonValue) -> JsonValue {
        match value {
            JsonValue::Object(map) => {
                let mut entries: Vec<(&String, &JsonValue)> = map.iter().collect();
                entries.sort_by(|a, b| a.0.cmp(b.0));
                JsonValue::Object(
                    entries
                        .into_iter()
                        .map(|(key, val)| (key.clone(), canonical(val)))
                        .collect(),
                )
            }
            JsonValue::Array(items) => JsonValue::Array(items.iter().map(canonical).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_string(&canonical(value)).unwrap_or_default()
}

/// Canonical SHA-256 over the mutation-authoritative inputs of a keyed write
/// (#6). Two requests that reuse the same idempotency key but carry DIFFERENT
/// authoritative inputs (filter / record / changes / mask / increments /
/// conflict strategy / expected precondition) MUST hash differently, so the
/// replay path can reject the mismatch instead of returning the first writer's
/// success for an op that never ran. `authoritative` MUST exclude transport-only
/// fields (correlation id, deadlines, cache toggles, `return_record`) — those do
/// not change the write and must not rotate the hash. Object keys are
/// canonicalized so key ordering is not significant.
fn idempotency_request_hash(operation: &str, authoritative: &JsonValue) -> String {
    let payload = serde_json::json!({
        "v": IDEMPOTENCY_REQUEST_HASH_VERSION,
        "op": operation,
        "in": authoritative,
    });
    crate::runtime::executor_utils::checksum_str(&canonical_json_string(&payload))
}

/// Render an optional CAS `expected` precondition to canonical JSON for hashing.
/// An unset or empty precondition is `null` (identical to a request that never
/// asserted one), so adding/removing a precondition rotates the hash.
fn idempotency_expected_json(expected: Option<&prost_types::Struct>) -> JsonValue {
    match expected.filter(|expected| !expected.fields.is_empty()) {
        Some(expected) => crate::runtime::executor_utils::struct_to_json(expected),
        None => JsonValue::Null,
    }
}

/// Authoritative-input hash for a keyed `Upsert`: the record to write, the
/// conflict target, and any CAS precondition. `return_record`/cache are
/// transport-only and excluded.
fn idempotency_request_hash_upsert(request: &UpsertRequest, record: &JsonValue) -> String {
    idempotency_request_hash_relational_write("upsert", request, record)
}

fn idempotency_request_hash_relational_write(
    operation: &str,
    request: &UpsertRequest,
    record: &JsonValue,
) -> String {
    let mut authoritative = serde_json::json!({
        "record": record,
        "conflict_fields": request.conflict_fields,
        "expected": idempotency_expected_json(request.expected.as_ref()),
    });
    // Named only when set, so receipts written before the option stay replayable.
    if request.skip_unchanged {
        authoritative["skip_unchanged"] = JsonValue::Bool(true);
    }
    idempotency_request_hash(operation, &authoritative)
}

/// Optional concurrency guards are authoritative inputs, not transport fields.
/// Keep the historical unguarded hash shape so those receipts remain replayable.
fn idempotency_request_hash_guarded(
    operation: &str,
    mut authoritative: JsonValue,
    guards: &MutationGuards,
) -> String {
    if !guards.expected_revision.trim().is_empty() {
        authoritative["expected_revision"] =
            JsonValue::String(guards.expected_revision.trim().to_string());
    }
    if guards.require_affected != 0 {
        authoritative["require_affected"] = JsonValue::from(guards.require_affected);
    }
    if guards.skip_unchanged {
        authoritative["skip_unchanged"] = JsonValue::Bool(true);
    }
    idempotency_request_hash(operation, &authoritative)
}

/// Authoritative-input hash for a keyed `Delete`: the normalized filter (which
/// rows) and any CAS precondition.
fn idempotency_request_hash_delete(
    normalized_filter: &JsonValue,
    expected: Option<&prost_types::Struct>,
    guards: &MutationGuards,
) -> String {
    let authoritative = serde_json::json!({
        "filter": normalized_filter,
        "expected": idempotency_expected_json(expected),
    });
    idempotency_request_hash_guarded("delete", authoritative, guards)
}

/// Authoritative-input hash for a keyed `Update`: the normalized filter (which
/// rows), the assignments/mask, the numeric increments, and any CAS precondition.
fn idempotency_request_hash_update(
    normalized_filter: &JsonValue,
    changes: &JsonValue,
    increments: &[(String, f64)],
    expected: Option<&prost_types::Struct>,
    guards: &MutationGuards,
) -> String {
    let authoritative = serde_json::json!({
        "filter": normalized_filter,
        "changes": changes,
        "increments": increments
            .iter()
            .map(|(column, delta)| serde_json::json!([column, delta]))
            .collect::<Vec<_>>(),
        "expected": idempotency_expected_json(expected),
    });
    idempotency_request_hash_guarded("update", authoritative, guards)
}

/// NON-DISCLOSING typed refusal for a keyed mutation whose idempotency key was
/// already claimed by a request with DIFFERENT authoritative inputs (#6). The
/// message names ONLY the contract violation — it must never leak the first
/// writer's stored inputs or response.
fn idempotency_request_mismatch_status() -> tonic::Status {
    crate::runtime::error_reasons::Refusal::new(
        crate::runtime::error_reasons::IDEMPOTENCY_REUSE,
        "idempotency_key was already used for a different request; reuse a key only to retry an identical request",
    )
    .field(
        "idempotency_key",
        "the same idempotency_key was already claimed by a request with different inputs",
    )
    .into_status()
}

/// Atomically claim a dedup key INSIDE the caller's write transaction, mirroring
/// the proven `projection/mod.rs::insert_task_if_absent_on` ON CONFLICT CTE.
///
/// Because the INSERT runs in the same `sqlx::Transaction` as the data write, a
/// dedup-table failure naturally aborts the whole tx (fail-closed by
/// construction): the write cannot commit without this INSERT succeeding, and a
/// conflict means we never run the write. Any claim SQL failure is surfaced as a
/// retryable `UNAVAILABLE` dedup-store error so SDKs can safely retry the SAME
/// keyed mutation while the tx is dropped fail-closed.
async fn claim_idempotency_key_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    config: &crate::runtime::system::SystemCatalogConfig,
    dedup_key: &str,
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
    operation: &str,
    // #6: the current request's canonical authoritative-input hash. Stored on the
    // FRESH insert (the winner's identity) and NEVER overwritten by a later
    // conflicting claim, so `RETURNING request_hash` on a replay yields the first
    // writer's hash for the caller to compare against.
    request_hash: &str,
) -> Result<IdempotencyClaim, tonic::Status> {
    let rel = config.idempotency_keys_relation();
    let sql = idempotency_claim_sql(&rel);
    let row: Option<(bool, JsonValue, Option<String>)> = sqlx::query_as(&sql)
        .bind(dedup_key)
        .bind(tenant_id)
        .bind(project_id)
        .bind(message_type)
        .bind(operation)
        .bind(request_hash)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|err| idempotency_dedup_claim_status(&err))?;
    let Some(row) = row else {
        return Err(setup_data_internal_status(
            "idempotency_dedup_claim_shape",
            "idempotency dedup claim returned no row for matching scope",
        ));
    };
    Ok(IdempotencyClaim {
        fresh: row.0,
        prior_response_json: row.1,
        prior_request_hash: row.2,
    })
}

fn idempotency_dedup_claim_status(err: &sqlx::Error) -> tonic::Status {
    tracing::error!(
        error = %err,
        "idempotency dedup claim failed; keyed mutation refused fail-closed"
    );
    crate::runtime::executor_utils::retryable_status(
        "postgres",
        "idempotency_dedup_claim",
        250,
        "idempotency dedup claim failed: dedup store unavailable (fail-closed)",
    )
}

/// Why a filter does not pin a key column set by equality.
#[derive(Debug, Clone, PartialEq, Eq)]
enum EqualityPinError {
    /// The filter is not a JSON object.
    NotObject,
    /// The named key column is absent from the filter.
    Missing(String),
    /// The named key column is constrained by an operator other than a lone `$eq`.
    Operator(String),
}

/// Extract the equality value for each of `key_columns` from a normalized filter.
/// Every column MUST be pinned by equality — bare (`{"col": v}`) or a lone
/// `{"col": {"$eq": v}}` — otherwise the filter cannot target a single row
/// deterministically. Shared by the primary-key and unique-key resolutions.
fn equality_values_from_filter(
    filter: &JsonValue,
    key_columns: &[String],
) -> Result<Vec<JsonValue>, EqualityPinError> {
    let object = filter.as_object().ok_or(EqualityPinError::NotObject)?;
    let mut values = Vec::with_capacity(key_columns.len());
    for column in key_columns {
        let raw = object
            .get(column)
            .ok_or_else(|| EqualityPinError::Missing(column.clone()))?;
        let value = match raw {
            JsonValue::Object(inner) => {
                // Only a lone {"$eq": v} is a single-row equality; any other
                // operator (ranges, IN, …) can match multiple rows and is unsafe
                // for a single-row compare-and-swap.
                match (inner.len(), inner.get("$eq").or_else(|| inner.get("eq"))) {
                    (1, Some(v)) => v.clone(),
                    _ => return Err(EqualityPinError::Operator(column.clone())),
                }
            }
            other => other.clone(),
        };
        values.push(value);
    }
    Ok(values)
}

/// Extract the equality value for each PRIMARY-KEY column from a normalized
/// filter, for the primary-key-only single-row paths (opaque revision, row
/// revision tracking). Every key column MUST be pinned by equality — bare
/// (`{"col": v}`) or `{"col": {"$eq": v}}` — otherwise the precondition cannot
/// target a single row deterministically and the mutation is refused. This is the
/// deliberately conservative semantic: compare-and-swap acts on THIS row, not
/// whatever a range happens to match.
fn pk_equality_values_from_filter(
    filter: &JsonValue,
    key_columns: &[String],
) -> Result<Vec<JsonValue>, tonic::Status> {
    equality_values_from_filter(filter, key_columns).map_err(|err| {
        let (column, why) = match err {
            EqualityPinError::NotObject => ("filter".to_string(), "filter must be a JSON object"),
            EqualityPinError::Missing(column) => (
                column,
                "primary-key column is not constrained by the filter",
            ),
            EqualityPinError::Operator(column) => (
                column,
                "primary-key column must be pinned by equality, not an operator",
            ),
        };
        crate::runtime::error_reasons::annotate(
            crate::runtime::executor_utils::failed_precondition_fields(
                "conditional mutation requires an equality filter on every primary-key column",
                [(column, why.to_string())],
            ),
            crate::runtime::error_reasons::CAS_KEY_NOT_PK,
            None,
            None,
        )
    })
}

/// Refusal message when a conditional (compare-and-swap) Update/Delete filter
/// pins neither the primary key nor a declared unique key.
const CONDITIONAL_MUTATION_KEY_REFUSAL: &str = "conditional mutation requires an equality filter on every primary-key column or on every column of a declared unique key";

/// Resolve the single-row key a conditional (compare-and-swap) Update/Delete
/// locks, from its normalized (physical-column-keyed) filter:
///
/// 1. the primary key, when the filter pins every primary-key column by
///    equality (unchanged behaviour);
/// 2. otherwise a declared unique index — `unique`, NOT partial (a non-empty
///    `where_clause` is not a table-wide single-row key), every column a real
///    table column — whose every column the filter pins by equality to a
///    non-null value (NULLs never collide in a unique index). Index columns are
///    resolved through the manifest column resolver so a field-name spelling
///    matches the filter's physical keys. The fewest-column match wins; ties
///    keep manifest order.
/// 3. otherwise `FAILED_PRECONDITION`.
///
/// Tenant/project columns inside a unique key are fine: the row lookup also
/// binds the verified tenant/project, so a forged value only finds no row.
fn conditional_mutation_key(
    table: &ManifestTable,
    filter: &JsonValue,
) -> Result<(Vec<String>, Vec<JsonValue>), tonic::Status> {
    let pk_error = if table.primary_key.is_empty() {
        None
    } else {
        match equality_values_from_filter(filter, &table.primary_key) {
            Ok(values) => return Ok((table.primary_key.clone(), values)),
            Err(err) => Some(err),
        }
    };
    if !matches!(pk_error, Some(EqualityPinError::NotObject)) {
        let resolver = crate::planning::broker::column_resolver(table);
        let mut candidates: Vec<Vec<String>> = table
            .indexes
            .iter()
            .filter(|index| {
                index.unique && index.where_clause.trim().is_empty() && !index.columns.is_empty()
            })
            .map(|index| {
                index
                    .columns
                    .iter()
                    .map(|column| crate::planning::broker::resolve_column(&resolver, column))
                    .collect::<Vec<_>>()
            })
            .filter(|columns| {
                columns.iter().all(|column| {
                    table
                        .columns
                        .iter()
                        .any(|declared| &declared.column_name == column)
                })
            })
            .collect();
        // Stable sort: fewest columns first, manifest order among equals.
        candidates.sort_by_key(Vec::len);
        for columns in candidates {
            if let Ok(values) = equality_values_from_filter(filter, &columns)
                && values.iter().all(|value| !value.is_null())
            {
                return Ok((columns, values));
            }
        }
    }
    let (field, why) = match pk_error {
        Some(EqualityPinError::NotObject) => ("filter".to_string(), "filter must be a JSON object"),
        Some(EqualityPinError::Missing(column)) => (
            column,
            "primary-key column is not constrained by the filter and no declared unique key is pinned by equality",
        ),
        Some(EqualityPinError::Operator(column)) => (
            column,
            "primary-key column must be pinned by equality, not an operator, and no declared unique key is pinned by equality",
        ),
        None => (
            "filter".to_string(),
            "table has no primary key and no declared unique key is pinned by equality",
        ),
    };
    Err(crate::runtime::error_reasons::annotate(
        crate::runtime::executor_utils::failed_precondition_fields(
            CONDITIONAL_MUTATION_KEY_REFUSAL,
            [(field, why.to_string())],
        ),
        crate::runtime::error_reasons::CAS_KEY_NOT_PK,
        None,
        None,
    ))
}

fn idempotency_claim_sql(rel: &str) -> String {
    // Single-statement claim that ALWAYS returns exactly one row for the winner's
    // scope, and blocks correctly under READ COMMITTED.
    //
    // The previous `DO NOTHING` + `UNION ALL SELECT` form had a concurrent-
    // duplicate race: when T2 conflicts, `DO NOTHING` returns nothing and the
    // `SELECT` half still runs on T2's PRE-COMMIT snapshot, so it does not see
    // T1's row → zero rows → the caller returned INTERNAL for the exact case
    // idempotency exists to handle (UDB-DB-READINESS / F-2).
    //
    // `ON CONFLICT DO UPDATE` instead takes a row lock on the conflicting tuple,
    // so T2 WAITS for T1 to commit or abort. On T1 commit, the touch fires on the
    // now-visible row and RETURNING yields T1's committed `response_json` (T1
    // persists it earlier in the same tx). On T1 abort, T2's INSERT succeeds.
    // `xmax = 0` distinguishes a fresh insert (this statement) from a replay.
    //
    // The scope predicate on the UPDATE preserves the old behaviour for a genuine
    // cross-scope `dedup_key` collision: the touch is skipped, RETURNING is empty,
    // and the caller still surfaces the "no row for matching scope" error.
    // `idem.response_json = idem.response_json` is a self-touch that never
    // overwrites the winner's stored body.
    //
    // #6: `request_hash` ($6) is written ONLY on the fresh INSERT and the DO UPDATE
    // deliberately does not touch it, so a replay's `RETURNING request_hash` yields
    // the FIRST writer's hash. The caller compares it to the current request's hash
    // and refuses a key reused with different authoritative inputs (instead of
    // replaying a bogus success for an op that never ran).
    format!(
        "INSERT INTO {rel} AS idem
             (dedup_key, tenant_id, project_id, message_type, operation, request_hash, response_json)
         VALUES ($1, $2, $3, $4, $5, $6, '{{}}'::jsonb)
         ON CONFLICT (dedup_key) DO UPDATE
             SET response_json = idem.response_json
             WHERE idem.tenant_id = $2
               AND idem.project_id = $3
               AND idem.message_type = $4
               AND idem.operation = $5
         RETURNING (xmax = 0) AS inserted, response_json, request_hash"
    )
}

/// Persist the first writer's `MutationResponse` summary into the dedup row,
/// inside the same write tx, so a later replay returns the original body.
/// `record_json` (the protobuf field) is `bytes` (a single blob); we base64 it
/// for JSON-safe round-tripping.
fn mutation_response_idempotency_json(
    response: &MutationResponse,
) -> Result<JsonValue, tonic::Status> {
    use base64::Engine as _;
    let record_json_b64 = base64::engine::general_purpose::STANDARD.encode(&response.record_json);
    let summary = serde_json::json!({
        "mutation_id": response.mutation_id,
        "resource_uri": response.resource_uri,
        "checksum_sha256": response.checksum_sha256,
        "record_json": record_json_b64,
        "affected_rows": response.affected_rows,
        "write_receipt_json": response.write_receipt_json,
        "revision": response.revision,
        "unchanged": response.unchanged,
    });
    idempotency_response_write_receipt_lockstep(response, &summary)?;
    mutation_response_from_idempotency_json(&summary)?;
    Ok(summary)
}

fn mutation_response_idempotency_json_for_claim(
    response: &MutationResponse,
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
) -> Result<JsonValue, tonic::Status> {
    let mut summary = mutation_response_idempotency_json(response)?;
    let Some(object) = summary.as_object_mut() else {
        return Err(setup_data_internal_status(
            "idempotency_response_summary_shape",
            "idempotency response summary must be a JSON object",
        ));
    };
    object.insert(
        "tenant_id".to_string(),
        JsonValue::String(tenant_id.to_string()),
    );
    object.insert(
        "project_id".to_string(),
        JsonValue::String(project_id.to_string()),
    );
    object.insert(
        "message_type".to_string(),
        JsonValue::String(message_type.to_string()),
    );
    mutation_response_from_idempotency_json_for_claim(
        &summary,
        tenant_id,
        project_id,
        message_type,
    )?;
    Ok(summary)
}

fn idempotency_response_write_receipt_lockstep(
    response: &MutationResponse,
    summary: &JsonValue,
) -> Result<(), tonic::Status> {
    let (_, summary_receipt) = idempotency_replay_write_receipt(summary)?;
    let Some(response_receipt) = response.write_receipt.as_ref() else {
        return Err(setup_data_internal_status(
            "idempotency_response_write_receipt_missing",
            "idempotency response summary requires typed write_receipt before persist",
        ));
    };
    let response_receipt = crate::runtime::consistency::WriteReceipt::from_proto(response_receipt);
    if response_receipt != summary_receipt {
        return Err(setup_data_internal_status(
            "idempotency_response_write_receipt_mismatch",
            "idempotency response summary typed write_receipt must match write_receipt_json before persist",
        ));
    }
    Ok(())
}

fn idempotency_response_persist_row_count_status(rows_affected: u64) -> Result<(), tonic::Status> {
    if rows_affected == 1 {
        return Ok(());
    }
    Err(setup_data_internal_status(
        "idempotency_response_persist_row_count",
        format!("idempotency response persist affected {rows_affected} rows; expected exactly one"),
    ))
}

fn write_receipt_json_or_status(
    receipt: &crate::runtime::consistency::WriteReceipt,
) -> Result<String, tonic::Status> {
    serde_json::to_string(receipt).map_err(|err| {
        setup_data_internal_status(
            "write_receipt_json_encode",
            format!("write receipt JSON serialization failed: {err}"),
        )
    })
}

/// Choose the identity source for an upsert's response `resource_uri`. Prefer the
/// row the database returned — its assigned serial/default primary key is present
/// there — over the request record, which for a database-assigned key cannot name
/// the row. Falls back to the request record when no row was returned
/// (`return_record` unset) or the returned bytes are not a JSON object.
fn upsert_resource_identity_source(
    request_record: &JsonValue,
    returned_record_json: &[u8],
) -> JsonValue {
    if !returned_record_json.is_empty()
        && let Ok(returned) = serde_json::from_slice::<JsonValue>(returned_record_json)
        && returned.is_object()
    {
        return returned;
    }
    request_record.clone()
}

fn mutation_response_resource_uri(
    context: &RequestContext,
    message_type: &str,
    table: &ManifestTable,
    identity_source: &JsonValue,
) -> Result<String, tonic::Status> {
    mutation_response_resource_uri_with_conflict(context, message_type, table, identity_source, &[])
}

fn mutation_response_resource_uri_with_conflict(
    context: &RequestContext,
    message_type: &str,
    table: &ManifestTable,
    identity_source: &JsonValue,
    conflict_fields: &[String],
) -> Result<String, tonic::Status> {
    let tenant = mutation_resource_uri_token("tenant_id", &context.tenant_id)?;
    let message = mutation_resource_uri_token("message_type", message_type)?;
    let resource_id = mutation_resource_id_from_json(table, identity_source, conflict_fields)?;
    Ok(format!("udb://{tenant}/{message}/{resource_id}"))
}

fn mutation_response_resource_uri_or_fallback(
    context: &RequestContext,
    message_type: &str,
    table: &ManifestTable,
    identity_source: &JsonValue,
    fallback_resource_uri: &str,
    require_data_plane_uri: bool,
    conflict_fields: &[String],
) -> Result<String, tonic::Status> {
    match mutation_response_resource_uri_with_conflict(
        context,
        message_type,
        table,
        identity_source,
        conflict_fields,
    ) {
        Ok(uri) => Ok(uri),
        Err(err) if require_data_plane_uri => Err(err),
        Err(_) => Ok(fallback_resource_uri.to_string()),
    }
}

fn mutation_resource_uri_token(label: &str, value: &str) -> Result<String, tonic::Status> {
    if value.trim().is_empty() {
        return Err(setup_data_internal_status(
            "mutation_resource_uri_token",
            format!("mutation response resource_uri {label} must be non-empty"),
        ));
    }
    if value != value.trim() || value.chars().any(char::is_whitespace) || value.contains('/') {
        return Err(setup_data_internal_status(
            "mutation_resource_uri_token",
            format!("mutation response resource_uri {label} must be an unpadded path token"),
        ));
    }
    if value.chars().any(char::is_control) {
        return Err(setup_data_internal_status(
            "mutation_resource_uri_token",
            format!("mutation response resource_uri {label} must not contain control characters"),
        ));
    }
    Ok(value.to_string())
}

fn mutation_resource_id_from_json(
    table: &ManifestTable,
    identity_source: &JsonValue,
    conflict_fields: &[String],
) -> Result<String, tonic::Status> {
    // 1) The primary key of the identity source. On the upsert response path the
    //    source is the RETURNED row, so a database-assigned serial/default key is
    //    present here even though the request record could not carry it.
    for primary_key in &table.primary_key {
        if let Some(value) = manifest_json_value(table, identity_source, primary_key) {
            return mutation_resource_id_value("primary key", value);
        }
    }

    // 2) The caller's declared conflict target IS the identity it asserts for the
    //    row. Prefer it over the id/*_id heuristic: an entity with a serial PK the
    //    client cannot pre-name AND two or more *_id columns is otherwise
    //    un-nameable and so unwritable, because the heuristic below fails closed.
    //    A conflict field that is absent or is not a scalar equality is skipped,
    //    so resolution falls through instead of failing.
    for field in conflict_fields {
        let name = field.to_ascii_lowercase();
        if name == "tenant_id" || name == "project_id" {
            continue;
        }
        let Some(value) = manifest_json_value(table, identity_source, field) else {
            continue;
        };
        let token = mutation_resource_id_scalar(value)
            .or_else(|| mutation_resource_id_eq_value(value).and_then(mutation_resource_id_scalar));
        if let Some(token) = token {
            return mutation_resource_uri_token(field, &token);
        }
    }

    let Some(object) = identity_source.as_object() else {
        return Err(setup_data_internal_status(
            "mutation_resource_uri_identity_source",
            "mutation response resource_uri identity source must be a JSON object",
        ));
    };
    let mut fields = object.iter().collect::<Vec<_>>();
    fields.sort_by(|left, right| left.0.cmp(right.0));

    // 3) A single id/*_id column names the row. Two or more are ambiguous and are
    //    named in the error so the un-writable entity is diagnosable.
    if let Some((field, value)) = mutation_identity_field_from_json(identity_source)? {
        return mutation_resource_id_value(field, value);
    }

    for (field, value) in fields {
        let name = field.to_ascii_lowercase();
        if name != "tenant_id"
            && name != "project_id"
            && let Some(token) = mutation_resource_id_scalar(value)
        {
            return mutation_resource_uri_token(field, &token);
        }
    }

    Err(setup_data_internal_status(
        "mutation_resource_uri_identity_required",
        "mutation response resource_uri requires a scalar primary key or identity field",
    ))
}

fn manifest_json_value<'a>(
    table: &'a ManifestTable,
    identity_source: &'a JsonValue,
    column_name: &str,
) -> Option<&'a JsonValue> {
    let object = identity_source.as_object()?;
    if let Some(value) = object.get(column_name) {
        return Some(value);
    }
    let direct = table
        .columns
        .iter()
        .find(|column| column.column_name == column_name)
        .and_then(|column| {
            (!column.field_name.is_empty())
                .then(|| object.get(&column.field_name))
                .flatten()
        });
    if direct.is_some() {
        return direct;
    }

    let mut found = None;
    for key in ["$and", "and"] {
        let Some(JsonValue::Array(items)) = object.get(key) else {
            continue;
        };
        for item in items {
            let Some(value) = manifest_json_value(table, item, column_name) else {
                continue;
            };
            if found.is_some() {
                return None;
            }
            found = Some(value);
        }
    }
    found
}

fn mutation_identity_field_from_json<'a>(
    identity_source: &'a JsonValue,
) -> Result<Option<(&'a str, &'a JsonValue)>, tonic::Status> {
    let mut candidates: Vec<(&'a str, &'a JsonValue)> = Vec::new();
    mutation_collect_identity_field(identity_source, &mut candidates);
    match candidates.as_slice() {
        [] => Ok(None),
        [only] => Ok(Some(*only)),
        _ => {
            let mut names: Vec<&str> = candidates.iter().map(|(field, _)| *field).collect();
            names.sort_unstable();
            names.dedup();
            Err(setup_data_internal_status(
                "mutation_resource_uri_identity_ambiguous",
                format!(
                    "mutation response resource_uri identity field is ambiguous: multiple \
                     id/*_id columns match ({}); declare the identity via conflict_fields, \
                     set return_record so the written row's primary key names it, or give \
                     the entity a single-column primary key",
                    names.join(", ")
                ),
            ))
        }
    }
}

fn mutation_collect_identity_field<'a>(
    identity_source: &'a JsonValue,
    candidates: &mut Vec<(&'a str, &'a JsonValue)>,
) {
    let Some(object) = identity_source.as_object() else {
        return;
    };
    let mut fields = object.iter().collect::<Vec<_>>();
    fields.sort_by(|left, right| left.0.cmp(right.0));
    for (field, value) in fields {
        let name = field.to_ascii_lowercase();
        if (name == "id" || name.ends_with("_id")) && name != "tenant_id" && name != "project_id" {
            candidates.push((field.as_str(), value));
        }
    }
    for key in ["$and", "and"] {
        let Some(JsonValue::Array(items)) = object.get(key) else {
            continue;
        };
        for item in items {
            mutation_collect_identity_field(item, candidates);
        }
    }
}

fn mutation_resource_id_value(label: &str, value: &JsonValue) -> Result<String, tonic::Status> {
    let token = if let Some(token) = mutation_resource_id_scalar(value) {
        token
    } else if let Some(eq_value) = mutation_resource_id_eq_value(value) {
        mutation_resource_id_scalar(eq_value).ok_or_else(|| {
            setup_data_internal_status(
                "mutation_resource_uri_equality_scalar",
                format!("mutation response resource_uri {label} equality value must be scalar"),
            )
        })?
    } else {
        return Err(setup_data_internal_status(
            "mutation_resource_uri_scalar_equality_required",
            format!("mutation response resource_uri {label} must be a scalar equality value"),
        ));
    };
    mutation_resource_uri_token(label, &token)
}

fn mutation_resource_id_eq_value(value: &JsonValue) -> Option<&JsonValue> {
    let JsonValue::Object(map) = value else {
        return None;
    };
    if map.len() != 1 {
        return None;
    }
    map.get("$eq").or_else(|| map.get("="))
}

fn mutation_resource_id_scalar(value: &JsonValue) -> Option<String> {
    match value {
        JsonValue::Null | JsonValue::Array(_) | JsonValue::Object(_) => None,
        _ => Some(crate::runtime::executor_utils::json_scalar_to_string(value)),
    }
}

fn returned_record_json_or_status(records_json: &[Vec<u8>]) -> Result<Vec<u8>, tonic::Status> {
    records_json.first().cloned().ok_or_else(|| {
        setup_data_internal_status(
            "upsert_returning_record_json",
            "PostgreSQL upsert RETURNING row decoded without record_json",
        )
    })
}

fn idempotency_response_persist_sql(rel: &str) -> String {
    format!(
        "UPDATE {rel}
         SET response_json = $1
         WHERE dedup_key = $2
           AND tenant_id = $3
           AND project_id = $4
           AND message_type = $5
           AND operation = $6"
    )
}

async fn persist_idempotency_response_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dedup_ctx: &IdempotencyPersistContext,
    response: &MutationResponse,
) -> Result<(), tonic::Status> {
    let summary = mutation_response_idempotency_json_for_claim(
        response,
        &dedup_ctx.tenant_id,
        &dedup_ctx.project_id,
        &dedup_ctx.message_type,
    )?;
    persist_idempotency_summary_in_tx(tx, dedup_ctx, &summary).await
}

async fn persist_idempotency_summary_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dedup_ctx: &IdempotencyPersistContext,
    summary: &JsonValue,
) -> Result<(), tonic::Status> {
    let rel = dedup_ctx.config.idempotency_keys_relation();
    let sql = idempotency_response_persist_sql(&rel);
    let result = sqlx::query(&sql)
        .bind(summary)
        .bind(&dedup_ctx.dedup_key)
        .bind(&dedup_ctx.tenant_id)
        .bind(&dedup_ctx.project_id)
        .bind(&dedup_ctx.message_type)
        .bind(dedup_ctx.operation)
        .execute(&mut **tx)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "idempotency response persist failed",
                &err,
            )
        })?;
    idempotency_response_persist_row_count_status(result.rows_affected())?;
    Ok(())
}

fn idempotency_replay_response_status(message: impl Into<String>) -> tonic::Status {
    setup_data_internal_status(
        "idempotency_replay_response",
        format!("idempotency replay response invalid: {}", message.into()),
    )
}

fn idempotency_replay_string(
    prior: &JsonValue,
    field: &str,
    allow_empty: bool,
) -> Result<String, tonic::Status> {
    let value = prior
        .get(field)
        .and_then(|value| value.as_str())
        .ok_or_else(|| {
            idempotency_replay_response_status(format!("missing string field {field}"))
        })?;
    if !allow_empty && value.is_empty() {
        return Err(idempotency_replay_response_status(format!(
            "empty string field {field}"
        )));
    }
    Ok(value.to_string())
}

fn idempotency_replay_i64(prior: &JsonValue, field: &str) -> Result<i64, tonic::Status> {
    let value = prior
        .get(field)
        .and_then(|value| value.as_i64())
        .ok_or_else(|| {
            idempotency_replay_response_status(format!("missing integer field {field}"))
        })?;
    if value < 0 {
        return Err(idempotency_replay_response_status(format!(
            "negative integer field {field}"
        )));
    }
    Ok(value)
}

fn idempotency_replay_mutation_id(prior: &JsonValue) -> Result<String, tonic::Status> {
    let mutation_id = idempotency_replay_string(prior, "mutation_id", false)?;
    let parsed = Uuid::parse_str(&mutation_id)
        .map_err(|err| idempotency_replay_response_status(format!("invalid mutation_id: {err}")))?;
    if parsed.to_string() != mutation_id {
        return Err(idempotency_replay_response_status(
            "mutation_id must be a canonical lowercase UUID",
        ));
    }
    Ok(mutation_id)
}

fn idempotency_replay_checksum(prior: &JsonValue) -> Result<String, tonic::Status> {
    let checksum = idempotency_replay_string(prior, "checksum_sha256", true)?;
    validate_idempotency_sha256_token("checksum_sha256", &checksum, true)?;
    Ok(checksum)
}

fn validate_idempotency_sha256_token(
    field: &str,
    checksum: &str,
    allow_empty: bool,
) -> Result<(), tonic::Status> {
    if checksum.is_empty() {
        if allow_empty {
            return Ok(());
        }
        return Err(idempotency_replay_response_status(format!(
            "{field} must be non-empty"
        )));
    }
    let Some(hex) = checksum.strip_prefix("sha256:") else {
        let message = if allow_empty {
            format!("{field} must be empty or start with sha256:")
        } else {
            format!("{field} must start with sha256:")
        };
        return Err(idempotency_replay_response_status(message));
    };
    if hex.len() != 64
        || !hex
            .chars()
            .all(|ch| ch.is_ascii_hexdigit() && !ch.is_ascii_uppercase())
    {
        let message = if allow_empty {
            format!("{field} must be empty or sha256:<64 lowercase hex>")
        } else {
            format!("{field} must be sha256:<64 lowercase hex>")
        };
        return Err(idempotency_replay_response_status(message));
    }
    Ok(())
}

fn idempotency_replay_resource_uri(prior: &JsonValue) -> Result<String, tonic::Status> {
    let resource_uri = idempotency_replay_string(prior, "resource_uri", false)?;
    let _ = idempotency_replay_resource_uri_scope(&resource_uri)?;
    Ok(resource_uri)
}

fn idempotency_replay_resource_uri_scope(
    resource_uri: &str,
) -> Result<(&str, &str), tonic::Status> {
    const PREFIX: &str = "udb://";
    if !resource_uri.starts_with(PREFIX) {
        return Err(idempotency_replay_response_status(
            "resource_uri must start with udb://",
        ));
    }
    if resource_uri.chars().any(char::is_whitespace) {
        return Err(idempotency_replay_response_status(
            "resource_uri must not include whitespace",
        ));
    }
    if resource_uri.chars().any(char::is_control) {
        return Err(idempotency_replay_response_status(
            "resource_uri must not contain control characters",
        ));
    }
    let rest = &resource_uri[PREFIX.len()..];
    let Some((authority, path)) = rest.split_once('/') else {
        return Err(idempotency_replay_response_status(
            "resource_uri must include non-empty authority and path",
        ));
    };
    if authority.is_empty() || path.is_empty() {
        return Err(idempotency_replay_response_status(
            "resource_uri must include non-empty authority and path",
        ));
    }
    let path_segments = path.split('/').collect::<Vec<_>>();
    if path_segments.len() != 2 || path_segments.iter().any(|segment| segment.is_empty()) {
        return Err(idempotency_replay_response_status(
            "resource_uri path must include message type and resource id",
        ));
    }
    Ok((authority, path_segments[0]))
}

fn idempotency_replay_resource_uri_matches_claim(
    resource_uri: &str,
    tenant_id: &str,
    message_type: &str,
) -> Result<(), tonic::Status> {
    let (authority, message) = idempotency_replay_resource_uri_scope(resource_uri)?;
    if authority != tenant_id {
        return Err(idempotency_replay_response_status(
            "resource_uri authority must match idempotency claim tenant_id",
        ));
    }
    if message != message_type {
        return Err(idempotency_replay_response_status(
            "resource_uri message type must match idempotency claim message_type",
        ));
    }
    Ok(())
}

fn idempotency_replay_project_matches_claim(
    prior: &JsonValue,
    project_id: &str,
) -> Result<(), tonic::Status> {
    let stored_project = idempotency_replay_string(prior, "project_id", true)?;
    if stored_project != project_id {
        return Err(idempotency_replay_response_status(
            "project_id must match idempotency claim project_id",
        ));
    }
    Ok(())
}

fn idempotency_replay_scope_matches_claim(
    prior: &JsonValue,
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
) -> Result<(), tonic::Status> {
    let stored_tenant = idempotency_replay_string(prior, "tenant_id", false)?;
    if stored_tenant != tenant_id {
        return Err(idempotency_replay_response_status(
            "tenant_id must match idempotency claim tenant_id",
        ));
    }
    idempotency_replay_project_matches_claim(prior, project_id)?;
    let stored_message = idempotency_replay_string(prior, "message_type", false)?;
    if stored_message != message_type {
        return Err(idempotency_replay_response_status(
            "message_type must match idempotency claim message_type",
        ));
    }
    Ok(())
}

struct IdempotencyJsonNoDuplicateKeys<'a> {
    label: &'a str,
}

struct IdempotencyJsonNoDuplicateKeysVisitor<'a> {
    label: &'a str,
}

impl<'de> serde::de::DeserializeSeed<'de> for IdempotencyJsonNoDuplicateKeys<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        deserializer.deserialize_any(IdempotencyJsonNoDuplicateKeysVisitor { label: self.label })
    }
}

impl<'de> serde::de::Visitor<'de> for IdempotencyJsonNoDuplicateKeysVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JSON value without duplicate object keys")
    }

    fn visit_bool<E>(self, _value: bool) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_i64<E>(self, _value: i64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_u64<E>(self, _value: u64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_f64<E>(self, _value: f64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_str<E>(self, _value: &str) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_string<E>(self, _value: String) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        serde::de::DeserializeSeed::deserialize(
            IdempotencyJsonNoDuplicateKeys { label: self.label },
            deserializer,
        )
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::SeqAccess<'de>,
    {
        while seq
            .next_element_seed(IdempotencyJsonNoDuplicateKeys { label: self.label })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::MapAccess<'de>,
    {
        let mut seen = std::collections::HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !seen.insert(key.clone()) {
                return Err(<A::Error as serde::de::Error>::custom(format!(
                    "{} must not contain duplicate JSON key {key:?}",
                    self.label
                )));
            }
            map.next_value_seed(IdempotencyJsonNoDuplicateKeys { label: self.label })?;
        }
        Ok(())
    }
}

fn validate_idempotency_json_no_duplicate_keys(
    label: &str,
    json: &[u8],
) -> Result<(), tonic::Status> {
    let mut deserializer = serde_json::Deserializer::from_slice(json);
    serde::de::DeserializeSeed::deserialize(
        IdempotencyJsonNoDuplicateKeys { label },
        &mut deserializer,
    )
    .map_err(|err| idempotency_replay_response_status(err.to_string()))
}

fn idempotency_replay_record_json(prior: &JsonValue) -> Result<Vec<u8>, tonic::Status> {
    use base64::Engine as _;
    let record_json_b64 = idempotency_replay_string(prior, "record_json", true)?;
    let record_json = base64::engine::general_purpose::STANDARD
        .decode(record_json_b64)
        .map_err(|err| idempotency_replay_response_status(format!("invalid record_json: {err}")))?;
    if record_json.is_empty() {
        return Ok(record_json);
    }
    validate_idempotency_json_no_duplicate_keys("record_json", &record_json)?;
    let value = serde_json::from_slice::<JsonValue>(&record_json).map_err(|err| {
        idempotency_replay_response_status(format!(
            "record_json must be a valid JSON object: {err}"
        ))
    })?;
    let Some(object) = value.as_object() else {
        return Err(idempotency_replay_response_status(
            "record_json must be a JSON object",
        ));
    };
    if object.is_empty() {
        return Err(idempotency_replay_response_status(
            "record_json must be a non-empty JSON object",
        ));
    }
    Ok(record_json)
}

fn validate_idempotency_replay_write_receipt(
    receipt: &crate::runtime::consistency::WriteReceipt,
) -> Result<(), tonic::Status> {
    // `outbox_seq` is `u64`, so non-negativity is a type-level guarantee: the
    // only path into this validator is `serde_json::from_str::<WriteReceipt>`
    // (`idempotency_replay_write_receipt_from_raw`), which rejects a negative
    // JSON integer at decode ("invalid write_receipt_json: invalid value").
    if receipt.written_at_unix_ms <= 0 {
        return Err(idempotency_replay_response_status(
            "write_receipt_json written_at_unix_ms must be positive",
        ));
    }
    if receipt.source_lsn.trim().is_empty() {
        return Err(idempotency_replay_response_status(
            "write_receipt_json source_lsn must be non-empty",
        ));
    }
    if receipt.source_lsn != receipt.source_lsn.trim()
        || receipt.source_lsn.chars().any(char::is_whitespace)
    {
        return Err(idempotency_replay_response_status(
            "write_receipt_json source_lsn must not include whitespace",
        ));
    }
    if receipt.source_lsn.chars().any(char::is_control) {
        return Err(idempotency_replay_response_status(
            "write_receipt_json source_lsn must not contain control characters",
        ));
    }
    if receipt.manifest_checksum.trim().is_empty() {
        return Err(idempotency_replay_response_status(
            "write_receipt_json manifest_checksum must be non-empty",
        ));
    }
    if receipt.manifest_checksum != receipt.manifest_checksum.trim() {
        return Err(idempotency_replay_response_status(
            "write_receipt_json manifest_checksum must not include surrounding whitespace",
        ));
    }
    validate_idempotency_sha256_token(
        "write_receipt_json manifest_checksum",
        &receipt.manifest_checksum,
        false,
    )?;
    for (index, task_id) in receipt.projection_task_ids.iter().enumerate() {
        if task_id.trim().is_empty()
            || task_id != task_id.trim()
            || task_id.chars().any(char::is_whitespace)
        {
            return Err(idempotency_replay_response_status(format!(
                "write_receipt_json projection_task_ids[{index}] must be non-empty and contain no whitespace"
            )));
        }
        if task_id.chars().any(char::is_control) {
            return Err(idempotency_replay_response_status(format!(
                "write_receipt_json projection_task_ids[{index}] must not contain control characters"
            )));
        }
    }
    Ok(())
}

const IDEMPOTENCY_WRITE_RECEIPT_FIELDS: [&str; 5] = [
    "source_lsn",
    "outbox_seq",
    "projection_task_ids",
    "manifest_checksum",
    "written_at_unix_ms",
];

fn validate_idempotency_replay_write_receipt_object(
    write_receipt_json: &str,
) -> Result<(), tonic::Status> {
    let value = serde_json::from_str::<JsonValue>(write_receipt_json).map_err(|err| {
        idempotency_replay_response_status(format!("invalid write_receipt_json: {err}"))
    })?;
    let Some(object) = value.as_object() else {
        return Err(idempotency_replay_response_status(
            "write_receipt_json must be a JSON object",
        ));
    };
    for field in IDEMPOTENCY_WRITE_RECEIPT_FIELDS {
        if !object.contains_key(field) {
            return Err(idempotency_replay_response_status(format!(
                "write_receipt_json missing field {field}"
            )));
        }
    }
    for field in object.keys() {
        if !IDEMPOTENCY_WRITE_RECEIPT_FIELDS.contains(&field.as_str()) {
            return Err(idempotency_replay_response_status(format!(
                "write_receipt_json unexpected field {field}"
            )));
        }
    }
    Ok(())
}

fn idempotency_replay_write_receipt_from_raw(
    raw: &str,
) -> Result<crate::runtime::consistency::WriteReceipt, tonic::Status> {
    let write_receipt = serde_json::from_str::<crate::runtime::consistency::WriteReceipt>(raw)
        .map_err(|err| {
            idempotency_replay_response_status(format!("invalid write_receipt_json: {err}"))
        })?;
    validate_idempotency_replay_write_receipt(&write_receipt)?;
    Ok(write_receipt)
}

fn idempotency_replay_write_receipt(
    prior: &JsonValue,
) -> Result<(String, crate::runtime::consistency::WriteReceipt), tonic::Status> {
    let write_receipt_json = idempotency_replay_string(prior, "write_receipt_json", false)?;
    if write_receipt_json != write_receipt_json.trim() {
        return Err(idempotency_replay_response_status(
            "write_receipt_json must not include surrounding whitespace",
        ));
    }
    validate_idempotency_json_no_duplicate_keys(
        "write_receipt_json",
        write_receipt_json.as_bytes(),
    )?;
    validate_idempotency_replay_write_receipt_object(&write_receipt_json)?;
    let write_receipt = idempotency_replay_write_receipt_from_raw(&write_receipt_json)?;
    Ok((write_receipt_json, write_receipt))
}

/// Reconstruct a `MutationResponse` (with `was_duplicate = true`) from a dedup
/// row's stored summary on the replay path. Corrupt/incomplete summaries fail
/// closed instead of returning a misleading empty duplicate response.
fn mutation_response_from_idempotency_json(
    prior: &JsonValue,
) -> Result<MutationResponse, tonic::Status> {
    let (write_receipt_json, write_receipt) = idempotency_replay_write_receipt(prior)?;
    Ok(MutationResponse {
        mutation_id: idempotency_replay_mutation_id(prior)?,
        resource_uri: idempotency_replay_resource_uri(prior)?,
        checksum_sha256: idempotency_replay_checksum(prior)?,
        record_json: idempotency_replay_record_json(prior)?,
        affected_rows: idempotency_replay_i64(prior, "affected_rows")?,
        was_duplicate: true,
        // Older receipts predate revision persistence; a present malformed
        // value is corruption and must not be silently treated as absent.
        revision: if prior.get("revision").is_some() {
            idempotency_replay_string(prior, "revision", true)?
        } else {
            String::new()
        },
        // Absent in receipts of earlier versions, which had no such write.
        unchanged: prior
            .get("unchanged")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false),
        write_receipt_json,
        write_receipt: Some(write_receipt.to_proto()),
        ..MutationResponse::default()
    })
}

fn mutation_response_from_idempotency_json_for_claim(
    prior: &JsonValue,
    tenant_id: &str,
    project_id: &str,
    message_type: &str,
) -> Result<MutationResponse, tonic::Status> {
    idempotency_replay_scope_matches_claim(prior, tenant_id, project_id, message_type)?;
    let response = mutation_response_from_idempotency_json(prior)?;
    idempotency_replay_resource_uri_matches_claim(&response.resource_uri, tenant_id, message_type)?;
    Ok(response)
}

/// Add convention/env-derived Tier 4+ runtime instances that are not expressible
/// as legacy top-level config blocks. Explicit file/env `backend_instances`
/// remain authoritative: if the operator declared any instance for a backend,
/// this helper does not add a default for that backend.
fn merge_runtime_env_backend_instances(instance_config: &mut BackendInstanceConfig) {
    let env_instances = BackendInstanceConfig::from_env();
    merge_runtime_backend_instances(instance_config, env_instances);
    instance_config.resolve_env_dsns();
}

fn merge_runtime_backend_instances(
    instance_config: &mut BackendInstanceConfig,
    env_instances: BackendInstanceConfig,
) {
    for env_instance in env_instances.instances {
        let Some(kind) = env_instance.canonical_backend() else {
            continue;
        };
        if !matches!(
            kind,
            crate::backend::BackendKind::Mongodb | crate::backend::BackendKind::Clickhouse
        ) {
            continue;
        }
        if !env_instance.enabled || !env_instance.is_configured() {
            continue;
        }
        if instance_config
            .instances
            .iter()
            .any(|instance| instance.canonical_backend() == Some(kind.clone()))
        {
            continue;
        }
        instance_config.instances.push(env_instance);
    }
}

// ── Per-backend register functions (U2 step 3) ────────────────────────────────
//
// Each `register_*` mirrors the inline setup block it replaced. The plugin's
// `register` method just calls the matching function here; from_config drives
// the whole list through `for plugin in all_plugins() { plugin.register(ctx) }`.

const PROJECTION_SYSTEM_STORE_OPT_IN_ENV: &str = "UDB_ALLOW_PROJECTION_SYSTEM_STORE";

fn projection_system_store_opt_in_enabled() -> bool {
    projection_system_store_opt_in_value(std::env::var(PROJECTION_SYSTEM_STORE_OPT_IN_ENV).ok())
}

fn projection_system_store_opt_in_value(value: Option<String>) -> bool {
    matches!(value.as_deref().map(str::trim), Some("1"))
}

fn full_canonical_store_requires_opt_in(kind: &crate::backend::BackendKind) -> bool {
    !kind.role().can_host_system_tables() || matches!(kind, crate::backend::BackendKind::Clickhouse)
}

fn ensure_full_canonical_store_registration_allowed(
    kind: crate::backend::BackendKind,
) -> Result<(), String> {
    if !full_canonical_store_requires_opt_in(&kind) || projection_system_store_opt_in_enabled() {
        return Ok(());
    }
    Err(format!(
        "{kind:?} canonical SystemStores registration refused: backend role is '{}' \
         and/or the store has a single-writer caveat; set {PROJECTION_SYSTEM_STORE_OPT_IN_ENV}=1 \
         to opt in explicitly",
        kind.role().as_str()
    ))
}

async fn ensure_full_system_store_tables<S>(store: &S) -> Result<(), String>
where
    S: crate::runtime::canonical_store::SystemStores + ?Sized,
{
    crate::runtime::canonical_store::CanonicalStore::ensure_system_tables(store).await?;
    crate::runtime::canonical_store::system_store::ProjectionTaskStore::ensure_projection_tables(
        store,
    )
    .await
    .map_err(|err| format!("ensure_projection_tables failed: {err}"))?;
    crate::runtime::canonical_store::system_store::SagaStore::ensure_saga_tables(store)
        .await
        .map_err(|err| format!("ensure_saga_tables failed: {err}"))?;
    crate::runtime::canonical_store::system_store::AdminAuditStore::ensure_admin_audit_tables(
        store,
    )
    .await
    .map_err(|err| format!("ensure_admin_audit_tables failed: {err}"))?;
    crate::runtime::canonical_store::system_store::MigrationAuditStore::ensure_migration_audit_tables(
        store,
    )
    .await
    .map_err(|err| format!("ensure_migration_audit_tables failed: {err}"))?;
    Ok(())
}

fn pg_outbox_receipt_store_mismatch(
    pg_write_path_configured: bool,
    default_store: Option<(&str, &str)>,
) -> Option<String> {
    if !pg_write_path_configured {
        return None;
    }
    let Some((backend, instance)) = default_store else {
        return None;
    };
    if backend.eq_ignore_ascii_case("postgres") && instance == "primary" {
        return None;
    }
    Some(format!(
        "production outbox consistency assertion failed: native services write directly to the \
         primary Postgres outbox, but write receipts would read outbox_max_seq from \
         {backend}:{instance}; configure the primary Postgres SystemStores as the default or \
         disable the PG direct outbox path"
    ))
}

fn assert_pg_outbox_receipt_store_consistency(runtime: &DataBrokerRuntime) {
    let default_store = runtime.default_system_stores();
    let default_store_labels = default_store.as_ref().map(|store| {
        (
            crate::runtime::canonical_store::CanonicalStore::backend_label(store.as_ref()),
            crate::runtime::canonical_store::CanonicalStore::instance_name(store.as_ref()),
        )
    });
    if let Some(message) =
        pg_outbox_receipt_store_mismatch(runtime.pg_pool.is_some(), default_store_labels)
    {
        panic!("{message}");
    }
}

/// Operator-declared deployment tier (`UDB_DEPLOYMENT_TIER`), resolved EXACTLY
/// once (master-plan 3.5). `None` = no tier declared, so the startup tier floor
/// is not enforced (the dev default). An unrecognised non-empty value is a hard
/// startup failure — the operator clearly intended to declare a tier.
pub(crate) fn declared_deployment_tier() -> Option<crate::backend::ControlPlaneHaLevel> {
    static DECLARED: std::sync::OnceLock<Option<crate::backend::ControlPlaneHaLevel>> =
        std::sync::OnceLock::new();
    *DECLARED.get_or_init(|| {
        let raw = std::env::var("UDB_DEPLOYMENT_TIER").ok()?;
        if raw.trim().is_empty() {
            return None;
        }
        match crate::backend::ControlPlaneHaLevel::parse_deployment_tier(&raw) {
            Some(tier) => Some(tier),
            // Fail-closed: a typo'd tier must not silently degrade to "no floor".
            None => panic!(
                "UDB_DEPLOYMENT_TIER='{}' is not a recognised deployment tier \
                 (expected one of dev_single_node|system_store_capable|ha_canonical)",
                raw.trim()
            ),
        }
    })
}

/// Pure deployment-tier floor check (master-plan 3.5). Returns the registered
/// canonical stores whose control-plane HA level is BELOW the operator-declared
/// deployment tier. Mirrors `SecurityConfig::validate_compliance_profile`'s
/// shape — `Ok(())` when every store satisfies the floor, else the
/// human-readable violations. No I/O, no env reads; unit-testable in isolation.
fn validate_deployment_tier_floor(
    declared: crate::backend::ControlPlaneHaLevel,
    registered: &[(String, crate::backend::ControlPlaneHaLevel)],
) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();
    for (label, level) in registered {
        if *level < declared {
            errors.push(format!(
                "canonical store '{label}' has control-plane HA level '{}', below the declared \
                 deployment tier '{}' (UDB_DEPLOYMENT_TIER) — refusing to start",
                level.as_str(),
                declared.as_str(),
            ));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Startup deployment-tier gate (master-plan 3.5). When the operator declares a
/// minimum `UDB_DEPLOYMENT_TIER`, refuse to start if any canonical store
/// registered below it — a misconfiguration must fail at boot, not at 3am.
/// Fail-closed: like [`assert_pg_outbox_receipt_store_consistency`] above, a
/// violation aborts runtime construction rather than degrading silently. The
/// per-backend classification is read from the single source of truth,
/// `BackendKind::control_plane_ha_level()`.
fn assert_deployment_tier_floor(runtime: &DataBrokerRuntime) {
    let Some(declared) = declared_deployment_tier() else {
        return;
    };
    let registered_levels: Vec<(String, crate::backend::ControlPlaneHaLevel)> = runtime
        .canonical_stores
        .lock()
        .map(|stores| {
            stores
                .registered_keys()
                .into_iter()
                .filter_map(|(label, instance)| {
                    crate::backend::BackendKind::from_store_kind("", &label)
                        .or_else(|| crate::backend::BackendKind::from_token(&label))
                        .map(|kind| (format!("{label}:{instance}"), kind.control_plane_ha_level()))
                })
                .collect()
        })
        .unwrap_or_default();
    if let Err(violations) = validate_deployment_tier_floor(declared, &registered_levels) {
        panic!(
            "deployment tier '{}' not satisfied at startup: {}",
            declared.as_str(),
            violations.join("; ")
        );
    }
}

#[cfg(test)]
mod setup_data_validation_tests {
    use super::{
        empty_object_stream_status, enforce_require_affected, es_payload_filter_terms,
        gcs_feature_status, invalid_part_count_status, invalid_presign_ttl_status,
        json_values_match, no_object_store_feature_status, object_instance_missing_status,
        parse_vector_search_response, pinecone_metadata_filter, qdrant_vector_feature_status,
        s3_object_feature_status, setup_data_internal_status, text_search_dispatch_spec,
        typed_values_match, unknown_message_type_status, unsupported_object_backend_status,
        unsupported_presign_method_status, vector_hybrid_qdrant_only_status,
        vector_search_dispatch_spec, vector_upsert_dispatch_spec, weaviate_where_arg,
    };
    use crate::proto::{ErrorDetail, ErrorKind, VectorPointMutation, VectorSearchRequest};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
    use serde_json::json;

    /// Pin: the PUT handler stamps `server_side_encryption: true` into the object
    /// request spec only when the plan requires it, without disturbing the other
    /// spec fields. The S3 executor reads exactly this flag to request SSE-S3, so
    /// dropping the stamp reintroduces the silent-plaintext bug.
    #[test]
    fn object_request_json_require_sse_sets_the_flag() {
        let base = super::object_request_json("put", "bkt", "key/1", "text/plain");
        // Pre-fix shape carries no SSE flag.
        let before: serde_json::Value = serde_json::from_str(&base).unwrap();
        assert!(before.get("server_side_encryption").is_none());

        let stamped = super::object_request_json_require_sse(&base);
        let after: serde_json::Value = serde_json::from_str(&stamped).unwrap();
        assert_eq!(after["server_side_encryption"], serde_json::json!(true));
        // Other fields survive the stamp.
        assert_eq!(after["bucket"], serde_json::json!("bkt"));
        assert_eq!(after["object_key"], serde_json::json!("key/1"));
        assert_eq!(after["content_type"], serde_json::json!("text/plain"));
    }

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
        assert_eq!(detail.backend, "setup_data");
        assert_eq!(detail.operation, operation);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn go005_cas_value_match_is_numeric_coercing() {
        use serde_json::json;
        // The int-vs-float trap: a Struct-carried assertion arrives as f64, the
        // decoded row column as an integer — they must still compare equal.
        assert!(json_values_match(&json!(8), &json!(8.0)));
        assert!(json_values_match(&json!(8.0), &json!(8)));
        assert!(json_values_match(&json!(7), &json!(7)));
        // Genuine mismatches (the losing CAS writer) must NOT match.
        assert!(!json_values_match(&json!(7), &json!(8)));
        assert!(!json_values_match(&json!(7), &json!(8.0)));
        // Non-numeric values fall back to exact equality.
        assert!(json_values_match(&json!("ACTIVE"), &json!("ACTIVE")));
        assert!(!json_values_match(&json!("ACTIVE"), &json!("RETIRED")));
        assert!(json_values_match(&json!(true), &json!(true)));
        assert!(!json_values_match(&json!(true), &json!(false)));
        // A present value never matches an absent (null) assertion target.
        assert!(!json_values_match(&serde_json::Value::Null, &json!(1)));
    }

    #[test]
    fn require_affected_refuses_any_other_row_count_with_its_reason() {
        assert!(enforce_require_affected(0, 0).is_ok());
        assert!(enforce_require_affected(0, 7).is_ok());
        assert!(enforce_require_affected(1, 1).is_ok());
        for affected in [0, 2] {
            let err = enforce_require_affected(1, affected).unwrap_err();
            assert_eq!(err.code(), tonic::Code::NotFound);
            assert_eq!(
                crate::runtime::error_reasons::reason_of(&err).as_deref(),
                Some("UDB_NO_ROWS_AFFECTED")
            );
        }
    }

    #[test]
    fn cas_compares_values_by_column_type_not_text() {
        let ts = Some("TIMESTAMPTZ");
        assert!(typed_values_match(
            &json!("2026-10-07T09:30:00.12Z"),
            &json!("2026-10-07T09:30:00.120000+00:00"),
            ts
        ));
        assert!(!typed_values_match(
            &json!("2026-10-07T09:30:00.12Z"),
            &json!("2026-10-07T09:30:00.13Z"),
            ts
        ));
        let naive = Some("TIMESTAMP");
        assert!(typed_values_match(
            &json!("2026-10-07 09:30:00.5"),
            &json!("2026-10-07T09:30:00.500"),
            naive
        ));
        let numeric = Some("NUMERIC(12,2)");
        assert!(typed_values_match(&json!("12.50"), &json!(12.5), numeric));
        assert!(typed_values_match(&json!("12.50"), &json!("12.5"), numeric));
        // Integers: an SDK's exact string form equals the read path's number.
        let bigint = Some("BIGINT");
        assert!(typed_values_match(&json!(0), &json!("0"), bigint));
        assert!(typed_values_match(
            &json!("9007199254740993"),
            &json!("9007199254740993"),
            bigint
        ));
        assert!(!typed_values_match(&json!(7), &json!("0"), bigint));
        assert!(typed_values_match(&json!(5), &json!(" 5"), Some("INTEGER")));
        assert!(!typed_values_match(
            &json!("12.50"),
            &json!("12.51"),
            numeric
        ));
        assert!(typed_values_match(
            &json!("AB"),
            &json!("AB  "),
            Some("CHAR(4)")
        ));
        assert!(!typed_values_match(
            &json!("AB"),
            &json!("AB  "),
            Some("VARCHAR(4)")
        ));
        assert!(typed_values_match(
            &json!("0192F0C4-0000-7000-8000-000000000001"),
            &json!("0192f0c4-0000-7000-8000-000000000001"),
            Some("UUID")
        ));
        assert!(typed_values_match(
            &json!({"a": [1, 2]}),
            &json!("{\"a\": [1, 2]}"),
            Some("JSONB")
        ));
        assert!(typed_values_match(
            &json!(["2026-10-07T09:30:00Z", null]),
            &json!(["2026-10-07T09:30:00.000Z", null]),
            Some("TIMESTAMPTZ[]")
        ));
        assert!(typed_values_match(
            &json!("2026-10-07"),
            &json!("2026-10-07"),
            Some("DATE")
        ));
        assert!(!typed_values_match(&json!(null), &json!("x"), Some("TEXT")));
        assert!(typed_values_match(
            &json!(null),
            &json!(null),
            Some("NUMERIC")
        ));
        // Values that do not parse as the column type compare as JSON.
        assert!(typed_values_match(&json!("n/a"), &json!("n/a"), numeric));
        assert!(typed_values_match(&json!(8), &json!(8.0), None));
    }

    #[test]
    fn setup_data_boundary_validation_carries_field_violations() {
        assert_single_field_violation(
            &unknown_message_type_status(),
            "message_type",
            "must match a manifest table message type",
        );
        assert_single_field_violation(
            &empty_object_stream_status(),
            "stream",
            "object upload stream must contain at least one chunk",
        );
        assert_single_field_violation(
            &unsupported_presign_method_status(),
            "method",
            "presigned URLs support only PUT or GET",
        );
        assert_single_field_violation(
            &invalid_part_count_status(),
            "part_count",
            "multipart upload part_count must be positive",
        );
        assert_single_field_violation(
            &invalid_presign_ttl_status("too long"),
            "ttl_seconds",
            "must produce a valid presign expiration",
        );
    }

    #[test]
    fn setup_data_vector_object_capability_refusals_carry_detail() {
        assert_capability_detail(
            &qdrant_vector_feature_status("vector_search"),
            "qdrant",
            "vector_search",
            "qdrant_feature",
            "qdrant/vector feature is not enabled",
        );
        assert_capability_detail(
            &vector_hybrid_qdrant_only_status("pinecone"),
            "qdrant",
            "vector_hybrid_search",
            "qdrant_backend",
            "vector hybrid search is only wired for qdrant, not 'pinecone'",
        );
        assert_capability_detail(
            &no_object_store_feature_status("put_object"),
            "object_store",
            "put_object",
            "object_store_feature",
            "no object-store feature (s3/gcs/azureblob) is enabled",
        );
        assert_capability_detail(
            &s3_object_feature_status("generate_presigned_url"),
            "s3",
            "generate_presigned_url",
            "s3_feature",
            "s3/object-store feature is not enabled",
        );
        assert_capability_detail(
            &gcs_feature_status("get_object"),
            "gcs",
            "get_object",
            "gcs_feature",
            "gcs feature is not enabled",
        );
        assert_capability_detail(
            &object_instance_missing_status("gcs", "put_object", "archive"),
            "gcs",
            "put_object",
            "configured_instance",
            "gcs instance 'archive' is not configured",
        );
        assert_capability_detail(
            &unsupported_object_backend_status("put_object", "postgres"),
            "postgres",
            "put_object",
            "supported_object_backend",
            "unsupported object backend 'postgres'",
        );
    }

    #[test]
    fn setup_data_typed_dispatch_backend_refusals_carry_capability_detail() {
        let vector_search = vector_search_dispatch_spec(
            "redis",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: vec![0.1, 0.2],
                filter: None,
                limit: 10,
                score_threshold: 0.0,
                with_payload: false,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
        )
        .expect_err("unsupported typed vector backend must fail closed");
        assert_capability_detail(
            &vector_search,
            "redis",
            "typed_vector_search",
            "typed_vector_search_backend",
            "typed vector search is not wired for backend 'redis'",
        );

        let vector_upsert = vector_upsert_dispatch_spec(
            "redis",
            "Docs",
            &VectorPointMutation {
                id: "p1".to_string(),
                vector: vec![0.1, 0.2],
                payload: None,
                vector_name: String::new(),
            },
        )
        .expect_err("unsupported typed vector upsert backend must fail closed");
        assert_capability_detail(
            &vector_upsert,
            "redis",
            "typed_vector_upsert",
            "typed_vector_upsert_backend",
            "typed vector upsert is not wired for backend 'redis'",
        );
    }

    #[test]
    fn setup_data_internal_status_carries_typed_detail() {
        assert_internal_detail(
            &setup_data_internal_status("select_query", "PostgreSQL select failed: broken"),
            "select_query",
            "PostgreSQL select failed: broken",
        );
        assert_internal_detail(
            &setup_data_internal_status(
                "idempotency_replay_response",
                "idempotency replay response invalid: broken",
            ),
            "idempotency_replay_response",
            "idempotency replay response invalid: broken",
        );
    }

    #[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
    #[test]
    fn setup_data_typed_object_backend_refusal_carries_capability_detail() {
        assert_capability_detail(
            &super::typed_object_backend_required_status("postgres"),
            "postgres",
            "typed_object_rpc",
            "object_store_backend",
            "typed object RPCs require an object-store backend, but the store is configured for 'postgres'",
        );
    }

    #[test]
    fn es_vector_search_injects_the_tenant_filter() {
        // Regression (cross-tenant read leak): the Elasticsearch arm previously
        // ran `match_all` and ignored `request.filter`, returning other tenants'
        // documents. The generated `_search` body must now AND in a `term`
        // filter on `payload._tenant_id.keyword` for the caller's tenant, with
        // the vector similarity preserved under `bool.must`.
        let filter = crate::runtime::executor_utils::json_to_struct(&serde_json::json!({
            "must": [{ "key": "_tenant_id", "match": { "value": "acme" } }]
        }));
        let spec = vector_search_dispatch_spec(
            "elasticsearch",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: vec![0.1, 0.2],
                filter,
                limit: 10,
                score_threshold: 0.0,
                with_payload: true,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
        )
        .expect("es vector search spec");
        let json: serde_json::Value = serde_json::from_str(&spec).expect("spec json");
        assert_eq!(
            json["body"]["query"]["bool"]["filter"],
            serde_json::json!([{ "term": { "payload._tenant_id.keyword": "acme" } }]),
            "ES vector search must scope to the caller's tenant"
        );
        assert!(
            json["body"]["query"]["bool"]["must"][0]["script_score"].is_object(),
            "the vector similarity must still be applied"
        );
    }

    #[test]
    fn es_vector_search_without_a_filter_adds_no_terms() {
        // No filter (direct, non-tenant-scoped caller) → empty filter list, i.e.
        // unchanged from the historical behavior; the search-service path always
        // supplies the tenant filter (fail-closed) so this branch is not a leak.
        let spec = vector_search_dispatch_spec(
            "elasticsearch",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: vec![0.1],
                filter: None,
                limit: 5,
                score_threshold: 0.0,
                with_payload: false,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
        )
        .expect("es vector search spec");
        let json: serde_json::Value = serde_json::from_str(&spec).expect("spec json");
        assert_eq!(
            json["body"]["query"]["bool"]["filter"],
            serde_json::json!([])
        );
    }

    fn tenant_scoped_filter() -> Option<prost_types::Struct> {
        crate::runtime::executor_utils::json_to_struct(&serde_json::json!({
            "must": [{ "key": "_tenant_id", "match": { "value": "acme" } }]
        }))
    }

    #[test]
    fn es_full_text_search_builds_multi_match_and_tenant_filter() {
        // SEARCH_MODE_TEXT (lexical-only, no query vector): the generated ES
        // `_search` must carry a BM25 `multi_match` over `payload.*` AND AND-in a
        // `term` filter on `payload._tenant_id.keyword` for the caller's tenant
        // (the security boundary), mirroring the vector arm. `query_text` is
        // threaded separately because VectorSearchRequest has no text field.
        let spec = text_search_dispatch_spec(
            "elasticsearch",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: Vec::new(),
                filter: tenant_scoped_filter(),
                limit: 7,
                score_threshold: 0.0,
                with_payload: true,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
            "quarterly revenue",
        )
        .expect("es full-text search spec");
        let json: serde_json::Value = serde_json::from_str(&spec).expect("spec json");
        assert_eq!(json["body"]["size"], serde_json::json!(7));
        let multi_match = &json["body"]["query"]["bool"]["must"][0]["multi_match"];
        assert_eq!(
            multi_match["query"],
            serde_json::json!("quarterly revenue"),
            "the lexical query text must be applied"
        );
        assert_eq!(multi_match["fields"], serde_json::json!(["payload.*"]));
        assert_eq!(
            json["body"]["query"]["bool"]["filter"],
            serde_json::json!([{ "term": { "payload._tenant_id.keyword": "acme" } }]),
            "ES full-text search must scope to the caller's tenant"
        );
    }

    #[test]
    fn es_full_text_search_without_a_filter_adds_no_terms() {
        // No filter (direct, non-tenant-scoped caller) → empty filter list; the
        // search-service path always supplies the tenant filter (fail-closed) so
        // this branch is not a leak. A non-positive limit falls back to 10.
        let spec = text_search_dispatch_spec(
            "elasticsearch",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: Vec::new(),
                filter: None,
                limit: 0,
                score_threshold: 0.0,
                with_payload: false,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
            "hello",
        )
        .expect("es full-text search spec");
        let json: serde_json::Value = serde_json::from_str(&spec).expect("spec json");
        assert_eq!(
            json["body"]["query"]["bool"]["filter"],
            serde_json::json!([])
        );
        assert_eq!(json["body"]["size"], serde_json::json!(10));
    }

    #[test]
    fn text_search_unsupported_backend_fails_closed() {
        // Qdrant text-only (and every non-ES backend) must fail closed with a
        // typed capability detail rather than routing a degraded/empty query.
        let err = text_search_dispatch_spec(
            "qdrant",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: Vec::new(),
                filter: None,
                limit: 10,
                score_threshold: 0.0,
                with_payload: false,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
            "hello",
        )
        .expect_err("qdrant text-only full-text search must fail closed");
        assert_capability_detail(
            &err,
            "qdrant",
            "typed_full_text_search",
            "typed_full_text_search_backend",
            "typed full-text search is not wired for backend 'qdrant'",
        );
    }

    #[test]
    fn weaviate_vector_search_injects_the_tenant_where() {
        // Regression: the Weaviate arm ignored request.filter (same cross-tenant
        // leak class as ES). The GraphQL must now carry a `where` scoping to the
        // caller's tenant.
        let spec = vector_search_dispatch_spec(
            "weaviate",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: vec![0.1, 0.2],
                filter: tenant_scoped_filter(),
                limit: 10,
                score_threshold: 0.0,
                with_payload: true,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
        )
        .expect("weaviate vector search spec");
        let json: serde_json::Value = serde_json::from_str(&spec).expect("spec json");
        let query = json["body"]["query"].as_str().expect("graphql query");
        assert!(
            query.contains("where:") && query.contains("_tenant_id") && query.contains("acme"),
            "weaviate query must scope to the tenant: {query}"
        );
    }

    #[test]
    fn pinecone_vector_search_injects_the_tenant_filter() {
        // Regression: the Pinecone arm ignored request.filter. The /query body must
        // now AND a metadata filter on the caller's tenant.
        let spec = vector_search_dispatch_spec(
            "pinecone",
            &VectorSearchRequest {
                context: None,
                collection: "Docs".to_string(),
                vector: vec![0.1, 0.2],
                filter: tenant_scoped_filter(),
                limit: 10,
                score_threshold: 0.0,
                with_payload: true,
                with_vector: false,
                vector_name: String::new(),
                quantization_rescore: false,
            },
        )
        .expect("pinecone vector search spec");
        let json: serde_json::Value = serde_json::from_str(&spec).expect("spec json");
        // The logical collection is AND'd with the tenant scope: one Pinecone
        // index backs every collection.
        assert_eq!(
            json["body"]["filter"],
            serde_json::json!({
                "$and": [
                    { "_collection": { "$eq": "Docs" } },
                    { "_tenant_id": { "$eq": "acme" } }
                ]
            }),
            "pinecone query must scope to the tenant and the collection"
        );
    }

    #[cfg(feature = "qdrant")]
    #[test]
    fn stamp_generic_vector_point_payloads_tags_every_point() {
        // The generic (non-Qdrant) dispatch must stamp the tenant/project tag the
        // ES search then filters on — mirroring the Qdrant write-time stamp.
        use crate::proto::VectorUpsertRequest;
        let req = VectorUpsertRequest {
            context: None,
            collection: "Docs".to_string(),
            points: vec![VectorPointMutation {
                id: "p1".to_string(),
                vector: vec![0.1],
                payload: crate::runtime::executor_utils::json_to_struct(
                    &serde_json::json!({ "body": "hi" }),
                ),
                vector_name: String::new(),
            }],
            idempotency_key: String::new(),
        };
        let stamped = super::stamp_generic_vector_point_payloads(&req, "acme", "billing");
        let payload = crate::runtime::executor_utils::struct_to_json(
            stamped.points[0]
                .payload
                .as_ref()
                .expect("stamped payload present"),
        );
        assert_eq!(payload["_tenant_id"], serde_json::json!("acme"));
        assert_eq!(payload["_project_id"], serde_json::json!("billing"));
        // The original payload field survives the stamp.
        assert_eq!(payload["body"], serde_json::json!("hi"));
    }

    fn parent_window_filter() -> Option<prost_types::Struct> {
        crate::runtime::executor_utils::json_to_struct(&serde_json::json!({
            "must": [
                { "key": "_tenant_id", "match": { "value": "acme" } },
                { "key": "_parent_pk", "match": { "any": ["row-1", "row-2"] } }
            ]
        }))
    }

    #[test]
    fn es_filter_translates_match_any_into_a_terms_clause() {
        // The parent-window gather scopes `_parent_pk` with `match.any`; previously
        // `struct_filter_equality_terms` skipped it (no `value`) so the gather ran
        // UNSCOPED. It must now become an ES `terms` clause over the OR-set while the
        // tenant equality stays a `term` — both within the tenant.
        let clauses =
            es_payload_filter_terms(parent_window_filter().as_ref()).expect("es filter translates");
        assert!(
            clauses.contains(&serde_json::json!({
                "term": { "payload._tenant_id.keyword": "acme" }
            })),
            "tenant equality term must remain: {clauses:?}"
        );
        assert!(
            clauses.contains(&serde_json::json!({
                "terms": { "payload._parent_pk.keyword": ["row-1", "row-2"] }
            })),
            "match.any must become a terms clause, not be dropped: {clauses:?}"
        );
    }

    #[test]
    fn weaviate_where_translates_match_any_into_an_or() {
        // `match.any` → a weaviate `Or` of `Equal` operands so the gather stays
        // scoped; combined with the tenant equality under a top-level `And`.
        let arg = weaviate_where_arg(parent_window_filter().as_ref())
            .expect("weaviate filter translates");
        assert!(arg.contains("operator: And"), "combined under And: {arg}");
        assert!(arg.contains("operator: Or"), "any-set becomes an Or: {arg}");
        assert!(
            arg.contains("row-1") && arg.contains("row-2"),
            "both any values present: {arg}"
        );
        assert!(arg.contains("_tenant_id"), "tenant scope preserved: {arg}");
    }

    #[test]
    fn pinecone_filter_translates_match_any_into_in() {
        // `match.any` → Pinecone `$in`; tenant equality stays `$eq`. The two are
        // separate `$and` operands (never one merged key map), so neither clause
        // can replace the other.
        let filter = pinecone_metadata_filter(parent_window_filter().as_ref())
            .expect("pinecone filter translates");
        assert_eq!(
            filter,
            serde_json::json!({
                "$and": [
                    { "_tenant_id": { "$eq": "acme" } },
                    { "_parent_pk": { "$in": ["row-1", "row-2"] } }
                ]
            }),
            "match.any must become a $in set, not be dropped"
        );
    }

    #[test]
    fn es_vector_hits_unwrap_nested_payload_and_normalize_cosine() {
        // ES upserts store `{ "vector":[…], "payload":{…stamped…} }`. The vector-arm
        // hit must (a) lift the nested `payload` object as the point payload — so the
        // stamped provenance/tenant keys sit at the top level like qdrant — (b) NOT
        // return the raw dense `vector`, and (c) subtract the `+1.0` cosine offset so
        // the score is a comparable cosine (`1.6 → 0.6`).
        let raw = serde_json::json!({
            "hits": { "hits": [{
                "_id": "row-1#chunk:0",
                "_score": 1.6,
                "_source": {
                    "vector": [0.1, 0.2, 0.3],
                    "payload": {
                        "_tenant_id": "acme",
                        "_parent_pk": "row-1",
                        "_chunk_text": "hello"
                    }
                }
            }] }
        })
        .to_string();
        let set = parse_vector_search_response("elasticsearch", &raw, true)
            .expect("es vector response parses");
        assert_eq!(set.points.len(), 1);
        let point = &set.points[0];
        assert_eq!(point.id, "row-1#chunk:0");
        assert!(
            (point.score - 0.6).abs() < 1e-5,
            "cosine offset must be stripped: {}",
            point.score
        );
        assert!(point.vector.is_empty(), "dense vector must not be returned");
        let payload = crate::runtime::executor_utils::struct_to_json(
            point.payload.as_ref().expect("payload lifted"),
        );
        assert_eq!(payload["_tenant_id"], serde_json::json!("acme"));
        assert_eq!(payload["_parent_pk"], serde_json::json!("row-1"));
        assert_eq!(payload["_chunk_text"], serde_json::json!("hello"));
        // The raw dense vector must NOT leak into the caller-facing payload.
        assert!(payload.get("vector").is_none(), "vector leaked: {payload}");
    }

    #[test]
    fn es_text_hits_pass_bm25_score_through_unchanged() {
        // The text/BM25 arm passes `es_cosine_offset = false`: `_score` is relevance,
        // not offset cosine, so it must NOT have 1.0 subtracted.
        let raw = serde_json::json!({
            "hits": { "hits": [{
                "_id": "row-9",
                "_score": 4.25,
                "_source": { "payload": { "_tenant_id": "acme" } }
            }] }
        })
        .to_string();
        let set =
            parse_vector_search_response("elasticsearch", &raw, false).expect("es text parses");
        assert!((set.points[0].score - 4.25).abs() < 1e-5);
    }

    #[test]
    fn weaviate_hits_parse_into_points_with_cosine_score_and_payload() {
        // Regression (hollow): the weaviate arm returned `Vec::new()` so every
        // retrieval was empty even though the query dispatched. It must now parse the
        // GraphQL `data.Get.<class>` array: id from `_additional.id`, cosine score
        // from `distance` (`1 - 0.2 = 0.8`), and the stored properties (minus the
        // reserved `_additional`) as the point payload.
        let raw = serde_json::json!({
            "data": { "Get": { "UdbDocs": [{
                "_additional": { "id": "row-7", "distance": 0.2, "certainty": 0.9 },
                "_tenant_id": "acme",
                "_project_id": "billing"
            }] } }
        })
        .to_string();
        let set = parse_vector_search_response("weaviate", &raw, false)
            .expect("weaviate response parses");
        assert_eq!(set.points.len(), 1, "weaviate hit must not be dropped");
        let point = &set.points[0];
        assert_eq!(point.id, "row-7");
        assert!(
            (point.score - 0.8).abs() < 1e-5,
            "cosine distance must map to similarity: {}",
            point.score
        );
        assert!(point.vector.is_empty(), "dense vector must not be returned");
        let payload = crate::runtime::executor_utils::struct_to_json(
            point.payload.as_ref().expect("payload present"),
        );
        assert_eq!(payload["_tenant_id"], serde_json::json!("acme"));
        // The reserved `_additional` metadata must never leak into the payload.
        assert!(
            payload.get("_additional").is_none(),
            "meta leaked: {payload}"
        );
    }
}

#[cfg(test)]
mod setup_data_consistency_tests {
    use super::{
        CONDITIONAL_MUTATION_KEY_REFUSAL, RequestContext, bulk_cas_effective_ceiling,
        bulk_cas_field_precondition_holds, bulk_cas_response_from_idempotency_json,
        conditional_mutation_key, fencing_lease_lost_status, fencing_lock_absent_status,
        full_canonical_store_requires_opt_in, idempotency_claim_sql,
        idempotency_dedup_claim_status, idempotency_dedup_key, idempotency_key_for_dedup,
        idempotency_request_hash_bulk_cas, idempotency_request_hash_delete,
        idempotency_request_hash_update, idempotency_request_hash_upsert,
        idempotency_request_mismatch_status, idempotency_response_persist_row_count_status,
        idempotency_response_persist_sql, merge_runtime_backend_instances,
        mutation_response_from_idempotency_json, mutation_response_from_idempotency_json_for_claim,
        mutation_response_idempotency_json, mutation_response_resource_uri,
        mutation_response_resource_uri_or_fallback, mutation_response_resource_uri_with_conflict,
        pg_outbox_receipt_store_mismatch, pk_equality_values_from_filter, pk_tuple_canonical,
        pk_value_token, projection_system_store_opt_in_value, returned_record_json_or_status,
        row_key_text, row_revision_key, row_revision_precondition_failed_status,
        upsert_resource_identity_source, validate_deployment_tier_floor,
        write_receipt_json_or_status,
    };
    use crate::backend::ControlPlaneHaLevel;
    use crate::proto::{BulkCasItem, ErrorDetail, ErrorKind, MutationResponse, UpsertRequest};
    use crate::runtime::config::{BackendInstance, BackendInstanceConfig, BackendInstanceRole};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
    use base64::Engine as _;

    fn decode_error_detail(status: &tonic::Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed error detail trailer");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    // ── #5 (opaque row revision / ETag) + gate 23/25 unit tests ──────────────

    #[test]
    fn pk_value_token_collapses_int_and_float_forms() {
        // The revision-map key MUST be identical whether a numeric PK arrives as an
        // INTEGER column (`8`) or a google.protobuf.Struct f64 (`8.0`) — otherwise
        // the bump-side key (from the written record) and the read-side key (from
        // the returned row) diverge for integer PKs supplied via a Struct payload.
        assert_eq!(
            pk_value_token(&serde_json::json!(8)),
            pk_value_token(&serde_json::json!(8.0))
        );
        assert_eq!(pk_value_token(&serde_json::json!(8)), "i:8");
        // Strings / genuine floats stay distinct + typed (no "8" == 8 confusion).
        assert_ne!(
            pk_value_token(&serde_json::json!("8")),
            pk_value_token(&serde_json::json!(8))
        );
        assert_eq!(pk_value_token(&serde_json::json!("abc")), "s:abc");
        assert!(pk_value_token(&serde_json::json!(8.5)).starts_with("f:"));
    }

    #[test]
    fn pk_tuple_canonical_is_nul_separated_and_shift_safe() {
        // ("a","bc") vs ("ab","c") must not collide (the NUL boundary prevents a
        // composite PK from being confused with a shifted one).
        let a = pk_tuple_canonical(&[serde_json::json!("a"), serde_json::json!("bc")]);
        let b = pk_tuple_canonical(&[serde_json::json!("ab"), serde_json::json!("c")]);
        assert_ne!(a, b);
    }

    #[test]
    fn composite_key_row_key_carries_no_nul_byte() {
        // Regression: a COMPOSITE primary key is NUL-joined by pk_tuple_canonical,
        // and binding that NUL into the `text` row_key column made PostgreSQL abort
        // every composite-key write ("invalid byte sequence for encoding UTF8:
        // 0x00"). The precondition — the canonical tuple genuinely contains a NUL:
        let composite = pk_tuple_canonical(&[serde_json::json!("t1"), serde_json::json!("k1")]);
        assert!(
            composite.contains('\u{0}'),
            "a multi-column PK must be NUL-joined (the bug precondition)"
        );
        // The fix: the value actually bound to row_key must be free of 0x00, so the
        // bind decode can no longer fail. Without row_key_text this assertion fails.
        let bound = row_key_text(&composite);
        assert!(
            !bound.contains('\u{0}'),
            "row_key value must contain no NUL byte (PostgreSQL text rejects 0x00)"
        );
        // Distinctness is preserved: ("t1","k1") and ("t1k1","") must not collide
        // after sanitization (the whole point of a separator).
        let other = row_key_text(&pk_tuple_canonical(&[
            serde_json::json!("t1k1"),
            serde_json::json!(""),
        ]));
        assert_ne!(
            bound, other,
            "distinct composite keys must stay distinct after NUL→U+001F"
        );
        // A single-column key has no separator, so it round-trips unchanged.
        let single = pk_tuple_canonical(&[serde_json::json!("only")]);
        assert_eq!(row_key_text(&single), single);
    }

    #[test]
    fn row_revision_key_is_scoped_and_never_bare_pk() {
        let pk = "s:row-1";
        let a = row_revision_key("t-a", "p-1", "Invoice", pk);
        assert_ne!(
            a,
            row_revision_key("t-b", "p-1", "Invoice", pk),
            "tenant isolation"
        );
        assert_ne!(
            a,
            row_revision_key("t-a", "p-2", "Invoice", pk),
            "project isolation"
        );
        assert_ne!(
            a,
            row_revision_key("t-a", "p-1", "Payment", pk),
            "message-type isolation"
        );
        assert_eq!(
            a,
            row_revision_key("t-a", "p-1", "Invoice", pk),
            "deterministic"
        );
        assert!(a.starts_with("sha256:"));
        assert!(!a.contains("row-1"), "must never embed the bare PK");
    }

    #[test]
    fn bulk_cas_effective_ceiling_is_bounded() {
        assert_eq!(bulk_cas_effective_ceiling(0), 1000, "unset → server max");
        assert_eq!(
            bulk_cas_effective_ceiling(-5),
            1000,
            "non-positive → server max"
        );
        assert_eq!(bulk_cas_effective_ceiling(10), 10, "explicit under ceiling");
        assert_eq!(
            bulk_cas_effective_ceiling(100_000),
            1000,
            "clamped to server max"
        );
    }

    #[test]
    fn bulk_cas_request_hash_binds_authoritative_inputs() {
        let item = |revision: &str| BulkCasItem {
            filter: None,
            changes: None,
            expected_revision: revision.to_string(),
            expected: None,
            increments: Vec::new(),
        };
        let a = idempotency_request_hash_bulk_cas("Invoice", &[item("1")]);
        assert_eq!(
            a,
            idempotency_request_hash_bulk_cas("Invoice", &[item("1")]),
            "stable for identical batches"
        );
        assert_ne!(
            a,
            idempotency_request_hash_bulk_cas("Invoice", &[item("2")]),
            "revision precondition is authoritative"
        );
        assert_ne!(
            a,
            idempotency_request_hash_bulk_cas("Payment", &[item("1")]),
            "message type is authoritative"
        );
    }

    #[test]
    fn bulk_cas_field_precondition_evaluates_without_erroring() {
        let row = serde_json::json!({"status": "active", "version": 3});
        let resolver: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        // No precondition → holds.
        assert!(bulk_cas_field_precondition_holds(
            &row, None, &resolver, None
        ));
        let want = |field: &str, kind: prost_types::value::Kind| prost_types::Struct {
            fields: std::collections::BTreeMap::from([(
                field.to_string(),
                prost_types::Value { kind: Some(kind) },
            )]),
        };
        // Matching field → holds; mismatched field → conflict (false, NOT an error).
        let ok = want(
            "status",
            prost_types::value::Kind::StringValue("active".into()),
        );
        assert!(bulk_cas_field_precondition_holds(
            &row,
            Some(&ok),
            &resolver,
            None
        ));
        let bad = want(
            "status",
            prost_types::value::Kind::StringValue("archived".into()),
        );
        assert!(!bulk_cas_field_precondition_holds(
            &row,
            Some(&bad),
            &resolver,
            None
        ));
        // int/float tolerance: an INTEGER column 3 matches an asserted 3.0.
        let num = want("version", prost_types::value::Kind::NumberValue(3.0));
        assert!(bulk_cas_field_precondition_holds(
            &row,
            Some(&num),
            &resolver,
            None
        ));
    }

    #[test]
    fn bulk_cas_response_replays_counts_or_fails_closed() {
        let ok = serde_json::json!({
            "matched": 5, "changed": 3, "conflicted": 2, "write_receipt_json": "{}"
        });
        let resp = bulk_cas_response_from_idempotency_json(&ok).expect("valid replay decodes");
        assert_eq!((resp.matched, resp.changed, resp.conflicted), (5, 3, 2));
        assert!(
            resp.results.is_empty(),
            "per-item results are not re-derived on replay"
        );
        // A legacy/empty row fails closed rather than replaying a bogus 0-count.
        let err = bulk_cas_response_from_idempotency_json(&serde_json::json!({}))
            .expect_err("missing counts must fail closed");
        assert_eq!(err.code(), tonic::Code::Internal);
    }

    #[test]
    fn revision_and_fencing_refusals_are_typed_precondition_errors() {
        for (status, expected_kind) in [
            (
                row_revision_precondition_failed_status(),
                ErrorKind::Conflict,
            ),
            (fencing_lock_absent_status("orders"), ErrorKind::Validation),
            (fencing_lease_lost_status("orders"), ErrorKind::Validation),
        ] {
            assert_eq!(status.code(), tonic::Code::FailedPrecondition);
            let detail = decode_error_detail(&status);
            assert_eq!(detail.kind, expected_kind as i32);
            assert!(!detail.retryable);
            assert_eq!(detail.field_violations.len(), 1);
        }
        // Non-disclosing: names only the contract, never a current revision/value.
        let rev = row_revision_precondition_failed_status();
        assert_eq!(decode_error_detail(&rev).reason, "UDB_REVISION_CONFLICT");
        assert!(rev.message().contains("revision precondition failed"));
        assert!(
            !rev.message()
                .to_ascii_lowercase()
                .contains("current revision is")
        );
    }

    #[test]
    fn deployment_tier_floor_refuses_stores_below_declared_tier() {
        // A declared HA-canonical tier accepts HA-canonical stores (incl. the
        // decision-welded ClickHouse + vector stores) but refuses a dev/embedded
        // store — fail at boot, not at 3am.
        let registered = vec![
            (
                "postgres:primary".to_string(),
                ControlPlaneHaLevel::HaCanonical,
            ),
            (
                "clickhouse:analytics".to_string(),
                ControlPlaneHaLevel::HaCanonical,
            ),
            (
                "qdrant:vectors".to_string(),
                ControlPlaneHaLevel::HaCanonical,
            ),
            (
                "sqlite:local".to_string(),
                ControlPlaneHaLevel::DevSingleNode,
            ),
        ];

        // HA-canonical floor: the sqlite store violates it.
        let err = validate_deployment_tier_floor(ControlPlaneHaLevel::HaCanonical, &registered)
            .expect_err("sqlite must be refused below an HA-canonical floor");
        assert_eq!(err.len(), 1, "only the sqlite store is below the floor");
        assert!(err[0].contains("sqlite:local"));
        assert!(err[0].contains("ha_canonical"));

        // SystemStoreCapable floor: still refuses the dev_single_node sqlite store.
        assert!(
            validate_deployment_tier_floor(ControlPlaneHaLevel::SystemStoreCapable, &registered)
                .is_err()
        );

        // DevSingleNode floor: every store now satisfies it (>= dev_single_node).
        assert!(
            validate_deployment_tier_floor(ControlPlaneHaLevel::DevSingleNode, &registered).is_ok()
        );

        // Empty registry trivially satisfies any declared tier.
        assert!(validate_deployment_tier_floor(ControlPlaneHaLevel::HaCanonical, &[]).is_ok());
    }

    #[test]
    fn idempotency_dedup_key_is_tenant_and_project_scoped() {
        // KEYSTONE (lane 05): the salted dedup key MUST differ across tenants and
        // projects for the same client key, and across operation names for the
        // same entity, or independent mutation RPCs could replay each other.
        // Verifies 05.1.4.2 / the scoping guarantee asserted served-path by
        // 05.6.2.1.
        let key = "key-1";
        let mt = "Payment";
        let op = "upsert";
        let a = idempotency_dedup_key("tenant-a", "proj-1", mt, op, key);
        let b = idempotency_dedup_key("tenant-b", "proj-1", mt, op, key);
        let c = idempotency_dedup_key("tenant-a", "proj-2", mt, op, key);
        let d = idempotency_dedup_key("tenant-a", "proj-1", "Invoice", op, key);
        let e = idempotency_dedup_key("tenant-a", "proj-1", mt, "delete", key);
        let f = idempotency_dedup_key("tenant-a", "proj-1", mt, op, " key-1 ");
        assert_ne!(a, b, "distinct tenants must not collide");
        assert_ne!(a, c, "distinct projects must not collide");
        assert_ne!(a, d, "distinct message types must not collide");
        assert_ne!(a, e, "distinct operations must not collide");
        assert_ne!(a, f, "caller key bytes must not be trim-normalized");
        // Same inputs are stable (deterministic) and never the bare client key.
        assert_eq!(a, idempotency_dedup_key("tenant-a", "proj-1", mt, op, key));
        assert!(a.starts_with("sha256:"));
        assert!(!a.contains(key), "must never embed the bare client key");
        // A NUL-boundary collision guard: ("a","bc",..) vs ("ab","c",..) must
        // not hash equal (the \0 separators prevent field-shifting collisions).
        let shift1 = idempotency_dedup_key("a", "bc", mt, op, key);
        let shift2 = idempotency_dedup_key("ab", "c", mt, op, key);
        assert_ne!(
            shift1, shift2,
            "NUL separators must prevent field-shift collisions"
        );
    }

    #[test]
    fn idempotency_key_for_dedup_rejects_whitespace_and_control_tokens() {
        assert_eq!(
            idempotency_key_for_dedup("").expect("empty key is keyless"),
            None
        );
        assert_eq!(
            idempotency_key_for_dedup("key-1").expect("canonical key is accepted"),
            Some("key-1")
        );

        for key in [
            " ",
            " key-1",
            "key-1 ",
            "key 1",
            "key\t1",
            "key\n1",
            "\0",
            "key\0",
            "key\u{0007}1",
        ] {
            let err = idempotency_key_for_dedup(key)
                .expect_err("invalid idempotency key token must fail closed");
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            assert!(err.message().contains("idempotency_key"));
            assert!(err.message().contains("whitespace"));
            assert!(err.message().contains("control"));
            let detail = decode_error_detail(&err);
            assert_eq!(detail.kind, ErrorKind::Validation as i32);
            assert!(!detail.retryable);
            assert_eq!(detail.field_violations.len(), 1);
            assert_eq!(detail.field_violations[0].field, "idempotency_key");
            assert_eq!(
                detail.field_violations[0].description,
                "must be empty or contain no whitespace or control characters"
            );
        }
    }

    fn resource_uri_test_table() -> crate::generation::ManifestTable {
        crate::generation::ManifestTable {
            message_name: "Invoice".to_string(),
            primary_key: vec!["invoice_id".to_string()],
            columns: vec![
                crate::generation::ManifestColumn {
                    field_name: "invoiceId".to_string(),
                    column_name: "invoice_id".to_string(),
                    is_primary: true,
                    ..crate::generation::ManifestColumn::default()
                },
                crate::generation::ManifestColumn {
                    field_name: "tenant_id".to_string(),
                    column_name: "tenant_id".to_string(),
                    is_tenant_column: true,
                    ..crate::generation::ManifestColumn::default()
                },
                crate::generation::ManifestColumn {
                    field_name: "project_id".to_string(),
                    column_name: "project_id".to_string(),
                    is_project_column: true,
                    ..crate::generation::ManifestColumn::default()
                },
                crate::generation::ManifestColumn {
                    field_name: "status".to_string(),
                    column_name: "status".to_string(),
                    ..crate::generation::ManifestColumn::default()
                },
            ],
            ..crate::generation::ManifestTable::default()
        }
    }

    #[test]
    fn mutation_response_resource_uri_uses_data_plane_identity() {
        let table = resource_uri_test_table();
        let context = RequestContext {
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            ..RequestContext::default()
        };

        let from_column = mutation_response_resource_uri(
            &context,
            "Invoice",
            &table,
            &serde_json::json!({"invoice_id": "inv-1", "tenant_id": "tenant-a"}),
        )
        .expect("primary key column should build data-plane URI");
        assert_eq!(from_column, "udb://tenant-a/Invoice/inv-1");

        let from_field_alias = mutation_response_resource_uri(
            &context,
            "Invoice",
            &table,
            &serde_json::json!({"invoiceId": "inv-2", "tenant_id": "tenant-a"}),
        )
        .expect("primary key field alias should build data-plane URI");
        assert_eq!(from_field_alias, "udb://tenant-a/Invoice/inv-2");

        let from_eq_filter = mutation_response_resource_uri(
            &context,
            "Invoice",
            &table,
            &serde_json::json!({"invoice_id": {"$eq": "inv-3"}, "tenant_id": "tenant-a"}),
        )
        .expect("primary key equality filter should build data-plane URI");
        assert_eq!(from_eq_filter, "udb://tenant-a/Invoice/inv-3");

        let from_and_filter = mutation_response_resource_uri(
            &context,
            "Invoice",
            &table,
            &serde_json::json!({
                "and": [
                    {"tenant_id": "tenant-a"},
                    {"invoiceId": {"=": "inv-4"}}
                ]
            }),
        )
        .expect("primary key equality inside AND filter should build data-plane URI");
        assert_eq!(from_and_filter, "udb://tenant-a/Invoice/inv-4");
    }

    #[test]
    fn mutation_response_resource_uri_falls_back_to_identity_fields() {
        let table = crate::generation::ManifestTable::default();
        let context = RequestContext {
            tenant_id: "tenant-a".to_string(),
            ..RequestContext::default()
        };
        let uri = mutation_response_resource_uri(
            &context,
            "Invoice",
            &table,
            &serde_json::json!({
                "tenant_id": "tenant-a",
                "customer_id": "cust-1",
                "total_cents": 42
            }),
        )
        .expect("identity field should build data-plane URI");
        assert_eq!(uri, "udb://tenant-a/Invoice/cust-1");

        let and_uri = mutation_response_resource_uri(
            &context,
            "Invoice",
            &table,
            &serde_json::json!({
                "and": [
                    {"tenant_id": "tenant-a"},
                    {"customer_id": {"$eq": "cust-2"}}
                ]
            }),
        )
        .expect("identity field inside AND filter should build data-plane URI");
        assert_eq!(and_uri, "udb://tenant-a/Invoice/cust-2");
    }

    #[test]
    fn mutation_response_resource_uri_rejects_ambiguous_identity_tokens() {
        let table = resource_uri_test_table();
        let context = RequestContext {
            tenant_id: "tenant-a".to_string(),
            ..RequestContext::default()
        };

        for record in [
            serde_json::json!({"invoice_id": ""}),
            serde_json::json!({"invoice_id": " inv-1 "}),
            serde_json::json!({"invoice_id": "inv 1"}),
            serde_json::json!({"invoice_id": "inv\u{0000}1"}),
            serde_json::json!({"invoice_id": {"$in": ["inv-1"]}}),
            serde_json::json!({"invoice_id": {"eq": "inv-1"}}),
            serde_json::json!({"or": [{"invoice_id": "inv-1"}, {"invoice_id": "inv-2"}]}),
            serde_json::json!({
                "and": [
                    {"customer_id": "cust-1"},
                    {"account_id": "acct-1"}
                ]
            }),
        ] {
            let err = mutation_response_resource_uri(&context, "Invoice", &table, &record)
                .expect_err("ambiguous resource identity must fail closed");
            assert_eq!(err.code(), tonic::Code::Internal);
            assert!(err.message().contains("mutation response resource_uri"));
        }
    }

    #[test]
    fn mutation_response_resource_uri_fallback_is_keyless_only() {
        let table = resource_uri_test_table();
        let context = RequestContext {
            tenant_id: "tenant-a".to_string(),
            ..RequestContext::default()
        };
        let bulk_filter = serde_json::json!({
            "tenant_id": "tenant-a",
            "project_id": "project-a"
        });

        let keyless = mutation_response_resource_uri_or_fallback(
            &context,
            "Invoice",
            &table,
            &bulk_filter,
            "sql://billing/invoices",
            false,
            &[],
        )
        .expect("keyless bulk delete may keep planner resource URI");
        assert_eq!(keyless, "sql://billing/invoices");

        let keyed = mutation_response_resource_uri_or_fallback(
            &context,
            "Invoice",
            &table,
            &bulk_filter,
            "sql://billing/invoices",
            true,
            &[],
        )
        .expect_err("keyed first-writer summary must require data-plane resource URI");
        assert_eq!(keyed.code(), tonic::Code::Internal);
        assert!(keyed.message().contains("mutation response resource_uri"));
    }

    // A serial-PK entity with two *_id foreign keys: the request record cannot
    // carry the database-assigned id, and two *_id columns make the id/*_id
    // heuristic ambiguous. Such a table is otherwise un-writable via a keyed
    // (idempotent) upsert.
    fn serial_pk_two_fk_table() -> crate::generation::ManifestTable {
        crate::generation::ManifestTable {
            message_name: "TripTrackingSnapshot".to_string(),
            primary_key: vec!["id".to_string()],
            columns: vec![
                crate::generation::ManifestColumn {
                    field_name: "id".to_string(),
                    column_name: "id".to_string(),
                    is_primary: true,
                    ..crate::generation::ManifestColumn::default()
                },
                crate::generation::ManifestColumn {
                    field_name: "trip_id".to_string(),
                    column_name: "trip_id".to_string(),
                    ..crate::generation::ManifestColumn::default()
                },
                crate::generation::ManifestColumn {
                    field_name: "vehicle_id".to_string(),
                    column_name: "vehicle_id".to_string(),
                    ..crate::generation::ManifestColumn::default()
                },
                crate::generation::ManifestColumn {
                    field_name: "tenant_id".to_string(),
                    column_name: "tenant_id".to_string(),
                    is_tenant_column: true,
                    ..crate::generation::ManifestColumn::default()
                },
            ],
            ..crate::generation::ManifestTable::default()
        }
    }

    #[test]
    fn mutation_resource_uri_disambiguates_via_conflict_fields() {
        let table = serial_pk_two_fk_table();
        let context = RequestContext {
            tenant_id: "t1".to_string(),
            ..RequestContext::default()
        };
        // The request record: no id (serial), two *_id columns.
        let source = serde_json::json!({"trip_id": "trip-9", "vehicle_id": "veh-3"});

        // Without a declared identity the two *_id columns are ambiguous, and the
        // error must NAME both candidates so the un-writable entity is diagnosable.
        let ambiguous = mutation_response_resource_uri_with_conflict(
            &context,
            "TripTrackingSnapshot",
            &table,
            &source,
            &[],
        )
        .expect_err("two *_id columns must fail closed without a declared identity");
        assert_eq!(ambiguous.code(), tonic::Code::Internal);
        assert!(
            ambiguous.message().contains("trip_id"),
            "{}",
            ambiguous.message()
        );
        assert!(
            ambiguous.message().contains("vehicle_id"),
            "{}",
            ambiguous.message()
        );

        // The caller's conflict target IS the identity it asserts: the row becomes
        // nameable and the write can proceed.
        let uri = mutation_response_resource_uri_with_conflict(
            &context,
            "TripTrackingSnapshot",
            &table,
            &source,
            &["trip_id".to_string()],
        )
        .expect("a declared conflict target resolves the identity");
        assert_eq!(uri, "udb://t1/TripTrackingSnapshot/trip-9");
    }

    #[test]
    fn mutation_resource_uri_prefers_assigned_primary_key_when_returned() {
        let table = serial_pk_two_fk_table();
        let context = RequestContext {
            tenant_id: "t1".to_string(),
            ..RequestContext::default()
        };
        // The request record cannot carry the database-assigned id → ambiguous.
        let request_record = serde_json::json!({"trip_id": "trip-9", "vehicle_id": "veh-3"});
        mutation_response_resource_uri_with_conflict(
            &context,
            "TripTrackingSnapshot",
            &table,
            &request_record,
            &[],
        )
        .expect_err("the request record lacks the assigned id and is ambiguous");

        // The RETURNED row carries the assigned serial primary key, which names the
        // row unambiguously — this is what the upsert path uses when return_record
        // produced a row.
        let returned_row =
            serde_json::json!({"id": 4242, "trip_id": "trip-9", "vehicle_id": "veh-3"});
        let uri = mutation_response_resource_uri_with_conflict(
            &context,
            "TripTrackingSnapshot",
            &table,
            &returned_row,
            &[],
        )
        .expect("the returned row's assigned primary key names the row");
        assert_eq!(uri, "udb://t1/TripTrackingSnapshot/4242");
    }

    #[test]
    fn upsert_resource_identity_source_prefers_returned_row() {
        let request = serde_json::json!({"trip_id": "trip-9", "vehicle_id": "veh-3"});

        // No returned row (return_record unset) → the request record is the source.
        assert_eq!(upsert_resource_identity_source(&request, &[]), request);
        // Non-JSON returned bytes → fall back gracefully to the request record.
        assert_eq!(
            upsert_resource_identity_source(&request, b"not json"),
            request
        );
        // A returned row is preferred: it carries the database-assigned id.
        let returned = serde_json::json!({"id": 4242, "trip_id": "trip-9", "vehicle_id": "veh-3"});
        let source = upsert_resource_identity_source(&request, returned.to_string().as_bytes());
        assert_eq!(source, returned);
        assert_eq!(
            source.get("id").and_then(|value| value.as_i64()),
            Some(4242)
        );
    }

    // Conditional update/delete must refuse to run unless every PK column is pinned
    // by equality — otherwise the CAS cannot target one row deterministically.
    #[test]
    fn pk_equality_values_from_filter_requires_equality_on_every_pk() {
        let pk = vec!["id".to_string(), "tenant_id".to_string()];

        // Bare equality on both PK columns → extracted in column order.
        let ok = serde_json::json!({"id": "r1", "tenant_id": "t1", "extra": 9});
        let vals = pk_equality_values_from_filter(&ok, &pk).expect("bare equality ok");
        assert_eq!(vals, vec![serde_json::json!("r1"), serde_json::json!("t1")]);

        // {"$eq": v} form is accepted.
        let eqform = serde_json::json!({"id": {"$eq": "r1"}, "tenant_id": "t1"});
        assert!(pk_equality_values_from_filter(&eqform, &pk).is_ok());

        // A missing PK column is refused.
        let missing = serde_json::json!({"id": "r1"});
        let missing_error = pk_equality_values_from_filter(&missing, &pk).unwrap_err();
        assert_eq!(missing_error.code(), tonic::Code::FailedPrecondition);
        assert!(
            missing_error
                .message()
                .contains("conditional mutation requires")
        );

        // A non-equality operator on a PK column is refused (could match many rows).
        let range = serde_json::json!({"id": {"$gt": "r0"}, "tenant_id": "t1"});
        assert_eq!(
            pk_equality_values_from_filter(&range, &pk)
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }

    /// `cursors`: PK `id`, a declared unique key on (`tenant_id`, `slug`), a
    /// PARTIAL unique index on `topic`, and a non-unique index on `status`.
    fn conditional_key_table() -> crate::generation::ManifestTable {
        use crate::generation::{ManifestColumn, ManifestIndex, ManifestTable};
        let column = |name: &str| ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            sql_type: "TEXT".to_string(),
            is_primary: name == "id",
            is_tenant_column: name == "tenant_id",
            ..ManifestColumn::default()
        };
        let index = |columns: &[&str], unique: bool, where_clause: &str| ManifestIndex {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            unique,
            where_clause: where_clause.to_string(),
            ..ManifestIndex::default()
        };
        ManifestTable {
            message_name: "acme.test.v1.Cursor".to_string(),
            schema: "public".to_string(),
            table: "cursors".to_string(),
            primary_key: vec!["id".to_string()],
            columns: ["id", "tenant_id", "slug", "topic", "status"]
                .into_iter()
                .map(column)
                .collect(),
            indexes: vec![
                index(&["status"], false, ""),
                index(&["topic"], true, "status = 'ACTIVE'"),
                index(&["tenant_id", "slug"], true, ""),
            ],
            ..ManifestTable::default()
        }
    }

    // A conditional update/delete keyed by the PK keeps using the PK; without the
    // PK it falls back to a fully-pinned declared unique key.
    #[test]
    fn conditional_mutation_key_prefers_pk_then_declared_unique_key() {
        let table = conditional_key_table();

        let by_pk = serde_json::json!({"id": "r1", "slug": "s"});
        let (columns, values) = conditional_mutation_key(&table, &by_pk).expect("pk key");
        assert_eq!(columns, vec!["id".to_string()]);
        assert_eq!(values, vec![serde_json::json!("r1")]);

        let by_unique = serde_json::json!({"tenant_id": "t1", "slug": {"$eq": "s"}});
        let (columns, values) =
            conditional_mutation_key(&table, &by_unique).expect("unique key chosen");
        assert_eq!(columns, vec!["tenant_id".to_string(), "slug".to_string()]);
        assert_eq!(
            values,
            vec![serde_json::json!("t1"), serde_json::json!("s")]
        );

        // A NULL never collides in a unique index, so it cannot pin one row.
        let null_slug = serde_json::json!({"tenant_id": "t1", "slug": null});
        assert!(conditional_mutation_key(&table, &null_slug).is_err());
    }

    // A partial unique index is not a table-wide single-row key, and a
    // non-unique index never is: neither may key a compare-and-swap.
    #[test]
    fn conditional_mutation_key_ignores_partial_and_non_unique_indexes() {
        let table = conditional_key_table();
        for filter in [
            serde_json::json!({"topic": "notes"}),
            serde_json::json!({"status": "A"}),
            serde_json::json!({"tenant_id": "t1"}),
            serde_json::json!({"tenant_id": "t1", "slug": {"$in": ["a", "b"]}}),
        ] {
            let err = conditional_mutation_key(&table, &filter).unwrap_err();
            assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{filter}");
            assert_eq!(err.message(), CONDITIONAL_MUTATION_KEY_REFUSAL, "{filter}");
        }
        assert!(CONDITIONAL_MUTATION_KEY_REFUSAL.contains("every column of a declared unique key"));
    }

    #[test]
    fn idempotency_claim_sql_uses_blocking_do_update_returning_one_row() {
        // F-2: the claim must ALWAYS return exactly one row and block on a
        // concurrent uncommitted inserter, so a concurrent duplicate replays the
        // winner's response instead of erroring INTERNAL. `DO UPDATE` (not
        // `DO NOTHING`) takes the row lock; `xmax = 0` flags a fresh insert.
        let sql = idempotency_claim_sql("udb_idempotency_keys");
        assert!(sql.contains("ON CONFLICT (dedup_key) DO UPDATE"));
        assert!(sql.contains("RETURNING (xmax = 0) AS inserted, response_json"));
        // A self-touch that never overwrites the winner's stored body.
        assert!(sql.contains("SET response_json = idem.response_json"));
        // The old racy form must be gone.
        assert!(!sql.contains("DO NOTHING"));
        assert!(!sql.contains("NOT EXISTS (SELECT 1 FROM ins)"));
        // The scope guard is preserved for a genuine cross-scope key collision.
        assert!(sql.contains("WHERE idem.tenant_id = $2"));
        // #6: the claim writes the request hash on the fresh INSERT ($6) and
        // RETURNS it so a replay can be told apart from a same-key conflict.
        assert!(sql.contains(
            "(dedup_key, tenant_id, project_id, message_type, operation, request_hash, response_json)"
        ));
        assert!(sql.contains("VALUES ($1, $2, $3, $4, $5, $6, '{}'::jsonb)"));
        assert!(sql.contains("RETURNING (xmax = 0) AS inserted, response_json, request_hash"));
        // The DO UPDATE must NEVER overwrite the winner's stored request_hash.
        assert!(!sql.contains("SET request_hash"));
    }

    #[test]
    fn idempotency_request_hash_is_input_sensitive_and_canonical() {
        // #6: the same key reused with DIFFERENT authoritative inputs must hash
        // differently; the same inputs (regardless of JSON key order) must hash
        // identically; and transport-only fields must not participate.
        let record = serde_json::json!({"id": "r1", "amount": 10});
        let record_reordered = serde_json::json!({"amount": 10, "id": "r1"});
        let mut request = UpsertRequest {
            message_type: "Payment".to_string(),
            idempotency_key: "key-1".to_string(),
            conflict_fields: vec!["id".to_string()],
            ..Default::default()
        };
        let base = idempotency_request_hash_upsert(&request, &record);
        assert_ne!(
            base,
            super::idempotency_request_hash_relational_write("insert", &request, &record)
        );
        // Key order does not matter (canonicalized).
        assert_eq!(
            base,
            idempotency_request_hash_upsert(&request, &record_reordered)
        );
        // A different record rotates the hash.
        assert_ne!(
            base,
            idempotency_request_hash_upsert(
                &request,
                &serde_json::json!({"id": "r1", "amount": 11})
            )
        );
        // A different conflict target rotates the hash.
        request.conflict_fields = vec!["id".to_string(), "tenant".to_string()];
        assert_ne!(base, idempotency_request_hash_upsert(&request, &record));
        request.conflict_fields = vec!["id".to_string()];
        // Operations are namespaced: an identical filter under delete vs update
        // must not collide.
        let filter = serde_json::json!({"id": {"$eq": "r1"}});
        assert_ne!(
            idempotency_request_hash_delete(&filter, None, &super::MutationGuards::default()),
            idempotency_request_hash_update(
                &filter,
                &serde_json::json!({}),
                &[],
                None,
                &super::MutationGuards::default()
            )
        );
        // Update increments and changes participate.
        let u_base = idempotency_request_hash_update(
            &filter,
            &serde_json::json!({"status": "paid"}),
            &[("balance".to_string(), 5.0)],
            None,
            &super::MutationGuards::default(),
        );
        assert_ne!(
            u_base,
            idempotency_request_hash_update(
                &filter,
                &serde_json::json!({"status": "paid"}),
                &[("balance".to_string(), 6.0)],
                None,
                &super::MutationGuards::default()
            )
        );
        assert_ne!(
            u_base,
            idempotency_request_hash_update(
                &filter,
                &serde_json::json!({"status": "void"}),
                &[("balance".to_string(), 5.0)],
                None,
                &super::MutationGuards::default()
            )
        );
    }

    #[test]
    fn idempotency_request_mismatch_status_is_non_disclosing_precondition() {
        let status = idempotency_request_mismatch_status();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        // Must name the contract violation, not leak any stored/foreign state.
        assert!(status.message().contains("idempotency_key"));
        assert!(status.message().contains("different request"));
        let detail = decode_error_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Conflict as i32);
        assert_eq!(detail.reason, "UDB_IDEMPOTENCY_REUSE");
        assert!(!detail.fix_hint.is_empty());
        assert!(!detail.retryable);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, "idempotency_key");
    }

    #[test]
    fn idempotency_dedup_claim_status_is_retryable_unavailable() {
        let status = idempotency_dedup_claim_status(&sqlx::Error::RowNotFound);
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(
            status.message().contains("idempotency dedup claim failed"),
            "status must identify the idempotency dedup subsystem"
        );
        let detail = decode_error_detail(&status);
        assert_eq!(detail.backend, "postgres");
        assert_eq!(detail.operation, "idempotency_dedup_claim");
        assert_eq!(detail.kind, ErrorKind::Retryable as i32);
        assert!(detail.retryable);
        assert_eq!(detail.retry_after_ms, 250);
    }

    #[test]
    fn idempotency_replay_response_restores_first_writer_summary() {
        let encoded_record =
            base64::engine::general_purpose::STANDARD.encode(br#"{"id":"rec-1","v":7}"#);
        let prior = serde_json::json!({
            "mutation_id": "11111111-1111-4111-8111-111111111111",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "message_type": "Payment",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": encoded_record,
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[\"p1\"],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });

        let replay =
            mutation_response_from_idempotency_json(&prior).expect("stored replay summary decodes");
        assert!(replay.was_duplicate, "replays must be marked duplicate");
        assert_eq!(replay.mutation_id, "11111111-1111-4111-8111-111111111111");
        assert_eq!(replay.resource_uri, "udb://tenant-a/Payment/rec-1");
        assert_eq!(
            replay.checksum_sha256,
            "sha256:1111111111111111111111111111111111111111111111111111111111111111"
        );
        assert_eq!(replay.record_json, br#"{"id":"rec-1","v":7}"#);
        assert_eq!(replay.affected_rows, 1);
        assert_eq!(
            replay.write_receipt_json,
            "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[\"p1\"],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        );
        let typed_receipt = replay
            .write_receipt
            .as_ref()
            .map(crate::runtime::consistency::WriteReceipt::from_proto)
            .expect("replay should restore typed write_receipt from stored JSON");
        assert_eq!(typed_receipt.source_lsn, "0/1A2B");
        assert_eq!(typed_receipt.outbox_seq, 9);
        assert_eq!(typed_receipt.projection_task_ids, vec!["p1".to_string()]);
    }

    #[test]
    fn idempotency_response_json_roundtrips_full_mutation_response() {
        let receipt = crate::runtime::consistency::WriteReceipt {
            source_lsn: "0/2B3C".to_string(),
            outbox_seq: 12,
            projection_task_ids: vec!["projection-1".to_string()],
            manifest_checksum:
                "sha256:2222222222222222222222222222222222222222222222222222222222222222"
                    .to_string(),
            written_at_unix_ms: 1_700_000_000_123,
        };
        let receipt_json = serde_json::to_string(&receipt).expect("receipt JSON serializes");
        let first = MutationResponse {
            mutation_id: "22222222-2222-4222-8222-222222222222".to_string(),
            resource_uri: "udb://tenant-a/Payment/batch-1".to_string(),
            checksum_sha256:
                "sha256:1111111111111111111111111111111111111111111111111111111111111111"
                    .to_string(),
            record_json: br#"{"id":"batch-1","amount":42}"#.to_vec(),
            affected_rows: 1,
            was_duplicate: false,
            write_receipt_json: receipt_json.clone(),
            write_receipt: Some(receipt.to_proto()),
            revision: "17".to_string(),
            ..MutationResponse::default()
        };

        let stored = mutation_response_idempotency_json(&first)
            .expect("first-writer idempotency summary is replay-decodable");
        let replay = mutation_response_from_idempotency_json(&stored)
            .expect("stored replay summary decodes");

        assert!(
            replay.was_duplicate,
            "stored replays must be marked duplicate"
        );
        assert_eq!(replay.mutation_id, first.mutation_id);
        assert_eq!(replay.resource_uri, first.resource_uri);
        assert_eq!(replay.checksum_sha256, first.checksum_sha256);
        assert_eq!(replay.record_json, first.record_json);
        assert_eq!(replay.affected_rows, first.affected_rows);
        assert_eq!(replay.write_receipt_json, receipt_json);
        assert_eq!(replay.revision, first.revision);
        let typed_receipt = replay
            .write_receipt
            .as_ref()
            .map(crate::runtime::consistency::WriteReceipt::from_proto)
            .expect("replay should restore typed write_receipt from stored JSON");
        assert_eq!(typed_receipt.source_lsn, receipt.source_lsn);
        assert_eq!(typed_receipt.outbox_seq, receipt.outbox_seq);
        assert_eq!(
            typed_receipt.projection_task_ids,
            receipt.projection_task_ids
        );
        assert_eq!(typed_receipt.manifest_checksum, receipt.manifest_checksum);
        assert_eq!(typed_receipt.written_at_unix_ms, receipt.written_at_unix_ms);
    }

    #[test]
    fn idempotency_replay_response_is_claim_scoped() {
        let encoded_record =
            base64::engine::general_purpose::STANDARD.encode(br#"{"id":"rec-1","v":7}"#);
        let prior = serde_json::json!({
            "mutation_id": "11111111-1111-4111-8111-111111111111",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "message_type": "Payment",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": encoded_record,
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });

        let replay = mutation_response_from_idempotency_json_for_claim(
            &prior,
            "tenant-a",
            "project-a",
            "Payment",
        )
        .expect("stored replay summary matches the dedup claim scope");
        assert!(
            replay.was_duplicate,
            "claim-scoped replay remains duplicate"
        );

        let wrong_tenant = mutation_response_from_idempotency_json_for_claim(
            &prior,
            "tenant-b",
            "project-a",
            "Payment",
        )
        .expect_err("stored replay summary with wrong tenant must fail closed");
        assert_eq!(wrong_tenant.code(), tonic::Code::Internal);
        assert!(
            wrong_tenant
                .message()
                .contains("tenant_id must match idempotency claim tenant_id")
        );

        let wrong_project = mutation_response_from_idempotency_json_for_claim(
            &prior,
            "tenant-a",
            "project-b",
            "Payment",
        )
        .expect_err("stored replay summary with wrong project must fail closed");
        assert_eq!(wrong_project.code(), tonic::Code::Internal);
        assert!(
            wrong_project
                .message()
                .contains("project_id must match idempotency claim project_id")
        );

        let wrong_message = mutation_response_from_idempotency_json_for_claim(
            &prior,
            "tenant-a",
            "project-a",
            "Invoice",
        )
        .expect_err("stored replay summary with wrong message type must fail closed");
        assert_eq!(wrong_message.code(), tonic::Code::Internal);
        assert!(
            wrong_message
                .message()
                .contains("message_type must match idempotency claim message_type")
        );
    }

    #[test]
    fn idempotency_response_json_must_be_replay_decodable_before_persist() {
        let bad = MutationResponse {
            mutation_id: "33333333-3333-4333-8333-333333333333".to_string(),
            resource_uri: "udb://tenant-a/Payment/rec-1".to_string(),
            checksum_sha256:
                "sha256:1111111111111111111111111111111111111111111111111111111111111111"
                    .to_string(),
            record_json: br#"{"id":"rec-1"}"#.to_vec(),
            affected_rows: 1,
            was_duplicate: false,
            write_receipt_json: "not-json".to_string(),
            ..MutationResponse::default()
        };

        let err = mutation_response_idempotency_json(&bad)
            .expect_err("idempotency response summary must be replay-decodable before persist");
        assert_eq!(err.code(), tonic::Code::Internal);
    }

    #[test]
    fn idempotency_response_json_requires_typed_receipt_lockstep_before_persist() {
        let receipt = crate::runtime::consistency::WriteReceipt {
            source_lsn: "0/3C4D".to_string(),
            outbox_seq: 13,
            projection_task_ids: vec!["projection-2".to_string()],
            manifest_checksum:
                "sha256:3333333333333333333333333333333333333333333333333333333333333333"
                    .to_string(),
            written_at_unix_ms: 1_700_000_000_456,
        };
        let receipt_json = serde_json::to_string(&receipt).expect("receipt JSON serializes");
        let missing_typed = MutationResponse {
            mutation_id: "44444444-4444-4444-8444-444444444444".to_string(),
            resource_uri: "udb://tenant-a/Payment/rec-1".to_string(),
            checksum_sha256:
                "sha256:4444444444444444444444444444444444444444444444444444444444444444"
                    .to_string(),
            record_json: Vec::new(),
            affected_rows: 1,
            was_duplicate: false,
            write_receipt_json: receipt_json.clone(),
            write_receipt: None,
            ..MutationResponse::default()
        };

        let missing_err = mutation_response_idempotency_json(&missing_typed)
            .expect_err("typed write_receipt must be present before persist");
        assert_eq!(missing_err.code(), tonic::Code::Internal);
        assert!(
            missing_err
                .message()
                .contains("requires typed write_receipt before persist")
        );

        let mut other_receipt = receipt.clone();
        other_receipt.outbox_seq += 1;
        let mismatched_typed = MutationResponse {
            write_receipt: Some(other_receipt.to_proto()),
            ..missing_typed
        };
        let mismatch_err = mutation_response_idempotency_json(&mismatched_typed)
            .expect_err("typed write_receipt must match write_receipt_json before persist");
        assert_eq!(mismatch_err.code(), tonic::Code::Internal);
        assert!(
            mismatch_err
                .message()
                .contains("typed write_receipt must match write_receipt_json before persist")
        );
    }

    #[test]
    fn idempotency_replay_response_rejects_corrupt_summary() {
        let missing = mutation_response_from_idempotency_json(&serde_json::json!({}))
            .expect_err("empty stored replay summary must fail closed");
        assert_eq!(missing.code(), tonic::Code::Internal);
        assert!(
            missing
                .message()
                .contains("idempotency replay response invalid")
        );
        assert!(
            missing
                .message()
                .contains("missing string field write_receipt_json")
        );

        let invalid_mutation_id = serde_json::json!({
            "mutation_id": "not-a-uuid",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let invalid_mutation_id_err = mutation_response_from_idempotency_json(&invalid_mutation_id)
            .expect_err("malformed stored mutation_id must fail closed");
        assert_eq!(invalid_mutation_id_err.code(), tonic::Code::Internal);
        assert!(
            invalid_mutation_id_err
                .message()
                .contains("invalid mutation_id")
        );

        let uppercase_mutation_id = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-AAAAAAAAAAAA",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let uppercase_mutation_id_err =
            mutation_response_from_idempotency_json(&uppercase_mutation_id)
                .expect_err("uppercase stored mutation_id must fail closed");
        assert_eq!(uppercase_mutation_id_err.code(), tonic::Code::Internal);
        assert!(
            uppercase_mutation_id_err
                .message()
                .contains("mutation_id must be a canonical lowercase UUID")
        );

        let compact_mutation_id = serde_json::json!({
            "mutation_id": "33333333333343338333333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let compact_mutation_id_err = mutation_response_from_idempotency_json(&compact_mutation_id)
            .expect_err("compact stored mutation_id must fail closed");
        assert_eq!(compact_mutation_id_err.code(), tonic::Code::Internal);
        assert!(
            compact_mutation_id_err
                .message()
                .contains("mutation_id must be a canonical lowercase UUID")
        );

        let invalid_record = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "not base64!",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let invalid_record_err = mutation_response_from_idempotency_json(&invalid_record)
            .expect_err("invalid stored record_json must fail closed");
        assert_eq!(invalid_record_err.code(), tonic::Code::Internal);
        assert!(invalid_record_err.message().contains("invalid record_json"));

        let duplicate_record_json =
            base64::engine::general_purpose::STANDARD.encode(br#"{"id":"rec-1","id":"rec-2"}"#);
        let duplicate_record = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": duplicate_record_json,
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let duplicate_record_err = mutation_response_from_idempotency_json(&duplicate_record)
            .expect_err("stored record_json duplicate key must fail closed");
        assert_eq!(duplicate_record_err.code(), tonic::Code::Internal);
        assert!(
            duplicate_record_err
                .message()
                .contains("record_json must not contain duplicate JSON key")
        );

        let non_json_record = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "bm90LWpzb24=",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let non_json_record_err = mutation_response_from_idempotency_json(&non_json_record)
            .expect_err("stored record_json non-JSON payload must fail closed");
        assert_eq!(non_json_record_err.code(), tonic::Code::Internal);

        let array_record = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "W10=",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let array_record_err = mutation_response_from_idempotency_json(&array_record)
            .expect_err("stored record_json array payload must fail closed");
        assert_eq!(array_record_err.code(), tonic::Code::Internal);
        assert!(
            array_record_err
                .message()
                .contains("record_json must be a JSON object")
        );

        let empty_object_record = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "e30=",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let empty_object_record_err = mutation_response_from_idempotency_json(&empty_object_record)
            .expect_err("stored record_json empty object payload must fail closed");
        assert_eq!(empty_object_record_err.code(), tonic::Code::Internal);
        assert!(
            empty_object_record_err
                .message()
                .contains("record_json must be a non-empty JSON object")
        );

        let invalid_receipt = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "not-json"
        });
        let invalid_receipt_err = mutation_response_from_idempotency_json(&invalid_receipt)
            .expect_err("invalid stored write_receipt_json must fail closed");
        assert_eq!(invalid_receipt_err.code(), tonic::Code::Internal);

        let duplicate_receipt_key = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"outbox_seq\":10,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let duplicate_receipt_key_err =
            mutation_response_from_idempotency_json(&duplicate_receipt_key)
                .expect_err("stored write_receipt_json duplicate key must fail closed");
        assert_eq!(duplicate_receipt_key_err.code(), tonic::Code::Internal);
        assert!(
            duplicate_receipt_key_err
                .message()
                .contains("write_receipt_json must not contain duplicate JSON key")
        );

        let missing_receipt_field = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"written_at_unix_ms\":1700000000000}"
        });
        let missing_receipt_field_err =
            mutation_response_from_idempotency_json(&missing_receipt_field)
                .expect_err("stored write_receipt_json missing field must fail closed");
        assert_eq!(missing_receipt_field_err.code(), tonic::Code::Internal);
        assert!(
            missing_receipt_field_err
                .message()
                .contains("write_receipt_json missing field manifest_checksum")
        );

        let unexpected_receipt_field = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000,\"shadow_fence\":\"0/FFFF\"}"
        });
        let unexpected_receipt_field_err =
            mutation_response_from_idempotency_json(&unexpected_receipt_field)
                .expect_err("stored write_receipt_json unexpected field must fail closed");
        assert_eq!(unexpected_receipt_field_err.code(), tonic::Code::Internal);
        assert!(
            unexpected_receipt_field_err
                .message()
                .contains("write_receipt_json unexpected field shadow_fence")
        );

        let padded_receipt_json = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": " {\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000} "
        });
        let padded_receipt_json_err = mutation_response_from_idempotency_json(&padded_receipt_json)
            .expect_err("stored write_receipt_json padding must fail closed");
        assert_eq!(padded_receipt_json_err.code(), tonic::Code::Internal);
        assert!(
            padded_receipt_json_err
                .message()
                .contains("write_receipt_json must not include surrounding whitespace")
        );

        let negative_affected_rows = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": -1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let negative_rows_err = mutation_response_from_idempotency_json(&negative_affected_rows)
            .expect_err("negative stored affected_rows must fail closed");
        assert_eq!(negative_rows_err.code(), tonic::Code::Internal);
        assert!(
            negative_rows_err
                .message()
                .contains("negative integer field affected_rows")
        );

        let invalid_checksum = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "not-a-sha-token",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let invalid_checksum_err = mutation_response_from_idempotency_json(&invalid_checksum)
            .expect_err("malformed stored checksum_sha256 must fail closed");
        assert_eq!(invalid_checksum_err.code(), tonic::Code::Internal);
        assert!(
            invalid_checksum_err
                .message()
                .contains("checksum_sha256 must be empty or start with sha256:")
        );

        let short_checksum = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:abc",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let short_checksum_err = mutation_response_from_idempotency_json(&short_checksum)
            .expect_err("short stored checksum_sha256 must fail closed");
        assert_eq!(short_checksum_err.code(), tonic::Code::Internal);
        assert!(
            short_checksum_err
                .message()
                .contains("checksum_sha256 must be empty or sha256:<64 lowercase hex>")
        );

        let uppercase_checksum = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let uppercase_checksum_err = mutation_response_from_idempotency_json(&uppercase_checksum)
            .expect_err("uppercase stored checksum_sha256 must fail closed");
        assert_eq!(uppercase_checksum_err.code(), tonic::Code::Internal);
        assert!(
            uppercase_checksum_err
                .message()
                .contains("checksum_sha256 must be empty or sha256:<64 lowercase hex>")
        );

        let invalid_resource_uri = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let invalid_resource_uri_err =
            mutation_response_from_idempotency_json(&invalid_resource_uri)
                .expect_err("malformed stored resource_uri must fail closed");
        assert_eq!(invalid_resource_uri_err.code(), tonic::Code::Internal);
        assert!(
            invalid_resource_uri_err
                .message()
                .contains("resource_uri must start with udb://")
        );

        let short_resource_uri = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let short_resource_uri_err = mutation_response_from_idempotency_json(&short_resource_uri)
            .expect_err("stored resource_uri without path must fail closed");
        assert_eq!(short_resource_uri_err.code(), tonic::Code::Internal);
        assert!(
            short_resource_uri_err
                .message()
                .contains("resource_uri must include non-empty authority and path")
        );

        let collection_resource_uri = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let collection_resource_uri_err =
            mutation_response_from_idempotency_json(&collection_resource_uri)
                .expect_err("stored resource_uri without resource id must fail closed");
        assert_eq!(collection_resource_uri_err.code(), tonic::Code::Internal);
        assert!(
            collection_resource_uri_err
                .message()
                .contains("resource_uri path must include message type and resource id")
        );

        let trailing_resource_uri = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let trailing_resource_uri_err =
            mutation_response_from_idempotency_json(&trailing_resource_uri)
                .expect_err("stored resource_uri empty resource id must fail closed");
        assert_eq!(trailing_resource_uri_err.code(), tonic::Code::Internal);
        assert!(
            trailing_resource_uri_err
                .message()
                .contains("resource_uri path must include message type and resource id")
        );

        let extra_segment_resource_uri = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1/extra",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let extra_segment_resource_uri_err =
            mutation_response_from_idempotency_json(&extra_segment_resource_uri)
                .expect_err("stored resource_uri extra segment must fail closed");
        assert_eq!(extra_segment_resource_uri_err.code(), tonic::Code::Internal);
        assert!(
            extra_segment_resource_uri_err
                .message()
                .contains("resource_uri path must include message type and resource id")
        );

        let whitespace_resource_uri = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec 1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let whitespace_resource_uri_err =
            mutation_response_from_idempotency_json(&whitespace_resource_uri)
                .expect_err("stored resource_uri whitespace must fail closed");
        assert_eq!(whitespace_resource_uri_err.code(), tonic::Code::Internal);
        assert!(
            whitespace_resource_uri_err
                .message()
                .contains("resource_uri must not include whitespace")
        );

        let control_resource_uri = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1\u{0000}",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let control_resource_uri_err =
            mutation_response_from_idempotency_json(&control_resource_uri)
                .expect_err("stored resource_uri control character must fail closed");
        assert_eq!(control_resource_uri_err.code(), tonic::Code::Internal);
        assert!(
            control_resource_uri_err
                .message()
                .contains("resource_uri must not contain control characters")
        );

        let invalid_receipt_timestamp = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":0}"
        });
        let invalid_receipt_timestamp_err =
            mutation_response_from_idempotency_json(&invalid_receipt_timestamp)
                .expect_err("stored write_receipt_json timestamp must fail closed");
        assert_eq!(invalid_receipt_timestamp_err.code(), tonic::Code::Internal);
        assert!(
            invalid_receipt_timestamp_err
                .message()
                .contains("write_receipt_json written_at_unix_ms must be positive")
        );

        let empty_receipt_lsn = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let empty_receipt_lsn_err = mutation_response_from_idempotency_json(&empty_receipt_lsn)
            .expect_err("stored write_receipt_json empty source_lsn must fail closed");
        assert_eq!(empty_receipt_lsn_err.code(), tonic::Code::Internal);
        assert!(
            empty_receipt_lsn_err
                .message()
                .contains("write_receipt_json source_lsn must be non-empty")
        );

        let spaced_receipt_lsn = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0 /1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let spaced_receipt_lsn_err = mutation_response_from_idempotency_json(&spaced_receipt_lsn)
            .expect_err("stored write_receipt_json source_lsn whitespace must fail closed");
        assert_eq!(spaced_receipt_lsn_err.code(), tonic::Code::Internal);
        assert!(
            spaced_receipt_lsn_err
                .message()
                .contains("write_receipt_json source_lsn must not include whitespace")
        );

        let control_receipt_lsn = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\\u0000\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let control_receipt_lsn_err = mutation_response_from_idempotency_json(&control_receipt_lsn)
            .expect_err("stored write_receipt_json source_lsn control character must fail closed");
        assert_eq!(control_receipt_lsn_err.code(), tonic::Code::Internal);
        assert!(
            control_receipt_lsn_err
                .message()
                .contains("write_receipt_json source_lsn must not contain control characters")
        );

        let padded_receipt_manifest = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\" sha256:1111111111111111111111111111111111111111111111111111111111111111 \",\"written_at_unix_ms\":1700000000000}"
        });
        let padded_receipt_manifest_err =
            mutation_response_from_idempotency_json(&padded_receipt_manifest)
                .expect_err("stored write_receipt_json manifest checksum padding must fail closed");
        assert_eq!(padded_receipt_manifest_err.code(), tonic::Code::Internal);
        assert!(padded_receipt_manifest_err.message().contains(
            "write_receipt_json manifest_checksum must not include surrounding whitespace"
        ));

        let invalid_receipt_manifest = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"not-a-sha-token\",\"written_at_unix_ms\":1700000000000}"
        });
        let invalid_receipt_manifest_err =
            mutation_response_from_idempotency_json(&invalid_receipt_manifest)
                .expect_err("stored write_receipt_json manifest checksum prefix must fail closed");
        assert_eq!(invalid_receipt_manifest_err.code(), tonic::Code::Internal);
        assert!(
            invalid_receipt_manifest_err
                .message()
                .contains("write_receipt_json manifest_checksum must start with sha256:")
        );

        let short_receipt_manifest = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:abc\",\"written_at_unix_ms\":1700000000000}"
        });
        let short_receipt_manifest_err =
            mutation_response_from_idempotency_json(&short_receipt_manifest)
                .expect_err("stored write_receipt_json manifest checksum shape must fail closed");
        assert_eq!(short_receipt_manifest_err.code(), tonic::Code::Internal);
        assert!(
            short_receipt_manifest_err
                .message()
                .contains("write_receipt_json manifest_checksum must be sha256:<64 lowercase hex>")
        );

        let uppercase_receipt_manifest = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[],\"manifest_checksum\":\"sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\",\"written_at_unix_ms\":1700000000000}"
        });
        let uppercase_receipt_manifest_err =
            mutation_response_from_idempotency_json(&uppercase_receipt_manifest)
                .expect_err("stored write_receipt_json manifest checksum case must fail closed");
        assert_eq!(uppercase_receipt_manifest_err.code(), tonic::Code::Internal);
        assert!(
            uppercase_receipt_manifest_err
                .message()
                .contains("write_receipt_json manifest_checksum must be sha256:<64 lowercase hex>")
        );

        let invalid_receipt_task = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[\" task-1 \"],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let invalid_receipt_task_err =
            mutation_response_from_idempotency_json(&invalid_receipt_task)
                .expect_err("stored write_receipt_json task id padding must fail closed");
        assert_eq!(invalid_receipt_task_err.code(), tonic::Code::Internal);
        assert!(invalid_receipt_task_err.message().contains(
            "write_receipt_json projection_task_ids[0] must be non-empty and contain no whitespace"
        ));

        let spaced_receipt_task = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[\"task 1\"],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let spaced_receipt_task_err = mutation_response_from_idempotency_json(&spaced_receipt_task)
            .expect_err("stored write_receipt_json task id whitespace must fail closed");
        assert_eq!(spaced_receipt_task_err.code(), tonic::Code::Internal);
        assert!(spaced_receipt_task_err.message().contains(
            "write_receipt_json projection_task_ids[0] must be non-empty and contain no whitespace"
        ));

        let control_receipt_task = serde_json::json!({
            "mutation_id": "33333333-3333-4333-8333-333333333333",
            "resource_uri": "udb://tenant-a/Payment/rec-1",
            "checksum_sha256": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "record_json": "",
            "affected_rows": 1,
            "write_receipt_json": "{\"source_lsn\":\"0/1A2B\",\"outbox_seq\":9,\"projection_task_ids\":[\"task-1\\u0000\"],\"manifest_checksum\":\"sha256:1111111111111111111111111111111111111111111111111111111111111111\",\"written_at_unix_ms\":1700000000000}"
        });
        let control_receipt_task_err =
            mutation_response_from_idempotency_json(&control_receipt_task)
                .expect_err("stored write_receipt_json task id control character must fail closed");
        assert_eq!(control_receipt_task_err.code(), tonic::Code::Internal);
        assert!(control_receipt_task_err.message().contains(
            "write_receipt_json projection_task_ids[0] must not contain control characters"
        ));
    }

    #[test]
    fn idempotency_response_persist_requires_exactly_one_row() {
        assert!(idempotency_response_persist_row_count_status(1).is_ok());
        let missing = idempotency_response_persist_row_count_status(0)
            .expect_err("missing dedup row must fail closed");
        assert_eq!(missing.code(), tonic::Code::Internal);
        assert!(missing.message().contains("affected 0 rows"));
        assert!(missing.message().contains("expected exactly one"));
        let duplicate = idempotency_response_persist_row_count_status(2)
            .expect_err("duplicate dedup rows must fail closed");
        assert_eq!(duplicate.code(), tonic::Code::Internal);
        assert!(duplicate.message().contains("affected 2 rows"));
        assert!(duplicate.message().contains("expected exactly one"));
    }

    #[test]
    fn idempotency_response_persist_update_is_scope_bound() {
        let sql = idempotency_response_persist_sql("udb_idempotency_keys");
        assert!(sql.contains("UPDATE udb_idempotency_keys"));
        assert!(sql.contains("SET response_json = $1"));
        assert!(sql.contains("WHERE dedup_key = $2"));
        assert!(sql.contains("AND tenant_id = $3"));
        assert!(sql.contains("AND project_id = $4"));
        assert!(sql.contains("AND message_type = $5"));
        assert!(sql.contains("AND operation = $6"));
    }

    #[test]
    fn write_receipt_json_serialization_is_not_silent_default() {
        let receipt = crate::runtime::consistency::WriteReceipt {
            source_lsn: "0/3C4D".to_string(),
            outbox_seq: 21,
            projection_task_ids: vec!["projection-a".to_string()],
            manifest_checksum:
                "sha256:3333333333333333333333333333333333333333333333333333333333333333"
                    .to_string(),
            written_at_unix_ms: 1_700_000_000_456,
        };
        let json = write_receipt_json_or_status(&receipt).expect("receipt JSON serializes");
        assert!(!json.is_empty());
        assert!(json.contains("0/3C4D"));
        let decoded: crate::runtime::consistency::WriteReceipt =
            serde_json::from_str(&json).expect("receipt JSON decodes");
        assert_eq!(decoded.source_lsn, receipt.source_lsn);
        assert_eq!(decoded.outbox_seq, receipt.outbox_seq);
        assert_eq!(decoded.projection_task_ids, receipt.projection_task_ids);
        assert_eq!(decoded.manifest_checksum, receipt.manifest_checksum);
        assert_eq!(decoded.written_at_unix_ms, receipt.written_at_unix_ms);
    }

    #[test]
    fn return_record_json_decode_is_not_silent_default() {
        let err = returned_record_json_or_status(&[])
            .expect_err("empty RETURNING decode must fail closed");
        assert_eq!(err.code(), tonic::Code::Internal);
        assert!(
            err.message()
                .contains("RETURNING row decoded without record_json")
        );

        let record = br#"{"id":"rec-1"}"#.to_vec();
        assert_eq!(
            returned_record_json_or_status(std::slice::from_ref(&record))
                .expect("returned record_json decodes"),
            record
        );
    }

    #[test]
    fn projection_system_store_opt_in_requires_literal_one() {
        assert!(projection_system_store_opt_in_value(Some("1".to_string())));
        assert!(projection_system_store_opt_in_value(Some(
            " 1 ".to_string()
        )));
        assert!(!projection_system_store_opt_in_value(None));
        assert!(!projection_system_store_opt_in_value(Some(
            "true".to_string()
        )));
        assert!(!projection_system_store_opt_in_value(Some("0".to_string())));
    }

    #[test]
    fn projection_role_and_clickhouse_stores_require_explicit_opt_in() {
        assert!(full_canonical_store_requires_opt_in(
            &crate::backend::BackendKind::Qdrant
        ));
        assert!(full_canonical_store_requires_opt_in(
            &crate::backend::BackendKind::Pinecone
        ));
        assert!(full_canonical_store_requires_opt_in(
            &crate::backend::BackendKind::Weaviate
        ));
        assert!(full_canonical_store_requires_opt_in(
            &crate::backend::BackendKind::Elasticsearch
        ));
        assert!(full_canonical_store_requires_opt_in(
            &crate::backend::BackendKind::Clickhouse
        ));
    }

    #[test]
    fn pg_direct_outbox_requires_postgres_primary_receipt_store() {
        assert!(pg_outbox_receipt_store_mismatch(false, Some(("mysql", "primary"))).is_none());
        assert!(pg_outbox_receipt_store_mismatch(true, None).is_none());
        assert!(pg_outbox_receipt_store_mismatch(true, Some(("postgres", "primary"))).is_none());
        assert!(pg_outbox_receipt_store_mismatch(true, Some(("mysql", "primary"))).is_some());
        assert!(pg_outbox_receipt_store_mismatch(true, Some(("postgres", "analytics"))).is_some());
    }

    #[test]
    fn runtime_setup_adds_mongodb_and_clickhouse_env_instances() {
        let mut config = BackendInstanceConfig {
            instances: vec![BackendInstance {
                name: "primary".to_string(),
                backend: "postgres".to_string(),
                role: BackendInstanceRole::ReadWrite,
                dsn: Some("postgres://localhost/udb".to_string()),
                dsn_env: None,
                ..BackendInstance::default()
            }],
        };
        let env_instances = BackendInstanceConfig {
            instances: vec![
                BackendInstance {
                    name: "default".to_string(),
                    backend: "mongodb".to_string(),
                    role: BackendInstanceRole::ReadWrite,
                    dsn: Some("mongodb://localhost:27017/udb".to_string()),
                    dsn_env: None,
                    ..BackendInstance::default()
                },
                BackendInstance {
                    name: "default".to_string(),
                    backend: "clickhouse".to_string(),
                    role: BackendInstanceRole::Read,
                    dsn: Some("http://localhost:8123/default".to_string()),
                    dsn_env: None,
                    ..BackendInstance::default()
                },
            ],
        };
        merge_runtime_backend_instances(&mut config, env_instances);

        assert!(config.instances.iter().any(|instance| {
            instance.backend == "mongodb" && instance.name == "default" && instance.dsn.is_some()
        }));
        assert!(config.instances.iter().any(|instance| {
            instance.backend == "clickhouse" && instance.name == "default" && instance.dsn.is_some()
        }));
    }

    #[test]
    fn runtime_setup_does_not_clobber_explicit_backend_instance() {
        let mut config = BackendInstanceConfig {
            instances: vec![BackendInstance {
                name: "analytics".to_string(),
                backend: "clickhouse".to_string(),
                role: BackendInstanceRole::Read,
                dsn: Some("http://clickhouse:8123/analytics".to_string()),
                dsn_env: None,
                ..BackendInstance::default()
            }],
        };
        let env_instances = BackendInstanceConfig {
            instances: vec![BackendInstance {
                name: "default".to_string(),
                backend: "clickhouse".to_string(),
                role: BackendInstanceRole::Read,
                dsn: Some("http://localhost:8123/default".to_string()),
                dsn_env: None,
                ..BackendInstance::default()
            }],
        };
        merge_runtime_backend_instances(&mut config, env_instances);

        let clickhouse_instances = config
            .instances
            .iter()
            .filter(|instance| instance.backend == "clickhouse")
            .count();
        assert_eq!(clickhouse_instances, 1);
        assert_eq!(config.instances[0].name, "analytics");
    }
}

/// Create the system-store tables if they are missing and register the primary
/// Postgres pool as a full canonical store.
#[cfg(feature = "postgres")]
async fn register_postgres_canonical_store(
    runtime: &DataBrokerRuntime,
    pool: &PgPool,
) -> Result<(), String> {
    use crate::runtime::canonical_store::SystemStores;
    use crate::runtime::canonical_store::postgres::PostgresCanonicalStore;
    let outbox_relation = crate::runtime::cdc::CdcConfig::current().outbox_relation();
    // The data plane (`saga_begin` / `saga_record_step` / `saga_set_status`)
    // writes the configured system-catalog saga relation; the recovery worker +
    // saga admin RPCs read through this store. Both MUST name the same relation
    // or crash recovery never sees a single data-plane saga.
    let store = PostgresCanonicalStore::new(pool.clone(), "primary", outbox_relation)
        .with_saga_relation(crate::runtime::saga::data_plane_saga_relation());
    // H4: under the startup advisory lock, so a second replica starting against
    // the same cold database cannot race this DDL (`relation "outbox_events"
    // already exists`), leave the canonical store unregistered and then trip the
    // production outbox consistency assertion.
    if !runtime.inspect_only {
        crate::runtime::system::with_startup_ddl_lock(pool, "system_store", || {
            ensure_full_system_store_tables(&store)
        })
        .await?;
    }
    let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
    runtime.register_full_canonical_store(store);
    Ok(())
}

impl DataBrokerRuntime {
    /// Register the Postgres canonical store when the first attempt, made before
    /// the system catalog was provisioned, failed. Without it a broker serves but
    /// every write that carries an idempotency key fails and sagas are not
    /// recovered, until somebody restarts it.
    pub(crate) async fn ensure_postgres_canonical_store(&self) -> Result<(), String> {
        #[cfg(feature = "postgres")]
        self.register_missing_postgres_canonical_store().await?;
        Ok(())
    }

    #[cfg(feature = "postgres")]
    async fn register_missing_postgres_canonical_store(&self) -> Result<(), String> {
        let Some(pool) = self.pg_pool.clone() else {
            return Ok(());
        };
        let registered = self
            .canonical_stores
            .lock()
            .is_ok_and(|stores| stores.get_full("postgres", "primary").is_some());
        if !registered {
            register_postgres_canonical_store(self, &pool).await?;
            if let Ok(mut stores) = self.canonical_stores.lock() {
                stores.require_default("postgres", "primary");
            }
            tracing::info!("PostgreSQL canonical store registered after provisioning");
        }
        Ok(())
    }
}

/// Wire the PostgreSQL primary pool (and any replicas) into the runtime.
///
/// Mirrors the inline block previously at the head of `from_config`. No
/// behavior change: same pool options, same warning text, same instance map
/// keys ("primary" for the primary pool, "replica-N" for replicas).
pub(crate) async fn register_postgres(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        config,
        instance_config,
        app_name,
        runtime,
        report,
        ..
    } = ctx;
    let app_name: &str = app_name;
    // GAP 2: Full pool hardening with timeouts, health-check, app_name.
    let acquire_timeout = Duration::from_secs(if config.primary.acquire_timeout_secs > 0 {
        config.primary.acquire_timeout_secs
    } else {
        10
    });
    let idle_timeout = Duration::from_secs(if config.primary.conn_max_idle_secs > 0 {
        config.primary.conn_max_idle_secs
    } else {
        600
    });
    let max_lifetime = Duration::from_secs(if config.primary.conn_max_lifetime_secs > 0 {
        config.primary.conn_max_lifetime_secs
    } else {
        1800
    });
    if let Some(dsn) = postgres_dsn_from_config(&config.primary) {
        match connect_pg_pool_from_config(&dsn, app_name, &config.primary).await {
            Ok(pool) => {
                tracing::info!(
                    app_name = %app_name,
                    min_conn = if config.primary.min_connections > 0 { config.primary.min_connections } else { 5 },
                    max_conn = if config.primary.max_open_conns > 0 { config.primary.max_open_conns } else { 50 },
                    acquire_timeout_secs = acquire_timeout.as_secs(),
                    idle_timeout_secs = idle_timeout.as_secs(),
                    max_lifetime_secs = max_lifetime.as_secs(),
                    "PostgreSQL primary pool initialised"
                );
                report.postgres_configured = true;
                runtime
                    .pg_instances
                    .insert("primary".to_string(), pool.clone());
                runtime.connections.register_postgres(
                    "primary",
                    "read_write",
                    pool.clone(),
                    HashMap::new(),
                );
                // NW1-2 + NW1-3: register a `PostgresCanonicalStore`
                // wrapping the primary PG pool, in the SystemStores
                // (rich) view so NW1 step 3+ call sites can pull the
                // ProjectionTaskStore / SagaStore / AdminAuditStore /
                // MigrationAuditStore methods off the same trait
                // object.
                #[cfg(feature = "postgres")]
                if let Err(err) = register_postgres_canonical_store(runtime, &pool).await {
                    // `serve` tries again once the system catalog is provisioned
                    // (`ensure_postgres_canonical_store`).
                    tracing::error!(
                        error = %err,
                        "PostgreSQL canonical store not registered \
                         (ensure_full_system_store_tables failed)"
                    );
                    report.warnings.push(format!(
                        "PostgreSQL canonical store not registered \
                         (ensure_full_system_store_tables failed): {err}"
                    ));
                }
                runtime.pg_pool = Some(pool);
            }
            Err(err) => report
                .warnings
                .push(format!("PostgreSQL unavailable: {err}")),
        }
    }

    // Optional read-replica pools. Legacy env values are folded into
    // `UdbConfig.pg_replica_dsns` during config merge.
    let replica_dsns = config.pg_replica_dsns.clone();
    if !replica_dsns.is_empty() {
        let replica_strategy = PgReplicaStrategy::from_value(&config.pg_replica_strategy);
        let replica_max_lag = Duration::from_secs(config.pg_replica_max_lag_secs.max(3));
        let replica_fail_open = config.pg_replica_fail_open;
        let mut replicas = Vec::new();

        for (idx, replica_dsn) in replica_dsns.iter().enumerate() {
            let label = format!("replica-{}", idx + 1);
            let replica_app = format!("{}-{}", app_name, label);
            let replica_cs = append_application_name(replica_dsn, &replica_app);
            match PgPoolOptions::new()
                .min_connections(if config.pg_replica_min_connections > 0 {
                    config.pg_replica_min_connections
                } else {
                    config.primary.min_connections.max(2) as u32
                })
                .max_connections(if config.pg_replica_max_connections > 0 {
                    config.pg_replica_max_connections
                } else if config.primary.max_open_conns > 0 {
                    config.primary.max_open_conns as u32
                } else {
                    50
                })
                .acquire_timeout(acquire_timeout)
                .idle_timeout(idle_timeout)
                .max_lifetime(max_lifetime)
                .test_before_acquire(false)
                .before_acquire(|conn, meta| {
                    Box::pin(crate::runtime::core::helpers::ping_if_idle(conn, meta))
                })
                .connect(&replica_cs)
                .await
            {
                Ok(pool) => {
                    tracing::info!(
                        replica = %label,
                        strategy = replica_strategy.as_str(),
                        max_lag_secs = replica_max_lag.as_secs(),
                        "PostgreSQL replica pool initialised"
                    );
                    runtime.connections.register_postgres(
                        &label,
                        "read",
                        pool.clone(),
                        HashMap::from([(
                            "replica_strategy".to_string(),
                            replica_strategy.as_str().to_string(),
                        )]),
                    );
                    replicas.push(PgReplicaPool::new(label, pool));
                }
                Err(err) => report.warnings.push(format!(
                    "PostgreSQL replica pool {} unavailable: {err}",
                    idx + 1
                )),
            }
        }

        if !replicas.is_empty() {
            let health_interval =
                Duration::from_secs(config.pg_replica_health_interval_secs.max(10));
            // Reads that name no consistency go to a replica by default; a
            // caller's own write is remembered for the lag bound plus one
            // health-probe interval (lag is only re-measured once per probe).
            let manager = PgReplicaManager::new(
                replicas,
                replica_strategy,
                replica_max_lag,
                replica_fail_open,
            )
            .with_default_reads(
                config.pg_replica_default_reads.unwrap_or(true),
                replica_max_lag + health_interval,
            );
            manager.refresh_health_once().await;
            manager.start_health_task(health_interval);
            runtime.pg_replicas = manager;
        }
    }

    for instance in instance_config.active().filter(|instance| {
        instance_matches_backend(instance, crate::backend::BackendKind::Postgres)
    }) {
        if runtime.pg_instances.contains_key(&instance.name) {
            continue;
        }
        let Some(dsn) = instance.resolve_dsn() else {
            continue;
        };
        let instance_app_name = format!("{}-{}", app_name, instance.name);
        match connect_pg_pool_from_config(&dsn, &instance_app_name, &config.primary).await {
            Ok(pool) => {
                tracing::info!(
                    instance = %instance.name,
                    app_name = %instance_app_name,
                    "PostgreSQL named instance pool initialised"
                );
                report.postgres_configured = true;
                if runtime.pg_pool.is_none() && instance.name == "primary" {
                    runtime.pg_pool = Some(pool.clone());
                }
                runtime.connections.register_postgres(
                    &instance.name,
                    instance.role.as_str(),
                    pool.clone(),
                    instance_labels(instance),
                );
                runtime.pg_instances.insert(instance.name.clone(), pool);
            }
            Err(err) => report.warnings.push(format!(
                "PostgreSQL instance {} unavailable: {err}",
                instance.name
            )),
        }
    }
}

/// NW3-1 — register the MySQL primary pool + canonical store + executor.
///
/// Reads `UDB_MYSQL_DSN` from the environment (the canonical token
/// pinned by `BackendKind::Mysql::dsn_env_var()`). If absent, the
/// plugin is a no-op and the runtime continues without MySQL — same
/// soft-fail pattern Postgres uses.
///
/// On success the MySQL pool is:
/// - stored as `runtime.mysql_pool` for direct access from dispatch.
/// - registered under instance name `"primary"` in `mysql_instances`.
/// - wrapped in a `MysqlCanonicalStore` and registered in the
///   `CanonicalStoreRegistry` so projection / saga / admin audit /
///   migration audit routes work against MySQL out of the box.
#[cfg(feature = "mysql")]
pub(crate) async fn register_mysql(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(dsn) = std::env::var("UDB_MYSQL_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        // No DSN configured — MySQL is opt-in.
        return;
    };
    // sqlx-mysql pool. Defaults match the Postgres min/max/timeout
    // pattern: 5 / 50 / 10s acquire.
    let pool_options = sqlx::mysql::MySqlPoolOptions::new()
        .min_connections(5)
        .max_connections(50)
        .acquire_timeout(Duration::from_secs(10))
        .idle_timeout(Some(Duration::from_secs(600)))
        .max_lifetime(Some(Duration::from_secs(1800)));
    match pool_options.connect(&dsn).await {
        Ok(pool) => {
            tracing::info!("MySQL primary pool initialised");
            report.mysql_configured = true;
            runtime
                .mysql_instances
                .insert("primary".to_string(), pool.clone());
            // Register the MySQL canonical store under the same key.
            // Slim deployments will pick this up if Postgres isn't
            // configured.
            {
                use crate::runtime::canonical_store::SystemStores;
                use crate::runtime::canonical_store::mysql::MysqlCanonicalStore;
                use crate::runtime::cdc::CdcConfig;
                // #115: MySQL uses backtick identifiers within the connected
                // database — not the Postgres double-quoted `schema.table`.
                let outbox_relation = CdcConfig::current().outbox_relation_mysql();
                let store = MysqlCanonicalStore::new(pool.clone(), "primary", outbox_relation);
                match if runtime.inspect_only {
                    Ok(())
                } else {
                    ensure_full_system_store_tables(&store).await
                } {
                    Ok(()) => {
                        let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                        runtime.register_full_canonical_store(store);
                    }
                    Err(err) => {
                        report.warnings.push(format!(
                            "MySQL canonical store not registered \
                             (ensure_full_system_store_tables failed): {err}"
                        ));
                    }
                }
            }
            runtime.mysql_pool = Some(pool);
        }
        Err(err) => {
            report.warnings.push(format!("MySQL unavailable: {err}"));
        }
    }
}

/// NW3-2 — register the SQLite primary pool + canonical store +
/// executor.
///
/// Reads `UDB_SQLITE_DSN` from the environment. Accepts both file
/// DSNs (`sqlite://path/to/db.sqlite`) and the in-memory form
/// (`sqlite::memory:` or `:memory:`).
#[cfg(feature = "sqlite")]
pub(crate) async fn register_sqlite(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(dsn) = std::env::var("UDB_SQLITE_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    // `:memory:` is per-connection in SQLite; if the operator picked
    // the in-memory DSN, force max_connections=1 so the schema and
    // data survive across operations on a single shared connection.
    let max_connections = if dsn.contains(":memory:") || dsn.contains("memory:") {
        1
    } else {
        50
    };
    let pool_options = sqlx::sqlite::SqlitePoolOptions::new()
        .min_connections(1)
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(10))
        .idle_timeout(Some(Duration::from_secs(600)))
        .max_lifetime(Some(Duration::from_secs(1800)));
    match pool_options.connect(&dsn).await {
        Ok(pool) => {
            tracing::info!(
                dsn_kind = if max_connections == 1 {
                    "memory"
                } else {
                    "file"
                },
                "SQLite primary pool initialised"
            );
            report.sqlite_configured = true;
            runtime
                .sqlite_instances
                .insert("primary".to_string(), pool.clone());
            // SQLite canonical store (closes the long-pending
            // in-memory test profile too).
            {
                use crate::runtime::canonical_store::SystemStores;
                use crate::runtime::canonical_store::sqlite::SqliteCanonicalStore;
                use crate::runtime::cdc::CdcConfig;
                // #115: SQLite has no schemas and its store validates a bare
                // `[A-Za-z0-9_]+` table name — pass the unquoted table.
                let outbox_table = CdcConfig::current().outbox_table_bare();
                let store = SqliteCanonicalStore::new(pool.clone(), "primary", outbox_table);
                match if runtime.inspect_only {
                    Ok(())
                } else {
                    ensure_full_system_store_tables(&store).await
                } {
                    Ok(()) => {
                        let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                        runtime.register_full_canonical_store(store);
                    }
                    Err(err) => {
                        report.warnings.push(format!(
                            "SQLite canonical store not registered \
                             (ensure_full_system_store_tables failed): {err}"
                        ));
                    }
                }
            }
            runtime.sqlite_pool = Some(pool);
        }
        Err(err) => {
            report.warnings.push(format!("SQLite unavailable: {err}"));
        }
    }
}

/// C9: register the primary Elasticsearch HTTP client. Reads
/// `UDB_ELASTIC_DSN` (canonical token pinned by
/// `BackendKind::Elasticsearch::dsn_env_var()`). DSN forms accepted:
///
/// - `http://host:9200` / `https://host:9200` — no auth
/// - `http://user:pass@host:9200` — Basic auth
/// - `apikey://<base64>@host:9200` — sentinel for API-key deployments
///
/// If the env var is absent, ES is skipped silently (opt-in).
#[cfg(feature = "elasticsearch")]
pub(crate) async fn register_elasticsearch(ctx: &mut RegisterCtx<'_>) {
    use crate::runtime::executors::elasticsearch::ElasticsearchHttpClient;
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(raw_dsn) = std::env::var("UDB_ELASTIC_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    // Parse the DSN. The sentinel scheme `apikey://` strips into
    // (base_url, ElasticsearchAuth::ApiKey); standard URLs with
    // userinfo become Basic auth; bare URLs are no-auth.
    let (base_url, auth) = parse_elasticsearch_dsn(&raw_dsn);
    let client = ElasticsearchHttpClient::new(base_url, auth);
    // Smoke ping deferred to first real call — startup shouldn't block
    // on ES reachability (matches the Qdrant / Mongo pattern).
    report.elasticsearch_configured = true;
    runtime
        .elasticsearch_instances
        .insert("primary".to_string(), client.clone());
    if let Err(err) =
        ensure_full_canonical_store_registration_allowed(crate::backend::BackendKind::Elasticsearch)
    {
        report
            .warnings
            .push(format!("{err}; search executor remains available"));
    } else {
        use crate::runtime::canonical_store::CanonicalStore;
        use crate::runtime::canonical_store::SystemStores;
        use crate::runtime::canonical_store::vector_system::VectorSystemCanonicalStore;

        let store = VectorSystemCanonicalStore::new_elasticsearch(client.clone(), "primary");
        match if runtime.inspect_only { Ok(()) } else { CanonicalStore::ensure_system_tables(&store).await } {
            Ok(()) => {
                let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                runtime.register_full_canonical_store(store);
                tracing::info!("Elasticsearch canonical SystemStores registered");
            }
            Err(err) => report.warnings.push(format!(
                "Elasticsearch canonical store not registered: {err}; search executor remains available"
            )),
        }
    }
    runtime.elasticsearch = Some(client);
}

#[cfg(feature = "elasticsearch")]
pub(crate) fn parse_elasticsearch_dsn(
    raw: &str,
) -> (
    String,
    crate::runtime::executors::elasticsearch::ElasticsearchAuth,
) {
    use crate::runtime::executors::elasticsearch::ElasticsearchAuth;
    let trimmed = raw.trim();
    // `apikey://<base64>@host:port` — strip the api key out, leaving
    // a plain http URL.
    if let Some(rest) = trimmed.strip_prefix("apikey://")
        && let Some((key, host)) = rest.split_once('@')
    {
        // Default to https for the rebuilt URL — Elastic Cloud always
        // uses TLS.
        return (
            format!("https://{host}"),
            ElasticsearchAuth::ApiKey(key.to_string()),
        );
    }
    // Standard URL with optional userinfo: `scheme://user:pass@host:port`.
    if let Some(scheme_pos) = trimmed.find("://") {
        let scheme = &trimmed[..scheme_pos];
        let after = &trimmed[scheme_pos + 3..];
        if let Some((auth_part, host_part)) = after.split_once('@')
            && let Some((user, pass)) = auth_part.split_once(':')
        {
            return (
                format!("{scheme}://{host_part}"),
                ElasticsearchAuth::Basic {
                    username: user.to_string(),
                    password: pass.to_string(),
                },
            );
        }
    }
    (trimmed.to_string(), ElasticsearchAuth::None)
}

/// C9: register the primary Memcached client. Reads
/// `UDB_MEMCACHED_DSN` (canonical token pinned by
/// `BackendKind::Memcached::dsn_env_var()`). DSN form:
/// `memcache://host:port?timeout=10&tcp_nodelay=true` — the canonical
/// `memcache` crate URL syntax. The crate also accepts
/// `memcache+udp://`, `memcache+tls://`, and `memcache+unix://`.
///
/// Skipped silently when the env var is absent (opt-in).
#[cfg(feature = "memcached")]
pub(crate) async fn register_memcached(ctx: &mut RegisterCtx<'_>) {
    use crate::runtime::executors::memcached::MemcachedClient;
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(dsn) = std::env::var("UDB_MEMCACHED_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    // D.9: unix-domain sockets don't exist on Windows. Reject a `memcache+unix://`
    // DSN there with a clear, actionable message instead of an opaque connect
    // failure / undefined path. Memcached is an optional cache, so this fail-soft
    // (broker keeps running without the cache) — but the reason is explicit.
    if cfg!(windows) && is_unix_socket_memcache_dsn(&dsn) {
        report.warnings.push(format!(
            "UDB_MEMCACHED_DSN {} uses a unix-domain socket, which is unsupported on \
             Windows; use a TCP DSN (memcache://host:port) instead — cache disabled",
            redact_dsn(&dsn)
        ));
        return;
    }
    // `MemcachedClient::connect` is sync — spawn_blocking so we
    // don't tie up the async runtime.
    let dsn_owned = dsn.clone();
    let result = tokio::task::spawn_blocking(move || MemcachedClient::connect(&dsn_owned))
        .await
        .ok()
        .and_then(|r| r.ok());
    if let Some(client) = result {
        tracing::info!(dsn = %redact_dsn(&dsn), "Memcached primary initialised");
        report.memcached_configured = true;
        runtime
            .memcached_instances
            .insert("primary".to_string(), client.clone());
        runtime.memcached = Some(client);
    } else {
        report.warnings.push(format!(
            "Memcached unavailable at {} (kept running without cache)",
            redact_dsn(&dsn)
        ));
    }
}

/// Strip userinfo / API keys from a DSN before logging — defence in
/// depth for accidentally credentialed Memcached URLs.
#[cfg(feature = "memcached")]
fn redact_dsn(dsn: &str) -> String {
    if let Some(scheme_end) = dsn.find("://") {
        let after = &dsn[scheme_end + 3..];
        if let Some(at_pos) = after.find('@') {
            return format!("{}://***@{}", &dsn[..scheme_end], &after[at_pos + 1..]);
        }
    }
    dsn.to_string()
}

/// D.9: whether a memcached DSN targets a unix-domain socket. Pulled out so the
/// Windows-rejection guard is unit-testable independent of the host platform.
#[cfg(feature = "memcached")]
fn is_unix_socket_memcache_dsn(dsn: &str) -> bool {
    let dsn = dsn.trim_start();
    dsn.starts_with("memcache+unix://") || dsn.starts_with("unix://")
}

#[cfg(all(test, feature = "memcached"))]
mod memcached_dsn_tests {
    use super::{is_unix_socket_memcache_dsn, redact_dsn};

    #[test]
    fn detects_unix_socket_dsn_forms() {
        assert!(is_unix_socket_memcache_dsn(
            "memcache+unix:///var/run/memcached.sock"
        ));
        assert!(is_unix_socket_memcache_dsn("  unix:///tmp/x.sock"));
        assert!(!is_unix_socket_memcache_dsn("memcache://127.0.0.1:11211"));
        assert!(!is_unix_socket_memcache_dsn("memcache+tls://host:11211"));
        assert!(!is_unix_socket_memcache_dsn("memcache+udp://host:11211"));
    }

    #[test]
    fn redact_dsn_strips_userinfo_across_uri_forms() {
        assert_eq!(
            redact_dsn("memcache://user:pass@host:11211"),
            "memcache://***@host:11211"
        );
        assert_eq!(
            redact_dsn("memcache+tls://u:p@h:11211?x=1"),
            "memcache+tls://***@h:11211?x=1"
        );
        // No userinfo → unchanged (incl. the unix-socket path form).
        assert_eq!(
            redact_dsn("memcache://127.0.0.1:11211"),
            "memcache://127.0.0.1:11211"
        );
        assert_eq!(
            redact_dsn("memcache+unix:///var/run/m.sock"),
            "memcache+unix:///var/run/m.sock"
        );
    }
}

/// C9: register the SQL Server client. Reads `UDB_MSSQL_DSN`
/// (canonical token pinned by `BackendKind::Mssql::dsn_env_var()`).
/// Tiberius accepts the ADO connection string format directly:
/// `Server=host,1433;Database=mydb;User=sa;Password=…;
/// TrustServerCertificate=true`.
///
/// The client is constructed lazily — no TCP connection happens
/// at register time. First call to `with_client` opens the
/// connection and caches it.
#[cfg(feature = "mssql")]
pub(crate) async fn register_mssql(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        instance_config,
        runtime,
        report,
        ..
    } = ctx;
    for instance in instance_config
        .active()
        .filter(|instance| instance_matches_backend(instance, crate::backend::BackendKind::Mssql))
    {
        if runtime.mssql_instances.contains_key(&instance.name) {
            continue;
        }
        if let Some(client) = mssql_executor_from_instance(instance) {
            tracing::info!(
                instance = %instance.name,
                "SQL Server client constructed; ensuring configured database exists"
            );
            if let Err(err) = client.ensure_database_exists().await {
                report.warnings.push(format!(
                    "SQL Server instance {} unavailable during database bootstrap: {err}",
                    instance.name
                ));
                continue;
            }
            report.mssql_configured = true;
            if runtime.mssql.is_none() {
                runtime.mssql = Some(client.clone());
            }
            // B.8: register the SQL Server canonical store for the primary
            // instance. Fail-closed — only register if `ensure_system_tables`
            // succeeds (a reachable, permissioned SQL Server), mirroring the
            // PG/MySQL canonical registration but gated as the doc requires.
            if instance.name == "primary" {
                use crate::runtime::canonical_store::SystemStores;
                use crate::runtime::canonical_store::mssql::MssqlCanonicalStore;
                use crate::runtime::cdc::CdcConfig;
                let outbox_relation = CdcConfig::current().outbox_relation_mssql();
                let store = MssqlCanonicalStore::new(client.clone(), "primary", outbox_relation);
                match if runtime.inspect_only {
                    Ok(())
                } else {
                    ensure_full_system_store_tables(&store).await
                } {
                    Ok(()) => {
                        let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                        runtime.register_full_canonical_store(store);
                        tracing::info!("SQL Server canonical store registered (B.8)");
                    }
                    Err(err) => {
                        report.warnings.push(format!(
                            "SQL Server canonical store not registered \
                             (ensure_full_system_store_tables failed): {err}"
                        ));
                    }
                }
            }
            runtime
                .mssql_instances
                .insert(instance.name.clone(), client);
        }
    }
}

/// C9: register Weaviate. DSN form:
/// `http://host:8080` (no auth) or
/// `apikey://<api-key>@host:8080` (Weaviate Cloud).
#[cfg(feature = "weaviate")]
pub(crate) async fn register_weaviate(ctx: &mut RegisterCtx<'_>) {
    use crate::runtime::executors::weaviate::WeaviateHttpClient;
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(raw) = std::env::var("UDB_WEAVIATE_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    let (base, api_key) = parse_weaviate_dsn(&raw);
    let client = WeaviateHttpClient::new(base, api_key);
    report.weaviate_configured = true;
    runtime
        .weaviate_instances
        .insert("primary".to_string(), client.clone());
    if let Err(err) =
        ensure_full_canonical_store_registration_allowed(crate::backend::BackendKind::Weaviate)
    {
        report
            .warnings
            .push(format!("{err}; vector executor remains available"));
    } else {
        use crate::runtime::canonical_store::CanonicalStore;
        use crate::runtime::canonical_store::SystemStores;
        use crate::runtime::canonical_store::vector_system::VectorSystemCanonicalStore;

        let store = VectorSystemCanonicalStore::new_weaviate(client.clone(), "primary");
        match if runtime.inspect_only {
            Ok(())
        } else {
            CanonicalStore::ensure_system_tables(&store).await
        } {
            Ok(()) => {
                let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                runtime.register_full_canonical_store(store);
                tracing::info!("Weaviate canonical SystemStores registered");
            }
            Err(err) => report.warnings.push(format!(
                "Weaviate canonical store not registered: {err}; vector executor remains available"
            )),
        }
    }
    runtime.weaviate = Some(client);
}

#[cfg(feature = "weaviate")]
pub(crate) fn parse_weaviate_dsn(raw: &str) -> (String, Option<String>) {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("apikey://")
        && let Some((key, host)) = rest.split_once('@')
    {
        return (format!("https://{host}"), Some(key.to_string()));
    }
    (trimmed.to_string(), None)
}

/// C9: register Pinecone. DSN form:
/// `apikey://<api-key>@<index>-<project>.svc.<env>.pinecone.io`
/// — Pinecone always uses HTTPS + an API key.
#[cfg(feature = "pinecone")]
pub(crate) async fn register_pinecone(ctx: &mut RegisterCtx<'_>) {
    use crate::runtime::executors::pinecone::PineconeHttpClient;
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(raw) = std::env::var("UDB_PINECONE_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    let Some(rest) = raw.strip_prefix("apikey://") else {
        tracing::warn!("UDB_PINECONE_DSN must be of the form apikey://<key>@<host>; ignoring");
        return;
    };
    let Some((key, host)) = rest.split_once('@') else {
        tracing::warn!("UDB_PINECONE_DSN: malformed (missing @host); ignoring");
        return;
    };
    let client = PineconeHttpClient::new(format!("https://{host}"), key);
    report.pinecone_configured = true;
    runtime
        .pinecone_instances
        .insert("primary".to_string(), client.clone());
    if let Err(err) =
        ensure_full_canonical_store_registration_allowed(crate::backend::BackendKind::Pinecone)
    {
        report
            .warnings
            .push(format!("{err}; vector executor remains available"));
    } else {
        use crate::runtime::canonical_store::CanonicalStore;
        use crate::runtime::canonical_store::SystemStores;
        use crate::runtime::canonical_store::vector_system::VectorSystemCanonicalStore;

        let store = VectorSystemCanonicalStore::new_pinecone(client.clone(), "primary");
        match if runtime.inspect_only {
            Ok(())
        } else {
            CanonicalStore::ensure_system_tables(&store).await
        } {
            Ok(()) => {
                let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                runtime.register_full_canonical_store(store);
                tracing::info!("Pinecone canonical SystemStores registered");
            }
            Err(err) => report.warnings.push(format!(
                "Pinecone canonical store not registered: {err}; vector executor remains available"
            )),
        }
    }
    runtime.pinecone = Some(client);
}

/// C9: register Cassandra / ScyllaDB. DSN forms:
///   `host:9042`                      → single node, no auth
///   `host1:9042,host2:9042`          → multi-node bootstrap
///   `user:pass@host:9042`            → password authenticator
#[cfg(feature = "cassandra")]
pub(crate) async fn register_cassandra(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        instance_config,
        runtime,
        report,
        ..
    } = ctx;
    for instance in instance_config.active().filter(|instance| {
        instance_matches_backend(instance, crate::backend::BackendKind::Cassandra)
    }) {
        if runtime.cassandra_instances.contains_key(&instance.name) {
            continue;
        }
        match cassandra_executor_from_instance(instance).await {
            Ok(Some(client)) => {
                report.cassandra_configured = true;
                if runtime.cassandra.is_none() {
                    runtime.cassandra = Some(client.clone());
                }
                // B.10a: register the Cassandra canonical store for the primary
                // instance. Fail-closed on ensure_system_tables (keyspace +
                // tables created via LWT-safe idempotent DDL).
                if instance.name == "primary" {
                    use crate::runtime::canonical_store::CanonicalStore;
                    use crate::runtime::canonical_store::SystemStores;
                    use crate::runtime::canonical_store::cassandra::CassandraCanonicalStore;
                    let store = CassandraCanonicalStore::new(
                        client.clone(),
                        "primary",
                        "udb",
                        "udb_outbox_events",
                    );
                    match if runtime.inspect_only {
                        Ok(())
                    } else {
                        CanonicalStore::ensure_system_tables(&store).await
                    } {
                        Ok(()) => {
                            let store: std::sync::Arc<dyn SystemStores> =
                                std::sync::Arc::new(store);
                            runtime.register_full_canonical_store(store);
                            tracing::info!("Cassandra canonical store registered (B.10a)");
                        }
                        Err(err) => report.warnings.push(format!(
                            "Cassandra canonical store not registered \
                             (ensure_system_tables failed): {err}"
                        )),
                    }
                }
                runtime
                    .cassandra_instances
                    .insert(instance.name.clone(), client);
            }
            Ok(None) => {}
            Err(err) => {
                report.warnings.push(format!(
                    "Cassandra instance '{}' unavailable: {err}",
                    instance.name
                ));
            }
        }
    }
}

/// C9: register Azure Blob Storage. DSN form:
///   `account=<name>;key=<base64>`
/// Parses out the account + access key; uses
/// `StorageCredentials::access_key` for auth.
#[cfg(feature = "azureblob")]
pub(crate) fn parse_azureblob_dsn(dsn: &str) -> Option<(String, String)> {
    let mut account = String::new();
    let mut key = String::new();
    for kv in dsn.split(';') {
        if let Some((k, v)) = kv.split_once('=') {
            match k.trim().to_lowercase().as_str() {
                "account" | "accountname" => account = v.trim().to_string(),
                "key" | "accountkey" => key = v.trim().to_string(),
                _ => {}
            }
        }
    }
    if account.is_empty() || key.is_empty() {
        return None;
    }
    Some((account, key))
}

#[cfg(feature = "azureblob")]
pub(crate) async fn register_azureblob(ctx: &mut RegisterCtx<'_>) {
    use crate::runtime::executors::azureblob::AzureBlobClient;
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(dsn) = std::env::var("UDB_AZUREBLOB_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    let Some((account, key)) = parse_azureblob_dsn(&dsn) else {
        report.warnings.push(format!(
            "Azure Blob DSN missing account/key (expected `account=…;key=…`)"
        ));
        return;
    };
    let client = AzureBlobClient::from_account_key(&account, &key);
    report.azureblob_configured = true;
    runtime
        .azureblob_instances
        .insert("primary".to_string(), client.clone());
    runtime.azureblob = Some(client);
}

/// C9: register Google Cloud Storage. DSN form: just the GCP project
/// ID — auth uses Application Default Credentials so the operator
/// sets `GOOGLE_APPLICATION_CREDENTIALS` to a service-account JSON
/// path (or runs in a GCE/GKE workload-identity context).
#[cfg(feature = "gcs")]
pub(crate) async fn register_gcs(ctx: &mut RegisterCtx<'_>) {
    use crate::runtime::executors::gcs::GcsClient;
    let RegisterCtx {
        runtime, report, ..
    } = ctx;
    let Some(project) = std::env::var("UDB_GCS_DSN")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    match GcsClient::new(&project).await {
        Ok(client) => {
            report.gcs_configured = true;
            runtime
                .gcs_instances
                .insert("primary".to_string(), client.clone());
            runtime.gcs = Some(client);
        }
        Err(err) => {
            report.warnings.push(format!("GCS unavailable: {err}"));
        }
    }
}

/// Wire the default Redis client into the runtime (when configured).
#[cfg(feature = "redis")]
pub(crate) async fn register_redis(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        config,
        instance_config,
        runtime,
        report,
        ..
    } = ctx;
    if let Some(redis_config) = &config.redis
        && let Some(dsn) = redis_dsn_from_config(redis_config)
    {
        match redis::Client::open(dsn) {
            Ok(client) => {
                report.redis_configured = true;
                runtime
                    .redis_instances
                    .insert("default".to_string(), client.clone());
                runtime.connections.register_redis(
                    "default",
                    "read_write",
                    client.clone(),
                    HashMap::new(),
                );
                {
                    use crate::runtime::canonical_store::CanonicalStore;
                    use crate::runtime::canonical_store::SystemStores;
                    use crate::runtime::canonical_store::redis::RedisCanonicalStore;
                    let store = RedisCanonicalStore::new(client.clone(), "default");
                    match if runtime.inspect_only { Ok(()) } else { CanonicalStore::ensure_system_tables(&store).await } {
                        Ok(()) => {
                            let store: std::sync::Arc<dyn SystemStores> =
                                std::sync::Arc::new(store);
                            runtime.register_full_canonical_store(store);
                            tracing::info!(
                                "Redis canonical store registered with durable AOF profile (B.14)"
                            );
                        }
                        Err(err) => report.warnings.push(format!(
                            "Redis canonical store not registered: {err}; cache executor remains available"
                        )),
                    }
                }
                runtime.redis = Some(client);
            }
            Err(err) => report.warnings.push(format!("Redis disabled: {err}")),
        }
    }

    for instance in instance_config
        .active()
        .filter(|instance| instance_matches_backend(instance, crate::backend::BackendKind::Redis))
    {
        if runtime.redis_instances.contains_key(&instance.name) {
            continue;
        }
        let Some(dsn) = instance.resolve_dsn() else {
            continue;
        };
        match redis::Client::open(dsn) {
            Ok(client) => {
                report.redis_configured = true;
                if runtime.redis.is_none() {
                    runtime.redis = Some(client.clone());
                }
                runtime.connections.register_redis(
                    &instance.name,
                    instance.role.as_str(),
                    client.clone(),
                    instance_labels(instance),
                );
                {
                    use crate::runtime::canonical_store::CanonicalStore;
                    use crate::runtime::canonical_store::SystemStores;
                    use crate::runtime::canonical_store::redis::RedisCanonicalStore;
                    let store = RedisCanonicalStore::new(client.clone(), instance.name.clone());
                    match if runtime.inspect_only { Ok(()) } else { CanonicalStore::ensure_system_tables(&store).await } {
                        Ok(()) => {
                            let store: std::sync::Arc<dyn SystemStores> =
                                std::sync::Arc::new(store);
                            runtime.register_full_canonical_store(store);
                            tracing::info!(
                                instance = %instance.name,
                                "Redis canonical store registered with durable AOF profile (B.14)"
                            );
                        }
                        Err(err) => report.warnings.push(format!(
                            "Redis instance {} canonical store not registered: {err}; cache executor remains available",
                            instance.name
                        )),
                    }
                }
                runtime
                    .redis_instances
                    .insert(instance.name.clone(), client);
            }
            Err(err) => report
                .warnings
                .push(format!("Redis instance {} disabled: {err}", instance.name)),
        }
    }
}

/// Wire the default Qdrant client into the runtime (when configured).
#[cfg(feature = "qdrant")]
pub(crate) async fn register_qdrant(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        config,
        instance_config,
        runtime,
        report,
        ..
    } = ctx;
    if let Some(qdrant_config) = &config.qdrant
        && let Some(url) = qdrant_url_from_config(qdrant_config)
    {
        let qdrant_http =
            crate::runtime::executors::http::HttpClientSpec::with_timeout(Duration::from_secs(30))
                .build();
        report.qdrant_configured = true;
        let client = QdrantHttpClient {
            base_url: url.trim_end_matches('/').to_string(),
            // Store the TRIMMED key: an untrimmed value (e.g. a trailing CRLF
            // `\r` from a Windows `.env`) becomes an invalid HTTP header value and
            // surfaces only as an opaque reqwest "builder error".
            api_key: {
                let trimmed = qdrant_config.api_key.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            },
            http: qdrant_http,
        };
        runtime
            .qdrant_instances
            .insert("default".to_string(), client.clone());
        runtime.connections.register_qdrant(
            "default",
            "read_write",
            client.clone(),
            HashMap::new(),
        );
        if let Err(err) =
            ensure_full_canonical_store_registration_allowed(crate::backend::BackendKind::Qdrant)
        {
            report
                .warnings
                .push(format!("{err}; vector executor remains available"));
        } else {
            use crate::runtime::canonical_store::CanonicalStore;
            use crate::runtime::canonical_store::SystemStores;
            use crate::runtime::canonical_store::qdrant::QdrantCanonicalStore;

            let store = QdrantCanonicalStore::new(client.clone(), "default");
            match if runtime.inspect_only { Ok(()) } else { CanonicalStore::ensure_system_tables(&store).await } {
                Ok(()) => {
                    let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                    runtime.register_full_canonical_store(store);
                    tracing::info!(
                        "Qdrant canonical SystemStores registered for default instance"
                    );
                }
                Err(err) => report.warnings.push(format!(
                    "Qdrant default canonical store not registered: {err}; vector executor remains available"
                )),
            }
        }
        runtime.qdrant = Some(client);
    }

    for instance in instance_config
        .active()
        .filter(|instance| instance_matches_backend(instance, crate::backend::BackendKind::Qdrant))
    {
        if runtime.qdrant_instances.contains_key(&instance.name) {
            continue;
        }
        if let Some(client) = qdrant_client_from_instance(instance) {
            report.qdrant_configured = true;
            if runtime.qdrant.is_none() {
                runtime.qdrant = Some(client.clone());
            }
            runtime.connections.register_qdrant(
                &instance.name,
                instance.role.as_str(),
                client.clone(),
                instance_labels(instance),
            );
            if let Err(err) = ensure_full_canonical_store_registration_allowed(
                crate::backend::BackendKind::Qdrant,
            ) {
                report
                    .warnings
                    .push(format!("{err}; vector executor remains available"));
            } else {
                use crate::runtime::canonical_store::CanonicalStore;
                use crate::runtime::canonical_store::SystemStores;
                use crate::runtime::canonical_store::qdrant::QdrantCanonicalStore;

                let store = QdrantCanonicalStore::new(client.clone(), instance.name.clone());
                match if runtime.inspect_only { Ok(()) } else { CanonicalStore::ensure_system_tables(&store).await } {
                    Ok(()) => {
                        let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                        runtime.register_full_canonical_store(store);
                        tracing::info!(
                            instance = %instance.name,
                            "Qdrant canonical SystemStores registered for instance"
                        );
                    }
                    Err(err) => report.warnings.push(format!(
                        "Qdrant instance {} canonical store not registered: {err}; vector executor remains available",
                        instance.name
                    )),
                }
            }
            runtime
                .qdrant_instances
                .insert(instance.name.clone(), client);
        }
    }
}

/// Wire the default S3/MinIO client into the runtime (when configured).
#[cfg(feature = "s3")]
pub(crate) async fn register_s3(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        config,
        instance_config,
        runtime,
        report,
        ..
    } = ctx;
    if let Some(minio_config) = &config.minio
        && minio_config.is_configured()
    {
        match s3_client_from_config(minio_config).await {
            Ok(client) => {
                report.s3_configured = true;
                runtime
                    .s3_instances
                    .insert("default".to_string(), client.clone());
                runtime.connections.register_s3(
                    "minio",
                    "default",
                    "read_write",
                    client.clone(),
                    HashMap::new(),
                );
                runtime.s3 = Some(client);
            }
            Err(err) => {
                report
                    .warnings
                    .push(format!("S3/MinIO endpoint configured but {err}"));
            }
        }
    }

    for instance in instance_config.active().filter(|instance| {
        instance_matches_backend(instance, crate::backend::BackendKind::Minio)
            || instance_matches_backend(instance, crate::backend::BackendKind::S3)
    }) {
        if runtime.s3_instances.contains_key(&instance.name) {
            continue;
        }
        match s3_client_from_instance(instance).await {
            Ok(Some(client)) => {
                report.s3_configured = true;
                if runtime.s3.is_none() {
                    runtime.s3 = Some(client.clone());
                }
                let backend = instance
                    .canonical_backend()
                    .map(|kind| kind.as_str().to_string())
                    .unwrap_or_else(|| "minio".to_string());
                runtime.connections.register_s3(
                    &backend,
                    &instance.name,
                    instance.role.as_str(),
                    client.clone(),
                    instance_labels(instance),
                );
                runtime.s3_instances.insert(instance.name.clone(), client);
            }
            Ok(None) => {}
            Err(err) => report.warnings.push(format!(
                "S3/MinIO instance {} disabled: {err}",
                instance.name
            )),
        }
    }
}

/// Wire MongoDB executors into the runtime.
#[cfg(feature = "mongodb")]
pub(crate) async fn register_mongodb(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        instance_config,
        runtime,
        report,
        ..
    } = ctx;

    for instance in instance_config
        .active()
        .filter(|instance| instance_matches_backend(instance, crate::backend::BackendKind::Mongodb))
    {
        if runtime.mongodb_instances.contains_key(&instance.name) {
            continue;
        }
        match mongodb_executor_from_instance(instance).await {
            Ok(Some(executor)) => {
                report.mongodb_configured = true;
                if runtime.mongodb.is_none() {
                    runtime.mongodb = Some(executor.clone());
                }
                runtime.connections.register_mongodb(
                    &instance.name,
                    instance.role.as_str(),
                    executor.clone(),
                    instance_labels(instance),
                );
                // B.9: register the native MongoDB canonical store for the
                // primary instance. Fail-closed — requires the mongodb-native
                // build, a replica-set/sharded topology (standalone mongod stays
                // projection), and a successful ensure_system_tables.
                #[cfg(feature = "mongodb-native")]
                if instance.name == "primary" {
                    use crate::runtime::canonical_store::CanonicalStore;
                    use crate::runtime::canonical_store::SystemStores;
                    use crate::runtime::canonical_store::mongodb::MongoDbCanonicalStore;
                    use mongodb_driver::bson::doc;
                    // Topology guard via the driver's `hello` (replica set →
                    // setName, sharded → msg=="isdbgrid"); standalone mongod
                    // cannot run the session transactions the canonical store
                    // needs, so it stays projection-only.
                    let topology_ok = match executor.native_database() {
                        Some(db) => match db.run_command(doc! { "hello": 1 }).await {
                            Ok(hello) => {
                                hello.contains_key("setName")
                                    || hello
                                        .get_str("msg")
                                        .map(|m| m == "isdbgrid")
                                        .unwrap_or(false)
                            }
                            Err(_) => false,
                        },
                        None => false,
                    };
                    if !topology_ok {
                        report.warnings.push(
                            "MongoDB canonical store not registered: native canonical \
                             storage requires a replica set or sharded cluster"
                                .to_string(),
                        );
                    } else if let Some(store) = MongoDbCanonicalStore::from_executor(
                        &executor,
                        "primary",
                        "udb_outbox_events",
                    ) {
                        match if runtime.inspect_only {
                            Ok(())
                        } else {
                            CanonicalStore::ensure_system_tables(&store).await
                        } {
                            Ok(()) => {
                                let store: std::sync::Arc<dyn SystemStores> =
                                    std::sync::Arc::new(store);
                                runtime.register_full_canonical_store(store);
                                tracing::info!("MongoDB native canonical store registered (B.9)");
                            }
                            Err(err) => report.warnings.push(format!(
                                "MongoDB canonical store not registered \
                                 (ensure_system_tables failed): {err}"
                            )),
                        }
                    }
                }
                runtime
                    .mongodb_instances
                    .insert(instance.name.clone(), executor);
            }
            Ok(None) => {}
            Err(err) => report.warnings.push(format!(
                "MongoDB instance {} disabled: {err}",
                instance.name
            )),
        }
    }
}

/// Wire Neo4j executors into the runtime.
#[cfg(feature = "neo4j")]
pub(crate) async fn register_neo4j(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        instance_config,
        runtime,
        report,
        ..
    } = ctx;

    for instance in instance_config
        .active()
        .filter(|instance| instance_matches_backend(instance, crate::backend::BackendKind::Neo4j))
    {
        if runtime.neo4j_instances.contains_key(&instance.name) {
            continue;
        }
        if let Some(executor) = neo4j_executor_from_instance(instance) {
            report.neo4j_configured = true;
            if runtime.neo4j.is_none() {
                runtime.neo4j = Some(executor.clone());
            }
            runtime.connections.register_neo4j(
                &instance.name,
                instance.role.as_str(),
                executor.clone(),
                instance_labels(instance),
            );
            // B.10b: register the Neo4j canonical store for the primary instance.
            // Fail-closed on ensure_system_tables (constraints/indexes created via
            // idempotent Cypher).
            #[cfg(feature = "neo4j")]
            if instance.name == "primary" {
                use crate::runtime::canonical_store::CanonicalStore;
                use crate::runtime::canonical_store::SystemStores;
                use crate::runtime::canonical_store::neo4j::Neo4jCanonicalStore;
                let store = Neo4jCanonicalStore::new(executor.clone(), "primary");
                match if runtime.inspect_only {
                    Ok(())
                } else {
                    CanonicalStore::ensure_system_tables(&store).await
                } {
                    Ok(()) => {
                        let store: std::sync::Arc<dyn SystemStores> = std::sync::Arc::new(store);
                        runtime.register_full_canonical_store(store);
                        tracing::info!("Neo4j canonical store registered (B.10b)");
                    }
                    Err(err) => report.warnings.push(format!(
                        "Neo4j canonical store not registered \
                         (ensure_system_tables failed): {err}"
                    )),
                }
            }
            runtime
                .neo4j_instances
                .insert(instance.name.clone(), executor);
        }
    }
}

/// Wire ClickHouse executors into the runtime.
#[cfg(feature = "clickhouse")]
pub(crate) async fn register_clickhouse(ctx: &mut RegisterCtx<'_>) {
    let RegisterCtx {
        instance_config,
        runtime,
        report,
        ..
    } = ctx;

    for instance in instance_config.active().filter(|instance| {
        instance_matches_backend(instance, crate::backend::BackendKind::Clickhouse)
    }) {
        if runtime.clickhouse_instances.contains_key(&instance.name) {
            continue;
        }
        if let Some(executor) = clickhouse_executor_from_instance(instance) {
            report.clickhouse_configured = true;
            if runtime.clickhouse.is_none() {
                runtime.clickhouse = Some(executor.clone());
            }
            runtime.connections.register_clickhouse(
                &instance.name,
                instance.role.as_str(),
                executor.clone(),
                instance_labels(instance),
            );
            // B.10c: register the ClickHouse canonical store for the primary
            // instance. Fail-closed on ensure_system_tables (MergeTree +
            // ReplacingMergeTree tables created via idempotent DDL). The store's
            // sequence/lease CAS is single-writer only, so production promotion
            // requires the same explicit opt-in used for Projection-role stores.
            #[cfg(feature = "clickhouse")]
            if instance.name == "primary" {
                if let Err(err) = ensure_full_canonical_store_registration_allowed(
                    crate::backend::BackendKind::Clickhouse,
                ) {
                    report
                        .warnings
                        .push(format!("{err}; ClickHouse executor remains available"));
                } else {
                    use crate::runtime::canonical_store::CanonicalStore;
                    use crate::runtime::canonical_store::SystemStores;
                    use crate::runtime::canonical_store::clickhouse::ClickHouseCanonicalStore;
                    let db = executor.database().to_string();
                    let store = ClickHouseCanonicalStore::new(executor.clone(), "primary", db);
                    match if runtime.inspect_only {
                        Ok(())
                    } else {
                        CanonicalStore::ensure_system_tables(&store).await
                    } {
                        Ok(()) => {
                            let store: std::sync::Arc<dyn SystemStores> =
                                std::sync::Arc::new(store);
                            runtime.register_full_canonical_store(store);
                            tracing::info!("ClickHouse canonical store registered (B.10c opt-in)");
                        }
                        Err(err) => report.warnings.push(format!(
                            "ClickHouse canonical store not registered \
                             (ensure_system_tables failed): {err}"
                        )),
                    }
                }
            }
            runtime
                .clickhouse_instances
                .insert(instance.name.clone(), executor);
        }
    }
}

fn instance_matches_backend(instance: &BackendInstance, kind: crate::backend::BackendKind) -> bool {
    instance
        .canonical_backend()
        .map(|candidate| candidate == kind)
        .unwrap_or(false)
}

fn instance_labels(instance: &BackendInstance) -> HashMap<String, String> {
    instance
        .labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn vector_route_key(project_id: &str, collection: &str) -> String {
    format!("{}:{}", project_id.trim(), collection.trim())
}

fn reject_vector_plan_errors(
    errors: &[String],
    routed_ad_hoc_collection: bool,
) -> Result<(), tonic::Status> {
    if !routed_ad_hoc_collection {
        return reject_plan(errors);
    }
    let remaining = errors
        .iter()
        .filter(|error| !error.starts_with("unknown vector collection "))
        .cloned()
        .collect::<Vec<_>>();
    reject_plan(&remaining)
}

/// One node of the neutral (qdrant-style) vector filter, parsed once and then
/// rendered per backend. The neutral grammar is
/// `{"must":[…], "should":[…], "must_not":[…]}` whose conditions are either a
/// field condition (`{"key":…, "match":{"value"|"any"|"except":…}}` or
/// `{"key":…, "range":{"gt"|"gte"|"lt"|"lte":…}}`) or a NESTED filter object.
///
/// The tenant/project scope is AND'd around the caller filter as sibling `must`
/// conditions (see [`scoped_generic_vector_filter`]), so every translator MUST
/// either express a clause faithfully or refuse the whole filter: silently
/// dropping a clause widens the query, and a merged key map lets a caller clause
/// replace the tenant clause. Anything the grammar or a backend cannot express is
/// an `InvalidArgument`, never a dropped clause.
#[derive(Debug, Clone, PartialEq)]
enum VectorFilterNode {
    Eq {
        key: String,
        value: JsonValue,
    },
    In {
        key: String,
        values: Vec<JsonValue>,
    },
    Range {
        key: String,
        bounds: Vec<(&'static str, JsonValue)>,
    },
    And(Vec<VectorFilterNode>),
    Or(Vec<VectorFilterNode>),
    Not(Box<VectorFilterNode>),
}

fn vector_filter_invalid(message: impl Into<String>) -> tonic::Status {
    setup_data_invalid_field(
        "filter",
        "must be a must/should/must_not filter of match.value/any/except or range \
         conditions the target vector backend can express",
        message,
    )
}

fn vector_filter_scalar(value: &JsonValue, context: &str) -> Result<JsonValue, tonic::Status> {
    match value {
        JsonValue::String(_) | JsonValue::Number(_) | JsonValue::Bool(_) => Ok(value.clone()),
        other => Err(vector_filter_invalid(format!(
            "{context} must be a string, number or boolean, got {other}"
        ))),
    }
}

fn vector_filter_scalar_list(
    value: &JsonValue,
    context: &str,
) -> Result<Vec<JsonValue>, tonic::Status> {
    let items = value
        .as_array()
        .ok_or_else(|| vector_filter_invalid(format!("{context} must be an array")))?;
    if items.is_empty() {
        return Err(vector_filter_invalid(format!(
            "{context} must not be empty"
        )));
    }
    items
        .iter()
        .map(|item| vector_filter_scalar(item, context))
        .collect()
}

/// Parse the neutral filter JSON. `null` / `{}` is the empty conjunction.
fn parse_vector_filter(value: &JsonValue) -> Result<VectorFilterNode, tonic::Status> {
    match value {
        JsonValue::Null => Ok(VectorFilterNode::And(Vec::new())),
        JsonValue::Object(object) if object.contains_key("key") => {
            parse_vector_filter_condition(object)
        }
        JsonValue::Object(object) => {
            let mut parts: Vec<VectorFilterNode> = Vec::new();
            for (group, conditions) in object {
                let conditions = match conditions {
                    JsonValue::Array(items) => items.clone(),
                    JsonValue::Object(_) => vec![conditions.clone()],
                    other => {
                        return Err(vector_filter_invalid(format!(
                            "filter group {group:?} must be an array of conditions, got {other}"
                        )));
                    }
                };
                match group.as_str() {
                    "must" => {
                        for condition in &conditions {
                            push_and_flattened(&mut parts, parse_vector_filter(condition)?);
                        }
                    }
                    "should" => {
                        let mut alternatives = Vec::new();
                        for condition in &conditions {
                            alternatives.push(parse_vector_filter(condition)?);
                        }
                        match alternatives.len() {
                            0 => {}
                            1 => push_and_flattened(&mut parts, alternatives.remove(0)),
                            _ => parts.push(VectorFilterNode::Or(alternatives)),
                        }
                    }
                    "must_not" => {
                        for condition in &conditions {
                            parts.push(VectorFilterNode::Not(Box::new(parse_vector_filter(
                                condition,
                            )?)));
                        }
                    }
                    other => {
                        return Err(vector_filter_invalid(format!(
                            "unsupported filter group {other:?} (expected must/should/must_not)"
                        )));
                    }
                }
            }
            Ok(VectorFilterNode::And(parts))
        }
        other => Err(vector_filter_invalid(format!(
            "a filter must be a JSON object, got {other}"
        ))),
    }
}

/// AND `node` into `parts`, splicing a nested conjunction in place (sound: AND is
/// associative) so the common `{must:[{must:[…]}, tenant]}` shape stays flat.
fn push_and_flattened(parts: &mut Vec<VectorFilterNode>, node: VectorFilterNode) {
    match node {
        VectorFilterNode::And(children) => parts.extend(children),
        other => parts.push(other),
    }
}

fn parse_vector_filter_condition(
    object: &serde_json::Map<String, JsonValue>,
) -> Result<VectorFilterNode, tonic::Status> {
    let key = object
        .get("key")
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| vector_filter_invalid("condition `key` must be a non-empty string"))?
        .to_string();
    for field in object.keys() {
        if !matches!(field.as_str(), "key" | "match" | "range") {
            return Err(vector_filter_invalid(format!(
                "unsupported condition field {field:?} on key {key:?} (expected match or range)"
            )));
        }
    }
    match (object.get("match"), object.get("range")) {
        (Some(matcher), None) => {
            let matcher = matcher.as_object().ok_or_else(|| {
                vector_filter_invalid(format!("match on {key:?} must be an object"))
            })?;
            let (Some((kind, operand)), 1) = (matcher.iter().next(), matcher.len()) else {
                return Err(vector_filter_invalid(format!(
                    "match on {key:?} must carry exactly one of value/any/except"
                )));
            };
            match kind.as_str() {
                "value" => Ok(VectorFilterNode::Eq {
                    value: vector_filter_scalar(operand, &format!("match.value on {key:?}"))?,
                    key,
                }),
                "any" => Ok(VectorFilterNode::In {
                    values: vector_filter_scalar_list(operand, &format!("match.any on {key:?}"))?,
                    key,
                }),
                "except" => Ok(VectorFilterNode::Not(Box::new(VectorFilterNode::In {
                    values: vector_filter_scalar_list(
                        operand,
                        &format!("match.except on {key:?}"),
                    )?,
                    key,
                }))),
                other => Err(vector_filter_invalid(format!(
                    "unsupported match kind {other:?} on {key:?} (expected value/any/except)"
                ))),
            }
        }
        (None, Some(range)) => {
            let range = range.as_object().ok_or_else(|| {
                vector_filter_invalid(format!("range on {key:?} must be an object"))
            })?;
            let mut bounds = Vec::new();
            for (op, bound) in range {
                let op: &'static str = match op.as_str() {
                    "gt" => "gt",
                    "gte" => "gte",
                    "lt" => "lt",
                    "lte" => "lte",
                    other => {
                        return Err(vector_filter_invalid(format!(
                            "unsupported range operator {other:?} on {key:?}"
                        )));
                    }
                };
                if !bound.is_number() {
                    return Err(vector_filter_invalid(format!(
                        "range.{op} on {key:?} must be a number"
                    )));
                }
                bounds.push((op, bound.clone()));
            }
            if bounds.is_empty() {
                return Err(vector_filter_invalid(format!(
                    "range on {key:?} has no bounds"
                )));
            }
            Ok(VectorFilterNode::Range { key, bounds })
        }
        _ => Err(vector_filter_invalid(format!(
            "condition on {key:?} must carry exactly one of match or range"
        ))),
    }
}

fn parse_vector_filter_struct(
    filter: Option<&prost_types::Struct>,
) -> Result<VectorFilterNode, tonic::Status> {
    match filter {
        Some(filter) => parse_vector_filter(&struct_to_json(filter)),
        None => Ok(VectorFilterNode::And(Vec::new())),
    }
}

/// Translate the neutral filter into Elasticsearch `bool.filter` clauses over the
/// stored `payload.<key>` field. String equality targets the `.keyword`
/// sub-field (exact match under the default dynamic mapping — a bare `term` on an
/// analysed `text` field would tokenise a UUID and mis-match); numbers/booleans
/// target the bare field. `should` becomes `bool.should` with
/// `minimum_should_match: 1`, `must_not` becomes `bool.must_not`, and nested
/// filters nest as `bool` queries. Docs are tenant-stamped at write time by
/// [`stamp_generic_vector_point_payloads`], so `payload._tenant_id` exists to
/// match against.
fn es_payload_filter_terms(
    filter: Option<&prost_types::Struct>,
) -> Result<Vec<JsonValue>, tonic::Status> {
    match parse_vector_filter_struct(filter)? {
        VectorFilterNode::And(children) => children.iter().map(es_filter_clause).collect(),
        other => Ok(vec![es_filter_clause(&other)?]),
    }
}

fn es_payload_field(key: &str, values: &[JsonValue]) -> Result<String, tonic::Status> {
    let strings = values.iter().filter(|value| value.is_string()).count();
    if strings == values.len() {
        Ok(format!("payload.{key}.keyword"))
    } else if strings == 0 {
        Ok(format!("payload.{key}"))
    } else {
        Err(vector_filter_invalid(format!(
            "match on {key:?} mixes string and non-string values"
        )))
    }
}

fn es_filter_clause(node: &VectorFilterNode) -> Result<JsonValue, tonic::Status> {
    Ok(match node {
        VectorFilterNode::Eq { key, value } => {
            let mut term = serde_json::Map::new();
            term.insert(
                es_payload_field(key, std::slice::from_ref(value))?,
                value.clone(),
            );
            serde_json::json!({ "term": JsonValue::Object(term) })
        }
        VectorFilterNode::In { key, values } => {
            let mut terms = serde_json::Map::new();
            terms.insert(
                es_payload_field(key, values)?,
                JsonValue::Array(values.clone()),
            );
            serde_json::json!({ "terms": JsonValue::Object(terms) })
        }
        VectorFilterNode::Range { key, bounds } => {
            let mut ops = serde_json::Map::new();
            for (op, bound) in bounds {
                ops.insert((*op).to_string(), bound.clone());
            }
            let mut range = serde_json::Map::new();
            range.insert(format!("payload.{key}"), JsonValue::Object(ops));
            serde_json::json!({ "range": JsonValue::Object(range) })
        }
        VectorFilterNode::And(children) => serde_json::json!({
            "bool": {
                "filter": children.iter().map(es_filter_clause).collect::<Result<Vec<_>, _>>()?
            }
        }),
        VectorFilterNode::Or(children) => serde_json::json!({
            "bool": {
                "should": children.iter().map(es_filter_clause).collect::<Result<Vec<_>, _>>()?,
                "minimum_should_match": 1
            }
        }),
        VectorFilterNode::Not(child) => serde_json::json!({
            "bool": { "must_not": [es_filter_clause(child)?] }
        }),
    })
}

/// Build a Weaviate GraphQL `where:` argument (with a trailing comma so it slots
/// before `limit:`). Weaviate stores the stamped payload as top-level properties,
/// so the path is the bare key. `should` → `Or`, nested filters → nested
/// `And`/`Or`, `must_not` is pushed down by De Morgan onto `NotEqual`. A range
/// under `must_not` has no faithful Weaviate form and is refused. An empty filter
/// → empty string (no `where`).
fn weaviate_where_arg(filter: Option<&prost_types::Struct>) -> Result<String, tonic::Status> {
    match parse_vector_filter_struct(filter)? {
        VectorFilterNode::And(children) if children.is_empty() => Ok(String::new()),
        node => Ok(format!("where: {}, ", weaviate_operand(&node, false)?)),
    }
}

/// GraphQL string literal. JSON string escaping is valid GraphQL string escaping
/// (Rust `Debug` escaping is not: it emits `\u{…}`).
fn graphql_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

fn weaviate_value_field(value: &JsonValue) -> Result<String, tonic::Status> {
    Ok(match value {
        JsonValue::String(text) => format!("valueText: {}", graphql_string(text)),
        JsonValue::Bool(flag) => format!("valueBoolean: {flag}"),
        JsonValue::Number(number) if number.is_i64() || number.is_u64() => {
            format!("valueInt: {number}")
        }
        JsonValue::Number(number) => format!("valueNumber: {number}"),
        other => {
            return Err(vector_filter_invalid(format!(
                "weaviate cannot match the value {other}"
            )));
        }
    })
}

fn weaviate_group(operator: &str, operands: Vec<String>) -> Result<String, tonic::Status> {
    match operands.len() {
        0 => Err(vector_filter_invalid(
            "weaviate cannot express an empty filter group",
        )),
        1 => Ok(operands.into_iter().next().unwrap_or_default()),
        _ => Ok(format!(
            "{{ operator: {operator}, operands: [{}] }}",
            operands.join(", ")
        )),
    }
}

fn weaviate_compare(key: &str, operator: &str, value: &JsonValue) -> Result<String, tonic::Status> {
    Ok(format!(
        "{{ path: [{}], operator: {operator}, {} }}",
        graphql_string(key),
        weaviate_value_field(value)?
    ))
}

fn weaviate_operand(node: &VectorFilterNode, negated: bool) -> Result<String, tonic::Status> {
    match (node, negated) {
        (VectorFilterNode::Eq { key, value }, false) => weaviate_compare(key, "Equal", value),
        (VectorFilterNode::Eq { key, value }, true) => weaviate_compare(key, "NotEqual", value),
        (VectorFilterNode::In { key, values }, false) => weaviate_group(
            "Or",
            values
                .iter()
                .map(|value| weaviate_compare(key, "Equal", value))
                .collect::<Result<_, _>>()?,
        ),
        (VectorFilterNode::In { key, values }, true) => weaviate_group(
            "And",
            values
                .iter()
                .map(|value| weaviate_compare(key, "NotEqual", value))
                .collect::<Result<_, _>>()?,
        ),
        (VectorFilterNode::Range { key, bounds }, false) => weaviate_group(
            "And",
            bounds
                .iter()
                .map(|(op, bound)| {
                    let operator = match *op {
                        "gt" => "GreaterThan",
                        "gte" => "GreaterThanEqual",
                        "lt" => "LessThan",
                        _ => "LessThanEqual",
                    };
                    weaviate_compare(key, operator, bound)
                })
                .collect::<Result<_, _>>()?,
        ),
        (VectorFilterNode::Range { key, .. }, true) => Err(vector_filter_invalid(format!(
            "weaviate cannot express a negated range on {key:?}"
        ))),
        (VectorFilterNode::And(children), negated) => weaviate_group(
            if negated { "Or" } else { "And" },
            children
                .iter()
                .map(|child| weaviate_operand(child, negated))
                .collect::<Result<_, _>>()?,
        ),
        (VectorFilterNode::Or(children), negated) => weaviate_group(
            if negated { "And" } else { "Or" },
            children
                .iter()
                .map(|child| weaviate_operand(child, negated))
                .collect::<Result<_, _>>()?,
        ),
        (VectorFilterNode::Not(child), negated) => weaviate_operand(child, !negated),
    }
}

/// Build a Pinecone metadata `filter` from the neutral filter. Conjunctions are
/// ALWAYS emitted as an explicit `$and` list (never a merged key map), so a
/// caller clause on the same key can never replace the tenant `$eq`. `should` →
/// `$or`, `must_not` is pushed down by De Morgan onto `$ne`/`$nin`; a negated
/// range has no Pinecone form and is refused. An empty filter → `null` (the
/// caller omits the field).
fn pinecone_metadata_filter(
    filter: Option<&prost_types::Struct>,
) -> Result<JsonValue, tonic::Status> {
    match parse_vector_filter_struct(filter)? {
        VectorFilterNode::And(children) if children.is_empty() => Ok(JsonValue::Null),
        node => pinecone_filter_node(&node, false),
    }
}

fn pinecone_group(operator: &str, operands: Vec<JsonValue>) -> Result<JsonValue, tonic::Status> {
    match operands.len() {
        0 => Err(vector_filter_invalid(
            "pinecone cannot express an empty filter group",
        )),
        1 => Ok(operands.into_iter().next().unwrap_or(JsonValue::Null)),
        _ => {
            let mut group = serde_json::Map::new();
            group.insert(operator.to_string(), JsonValue::Array(operands));
            Ok(JsonValue::Object(group))
        }
    }
}

fn pinecone_field(key: &str, operator: &str, operand: JsonValue) -> JsonValue {
    let mut op = serde_json::Map::new();
    op.insert(operator.to_string(), operand);
    let mut field = serde_json::Map::new();
    field.insert(key.to_string(), JsonValue::Object(op));
    JsonValue::Object(field)
}

fn pinecone_filter_node(
    node: &VectorFilterNode,
    negated: bool,
) -> Result<JsonValue, tonic::Status> {
    match (node, negated) {
        (VectorFilterNode::Eq { key, value }, false) => {
            Ok(pinecone_field(key, "$eq", value.clone()))
        }
        (VectorFilterNode::Eq { key, value }, true) => {
            Ok(pinecone_field(key, "$ne", value.clone()))
        }
        (VectorFilterNode::In { key, values }, false) => {
            Ok(pinecone_field(key, "$in", JsonValue::Array(values.clone())))
        }
        (VectorFilterNode::In { key, values }, true) => Ok(pinecone_field(
            key,
            "$nin",
            JsonValue::Array(values.clone()),
        )),
        (VectorFilterNode::Range { key, bounds }, false) => {
            let mut ops = serde_json::Map::new();
            for (op, bound) in bounds {
                ops.insert(format!("${op}"), bound.clone());
            }
            let mut field = serde_json::Map::new();
            field.insert(key.clone(), JsonValue::Object(ops));
            Ok(JsonValue::Object(field))
        }
        (VectorFilterNode::Range { key, .. }, true) => Err(vector_filter_invalid(format!(
            "pinecone cannot express a negated range on {key:?}"
        ))),
        (VectorFilterNode::And(children), negated) => pinecone_group(
            if negated { "$or" } else { "$and" },
            children
                .iter()
                .map(|child| pinecone_filter_node(child, negated))
                .collect::<Result<_, _>>()?,
        ),
        (VectorFilterNode::Or(children), negated) => pinecone_group(
            if negated { "$and" } else { "$or" },
            children
                .iter()
                .map(|child| pinecone_filter_node(child, negated))
                .collect::<Result<_, _>>()?,
        ),
        (VectorFilterNode::Not(child), negated) => pinecone_filter_node(child, !negated),
    }
}

#[cfg(test)]
mod vector_filter_translation_tests {
    use super::{es_payload_filter_terms, pinecone_metadata_filter, weaviate_where_arg};
    use serde_json::json;

    fn as_struct(value: serde_json::Value) -> Option<prost_types::Struct> {
        crate::runtime::executor_utils::json_to_struct(&value)
    }

    /// The runtime-scoped shape: caller filter nested FIRST, tenant/project after.
    fn scoped(caller: serde_json::Value) -> Option<prost_types::Struct> {
        as_struct(json!({
            "must": [
                caller,
                { "key": "_tenant_id", "match": { "value": "acme" } },
                { "key": "_project_id", "match": { "value": "p1" } }
            ]
        }))
    }

    #[test]
    fn es_nested_should_stays_anded_with_the_tenant() {
        // A caller `should` (previously ignored by the flat translators, so the
        // query ran with only the tenant term) must become a bool.should that is
        // a SIBLING conjunct of the tenant term.
        let clauses = es_payload_filter_terms(
            scoped(json!({
                "should": [
                    { "key": "kind", "match": { "value": "a" } },
                    { "key": "kind", "match": { "value": "b" } }
                ]
            }))
            .as_ref(),
        )
        .expect("es translates nested should");
        assert!(clauses.contains(&json!({ "term": { "payload._tenant_id.keyword": "acme" } })));
        assert!(clauses.contains(&json!({ "term": { "payload._project_id.keyword": "p1" } })));
        assert!(clauses.contains(&json!({
            "bool": {
                "should": [
                    { "term": { "payload.kind.keyword": "a" } },
                    { "term": { "payload.kind.keyword": "b" } }
                ],
                "minimum_should_match": 1
            }
        })));
    }

    #[test]
    fn es_must_not_and_range_and_numbers_translate() {
        let clauses = es_payload_filter_terms(
            scoped(json!({
                "must": [ { "key": "year", "range": { "gte": 2020, "lt": 2030 } } ],
                "must_not": [ { "key": "rank", "match": { "value": 3 } } ]
            }))
            .as_ref(),
        )
        .expect("es translates range/must_not");
        assert!(
            clauses.contains(&json!({ "range": { "payload.year": { "gte": 2020, "lt": 2030 } } }))
        );
        assert!(clauses.contains(&json!({
            "bool": { "must_not": [ { "term": { "payload.rank": 3 } } ] }
        })));
    }

    #[test]
    fn unsupported_clauses_are_refused_not_dropped() {
        for caller in [
            json!({ "must": [ { "key": "body", "match": { "text": "hello" } } ] }),
            json!({ "must": [ { "is_empty": { "key": "body" } } ] }),
            json!({ "must": [ { "has_id": ["a"] } ] }),
            json!({ "min_should": { "conditions": [], "min_count": 1 } }),
            json!({ "must": [ { "key": "k", "match": { "any": [] } } ] }),
        ] {
            let filter = scoped(caller.clone());
            let es = es_payload_filter_terms(filter.as_ref()).expect_err("es must refuse");
            assert_eq!(es.code(), tonic::Code::InvalidArgument, "{caller}");
            let weaviate = weaviate_where_arg(filter.as_ref()).expect_err("weaviate must refuse");
            assert_eq!(weaviate.code(), tonic::Code::InvalidArgument, "{caller}");
            let pinecone =
                pinecone_metadata_filter(filter.as_ref()).expect_err("pinecone must refuse");
            assert_eq!(pinecone.code(), tonic::Code::InvalidArgument, "{caller}");
        }
    }

    #[test]
    fn pinecone_any_on_the_tenant_key_cannot_replace_the_tenant_eq() {
        // Even if a reserved-key clause slipped past plan validation, the
        // translator keeps both clauses as separate `$and` operands; the former
        // merged map let `$in` overwrite the tenant `$eq` under the same key.
        let filter = pinecone_metadata_filter(
            scoped(json!({
                "must": [ { "key": "_tenant_id", "match": { "any": ["acme", "other"] } } ]
            }))
            .as_ref(),
        )
        .expect("pinecone translates");
        let operands = filter["$and"].as_array().expect("$and list");
        assert!(operands.contains(&json!({ "_tenant_id": { "$eq": "acme" } })));
        assert!(operands.contains(&json!({ "_tenant_id": { "$in": ["acme", "other"] } })));
    }

    #[test]
    fn pinecone_should_and_must_not_translate() {
        let filter = pinecone_metadata_filter(
            scoped(json!({
                "should": [
                    { "key": "kind", "match": { "value": "a" } },
                    { "key": "rank", "range": { "gt": 1 } }
                ],
                "must_not": [ { "key": "kind", "match": { "any": ["x", "y"] } } ]
            }))
            .as_ref(),
        )
        .expect("pinecone translates");
        let operands = filter["$and"].as_array().expect("$and list");
        assert!(operands.contains(&json!({
            "$or": [ { "kind": { "$eq": "a" } }, { "rank": { "$gt": 1 } } ]
        })));
        assert!(operands.contains(&json!({ "kind": { "$nin": ["x", "y"] } })));
        assert!(operands.contains(&json!({ "_tenant_id": { "$eq": "acme" } })));
    }

    #[test]
    fn weaviate_should_and_must_not_translate_under_the_tenant_and() {
        let arg = weaviate_where_arg(
            scoped(json!({
                "should": [
                    { "key": "kind", "match": { "value": "a" } },
                    { "key": "rank", "match": { "value": 2 } }
                ],
                "must_not": [ { "key": "kind", "match": { "value": "x" } } ]
            }))
            .as_ref(),
        )
        .expect("weaviate translates");
        assert!(
            arg.starts_with("where: { operator: And, operands: ["),
            "{arg}"
        );
        assert!(arg.contains("operator: Or"), "{arg}");
        assert!(arg.contains("valueInt: 2"), "{arg}");
        assert!(
            arg.contains(r#"{ path: ["kind"], operator: NotEqual, valueText: "x" }"#),
            "{arg}"
        );
        assert!(
            arg.contains(r#"{ path: ["_tenant_id"], operator: Equal, valueText: "acme" }"#),
            "{arg}"
        );
    }

    #[test]
    fn weaviate_negated_range_is_refused() {
        let err = weaviate_where_arg(
            scoped(json!({ "must_not": [ { "key": "rank", "range": { "gt": 1 } } ] })).as_ref(),
        )
        .expect_err("negated range has no weaviate form");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn empty_filter_emits_no_clauses() {
        assert!(es_payload_filter_terms(None).expect("es").is_empty());
        assert_eq!(weaviate_where_arg(None).expect("weaviate"), "");
        assert!(pinecone_metadata_filter(None).expect("pinecone").is_null());
    }
}

#[cfg(test)]
mod weaviate_vector_wire_tests {
    use super::{
        parse_vector_search_response, vector_search_dispatch_spec_scoped,
        vector_upsert_dispatch_spec, vector_weaviate_object_id, weaviate_batch_errors,
        weaviate_selectable_properties, weaviate_word_tokenized_scope_properties,
    };
    use crate::proto::{VectorPointMutation, VectorSearchRequest};
    use serde_json::json;

    #[test]
    fn weaviate_upsert_uses_a_deterministic_id_and_stamps_the_caller_id() {
        let point = VectorPointMutation {
            id: "acme:row-1".to_string(),
            vector: vec![0.1, 0.2],
            payload: crate::runtime::executor_utils::json_to_struct(&json!({ "kind": "doc" })),
            vector_name: String::new(),
        };
        let first: serde_json::Value = serde_json::from_str(
            &vector_upsert_dispatch_spec("weaviate", "docs", &point).expect("spec"),
        )
        .expect("json");
        let again: serde_json::Value = serde_json::from_str(
            &vector_upsert_dispatch_spec("weaviate", "docs", &point).expect("spec"),
        )
        .expect("json");
        assert_eq!(first["path"], "/v1/batch/objects");
        let object = &first["body"]["objects"][0];
        // Same caller id → same object id, so a re-upsert replaces, not duplicates.
        assert_eq!(object["id"], again["body"]["objects"][0]["id"]);
        assert!(uuid::Uuid::parse_str(object["id"].as_str().expect("id")).is_ok());
        assert_eq!(object["properties"]["_point_id"], "acme:row-1");
        assert_eq!(object["properties"]["kind"], "doc");
        // A UUID caller id is used verbatim.
        let raw = "6a1f0c58-8a7e-4a43-9c55-9b3c1f6f3f10";
        assert_eq!(vector_weaviate_object_id(raw), raw);
        assert_ne!(
            vector_weaviate_object_id("a"),
            vector_weaviate_object_id("b")
        );
    }

    #[test]
    fn weaviate_word_tokenized_scope_properties_are_detected() {
        // EnsureResource classes declare the scope keys `field`: nothing flagged.
        let ensured = json!({
            "properties": [
                { "name": "_tenant_id", "dataType": ["text"], "tokenization": "field" },
                { "name": "_project_id", "dataType": ["text"], "tokenization": "field" },
                { "name": "_source", "dataType": ["text"], "tokenization": "field" },
                { "name": "_parent_pk", "dataType": ["text"], "tokenization": "field" },
                { "name": "_chunk_text", "dataType": ["text"] }
            ]
        });
        assert!(weaviate_word_tokenized_scope_properties(&ensured).is_empty());
        // An auto-created class: explicit `word` and the implicit default both flag;
        // a non-scope or non-text property never does.
        let auto = json!({
            "properties": [
                { "name": "_tenant_id", "dataType": ["text"], "tokenization": "word" },
                { "name": "_project_id", "dataType": ["text"] },
                { "name": "_source", "dataType": ["text"], "tokenization": "field" },
                { "name": "_parent_pk", "dataType": ["int"] },
                { "name": "title", "dataType": ["text"], "tokenization": "word" }
            ]
        });
        assert_eq!(
            weaviate_word_tokenized_scope_properties(&auto),
            vec!["_tenant_id", "_project_id"]
        );
        assert!(weaviate_word_tokenized_scope_properties(&json!(null)).is_empty());
    }

    #[test]
    fn weaviate_batch_object_errors_are_surfaced() {
        let raw = json!([{ "result": { "errors": { "error": [ { "message": "bad vector" } ] } } }])
            .to_string();
        assert_eq!(weaviate_batch_errors(&raw).as_deref(), Some("bad vector"));
        assert!(weaviate_batch_errors(&json!([{ "result": {} }]).to_string()).is_none());
    }

    #[test]
    fn weaviate_search_selects_declared_scalar_properties() {
        let schema = json!({
            "properties": [
                { "name": "_tenant_id", "dataType": ["text"] },
                { "name": "_chunk_seq", "dataType": ["int"] },
                { "name": "_point_id", "dataType": ["text"] },
                { "name": "location", "dataType": ["geoCoordinates"] },
                { "name": "author", "dataType": ["Person"] },
                { "name": "bad-name", "dataType": ["text"] }
            ]
        });
        let properties = weaviate_selectable_properties(&schema);
        assert_eq!(properties, vec!["_tenant_id", "_chunk_seq", "_point_id"]);
        let request = VectorSearchRequest {
            context: None,
            collection: "docs".to_string(),
            vector: vec![0.1],
            filter: None,
            limit: 3,
            score_threshold: 0.0,
            with_payload: true,
            with_vector: false,
            vector_name: String::new(),
            quantization_rescore: false,
        };
        let spec: serde_json::Value = serde_json::from_str(
            &vector_search_dispatch_spec_scoped("weaviate", &request, Some(&properties), "")
                .expect("spec"),
        )
        .expect("json");
        let query = spec["body"]["query"].as_str().expect("query");
        assert!(
            query.contains("{ _tenant_id _chunk_seq _point_id _additional {"),
            "{query}"
        );
    }

    #[test]
    fn weaviate_hit_id_is_the_caller_point_id() {
        let raw = json!({
            "data": { "Get": { "Udbdocs": [{
                "_point_id": "acme:row-1",
                "_tenant_id": "acme",
                "_chunk_text": null,
                "_additional": { "id": "6a1f0c58-8a7e-4a43-9c55-9b3c1f6f3f10", "distance": 0.1 }
            }] } }
        })
        .to_string();
        let set = parse_vector_search_response("weaviate", &raw, true).expect("parses");
        assert_eq!(set.points[0].id, "acme:row-1");
        let payload = crate::runtime::executor_utils::struct_to_json(
            set.points[0].payload.as_ref().expect("payload"),
        );
        assert!(payload.get("_point_id").is_none(), "{payload}");
        assert!(
            payload.get("_chunk_text").is_none(),
            "unset property omitted: {payload}"
        );
        assert_eq!(payload["_tenant_id"], "acme");
    }
}

#[cfg(test)]
mod pinecone_vector_wire_tests {
    use super::{
        parse_vector_search_response_for_collection, pinecone_namespace,
        vector_search_dispatch_spec_scoped, vector_upsert_dispatch_spec_scoped,
    };
    use crate::proto::{VectorPointMutation, VectorSearchRequest};
    use serde_json::json;

    #[test]
    fn pinecone_upsert_namespaces_by_project_and_stamps_the_collection() {
        let point = VectorPointMutation {
            id: "row-1".to_string(),
            vector: vec![0.1],
            payload: crate::runtime::executor_utils::json_to_struct(&json!({ "k": "v" })),
            vector_name: String::new(),
        };
        let spec: serde_json::Value = serde_json::from_str(
            &vector_upsert_dispatch_spec_scoped("pinecone", "docs", &point, "p1").expect("spec"),
        )
        .expect("json");
        assert_eq!(spec["body"]["namespace"], "p1");
        let vector = &spec["body"]["vectors"][0];
        assert_eq!(vector["id"], "docs::row-1");
        assert_eq!(vector["metadata"]["_collection"], "docs");
        assert_eq!(vector["metadata"]["k"], "v");
    }

    #[test]
    fn pinecone_query_is_namespaced_and_collection_filtered() {
        let request = VectorSearchRequest {
            context: None,
            collection: "docs".to_string(),
            vector: vec![0.1],
            filter: None,
            limit: 3,
            score_threshold: 0.0,
            with_payload: true,
            with_vector: false,
            vector_name: String::new(),
            quantization_rescore: false,
        };
        let spec: serde_json::Value = serde_json::from_str(
            &vector_search_dispatch_spec_scoped("pinecone", &request, None, "p1").expect("spec"),
        )
        .expect("json");
        assert_eq!(spec["body"]["namespace"], "p1");
        assert_eq!(
            spec["body"]["filter"],
            json!({ "_collection": { "$eq": "docs" } })
        );
    }

    #[test]
    fn pinecone_hits_strip_the_collection_prefix_and_stamp() {
        let raw = json!({
            "matches": [{
                "id": "docs::row-1",
                "score": 0.9,
                "metadata": { "_collection": "docs", "_tenant_id": "acme" }
            }]
        })
        .to_string();
        let set = parse_vector_search_response_for_collection("pinecone", &raw, true, "docs")
            .expect("parses");
        assert_eq!(set.points[0].id, "row-1");
        let payload = crate::runtime::executor_utils::struct_to_json(
            set.points[0].payload.as_ref().expect("payload"),
        );
        assert!(payload.get("_collection").is_none());
        assert_eq!(payload["_tenant_id"], "acme");
    }

    #[test]
    fn blank_project_maps_to_the_default_namespace() {
        assert_eq!(
            pinecone_namespace("  "),
            crate::runtime::catalog::DEFAULT_PROJECT_ID
        );
        assert_eq!(pinecone_namespace(" p1 "), "p1");
    }
}

/// Unscoped wrapper (no Pinecone namespace / Weaviate schema) for the unit tests;
/// the runtime dispatch always calls the `_scoped` builder.
#[cfg(test)]
fn vector_search_dispatch_spec(
    backend: &str,
    request: &VectorSearchRequest,
) -> Result<String, tonic::Status> {
    vector_search_dispatch_spec_scoped(backend, request, None, "")
}

/// Pinecone namespace for a project: the project id, with a blank project mapped
/// to the default project (the same normalisation the Qdrant path applies), so
/// two projects sharing one Pinecone index never see each other's vectors.
pub(crate) fn pinecone_namespace(project_id: &str) -> String {
    let project = project_id.trim();
    if project.is_empty() {
        crate::runtime::catalog::DEFAULT_PROJECT_ID.to_string()
    } else {
        project.to_string()
    }
}

/// Metadata key carrying a Pinecone vector's logical collection. One Pinecone
/// index (the configured DSN host) backs every logical collection, so the
/// collection must be stamped and filtered or a search reads all of them.
pub(crate) const PINECONE_COLLECTION_KEY: &str = "_collection";

/// Pinecone vector id for a point of a logical collection: prefixed by the
/// collection so two collections sharing the index cannot overwrite each other's
/// same-id points. Search strips the prefix back off.
pub(crate) fn pinecone_vector_id(collection: &str, point_id: &str) -> String {
    format!("{collection}::{point_id}")
}

/// C5: the server-stamped scope properties a Weaviate class schema declares
/// with a tokenization other than `field` (an absent tokenization on a text
/// property is Weaviate's default, `word`). Non-empty = an `Equal` scope filter
/// on the class is a token match, not an exact match. Pure.
fn weaviate_word_tokenized_scope_properties(schema: &JsonValue) -> Vec<String> {
    const SCOPE_PROPERTIES: &[&str] = &["_tenant_id", "_project_id", "_source", "_parent_pk"];
    schema
        .get("properties")
        .and_then(JsonValue::as_array)
        .map(|properties| {
            properties
                .iter()
                .filter_map(|property| {
                    let name = property.get("name").and_then(JsonValue::as_str)?;
                    if !SCOPE_PROPERTIES.contains(&name) {
                        return None;
                    }
                    let data_type = property
                        .pointer("/dataType/0")
                        .and_then(JsonValue::as_str)
                        .unwrap_or_default();
                    if !matches!(data_type, "text" | "text[]" | "string" | "string[]") {
                        return None;
                    }
                    let tokenization = property
                        .get("tokenization")
                        .and_then(JsonValue::as_str)
                        .unwrap_or("word");
                    (!tokenization.eq_ignore_ascii_case("field")).then(|| name.to_string())
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The Weaviate class's selectable properties, read from `GET /v1/schema/{class}`.
/// Only scalar data types are returned (object, geo and phone types need a
/// sub-selection, and a cross-reference is not payload). Pure.
fn weaviate_selectable_properties(schema: &JsonValue) -> Vec<String> {
    const SCALAR_TYPES: &[&str] = &[
        "text",
        "text[]",
        "string",
        "string[]",
        "int",
        "int[]",
        "number",
        "number[]",
        "boolean",
        "boolean[]",
        "date",
        "date[]",
        "uuid",
        "uuid[]",
    ];
    let graphql_name = |name: &str| {
        name.chars()
            .next()
            .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
            && name
                .chars()
                .all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
    };
    schema
        .get("properties")
        .and_then(JsonValue::as_array)
        .map(|properties| {
            properties
                .iter()
                .filter(|property| {
                    property
                        .pointer("/dataType/0")
                        .and_then(JsonValue::as_str)
                        .is_some_and(|data_type| SCALAR_TYPES.contains(&data_type))
                })
                .filter_map(|property| property.get("name").and_then(JsonValue::as_str))
                .filter(|name| graphql_name(name))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// [`vector_search_dispatch_spec`] with the Weaviate class's declared properties,
/// so a Weaviate hit carries its whole stored payload (GraphQL has no wildcard;
/// selecting an undeclared property fails the query, hence the schema read;
/// `None` selects only the always-declared isolation keys), and the Pinecone
/// project namespace (an empty `namespace` leaves the field out).
fn vector_search_dispatch_spec_scoped(
    backend: &str,
    request: &VectorSearchRequest,
    weaviate_properties: Option<&[String]>,
    namespace: &str,
) -> Result<String, tonic::Status> {
    let limit = if request.limit > 0 { request.limit } else { 10 };
    let spec = match backend {
        "elasticsearch" => {
            let es_filter = es_payload_filter_terms(request.filter.as_ref())?;
            serde_json::json!({
                "method": "POST",
                "path": format!("/{}/_search", request.collection.to_ascii_lowercase()),
                "body": {
                    "size": limit,
                    "query": {
                        // Wrap the vector similarity in a bool so the tenant-scope
                        // (and any equality) filter is AND'd in server-side. Without
                        // the `filter` clause this arm leaked across tenants.
                        "bool": {
                            "must": [{
                                "script_score": {
                                    "query": { "match_all": {} },
                                    "script": {
                                        "source": "cosineSimilarity(params.query_vector, 'vector') + 1.0",
                                        "params": { "query_vector": request.vector }
                                    }
                                }
                            }],
                            "filter": es_filter
                        }
                    }
                }
            })
        }
        "weaviate" => {
            let class_name = vector_weaviate_class_name(&request.collection);
            // Tenant scope (and any equality term) AND'd into the GraphQL `where`;
            // previously the arm ignored request.filter (cross-tenant leak class).
            let where_arg = weaviate_where_arg(request.filter.as_ref())?;
            // Weaviate GraphQL requires every returned property be named
            // explicitly (no wildcard). With the class schema in hand every
            // declared scalar property is selected, so the hit carries the whole
            // stored payload (provenance, chunk text, `_point_id`, caller fields);
            // without it only the always-declared isolation keys are selected.
            // The parser lifts the properties into the point payload and the
            // caller-facing strip removes the reserved ones again.
            let selection = match weaviate_properties {
                Some(properties) if !properties.is_empty() => properties.join(" "),
                _ => "_tenant_id _project_id".to_string(),
            };
            serde_json::json!({
                "method": "POST",
                "path": "/v1/graphql",
                "body": {
                    "query": format!(
                        "{{ Get {{ {class_name}(nearVector: {{ vector: {:?} }}, {where_arg}limit: {limit}) {{ {selection} _additional {{ id distance certainty }} }} }} }}",
                        request.vector
                    )
                }
            })
        }
        "pinecone" => {
            let mut body = serde_json::Map::new();
            body.insert("vector".to_string(), serde_json::json!(request.vector));
            body.insert("topK".to_string(), serde_json::json!(limit));
            body.insert(
                "includeMetadata".to_string(),
                serde_json::json!(request.with_payload),
            );
            // Tenant scope AND'd into the Pinecone metadata `filter`; previously the
            // arm ignored request.filter (cross-tenant leak class). The logical
            // collection is AND'd in too: every collection shares the one index.
            let mut collection_clause = serde_json::Map::new();
            collection_clause.insert(
                PINECONE_COLLECTION_KEY.to_string(),
                serde_json::json!({ "$eq": request.collection }),
            );
            let collection_clause = JsonValue::Object(collection_clause);
            let metadata_filter = match pinecone_metadata_filter(request.filter.as_ref())? {
                JsonValue::Null => collection_clause,
                scoped => serde_json::json!({ "$and": [collection_clause, scoped] }),
            };
            body.insert("filter".to_string(), metadata_filter);
            if !namespace.is_empty() {
                body.insert(
                    "namespace".to_string(),
                    JsonValue::String(namespace.to_string()),
                );
            }
            serde_json::json!({
                "method": "POST",
                "path": "/query",
                "body": JsonValue::Object(body)
            })
        }
        other => {
            return Err(setup_data_capability_status(
                other,
                "typed_vector_search",
                "typed_vector_search_backend",
                format!("typed vector search is not wired for backend '{other}'"),
            ));
        }
    };
    serde_json::to_string(&spec)
        .map_err(|err| setup_data_internal_status("vector_search_spec_encode", err.to_string()))
}

/// Build a mediated FULL-TEXT-ONLY (lexical, no query vector) search spec for
/// `SEARCH_MODE_TEXT`. Mirrors [`vector_search_dispatch_spec`] but scores by BM25
/// relevance instead of vector similarity. The tenant scope carried in
/// `request.filter` is the SECURITY boundary and is AND'd into the generated query
/// via [`es_payload_filter_terms`] (identical translation to the vector arm), so a
/// caller can never widen past their tenant. Only Elasticsearch is wired: a
/// `multi_match` (`best_fields`) over the stamped `payload.*` text — the same
/// payload the vector upsert stores and stamps `_tenant_id` into — wrapped in
/// `bool.must` with the tenant `filter`. Qdrant text-only needs a payload
/// full-text field index that may be absent, so it (and every other backend)
/// fails closed with a typed capability error rather than returning a silent
/// empty/degraded result. `query_text` is threaded separately because
/// `VectorSearchRequest` carries no text field.
fn text_search_dispatch_spec(
    backend: &str,
    request: &VectorSearchRequest,
    query_text: &str,
) -> Result<String, tonic::Status> {
    let limit = if request.limit > 0 { request.limit } else { 10 };
    let spec = match backend {
        "elasticsearch" => {
            let es_filter = es_payload_filter_terms(request.filter.as_ref())?;
            serde_json::json!({
                "method": "POST",
                "path": format!("/{}/_search", request.collection.to_ascii_lowercase()),
                "body": {
                    "size": limit,
                    "query": {
                        // BM25 lexical relevance wrapped in a bool so the tenant-scope
                        // (and any equality) filter is AND'd in server-side — the same
                        // isolation boundary the vector arm enforces.
                        "bool": {
                            "must": [{
                                "multi_match": {
                                    "query": query_text,
                                    "fields": ["payload.*"],
                                    "type": "best_fields"
                                }
                            }],
                            "filter": es_filter
                        }
                    }
                }
            })
        }
        other => {
            return Err(setup_data_capability_status(
                other,
                "typed_full_text_search",
                "typed_full_text_search_backend",
                format!("typed full-text search is not wired for backend '{other}'"),
            ));
        }
    };
    serde_json::to_string(&spec)
        .map_err(|err| setup_data_internal_status("text_search_spec_encode", err.to_string()))
}

/// The tenant a data-plane mutation event is stamped with: the writer's tenant
/// for a tenant table, the reserved shared marker for a shared (global) table.
fn mutation_event_tenant<'a>(table: &ManifestTable, writer_tenant: &'a str) -> &'a str {
    if crate::broker::is_global_table(table) {
        crate::broker::SHARED_TENANT_MARKER
    } else {
        writer_tenant
    }
}

#[cfg(test)]
mod mutation_event_tenant_tests {
    use super::mutation_event_tenant;
    use crate::generation::ManifestTable;
    use crate::generation::manifest::ManifestTableSecurity;

    #[test]
    fn shared_table_events_carry_the_shared_marker() {
        let shared = ManifestTable {
            table_security: ManifestTableSecurity {
                tenant_isolation_mode: "global".to_string(),
                ..ManifestTableSecurity::default()
            },
            ..ManifestTable::default()
        };
        assert_eq!(
            mutation_event_tenant(&shared, "tenant-a"),
            crate::broker::SHARED_TENANT_MARKER
        );
        // A table that does not declare itself shared keeps the writer's tenant.
        assert_eq!(
            mutation_event_tenant(&ManifestTable::default(), "tenant-a"),
            "tenant-a"
        );
    }
}

/// Return a clone of `request` with `_tenant_id`/`_project_id` stamped onto every
/// point payload, mirroring the Qdrant executor's write-time tenant stamp so the
/// generic HTTP backends (Elasticsearch/Weaviate/Pinecone) store a tenant tag the
/// search filter can enforce isolation against. Empty tenant/project are skipped
/// (never stamped as blank). A missing/non-object payload becomes a fresh object
/// carrying only the tags.
#[cfg(feature = "qdrant")]
/// AND the active tenant/project into a Qdrant filter body so a direct
/// `vector_search` cannot read another tenant's points from a shared collection
/// (C7). Preserves any caller filter as a nested condition and matches the
/// `_tenant_id`/`_project_id` keys written by
/// [`stamp_generic_vector_point_payloads`], so writes and reads agree. Returns
/// `Null` when there is nothing to scope by.
#[cfg(feature = "qdrant")]
fn qdrant_and_tenant_filter(
    user_filter: JsonValue,
    tenant_id: &str,
    project_id: &str,
) -> JsonValue {
    let mut must: Vec<JsonValue> = Vec::new();
    // Preserve the caller filter as a nested filter condition (Qdrant allows a
    // full filter object inside `must`).
    if user_filter.as_object().is_some_and(|m| !m.is_empty()) {
        must.push(user_filter);
    }
    if !tenant_id.trim().is_empty() {
        // The caller's own points OR the shared points projected from a shared
        // (global) table, never another tenant's. A tenant point can never carry
        // the shared marker: writes under that tenant id are refused and every
        // write path overwrites `_tenant_id` with the verified tenant.
        must.push(serde_json::json!({
            "key": "_tenant_id",
            "match": {"any": [tenant_id, crate::broker::SHARED_TENANT_MARKER]},
        }));
    }
    if !project_id.trim().is_empty() {
        must.push(serde_json::json!({"key": "_project_id", "match": {"value": project_id}}));
    }
    if must.is_empty() {
        return JsonValue::Null;
    }
    serde_json::json!({ "must": must })
}

/// F2: merge the CONTEXT tenant/project into the neutral qdrant-style filter for
/// the generic (ES/Weaviate/Pinecone) translators, which emit the
/// `_tenant_id`/`_project_id` predicate that pairs with the write-side
/// `stamp_generic_vector_point_payloads` stamp.
///
/// The shape is ALWAYS `{"must":[<caller filter, nested>, tenant, project]}` —
/// identical to [`qdrant_and_tenant_filter`]. Appending the scope to the caller's
/// own `must` array (the former shape) left a caller `should` sibling OR'd
/// against nothing the translators enforced, and a caller filter without a
/// `must` array never got the scope at all. Nesting makes the scope an
/// unconditional conjunct whatever the caller wrote; the translators parse the
/// nested filter recursively and refuse what they cannot express. No context and
/// no caller filter → `None` (no clauses).
#[cfg(feature = "qdrant")]
fn scoped_generic_vector_filter(
    user_filter: JsonValue,
    tenant_id: &str,
    project_id: &str,
) -> Option<prost_types::Struct> {
    let scoped = qdrant_and_tenant_filter(user_filter, tenant_id, project_id);
    if scoped.is_null() {
        return None;
    }
    crate::runtime::executor_utils::json_to_struct(&scoped)
}

#[cfg(all(test, feature = "qdrant"))]
mod qdrant_tenant_filter_tests {
    use super::{qdrant_and_tenant_filter, scoped_generic_vector_filter};
    use serde_json::json;

    #[test]
    fn generic_scope_nests_the_caller_filter_whatever_its_shape() {
        // A caller filter with only `should` (no `must` array) used to have the
        // tenant appended to its own groups; now the scope is always a sibling
        // conjunct of the nested caller filter.
        let user = json!({"should":[{"key":"kind","match":{"value":"a"}}]});
        let scoped = scoped_generic_vector_filter(user.clone(), "t1", "p1").expect("scoped filter");
        let scoped = crate::runtime::executor_utils::struct_to_json(&scoped);
        let must = scoped["must"].as_array().expect("must array");
        assert_eq!(must.len(), 3, "{scoped}");
        assert_eq!(must[0], user);
        assert!(must.iter().any(|c| c["key"] == "_tenant_id"
            && c["match"]["any"] == json!(["t1", crate::broker::SHARED_TENANT_MARKER])));
        assert!(
            must.iter()
                .any(|c| c["key"] == "_project_id" && c["match"]["value"] == "p1")
        );
        assert!(
            scoped.get("should").is_none(),
            "caller should must not stay top-level"
        );
    }

    #[test]
    fn generic_scope_without_context_or_filter_is_none() {
        assert!(scoped_generic_vector_filter(serde_json::Value::Null, "", "").is_none());
    }

    #[test]
    fn ands_tenant_and_project_into_must() {
        let f = qdrant_and_tenant_filter(json!({}), "t1", "p1");
        let must = f["must"].as_array().expect("must array");
        // Own tenant OR the shared marker, and nothing else.
        assert!(
            must.iter().any(|c| c["key"] == "_tenant_id"
                && c["match"]["any"] == json!(["t1", crate::broker::SHARED_TENANT_MARKER])),
            "tenant clause missing: {f}"
        );
        assert!(
            !must
                .iter()
                .any(|c| c["key"] == "_tenant_id" && c["match"].get("value").is_some()),
            "{f}"
        );
        assert!(
            must.iter()
                .any(|c| c["key"] == "_project_id" && c["match"]["value"] == "p1")
        );
    }

    #[test]
    fn preserves_user_filter_as_nested_condition() {
        let user = json!({"must":[{"key":"kind","match":{"value":"doc"}}]});
        let f = qdrant_and_tenant_filter(user.clone(), "t1", "");
        let must = f["must"].as_array().unwrap();
        assert_eq!(must[0], user, "user filter must be preserved");
        assert!(must.iter().any(|c| c["key"] == "_tenant_id"));
    }

    #[test]
    fn empty_context_returns_null() {
        assert!(qdrant_and_tenant_filter(json!({}), "", "").is_null());
    }
}

fn stamp_generic_vector_point_payloads(
    request: &VectorUpsertRequest,
    tenant_id: &str,
    project_id: &str,
) -> VectorUpsertRequest {
    let mut stamped = request.clone();
    for point in &mut stamped.points {
        let mut payload = point
            .payload
            .as_ref()
            .map(struct_to_json)
            .unwrap_or_else(|| JsonValue::Object(serde_json::Map::new()));
        if !payload.is_object() {
            payload = JsonValue::Object(serde_json::Map::new());
        }
        if let Some(object) = payload.as_object_mut() {
            if !tenant_id.trim().is_empty() {
                object.insert(
                    "_tenant_id".to_string(),
                    JsonValue::String(tenant_id.to_string()),
                );
            }
            if !project_id.trim().is_empty() {
                object.insert(
                    "_project_id".to_string(),
                    JsonValue::String(project_id.to_string()),
                );
            }
        }
        point.payload = crate::runtime::executor_utils::json_to_struct(&payload);
    }
    stamped
}

/// Payload property carrying the caller's point id on a Weaviate object (whose
/// own id must be a UUID). Search lifts it back out as the hit id.
const WEAVIATE_POINT_ID_PROPERTY: &str = "_point_id";

/// Deterministic Weaviate object UUID for a caller point id: a UUID id is used
/// verbatim; anything else maps to a stable digest-derived RFC 4122 UUID so the
/// same caller id always addresses the same object.
fn vector_weaviate_object_id(point_id: &str) -> String {
    match Uuid::parse_str(point_id) {
        Ok(parsed) => parsed.to_string(),
        Err(_) => {
            use sha2::{Digest as _, Sha256};
            let digest = Sha256::digest(point_id.as_bytes());
            let mut bytes = [0u8; 16];
            bytes.copy_from_slice(&digest[..16]);
            bytes[6] = (bytes[6] & 0x0f) | 0x50;
            bytes[8] = (bytes[8] & 0x3f) | 0x80;
            Uuid::from_bytes(bytes).to_string()
        }
    }
}

/// The Weaviate batch endpoint answers 200 even when an object was rejected,
/// reporting the failure per object under `result.errors`. Surface that as an
/// error instead of reporting a write that did not happen.
fn weaviate_batch_errors(raw: &str) -> Option<String> {
    let parsed: JsonValue = serde_json::from_str(raw).ok()?;
    let messages = parsed
        .as_array()?
        .iter()
        .filter_map(|object| object.pointer("/result/errors/error"))
        .filter_map(JsonValue::as_array)
        .flatten()
        .filter_map(|error| error.get("message").and_then(JsonValue::as_str))
        .map(str::to_string)
        .collect::<Vec<_>>();
    (!messages.is_empty()).then(|| messages.join("; "))
}

/// Unscoped wrapper (no Pinecone namespace / Weaviate schema) for the unit tests;
/// the runtime dispatch always calls the `_scoped` builder.
#[cfg(test)]
fn vector_upsert_dispatch_spec(
    backend: &str,
    collection: &str,
    point: &VectorPointMutation,
) -> Result<String, tonic::Status> {
    vector_upsert_dispatch_spec_scoped(backend, collection, point, "")
}

/// Requests that read the points of `points`' ids, addressed exactly as
/// [`vector_upsert_dispatch_spec_scoped`] writes them.
fn vector_owner_lookup_specs(
    backend: &str,
    collection: &str,
    points: &[VectorPointMutation],
    namespace: &str,
) -> Vec<String> {
    let get = |path: String| serde_json::json!({ "method": "GET", "path": path }).to_string();
    match backend {
        "elasticsearch" => {
            let ids: Vec<&str> = points.iter().map(|p| p.id.as_str()).collect();
            vec![
                serde_json::json!({
                    "method": "POST",
                    "path": format!(
                        "/{}/_mget?_source_includes=payload._tenant_id",
                        collection.to_ascii_lowercase()
                    ),
                    "body": { "ids": ids }
                })
                .to_string(),
            ]
        }
        "weaviate" => points
            .iter()
            .map(|p| {
                get(format!(
                    "/v1/objects/{}/{}",
                    vector_weaviate_class_name(collection),
                    vector_weaviate_object_id(&p.id)
                ))
            })
            .collect(),
        "pinecone" => points
            .chunks(50)
            .map(|chunk| {
                let mut query: Vec<String> = chunk
                    .iter()
                    .map(|p| {
                        let id = pinecone_vector_id(collection, &p.id);
                        format!("ids={}", urlencoding::encode(&id))
                    })
                    .collect();
                if !namespace.is_empty() {
                    query.push(format!("namespace={}", urlencoding::encode(namespace)));
                }
                get(format!("/vectors/fetch?{}", query.join("&")))
            })
            .collect(),
        // Any other backend is refused by the upsert itself.
        _ => Vec::new(),
    }
}

/// The tenants that own the points in a [`vector_owner_lookup_specs`] answer.
fn vector_owners(backend: &str, raw: &JsonValue) -> Vec<String> {
    let owner = |at: Option<&JsonValue>| {
        at.and_then(|v| v.get("_tenant_id"))
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|owner| !owner.is_empty())
            .map(str::to_string)
    };
    match backend {
        "elasticsearch" => raw
            .get("docs")
            .and_then(JsonValue::as_array)
            .into_iter()
            .flatten()
            .filter_map(|doc| owner(doc.pointer("/_source/payload")))
            .collect(),
        "weaviate" => owner(raw.get("properties")).into_iter().collect(),
        "pinecone" => raw
            .get("vectors")
            .and_then(JsonValue::as_object)
            .into_iter()
            .flat_map(|vectors| vectors.values())
            .filter_map(|vector| owner(vector.get("metadata")))
            .collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod vector_owner_tests {
    use super::*;

    #[test]
    fn owners_are_read_where_each_backend_keeps_them() {
        let es = serde_json::json!({ "docs": [
            { "_id": "a", "found": true, "_source": { "payload": { "_tenant_id": "t2" } } },
            { "_id": "b", "found": false }
        ] });
        assert_eq!(vector_owners("elasticsearch", &es), ["t2"]);
        let weaviate = serde_json::json!({ "properties": { "_tenant_id": "t2" } });
        assert_eq!(vector_owners("weaviate", &weaviate), ["t2"]);
        let pinecone = serde_json::json!({ "vectors": {
            "docs::a": { "metadata": { "_tenant_id": "t2" } },
            "docs::b": { "metadata": {} }
        } });
        assert_eq!(vector_owners("pinecone", &pinecone), ["t2"]);
    }

    #[test]
    fn the_lookup_addresses_the_ids_the_upsert_writes() {
        let point = VectorPointMutation {
            id: "row 1".to_string(),
            vector: vec![0.1],
            ..Default::default()
        };
        let points = std::slice::from_ref(&point);
        for (backend, id) in [
            ("elasticsearch", "row 1".to_string()),
            ("weaviate", vector_weaviate_object_id("row 1")),
        ] {
            let lookup = vector_owner_lookup_specs(backend, "docs", points, "").join("");
            assert!(lookup.contains(&id), "{backend}: {lookup}");
        }
        let lookup = vector_owner_lookup_specs("pinecone", "docs", points, "p1").join("");
        assert!(lookup.contains("ids=docs%3A%3Arow%201"), "{lookup}");
        assert!(lookup.contains("namespace=p1"), "{lookup}");
    }
}

/// [`vector_upsert_dispatch_spec`] with the Pinecone project namespace (an empty
/// `namespace` leaves the field out).
fn vector_upsert_dispatch_spec_scoped(
    backend: &str,
    collection: &str,
    point: &VectorPointMutation,
    namespace: &str,
) -> Result<String, tonic::Status> {
    let payload = point
        .payload
        .as_ref()
        .map(struct_to_json)
        .unwrap_or(JsonValue::Null);
    let spec = match backend {
        "elasticsearch" => {
            let mut body = serde_json::Map::new();
            body.insert("vector".to_string(), serde_json::json!(point.vector));
            body.insert("payload".to_string(), payload);
            serde_json::json!({
                "method": "PUT",
                "path": format!(
                    "/{}/_doc/{}?refresh=true",
                    collection.to_ascii_lowercase(),
                    urlencoding::encode(&point.id)
                ),
                "body": JsonValue::Object(body)
            })
        }
        "weaviate" => {
            let class_name = vector_weaviate_class_name(collection);
            // Weaviate ids must be UUIDs. A deterministic UUID derived from the
            // caller id makes a re-upsert REPLACE the object (the batch endpoint
            // upserts by id) instead of piling up a duplicate under a fresh
            // server-assigned UUID; the caller id itself rides as `_point_id` so a
            // search returns it.
            let mut properties = match payload {
                JsonValue::Object(map) => map,
                _ => serde_json::Map::new(),
            };
            properties.insert(
                WEAVIATE_POINT_ID_PROPERTY.to_string(),
                JsonValue::String(point.id.clone()),
            );
            serde_json::json!({
                "method": "POST",
                "path": "/v1/batch/objects",
                "body": {
                    "objects": [{
                        "class": class_name,
                        "id": vector_weaviate_object_id(&point.id),
                        "properties": JsonValue::Object(properties),
                        "vector": point.vector
                    }]
                }
            })
        }
        "pinecone" => {
            // One index backs every logical collection: stamp the collection into
            // the metadata (search filters on it) and prefix the id with it (two
            // collections cannot overwrite each other's same-id point); the
            // project rides as the namespace.
            let mut metadata = match payload {
                JsonValue::Object(map) => map,
                _ => serde_json::Map::new(),
            };
            metadata.insert(
                PINECONE_COLLECTION_KEY.to_string(),
                JsonValue::String(collection.to_string()),
            );
            let mut body = serde_json::Map::new();
            body.insert(
                "vectors".to_string(),
                serde_json::json!([{
                    "id": pinecone_vector_id(collection, &point.id),
                    "values": point.vector,
                    "metadata": JsonValue::Object(metadata)
                }]),
            );
            if !namespace.is_empty() {
                body.insert(
                    "namespace".to_string(),
                    JsonValue::String(namespace.to_string()),
                );
            }
            serde_json::json!({
                "method": "POST",
                "path": "/vectors/upsert",
                "body": JsonValue::Object(body)
            })
        }
        other => {
            return Err(setup_data_capability_status(
                other,
                "typed_vector_upsert",
                "typed_vector_upsert_backend",
                format!("typed vector upsert is not wired for backend '{other}'"),
            ));
        }
    };
    serde_json::to_string(&spec)
        .map_err(|err| setup_data_internal_status("vector_upsert_spec_encode", err.to_string()))
}

fn parse_vector_search_response(
    backend: &str,
    raw: &str,
    es_cosine_offset: bool,
) -> Result<VectorSet, tonic::Status> {
    parse_vector_search_response_for_collection(backend, raw, es_cosine_offset, "")
}

/// [`parse_vector_search_response`] for a known logical collection: Pinecone ids
/// carry the collection prefix the upsert added ([`pinecone_vector_id`]), which is
/// stripped so callers see the id they wrote, and the `_collection` stamp is
/// removed from the payload. An empty `collection` strips nothing.
fn parse_vector_search_response_for_collection(
    backend: &str,
    raw: &str,
    es_cosine_offset: bool,
    collection: &str,
) -> Result<VectorSet, tonic::Status> {
    let mut set = parse_vector_search_response_raw(backend, raw, es_cosine_offset)?;
    if backend == "pinecone" && !collection.is_empty() {
        let prefix = pinecone_vector_id(collection, "");
        for point in &mut set.points {
            if let Some(stripped) = point.id.strip_prefix(&prefix) {
                point.id = stripped.to_string();
            }
            if let Some(payload) = point.payload.as_mut() {
                payload.fields.remove(PINECONE_COLLECTION_KEY);
            }
        }
    }
    Ok(set)
}

fn parse_vector_search_response_raw(
    backend: &str,
    raw: &str,
    es_cosine_offset: bool,
) -> Result<VectorSet, tonic::Status> {
    let parsed: JsonValue = serde_json::from_str(raw).map_err(|err| {
        setup_data_internal_status(
            "vector_search_response_parse",
            format!("vector search response parse: {err}"),
        )
    })?;
    let points = match backend {
        "elasticsearch" => parsed
            .pointer("/hits/hits")
            .and_then(JsonValue::as_array)
            .map(|hits| {
                hits.iter()
                    .map(|hit| VectorPoint {
                        id: hit
                            .get("_id")
                            .and_then(JsonValue::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        // The vector arm scores `cosineSimilarity(...) + 1.0`
                        // (range ~0..2) so ES never returns negative scores; strip
                        // the +1.0 offset back to cosine (−1..1) so the score is
                        // comparable to the retrieval cosine floor and the other
                        // backends. The text/BM25 arm passes `es_cosine_offset =
                        // false` (its `_score` is BM25 relevance, not offset cosine).
                        score: hit
                            .get("_score")
                            .and_then(JsonValue::as_f64)
                            .map(|raw| (if es_cosine_offset { raw - 1.0 } else { raw }) as f32)
                            .unwrap_or(0.0),
                        // Upserts store `{ "vector":[…], "payload":{…stamped…} }`, so
                        // the stamped provenance/tenant keys live UNDER `_source.
                        // payload` (not at `_source` top level). Lift that nested
                        // object as the point payload so provenance reads and the
                        // caller-facing tenant strip work uniformly with qdrant — and
                        // the sibling raw dense `vector` is left behind, never
                        // returned to callers.
                        payload: hit
                            .pointer("/_source/payload")
                            .cloned()
                            .and_then(json_into_struct),
                        vector: Vec::new(),
                        vector_name: String::new(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        "pinecone" => parsed
            .get("matches")
            .and_then(JsonValue::as_array)
            .map(|matches| {
                matches
                    .iter()
                    .map(|item| VectorPoint {
                        id: item
                            .get("id")
                            .and_then(JsonValue::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        score: item.get("score").and_then(JsonValue::as_f64).unwrap_or(0.0) as f32,
                        payload: item.get("metadata").cloned().and_then(json_into_struct),
                        vector: item
                            .get("values")
                            .and_then(JsonValue::as_array)
                            .map(|values| {
                                values
                                    .iter()
                                    .filter_map(JsonValue::as_f64)
                                    .map(|value| value as f32)
                                    .collect()
                            })
                            .unwrap_or_default(),
                        vector_name: String::new(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        "weaviate" => parsed
            .pointer("/data/Get")
            .and_then(JsonValue::as_object)
            // The GraphQL `Get` object carries exactly one key — the queried class —
            // whose value is the hit array. Take that single class array without
            // needing to re-derive the (request-side) class name here.
            .and_then(|get| get.values().next())
            .and_then(JsonValue::as_array)
            .map(|objects| {
                objects
                    .iter()
                    .map(|object| {
                        let additional = object.get("_additional");
                        VectorPoint {
                            // The caller's id rides as `_point_id` (the Weaviate
                            // object id is a derived UUID); fall back to the object
                            // id for objects written before the id was stamped.
                            id: object
                                .get(WEAVIATE_POINT_ID_PROPERTY)
                                .and_then(JsonValue::as_str)
                                .filter(|id| !id.is_empty())
                                .or_else(|| {
                                    additional
                                        .and_then(|meta| meta.get("id"))
                                        .and_then(JsonValue::as_str)
                                })
                                .unwrap_or_default()
                                .to_string(),
                            score: additional.map(weaviate_cosine_score).unwrap_or(0.0),
                            // Weaviate stores the stamped payload as top-level object
                            // properties; lift every returned property EXCEPT the
                            // reserved `_additional` metadata into the point payload,
                            // matching the qdrant point shape (tenant strip applies
                            // uniformly). The query never selects the dense vector, so
                            // it is not returned to callers.
                            payload: weaviate_point_payload(object),
                            vector: Vec::new(),
                            vector_name: String::new(),
                        }
                    })
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    Ok(VectorSet { points })
}

/// Convert Weaviate's `_additional` distance/certainty into a COSINE similarity so
/// the score is comparable to the retrieval cosine floor and the other backends.
/// Weaviate cosine `distance` = 1 − cosine_similarity (∈ 0..2), and `certainty` =
/// (2 − distance)/2 (∈ 0..1) ⇒ cosine_similarity = 2·certainty − 1. Prefer the
/// exact `distance`, fall back to `certainty`, else 0.0.
fn weaviate_cosine_score(additional: &JsonValue) -> f32 {
    if let Some(distance) = additional.get("distance").and_then(JsonValue::as_f64) {
        (1.0 - distance) as f32
    } else if let Some(certainty) = additional.get("certainty").and_then(JsonValue::as_f64) {
        (2.0 * certainty - 1.0) as f32
    } else {
        0.0
    }
}

/// Lift a Weaviate GraphQL hit object's stored properties (all keys except the
/// reserved `_additional` metadata block) into a point payload `Struct`, so a
/// weaviate hit carries the same stamped payload shape a qdrant hit does. An
/// object with no properties beyond `_additional` yields `None`.
fn weaviate_point_payload(object: &JsonValue) -> Option<prost_types::Struct> {
    let properties = object.as_object()?;
    let mut payload = serde_json::Map::new();
    for (key, value) in properties {
        // `_additional` is query metadata and `_point_id` is the hit id itself;
        // a selected property the object never set comes back `null` — omit it
        // so the payload matches what was written.
        if key != "_additional" && key != WEAVIATE_POINT_ID_PROPERTY && !value.is_null() {
            payload.insert(key.clone(), value.clone());
        }
    }
    if payload.is_empty() {
        return None;
    }
    json_into_struct(JsonValue::Object(payload))
}

fn vector_weaviate_class_name(resource_name: &str) -> String {
    let mut out = String::new();
    for ch in resource_name.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
        } else if ch == '_' || ch == '-' {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push_str("UdbVector");
    }
    if !out.chars().next().is_some_and(|ch| ch.is_ascii_uppercase()) {
        out.insert_str(0, "Udb");
    }
    out
}

/// The gRPC `Chunk` stream returned by the typed `GetObject` path.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
type ObjectChunkStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<Chunk, tonic::Status>> + Send + 'static>,
>;

/// Build the alias-rich request JSON the object executors parse (each reads its
/// own bucket/key aliases; including every alias keeps the call backend-agnostic).
#[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
/// Build a presigned S3/MinIO URL for `method` ("PUT"/"GET") — the single home
/// for the presign call, shared by `generate_presigned_url` (manifest/policy path)
/// and `presign_object_backend_target` (admin/native path).
#[cfg(feature = "s3")]
async fn presign_s3_url(
    s3: &aws_sdk_s3::Client,
    bucket: &str,
    object_key: &str,
    method: &str,
    content_type: &str,
    ttl: u64,
) -> Result<String, tonic::Status> {
    if method != "PUT" && method != "GET" {
        return Err(unsupported_presign_method_status());
    }
    let config =
        aws_sdk_s3::presigning::PresigningConfig::expires_in(std::time::Duration::from_secs(ttl))
            .map_err(invalid_presign_ttl_status)?;
    // The PUT and GET presign calls return different SdkError<…> error types, so
    // each branch maps its own result to the shared `String` URL (or a
    // `tonic::Status`) before the `if`/`else` joins — keeping both arms the same
    // type.
    if method == "PUT" {
        s3.put_object()
            .bucket(bucket)
            .key(object_key)
            .set_content_type(if content_type.is_empty() {
                None
            } else {
                Some(content_type.to_string())
            })
            .presigned(config)
            .await
            .map(|p| p.uri().to_string())
            .map_err(|err| crate::runtime::executors::s3::s3_sdk_status("presign", err))
    } else {
        s3.get_object()
            .bucket(bucket)
            .key(object_key)
            .presigned(config)
            .await
            .map(|p| p.uri().to_string())
            .map_err(|err| crate::runtime::executors::s3::s3_sdk_status("presign", err))
    }
}

pub(crate) fn object_request_json(
    op: &str,
    bucket: &str,
    object_key: &str,
    content_type: &str,
) -> String {
    let mut value = serde_json::json!({
        "op": op,
        "bucket": bucket,
        "container": bucket,
        "object_key": object_key,
        "key": object_key,
        "object": object_key,
        "blob": object_key,
    });
    if !content_type.trim().is_empty() {
        value["content_type"] = serde_json::Value::String(content_type.to_string());
    }
    value.to_string()
}

/// Stamp an object PUT request spec with the server-side-encryption requirement
/// so the backend executor applies it on write. Kept separate from
/// `object_request_json` so the many non-PUT / non-SSE call sites are untouched;
/// only the object PUT path (which resolves `ObjectStreamPlan`) opts in, gated
/// on `requires_server_side_encryption`. A parse failure returns the input
/// unchanged rather than dropping the request.
pub(crate) fn object_request_json_require_sse(request_json: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(request_json) {
        Ok(mut value) => {
            value["server_side_encryption"] = serde_json::Value::Bool(true);
            value.to_string()
        }
        Err(_) => request_json.to_string(),
    }
}

/// Adapt a gRPC `Streaming<Chunk>` (first chunk already pulled, to read
/// bucket/key/context) into the [`ExecutorByteStream`] an object executor's
/// `put_object_stream` consumes. Enforces `UDB_MAX_OBJECT_BYTES` cumulatively and
/// records bytes/chunks seen for tracing. `Chunk.data` is `bytes::Bytes` (A.5), so
/// forwarding is zero-copy.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
fn grpc_put_byte_stream(
    first: bytes::Bytes,
    rest: tonic::Streaming<Chunk>,
    max_bytes: u64,
    bytes_seen: std::sync::Arc<std::sync::atomic::AtomicU64>,
    chunks_seen: std::sync::Arc<std::sync::atomic::AtomicU64>,
) -> crate::runtime::executors::ExecutorByteStream {
    use std::sync::atomic::Ordering;
    Box::pin(async_stream::try_stream! {
        let mut total = first.len() as u64;
        if total > max_bytes {
            Err(crate::runtime::executor_utils::quota_refusal_status(
                "object",
                "grpc object stream size",
                format!("object exceeds UDB_MAX_OBJECT_BYTES ({max_bytes})"),
            ))?;
        }
        bytes_seen.store(total, Ordering::Relaxed);
        chunks_seen.store(1, Ordering::Relaxed);
        yield first;
        let mut rest = rest;
        while let Some(chunk) = rest.next().await {
            let chunk = chunk?;
            total += chunk.data.len() as u64;
            if total > max_bytes {
                Err(crate::runtime::executor_utils::quota_refusal_status(
                    "object",
                    "grpc object stream size",
                    format!("object exceeds UDB_MAX_OBJECT_BYTES ({max_bytes})"),
                ))?;
            }
            bytes_seen.store(total, Ordering::Relaxed);
            chunks_seen.fetch_add(1, Ordering::Relaxed);
            yield chunk.data;
        }
    })
}

/// Wrap an executor's download [`ExecutorByteStream`] into the gRPC `Chunk` stream
/// the typed `GetObject` returns: marks the final chunk and logs bytes/chunks
/// streamed when the stream completes.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
fn byte_stream_to_chunk_stream(
    src: crate::runtime::executors::ExecutorByteStream,
    bucket: String,
    object_key: String,
    backend: String,
) -> ObjectChunkStream {
    Box::pin(async_stream::try_stream! {
        let mut src = src;
        let mut pending: Option<bytes::Bytes> = None;
        let mut bytes_total: u64 = 0;
        let mut chunk_count: u64 = 0;
        while let Some(item) = src.next().await {
            let data = item?;
            bytes_total += data.len() as u64;
            chunk_count += 1;
            if let Some(prev) = pending.replace(data) {
                yield Chunk {
                    bucket: bucket.clone(),
                    object_key: object_key.clone(),
                    data: prev,
                    final_chunk: false,
                    ..Chunk::default()
                };
            }
        }
        let last = pending.unwrap_or_default();
        tracing::info!(
            target: "udb::object",
            backend = %backend, bucket = %bucket, object_key = %object_key,
            chunks = chunk_count, bytes = bytes_total,
            "get_object streamed"
        );
        yield Chunk {
            bucket,
            object_key,
            data: last,
            final_chunk: true,
            ..Chunk::default()
        };
    })
}

/// Generic typed `PutObject` over any object executor: stream the chunks in,
/// enforce the size ceiling, log what was streamed.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
async fn stream_put_object<E: crate::runtime::executors::ObjectExecutor>(
    executor: &E,
    request_json: &str,
    first: bytes::Bytes,
    rest: tonic::Streaming<Chunk>,
    max_bytes: u64,
    backend: &str,
    bucket: &str,
    object_key: &str,
) -> Result<(), tonic::Status> {
    use std::sync::atomic::Ordering;
    let bytes_seen = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let chunks_seen = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let byte_stream = grpc_put_byte_stream(
        first,
        rest,
        max_bytes,
        bytes_seen.clone(),
        chunks_seen.clone(),
    );
    executor
        .put_object_stream(request_json, byte_stream)
        .await?;
    tracing::info!(
        target: "udb::object",
        backend = %backend, bucket = %bucket, object_key = %object_key,
        chunks = chunks_seen.load(Ordering::Relaxed),
        bytes = bytes_seen.load(Ordering::Relaxed),
        "put_object streamed"
    );
    Ok(())
}

/// Typed object RPCs (`GetObject`/`PutObject`) stream through object-store
/// backends declared by the backend capability metadata. Reject a store whose
/// manifest declares some other backend instead of silently using a default.
/// (`GeneratePresignedUrl` remains S3/MinIO-only — presigning is provider-specific.)
#[cfg(any(feature = "s3", feature = "gcs", feature = "azureblob"))]
fn ensure_typed_object_backend(backend: &str) -> Result<(), tonic::Status> {
    let normalized = backend.trim().to_ascii_lowercase();
    if normalized.is_empty()
        || crate::backend::BackendKind::from_token(&normalized)
            .map(|kind| kind.capabilities_v2().is_object_store)
            .unwrap_or(false)
    {
        Ok(())
    } else {
        Err(typed_object_backend_required_status(backend))
    }
}

#[cfg(test)]
mod vector_project_scope_tests {
    use super::*;
    use std::collections::HashMap;

    fn runtime_with_labelled_weaviate() -> DataBrokerRuntime {
        DataBrokerRuntime {
            backend_instances: vec![RuntimeBackendInstance {
                name: "billing_vectors".to_string(),
                backend: "weaviate".to_string(),
                role: "read_write".to_string(),
                enabled: true,
                configured: true,
                connected: true,
                read_weight: 1,
                write_weight: 1,
                dsn_env: None,
                labels: HashMap::from([("project_id".to_string(), "billing".to_string())]),
                capabilities: Vec::new(),
                healthy: true,
                circuit_open: false,
            }],
            ..DataBrokerRuntime::default()
        }
    }

    /// The portable vector fallback used to dispatch with no project, so an
    /// embedding-model registration naming another project's instance was
    /// served. Qdrant was never affected — it resolves through the
    /// project-scoped resolver — which is exactly why the gap was easy to miss.
    #[test]
    fn portable_vector_dispatch_refuses_a_foreign_projects_instance() {
        let runtime = runtime_with_labelled_weaviate();

        runtime
            .ensure_vector_instance_allowed_for_project(
                "weaviate",
                Some("billing_vectors"),
                "billing",
            )
            .expect("the owning project must still reach its own vector instance");

        runtime
            .ensure_vector_instance_allowed_for_project("weaviate", Some("billing_vectors"), "hr")
            .expect_err("a foreign project must not reach a labelled vector instance");
    }

    /// The vector entry points receive the backend token as the caller spelled
    /// it. Instances are registered lowercased and canonical, so the adapter has
    /// to normalise or it would match nothing and enforce nothing.
    #[test]
    fn the_backend_token_is_normalised_before_matching() {
        let runtime = runtime_with_labelled_weaviate();

        runtime
            .ensure_vector_instance_allowed_for_project("WEAVIATE", Some("billing_vectors"), "hr")
            .expect_err("a mixed-case backend token must still resolve and refuse");
    }
}

#[cfg(test)]
mod include_deleted_admission_tests {
    use super::{DELETED_READ_SCOPE, admit_include_deleted, deleted_read_audit_envelope};
    use crate::RequestContext;
    use crate::generation::{CatalogManifest, ManifestColumn, ManifestTable};

    fn column(name: &str) -> ManifestColumn {
        ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            sql_type: "TEXT".to_string(),
            is_primary: name == "id",
            ..ManifestColumn::default()
        }
    }

    fn manifest(soft_delete: bool) -> CatalogManifest {
        CatalogManifest {
            tables: vec![ManifestTable {
                proto_package: "acme.sd.v1".to_string(),
                message_name: "Doc".to_string(),
                schema: "acme".to_string(),
                table: "docs".to_string(),
                primary_key: vec!["id".to_string()],
                columns: vec![column("id"), column("tenant_id"), column("deleted_at")],
                soft_delete,
                soft_delete_column: "deleted_at".to_string(),
                ..ManifestTable::default()
            }],
            ..CatalogManifest::default()
        }
    }

    fn context(scopes: &[&str]) -> RequestContext {
        RequestContext {
            tenant_id: "tenant-a".to_string(),
            project_id: "project-a".to_string(),
            user_id: "user-1".to_string(),
            purpose: "support".to_string(),
            correlation_id: "corr-1".to_string(),
            scopes: scopes.iter().map(|scope| scope.to_string()).collect(),
            ..RequestContext::default()
        }
    }

    fn reason(status: &tonic::Status) -> String {
        crate::runtime::error_reasons::reason_of(status).unwrap_or_default()
    }

    /// The scope (or a wildcard) admits the read and names the soft-delete
    /// column; `udb:read` and `udb:admin` alone do not.
    #[test]
    fn include_deleted_needs_the_deleted_read_scope() {
        let manifest = manifest(true);
        let admitted: [&[&str]; 3] = [&[DELETED_READ_SCOPE], &["udb:*"], &["*"]];
        for scopes in admitted {
            assert_eq!(
                admit_include_deleted(&manifest, "acme.sd.v1.Doc", &context(scopes))
                    .expect("admitted"),
                "deleted_at"
            );
        }
        // The scope for one entity admits that entity only, however the request spells it.
        let own = "udb:deleted:read:acme.sd.v1.Doc";
        assert!(admit_include_deleted(&manifest, "acme.sd.v1.Doc", &context(&[own])).is_ok());
        let refused_scopes: [&[&str]; 6] = [
            &["udb:read", "udb:admin"],
            &[],
            &["udb:deleted:read:acme.sd.v1.Other"],
            &["udb:deleted:read:acme.sd.v1.Doc2"],
            &["udb:deleted:read:Doc"],
            &["udb:deleted:read:"],
        ];
        for scopes in refused_scopes {
            let refused = admit_include_deleted(&manifest, "acme.sd.v1.Doc", &context(scopes))
                .expect_err("refused without udb:deleted:read");
            assert_eq!(refused.code(), tonic::Code::PermissionDenied);
            assert_eq!(reason(&refused), "UDB_DELETED_READ_SCOPE_MISSING");
        }
    }

    /// An entity without soft delete refuses the field by name, even for a
    /// caller holding the scope.
    #[test]
    fn include_deleted_on_an_entity_without_soft_delete_is_refused_by_name() {
        let refused = admit_include_deleted(
            &manifest(false),
            "acme.sd.v1.Doc",
            &context(&[DELETED_READ_SCOPE]),
        )
        .expect_err("no soft delete");
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        let raw = refused
            .metadata()
            .get_bin(crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail")
            .to_bytes()
            .expect("detail bytes");
        let detail = crate::runtime::executor_utils::decode_error_detail_from_raw(&raw);
        assert!(
            detail
                .field_violations
                .iter()
                .any(|violation| violation.field == "include_deleted"),
            "{detail:?}"
        );
    }

    /// The audit record names tenant, project, actor, entity, table and the
    /// number of rows returned; a service caller is the actor when no user is.
    #[test]
    fn the_deleted_read_audit_record_names_who_what_and_how_many() {
        let manifest = manifest(true);
        let table = &manifest.tables[0];
        let envelope = deleted_read_audit_envelope(&context(&[]), "acme.sd.v1.Doc", table, 3);
        assert_eq!(envelope["actor"], "user-1");
        assert_eq!(envelope["actor_tenant"], "tenant-a");
        assert_eq!(envelope["project_id"], "project-a");
        assert_eq!(envelope["target_resource"], "acme.sd.v1.Doc");
        assert_eq!(envelope["table"], "acme.docs");
        assert_eq!(envelope["operation"], "include_deleted_read");
        assert_eq!(envelope["row_count"], 3);
        assert!(uuid::Uuid::parse_str(envelope["event_id"].as_str().unwrap()).is_ok());

        let service = RequestContext {
            user_id: String::new(),
            service_identity: "svc-reporting".to_string(),
            ..context(&[])
        };
        let envelope = deleted_read_audit_envelope(&service, "acme.sd.v1.Doc", table, 0);
        assert_eq!(envelope["actor"], "svc-reporting");
        assert_eq!(envelope["row_count"], 0);
    }
}
