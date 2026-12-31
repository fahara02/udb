use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, OnceLock};

use crate::backend::BackendKind;
use crate::generation::sql::{
    qi, resolve_project_column, resolve_tenant_column, table_requires_tenant_column,
};
use crate::generation::{CatalogManifest, ManifestTable};
use crate::ir::{
    ComparisonOp, ConflictStrategy, LogicalDelete, LogicalFilter, LogicalPagination,
    LogicalProjection, LogicalRead, LogicalRecord, LogicalSort, LogicalValue, LogicalWrite,
    SortDirection,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RequestContext {
    pub tenant_id: String,
    pub user_id: String,
    pub correlation_id: String,
    pub purpose: String,
    pub scopes: Vec<String>,
    /// Optional project namespace. Empty = single-project mode.
    pub project_id: String,
    /// Read consistency hint from `x-udb-consistency`.
    ///
    /// Any `ConsistencyMode` token (`strong`, `read_your_writes`,
    /// `bounded_staleness`, `replica_bounded`, `eventual`, `projection_ok`,
    /// `cache_ok`). Empty means the runtime default: replica-bounded within
    /// `UDB_PG_REPLICA_MAX_LAG_SECS`, fenced on the caller's own last write,
    /// when a PostgreSQL replica is configured (unless
    /// `UDB_PG_REPLICA_DEFAULT_READS=false`); otherwise the primary.
    #[serde(default)]
    pub consistency: String,
    /// Optional per-request maximum replica lag from `x-udb-max-replica-lag-ms`.
    /// A value of 0 means use the runtime default.
    #[serde(default)]
    pub max_replica_lag_ms: u64,
    /// Optional client-side catalog version from `x-udb-client-catalog-version`.
    /// Service authorization enforces this against the active catalog.
    #[serde(default)]
    pub client_catalog_version: String,
    /// Optional explicit backend target from `x-udb-target-backend`.
    #[serde(default)]
    pub target_backend: String,
    /// Optional explicit backend instance from `x-udb-target-instance`.
    #[serde(default)]
    pub target_instance: String,
    /// Routing policy hint from `x-udb-routing-policy`.
    #[serde(default)]
    pub routing_policy: String,
    /// Force reads to the primary/write backend.
    #[serde(default)]
    pub primary_read: bool,
    /// Permit eventually consistent read routing when the backend supports it.
    #[serde(default)]
    pub eventual_consistency_allowed: bool,
    /// JSON-encoded ReadFence supplied by SDKs/readers for read-your-writes.
    #[serde(default)]
    pub read_fence_json: String,
    /// mTLS/JWT service identity of the caller (`x-service-identity` /
    /// cert SAN). Emitted to the backend as `app.current_service_identity`
    /// so RLS policies / audit triggers can attribute the connection.
    #[serde(default)]
    pub service_identity: String,
    /// Stable id of the authorization decision that admitted this request.
    /// Emitted to the backend as `app.current_decision_id` so row-level
    /// audit records can be joined back to the broker's decision audit.
    #[serde(default)]
    pub decision_id: String,
}

impl RequestContext {
    pub fn requires_primary_read(&self) -> bool {
        if self.primary_read {
            return true;
        }
        matches!(
            self.consistency
                .to_ascii_lowercase()
                .replace('-', "_")
                .as_str(),
            "strong" | "primary" | "linearizable" | "read_your_writes"
        )
    }

    pub fn replica_lag_override(&self) -> Option<std::time::Duration> {
        (self.max_replica_lag_ms > 0)
            .then(|| std::time::Duration::from_millis(self.max_replica_lag_ms))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct SelectPlanRequest {
    pub context: RequestContext,
    pub message_type: String,
    pub filter: Value,
    pub fields: Vec<String>,
    pub limit: i32,
    pub sort: Vec<SortSpec>,
    /// Also return soft-deleted rows: the planner leaves out its
    /// `<soft_delete_column> IS NULL` predicate. Refused on an entity without
    /// soft delete. The caller's scope (`udb:deleted:read`) and the audit record
    /// are the runtime's job; the planner only shapes the SQL.
    #[serde(default)]
    pub include_deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UpsertPlanRequest {
    pub context: RequestContext,
    pub message_type: String,
    pub record: Value,
    pub conflict_fields: Vec<String>,
    /// True for the Insert RPC / BeginTx insert operation: ordinary INSERT,
    /// with database uniqueness enforcement and no conflict replacement.
    #[serde(default)]
    pub insert_only: bool,
    pub return_record: bool,
    pub bypass_cache_write: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct DeletePlanRequest {
    pub context: RequestContext,
    pub message_type: String,
    pub filter: Value,
}

/// Planner input for the partial-update verb: SET the named `changes` columns
/// and/or apply atomic `increments` on the rows matched by `filter`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UpdatePlanRequest {
    pub context: RequestContext,
    pub message_type: String,
    pub filter: Value,
    /// Columns to SET (proto field or physical column names; JSON null ⇒ SQL NULL).
    pub changes: Value,
    /// Atomic `col = col + delta` deltas applied in the same statement.
    pub increments: Vec<(String, f64)>,
    pub return_record: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct CachePolicyRequest {
    pub message_type: String,
    pub operation: String,
    pub bypass_read: bool,
    pub bypass_write: bool,
    pub ttl_seconds: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct VectorSearchPlanRequest {
    pub context: RequestContext,
    pub collection: String,
    pub vector_dimension: usize,
    pub filter: Value,
    pub limit: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct VectorUpsertPlanRequest {
    pub context: RequestContext,
    pub collection: String,
    pub point_dimensions: Vec<usize>,
    pub payloads: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct VectorQueryPlan {
    pub collection: String,
    pub backend: String,
    pub expected_dimension: i32,
    pub filter_fields: Vec<String>,
    pub errors: Vec<String>,
}

impl VectorQueryPlan {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct VectorUpsertPlan {
    pub collection: String,
    pub backend: String,
    pub expected_dimension: i32,
    pub point_count: usize,
    pub payload_fields: Vec<String>,
    pub errors: Vec<String>,
}

impl VectorUpsertPlan {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ObjectAccessRequest {
    pub context: RequestContext,
    pub bucket: String,
    pub object_key: String,
    pub method: String,
    pub presigned: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ObjectStreamPlanRequest {
    pub context: RequestContext,
    pub bucket: String,
    pub object_key: String,
    pub method: String,
    pub chunk_count: usize,
    pub final_chunk_seen: bool,
    pub content_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ObjectAccessDecision {
    pub allowed: bool,
    pub resource_uri: String,
    pub pii: bool,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ObjectStreamPlan {
    pub allowed: bool,
    pub resource_uri: String,
    pub backend: String,
    pub method: String,
    pub requires_server_side_encryption: bool,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AuditEvent {
    pub event_type: String,
    pub tenant_id: String,
    pub user_id: String,
    pub correlation_id: String,
    pub purpose: String,
    pub resource_uri: String,
    pub checksum_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct CachePolicyPlan {
    pub backend: String,
    pub key_pattern: String,
    pub ttl_seconds: i32,
    pub read_through: bool,
    pub write_through: bool,
    pub bypass_read: bool,
    pub bypass_write: bool,
    pub invalidates_on_mutation: bool,
    pub errors: Vec<String>,
}

impl CachePolicyPlan {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SqlOperationPlan {
    pub operation: String,
    pub resource_uri: String,
    pub sql: String,
    pub parameter_columns: Vec<String>,
    pub selected_columns: Vec<String>,
    pub conflict_columns: Vec<String>,
    pub filter_columns: Vec<String>,
    pub cache_policy: CachePolicyPlan,
    pub audit_event_type: String,
    /// VERIFIED caller-context values for the isolation predicates this plan
    /// appended to its own WHERE clause, in the order their columns were pushed
    /// onto `parameter_columns`. Executors MUST bind these after the caller's
    /// own filter values — see [`append_verified_scope_predicates`].
    pub context_parameter_values: Vec<String>,
    pub errors: Vec<String>,
}

impl SqlOperationPlan {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct TransactionMutation {
    pub operation: String,
    pub message_type: String,
    pub record: Value,
    pub filter: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct TransactionPlanRequest {
    pub context: RequestContext,
    pub tx_id: String,
    pub mutations: Vec<TransactionMutation>,
    pub commit: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct TransactionPlan {
    pub tx_id: String,
    pub state: String,
    pub mutation_count: usize,
    pub mutation_plans: Vec<SqlOperationPlan>,
    pub errors: Vec<String>,
}

impl TransactionPlan {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct GenericDispatchRequest {
    pub context: RequestContext,
    pub store_kind: String,
    pub resource_name: String,
    pub operation: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct GenericDispatchPlan {
    pub store_kind: String,
    pub backend: String,
    pub resource_uri: String,
    pub dsn_env_key: String,
    pub operation: String,
    pub errors: Vec<String>,
}

impl GenericDispatchPlan {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SortSpec {
    pub field: String,
    pub descending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct QueryPlan {
    pub resource_uri: String,
    pub schema: String,
    pub table: String,
    pub selected_columns: Vec<String>,
    pub filter_columns: Vec<String>,
    pub sort_columns: Vec<String>,
    pub tenant_column: String,
    pub masked_columns: Vec<String>,
    pub cache_key_pattern: String,
    pub sql: String,
    pub parameter_columns: Vec<String>,
    /// VERIFIED caller-context values for the isolation predicates this plan
    /// appended to its own WHERE clause, in the order their columns were pushed
    /// onto `parameter_columns`. Executors MUST bind these after the caller's
    /// own filter values — see [`append_verified_scope_predicates`].
    #[serde(default)]
    pub context_parameter_values: Vec<String>,
    pub errors: Vec<String>,
}

impl QueryPlan {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Compose the single deterministic cache key for `build_select_query_plan`.
///
/// The key encodes EVERY input that can influence the emitted SQL / `QueryPlan`,
/// so two requests collide on the key only when they would build a byte-identical
/// plan. Composition (in order):
///   1. `manifest.checksum_sha256` FIRST — the catalog version. Any schema reload
///      changes the checksum, so a manifest change can never reuse a prior plan
///      (the checksum is a strict prefix of the key, mirroring `manifest_index.rs`).
///      When the checksum is empty we fall back to the `ptr:{:p}:{len}` discriminator
///      that `manifest_index.rs:31` uses so an unchecksummed manifest is never
///      conflated with another.
///   2. `message_type` — selects the table/columns/security.
///   3. canonical filter JSON — `serde_json::Map` is a `BTreeMap` here
///      (no `preserve_order` feature), so `to_string()` is key-order-stable.
///   4. `fields` in request order — order is preserved into `selected_columns`,
///      so it is part of the output identity and must NOT be reordered.
///   5. sort specs (field + direction, in order).
///   6. `limit`, then `include_deleted` (it drops the soft-delete predicate).
///   7. planning-affecting `RequestContext` bits: effective SQL backend
///      (`target_backend` drives `effective_sql_backend`, which selects the SQL
///      dialect), `tenant_id`, `project_id`, `purpose`, and the sorted `scopes`
///      (scope order does not affect output, so it is normalized for hit-rate).
fn select_plan_cache_key(manifest: &CatalogManifest, request: &SelectPlanRequest) -> String {
    let manifest_key = if manifest.checksum_sha256.is_empty() {
        format!("ptr:{:p}:{}", manifest, manifest.tables.len())
    } else {
        manifest.serving_contract_sha256().to_string()
    };
    let ctx = &request.context;
    let backend = effective_sql_backend(ctx);
    let mut scopes = ctx.scopes.clone();
    scopes.sort();
    let sort_key = request
        .sort
        .iter()
        .map(|sort| format!("{}:{}", sort.field, sort.descending))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{ck}\u{1f}msg={msg}\u{1f}flt={flt}\u{1f}fields={fields}\u{1f}sort={sort}\u{1f}limit={limit}\u{1f}deleted={deleted}\u{1f}backend={backend:?}\u{1f}tenant={tenant}\u{1f}project={project}\u{1f}purpose={purpose}\u{1f}scopes={scopes}",
        ck = manifest_key,
        msg = request.message_type,
        flt = request.filter,
        fields = request.fields.join(","),
        sort = sort_key,
        limit = request.limit,
        deleted = request.include_deleted,
        tenant = ctx.tenant_id,
        project = ctx.project_id,
        purpose = ctx.purpose,
        scopes = scopes.join(","),
    )
}

/// Build the IR→SQL read plan for a typed Select, with a transparent, bounded,
/// process-global memoization (#136 pattern, see `select_plan_cache_key` and
/// `manifest_index.rs`). Identical inputs (including the manifest checksum) return
/// a byte-identical `QueryPlan` cloned from the cache; the planning output is
/// unchanged for every input. On a miss it builds exactly as before, caches, and
/// returns. Because `manifest.checksum_sha256` is the key prefix, a manifest
/// change always produces a fresh key and can never serve a stale plan.
pub fn build_select_query_plan(
    manifest: &CatalogManifest,
    request: &SelectPlanRequest,
) -> QueryPlan {
    static PLAN_CACHE: OnceLock<Mutex<PlanCache<QueryPlan>>> = OnceLock::new();
    let cache_key = select_plan_cache_key(manifest, request);
    let cache = PLAN_CACHE.get_or_init(|| {
        Mutex::new(PlanCache::new(
            crate::runtime::config::select_plan_cache_cap(),
        ))
    });
    if let Ok(mut guard) = cache.lock()
        && let Some(plan) = guard.get(&cache_key)
    {
        return plan;
    }
    let plan = build_select_query_plan_uncached(manifest, request);
    if let Ok(mut guard) = cache.lock() {
        guard.insert(cache_key, plan.clone());
    }
    plan
}

/// The bounded plan memo behind [`build_select_query_plan`]. The manifest
/// checksum is part of every key, so without a cap the map would grow across
/// schema reloads. The cap is `UDB_SELECT_PLAN_CACHE_CAP` (default 512). Each
/// lookup stamps its entry; when an insert finds the cache full, the least
/// recently used half goes (one sort per `cap / 2` misses), so hot plans stay
/// and the cost per miss stays small, instead of dropping every plan at once.
struct PlanCache<V> {
    map: HashMap<String, (V, u64)>,
    tick: u64,
    cap: usize,
}

impl<V: Clone> PlanCache<V> {
    fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            tick: 0,
            cap: cap.max(2),
        }
    }

    fn get(&mut self, key: &str) -> Option<V> {
        self.tick += 1;
        let tick = self.tick;
        self.map.get_mut(key).map(|entry| {
            entry.1 = tick;
            entry.0.clone()
        })
    }

    fn insert(&mut self, key: String, value: V) {
        self.tick += 1;
        let tick = self.tick;
        if !self.map.contains_key(&key) && self.map.len() >= self.cap {
            let mut used: Vec<u64> = self.map.values().map(|(_, used)| *used).collect();
            let middle = used.len() / 2;
            let (_, cutoff, _) = used.select_nth_unstable(middle);
            let cutoff = *cutoff;
            self.map.retain(|_, (_, used)| *used >= cutoff);
        }
        self.map.insert(key, (value, tick));
    }
}

#[cfg(test)]
mod plan_cache_tests {
    use super::PlanCache;

    #[test]
    fn a_full_plan_cache_drops_the_least_recently_used_half_only() {
        let mut cache: PlanCache<u32> = PlanCache::new(4);
        for i in 0..4u32 {
            cache.insert(format!("k{i}"), i);
        }
        // k0 and k1 are used again, so k2 and k3 are the oldest.
        assert_eq!(cache.get("k0"), Some(0));
        assert_eq!(cache.get("k1"), Some(1));
        cache.insert("k4".to_string(), 4);
        assert!(cache.map.len() <= 4, "the cache stays bounded");
        for key in ["k0", "k1", "k4"] {
            assert!(cache.get(key).is_some(), "{key} is recent and stays");
        }
        assert!(cache.get("k2").is_none() && cache.get("k3").is_none());

        // Many distinct keys never empty the cache: the newest keys are there.
        let mut cache: PlanCache<u32> = PlanCache::new(64);
        for i in 0..1_000u32 {
            cache.insert(format!("p{i}"), i);
            assert!(cache.map.len() <= 64);
        }
        assert!(cache.map.len() >= 32);
        assert_eq!(cache.get("p999"), Some(999));
    }
}

/// Convert the data-plane Select planner input into the canonical neutral read
/// shape. This is the 2.4 merge seam: the data-plane wrapper still owns its
/// value-adds (context/scope checks, PII projection exclusion, tenant/project
/// isolation, cache/audit metadata), while the emitted read can be compiled by
/// the shared IR compilers once live SQL equivalence is proven.
pub(crate) fn build_select_logical_read(
    manifest: &CatalogManifest,
    request: &SelectPlanRequest,
) -> Result<LogicalRead, Vec<String>> {
    let table = resolve_table_for_message(manifest, &request.message_type)
        .map_err(|error| vec![error.to_string()])?;

    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".to_string());
    }
    if request.context.purpose.trim().is_empty() {
        errors.push("purpose is required".to_string());
    }
    if !has_scope(&request.context, "udb:read") {
        errors.push("scope udb:read is required".to_string());
    }
    // C22: per-table ABAC — a table declaring `required_scope` demands it IN
    // ADDITION to the coarse `udb:read` gate.
    errors.extend(table_required_scope_error(&request.context, table));

    let allowed = allowed_columns(table);
    let resolver = column_resolver(table);
    let filter_json = normalize_filter_keys(&resolver, &request.filter);
    // Validate fields (incl. unknowns nested inside $or) via the broad scan, then
    // use the MANDATORY set for isolation (X-4) — the broad set counts a column
    // inside an $or branch, which does not isolate.
    let _ = filter_columns(&filter_json, &allowed, &mut errors);
    let mandatory_columns = mandatory_and_columns(&filter_json, &allowed);
    let tenant = tenant_column(table);
    if tenant.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !mandatory_columns.contains(&tenant) {
        errors.push(format!("tenant isolation requires filter on {}", tenant));
    }
    let project = project_column(table);
    if !project.is_empty() && !mandatory_columns.contains(&project) {
        errors.push(format!("project isolation requires filter on {}", project));
    }

    let selected_columns = if request.fields.is_empty() {
        table
            .columns
            .iter()
            .filter(|column| !omitted_from_default_projection(column))
            .map(|column| column.column_name.clone())
            .collect::<Vec<_>>()
    } else {
        request
            .fields
            .iter()
            .map(|field| {
                let column = resolve_column(&resolver, field);
                if !allowed.contains(&column) {
                    errors.push(format!("unknown selected field {}", column));
                }
                column
            })
            .collect::<Vec<_>>()
    };

    let sort = request
        .sort
        .iter()
        .map(|sort| {
            let column = resolve_column(&resolver, &sort.field);
            if !allowed.contains(&column) {
                errors.push(format!("unknown sort field {}", column));
            }
            LogicalSort {
                field: column,
                direction: if sort.descending {
                    SortDirection::Desc
                } else {
                    SortDirection::Asc
                },
                nulls: Default::default(),
            }
        })
        .collect::<Vec<_>>();

    let postgres_escapes = effective_sql_backend(&request.context) == BackendKind::Postgres;
    let mut filter =
        logical_filter_from_planner_json(&filter_json, &allowed, &mut errors, postgres_escapes);
    // #4 soft-delete-read-scope-gap: default-exclude tombstoned rows on the
    // neutral-IR read path too (the served SELECT prefers this bridge). Conjoin
    // `<soft_delete_column> IS NULL` with the caller filter (which already carries
    // the tenant/project isolation predicates); `.and()` keeps the tree flat.
    // Malformed soft-delete metadata fails closed via the pushed error below.
    // `include_deleted` drops only the predicate; the metadata is still checked.
    let soft_delete_column = resolve_soft_delete_column(table, &allowed, &mut errors);
    errors.extend(include_deleted_error(table, request.include_deleted));
    if let Some(column) = soft_delete_column.filter(|_| !request.include_deleted) {
        let live_rows = LogicalFilter::IsNull(column);
        filter = Some(match filter {
            Some(existing) => existing.and(live_rows),
            None => live_rows,
        });
    }
    if !errors.is_empty() {
        return Err(errors);
    }

    const MAX_QUERY_LIMIT: i32 = 100_000;
    let pagination = (request.limit > 0).then(|| LogicalPagination {
        limit: Some(request.limit.min(MAX_QUERY_LIMIT) as u32),
        ..Default::default()
    });

    Ok(LogicalRead {
        message_type: request.message_type.clone(),
        filter,
        projection: Some(LogicalProjection::fields(selected_columns)),
        sort,
        include: Vec::new(),
        pagination,
    })
}

fn build_select_query_plan_uncached(
    manifest: &CatalogManifest,
    request: &SelectPlanRequest,
) -> QueryPlan {
    let table = match resolve_table_for_message(manifest, &request.message_type) {
        Ok(table) => table,
        Err(error) => {
            return QueryPlan {
                errors: vec![error.to_string()],
                ..QueryPlan::default()
            };
        }
    };

    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".to_string());
    }
    if request.context.purpose.trim().is_empty() {
        errors.push("purpose is required".to_string());
    }
    if !has_scope(&request.context, "udb:read") {
        errors.push("scope udb:read is required".to_string());
    }
    // C22: per-table ABAC — a table declaring `required_scope` demands it IN
    // ADDITION to the coarse `udb:read` gate.
    errors.extend(table_required_scope_error(&request.context, table));

    let allowed = allowed_columns(table);
    // #117: resolve proto `field_name` aliases to physical `column_name`s before
    // validation/emission, so a column override (`field_name != column_name`)
    // doesn't reject a valid request or build SQL against the wrong column.
    let resolver = column_resolver(table);
    let filter = normalize_filter_keys(&resolver, &request.filter);
    let selected_columns = if request.fields.is_empty() {
        table
            .columns
            .iter()
            // Exclude PII and encrypted columns from the implicit SELECT *.
            // Callers must explicitly request PII fields; mask_in_logs controls
            // log redaction only, not access control.
            .filter(|column| !omitted_from_default_projection(column))
            .map(|column| column.column_name.clone())
            .collect::<Vec<_>>()
    } else {
        request
            .fields
            .iter()
            .map(|field| resolve_column(&resolver, field))
            .inspect(|field| {
                if !allowed.contains(field) {
                    errors.push(format!("unknown selected field {}", field));
                }
            })
            .collect::<Vec<_>>()
    };

    let mut parameter_columns = Vec::new();
    let backend_kind = effective_sql_backend(&request.context);
    let encrypted = encrypted_filter_columns(table);
    let mut compiled_filter = compile_filter_predicates(
        &filter,
        &allowed,
        &encrypted,
        &mut errors,
        &mut parameter_columns,
        1,
        &backend_kind,
    );
    let filter_columns = filter_columns(&filter, &allowed, &mut errors);
    let mandatory_columns = mandatory_and_columns(&filter, &allowed);
    let sort_columns = request
        .sort
        .iter()
        .map(|sort| resolve_column(&resolver, &sort.field))
        .inspect(|field| {
            if !allowed.contains(field) {
                errors.push(format!("unknown sort field {}", field));
            }
        })
        .collect::<Vec<_>>();
    let tenant_column = tenant_column(table);
    if tenant_column.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !mandatory_columns.contains(&tenant_column) {
        errors.push(format!(
            "tenant isolation requires filter on {}",
            tenant_column
        ));
    }
    // Project isolation (mirrors tenant): when the table declares a project key,
    // the read must filter on it so a query cannot span projects.
    let project_column = project_column(table);
    if !project_column.is_empty() && !mandatory_columns.contains(&project_column) {
        errors.push(format!(
            "project isolation requires filter on {}",
            project_column
        ));
    }

    // #4 soft-delete-read-scope-gap: exclude tombstoned rows from ordinary reads
    // by default. Inject `<soft_delete_column> IS NULL` into the mandatory
    // conjunction so it composes with the caller filter (including a top-level
    // `$or`, which `compile_filter_predicates` already parenthesizes), the
    // tenant/project mandatory filters, and the LIMIT below. The predicate binds
    // no parameter, so `$N` numbering is unchanged. Malformed soft-delete metadata
    // fails closed via the pushed error rather than leaking deleted rows.
    // `include_deleted` leaves the predicate out (the metadata is still checked,
    // and the request is refused on an entity without soft delete).
    let soft_delete_predicate = resolve_soft_delete_column(table, &allowed, &mut errors)
        .filter(|_| !request.include_deleted)
        .map(|column| format!("{} IS NULL", qi(&column)));
    errors.extend(include_deleted_error(table, request.include_deleted));
    // The checks above only prove the caller MENTIONED the isolation columns;
    // the values are caller-supplied. This SQL is served whenever the bridged
    // emitter declines a filter shape (`$contains`, `$has_key`, …) or is
    // switched off, so it must carry the verified scope itself, exactly as
    // Update/Delete do — otherwise `{tenant_id: <victim>}` reads that tenant.
    let context_parameter_values = append_verified_scope_predicates(
        &mut compiled_filter.sql,
        &mut parameter_columns,
        &tenant_column,
        &project_column,
        &request.context,
    );

    let mut sql = format!(
        "SELECT {} FROM {}.{}",
        if selected_columns.is_empty() {
            "*".to_string()
        } else {
            quote_list(&selected_columns)
        },
        qi(&table.schema),
        qi(&table.table)
    );
    let mut where_fragments = Vec::new();
    if !compiled_filter.sql.is_empty() {
        where_fragments.push(compiled_filter.sql.clone());
    }
    if let Some(predicate) = soft_delete_predicate {
        where_fragments.push(predicate);
    }
    if !where_fragments.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_fragments.join(" AND "));
    }
    if !request.sort.is_empty() {
        sql.push_str(" ORDER BY ");
        sql.push_str(
            &request
                .sort
                .iter()
                .map(|sort| {
                    format!(
                        "{} {}",
                        qi(&resolve_column(&resolver, &sort.field)),
                        if sort.descending { "DESC" } else { "ASC" }
                    )
                })
                .collect::<Vec<_>>()
                .join(", "),
        );
    }
    // Cap LIMIT to prevent DoS via arbitrarily large result sets.
    // Callers that need full table scans should use pagination or streaming.
    const MAX_QUERY_LIMIT: i32 = 100_000;
    if request.limit > 0 {
        sql.push_str(&format!(" LIMIT {}", request.limit.min(MAX_QUERY_LIMIT)));
    }

    QueryPlan {
        resource_uri: format!("sql://{}/{}", table.schema, table.table),
        schema: table.schema.clone(),
        table: table.table.clone(),
        selected_columns,
        filter_columns,
        sort_columns,
        tenant_column,
        masked_columns: masked_columns(table),
        cache_key_pattern: cache_key_pattern(manifest, table),
        sql,
        parameter_columns,
        context_parameter_values,
        errors,
    }
}

pub fn build_upsert_plan(
    manifest: &CatalogManifest,
    request: &UpsertPlanRequest,
) -> SqlOperationPlan {
    let table = match resolve_table_for_message(manifest, &request.message_type) {
        Ok(table) => table,
        Err(error) => {
            return SqlOperationPlan {
                operation: "upsert".to_string(),
                errors: vec![error.to_string()],
                ..SqlOperationPlan::default()
            };
        }
    };

    let mut errors = validate_write_context(&request.context);
    // C22: per-table ABAC on the write path.
    errors.extend(table_required_scope_error(&request.context, table));
    errors.extend(global_table_write_error(&request.context, table));
    let allowed = allowed_columns(table);
    // #117: resolve proto `field_name` aliases (record keys, conflict fields) to
    // physical `column_name`s. Idempotent on already-physical names; the runtime
    // applies the same `normalize_record_keys` before binding values.
    let resolver = column_resolver(table);
    let Some(record) = request.record.as_object() else {
        return SqlOperationPlan {
            operation: "upsert".to_string(),
            resource_uri: format!("sql://{}/{}", table.schema, table.table),
            errors: vec!["record must be a JSON object".to_string()],
            ..SqlOperationPlan::default()
        };
    };

    let mut parameter_columns = Vec::new();
    for key in record.keys() {
        let column = resolve_column(&resolver, key);
        if !allowed.contains(&column) {
            errors.push(format!("unknown record field {}", key));
        } else if !is_server_owned_column(table, &column) {
            parameter_columns.push(column);
        }
    }
    parameter_columns.sort();
    parameter_columns.dedup();

    let tenant = tenant_column(table);
    if tenant.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !parameter_columns.contains(&tenant) {
        errors.push(format!("tenant isolation requires record field {}", tenant));
    }
    // Look up the tenant value case-insensitively: `record.get(&tenant)` uses the
    // lowercase manifest column name, but JSON keys arrive in original case, so a
    // `{"TenantId": …}` payload would miss the lookup and SKIP this mismatch check
    // — letting a foreign tenant_id through. Match any key whose lowercase equals
    // the tenant column.
    if !tenant.is_empty()
        && let Some(tenant_value) = record
            .iter()
            .find(|(key, _)| resolve_column(&resolver, key) == tenant)
            .and_then(|(_, value)| value.as_str())
        && tenant_value != request.context.tenant_id
    {
        errors.push("record tenant_id must match RequestContext.tenant_id".to_string());
    }

    // Project isolation (mirrors tenant). When the request carries a project_id
    // and the table has a project key, the record must include it and the value
    // must match the request context — preventing cross-project upserts. Gated on
    // a non-empty context project_id so single-project deployments are unaffected.
    let project = project_column(table);
    if !project.is_empty() && !request.context.project_id.is_empty() {
        if !parameter_columns.contains(&project) {
            errors.push(format!(
                "project isolation requires record field {}",
                project
            ));
        }
        if let Some(project_value) = record
            .iter()
            .find(|(key, _)| resolve_column(&resolver, key) == project)
            .and_then(|(_, value)| value.as_str())
            && project_value != request.context.project_id
        {
            errors.push("record project_id must match RequestContext.project_id".to_string());
        }
    }

    let conflict_columns = if request.conflict_fields.is_empty() {
        table.primary_key.clone()
    } else {
        request
            .conflict_fields
            .iter()
            .map(|field| resolve_column(&resolver, field))
            .collect::<Vec<_>>()
    };
    if !request.insert_only && conflict_columns.is_empty() {
        errors.push("upsert requires conflict_fields or a manifest primary key".to_string());
    }
    for column in &conflict_columns {
        if !allowed.contains(column) {
            errors.push(format!("unknown conflict field {}", column));
        }
    }
    if !request.insert_only
        && !conflict_columns.is_empty()
        && !conflict_target_is_unique(table, &conflict_columns)
    {
        errors.push(format!(
            "conflict_fields ({}) must match the primary key or a declared unique index \
             (upsert ON CONFLICT needs a unique constraint on exactly those columns); \
             valid conflict targets: {}",
            conflict_columns.join(", "),
            describe_valid_conflict_targets(table),
        ));
    }
    if !request.insert_only {
        errors.extend(unmatchable_partitioned_conflict_target_error(
            table,
            &conflict_columns,
        ));
    }

    // Cross-tenant takeover guard. The conflict arbiter is usually the primary
    // key, which is unique across ALL tenants, so without a guard an upsert
    // naming another tenant's id would rewrite that row (including its tenant
    // column) into the caller's tenant. The tenant/project columns are never
    // reassigned on conflict, and DO UPDATE only fires when the conflicting row
    // already belongs to the scope being written; otherwise it affects 0 rows
    // and the runtime refuses the write (see `upsert_scope_guard_refusal`).
    let isolation_columns = [tenant.as_str(), project.as_str()]
        .into_iter()
        .filter(|column| !column.is_empty() && parameter_columns.iter().any(|p| p == column))
        .map(str::to_string)
        .collect::<Vec<_>>();
    let update_columns = parameter_columns
        .iter()
        .filter(|column| {
            !conflict_columns.contains(column)
                && !is_update_excluded_column(table, column)
                && !isolation_columns.contains(column)
        })
        .cloned()
        .collect::<Vec<_>>();
    // Array columns get the declared array cast (`$n::DATE[]`): BeginTx and the
    // planner write path bind a JSON list as text[], which PostgreSQL will not
    // assign to a date[] / time[] / inet[] column. Scalar placeholders stay
    // bare here (their typed binds already match the column).
    let casts_array_placeholders = effective_sql_backend(&request.context) == BackendKind::Postgres;
    let values = parameter_columns
        .iter()
        .enumerate()
        .map(|(offset, column)| {
            let placeholder = format!("${}", offset + 1);
            match column_sql_type(table, column) {
                Some(sql_type) if casts_array_placeholders => {
                    crate::ir::compile::postgres::cast_placeholder_to_column_type(
                        sql_type,
                        &placeholder,
                    )
                }
                _ => placeholder,
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut assignments = update_columns
        .iter()
        .map(|column| format!("{} = EXCLUDED.{}", qi(column), qi(column)))
        .collect::<Vec<_>>();
    // Soft-delete tables: an upsert onto a tombstoned key revives the row. The
    // conflict arbiter still matches the tombstoned row, so without clearing the
    // tombstone the write would report `affected=1` on a row every read hides.
    // A caller that writes the tombstone column explicitly keeps its own value.
    if table.soft_delete
        && let Some(soft_delete_column) = resolve_soft_delete_column(table, &allowed, &mut errors)
        && !parameter_columns.contains(&soft_delete_column)
    {
        assignments.push(format!("{} = NULL", qi(&soft_delete_column)));
    }
    let scope_guard = isolation_columns
        .iter()
        .map(|column| {
            format!(
                "{}.{} IS NOT DISTINCT FROM EXCLUDED.{}",
                qi(&table.table),
                qi(column),
                qi(column)
            )
        })
        .collect::<Vec<_>>();
    if assignments.is_empty()
        && let Some(column) = isolation_columns.first()
    {
        // Nothing else to update: a no-op assignment (equal under the guard)
        // keeps DO UPDATE so a same-scope replay still reports its row and a
        // foreign-scope conflict still affects 0 rows.
        assignments.push(format!("{} = EXCLUDED.{}", qi(column), qi(column)));
    }
    let on_conflict = if assignments.is_empty() {
        "DO NOTHING".to_string()
    } else if scope_guard.is_empty() {
        format!("DO UPDATE SET {}", assignments.join(", "))
    } else {
        format!(
            "DO UPDATE SET {} WHERE {}",
            assignments.join(", "),
            scope_guard.join(" AND ")
        )
    };
    let returning = if request.return_record {
        " RETURNING *"
    } else {
        ""
    };
    let mut sql = format!(
        "INSERT INTO {}.{} ({}) VALUES ({})",
        qi(&table.schema),
        qi(&table.table),
        quote_list(&parameter_columns),
        values,
    );
    if !request.insert_only {
        sql.push_str(&format!(
            " ON CONFLICT ({}) {}",
            quote_list(&conflict_columns),
            on_conflict,
        ));
    }
    sql.push_str(returning);

    SqlOperationPlan {
        operation: "upsert".to_string(),
        resource_uri: format!("sql://{}/{}", table.schema, table.table),
        sql,
        parameter_columns,
        conflict_columns,
        cache_policy: build_cache_policy_plan(
            manifest,
            &CachePolicyRequest {
                message_type: request.message_type.clone(),
                operation: "upsert".to_string(),
                bypass_write: request.bypass_cache_write,
                ..CachePolicyRequest::default()
            },
        ),
        audit_event_type: "udb.sql.upsert".to_string(),
        errors,
        ..SqlOperationPlan::default()
    }
}

/// Convert the data-plane Upsert planner input into a neutral write while
/// preserving the wrapper's validation boundary (scope, tenant/project binding,
/// server-owned column exclusion, conflict uniqueness, and return shape).
pub(crate) fn build_upsert_logical_write(
    manifest: &CatalogManifest,
    request: &UpsertPlanRequest,
) -> Result<LogicalWrite, Vec<String>> {
    let table = resolve_table_for_message(manifest, &request.message_type)
        .map_err(|error| vec![error.to_string()])?;
    // A soft-delete table must clear the tombstone when an upsert lands on a
    // tombstoned key (see `build_upsert_plan`); neutral IR has no assignment for
    // a column the record does not carry, so decline and let the planner SQL
    // (which the served path falls back to) emit the revive.
    if table.soft_delete && !request.insert_only {
        return Err(vec![format!(
            "soft-delete table {}.{} does not lower to a neutral upsert; \
             the planner upsert revives a tombstoned row instead",
            table.schema, table.table
        )]);
    }

    let mut errors = validate_write_context(&request.context);
    // C22: per-table ABAC on the write path.
    errors.extend(table_required_scope_error(&request.context, table));
    errors.extend(global_table_write_error(&request.context, table));
    let allowed = allowed_columns(table);
    let resolver = column_resolver(table);
    let Some(record) = request.record.as_object() else {
        return Err(vec!["record must be a JSON object".to_string()]);
    };

    let mut logical_record: LogicalRecord = BTreeMap::new();
    for (key, value) in record {
        let column = resolve_column(&resolver, key);
        if !allowed.contains(&column) {
            errors.push(format!("unknown record field {}", key));
        } else if !is_server_owned_column(table, &column) {
            logical_record.insert(column, logical_value_from_json(value));
        }
    }
    if logical_record.is_empty() {
        errors.push("upsert requires at least one client-writable record field".to_string());
    }

    let record_columns = logical_record.keys().cloned().collect::<Vec<_>>();
    let tenant = tenant_column(table);
    if tenant.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !record_columns.contains(&tenant) {
        errors.push(format!("tenant isolation requires record field {}", tenant));
    }
    if !tenant.is_empty()
        && let Some(LogicalValue::String(tenant_value)) = logical_record.get(&tenant)
        && tenant_value != &request.context.tenant_id
    {
        errors.push("record tenant_id must match RequestContext.tenant_id".to_string());
    }

    let project = project_column(table);
    if !project.is_empty() && !request.context.project_id.is_empty() {
        if !record_columns.contains(&project) {
            errors.push(format!(
                "project isolation requires record field {}",
                project
            ));
        }
        if let Some(LogicalValue::String(project_value)) = logical_record.get(&project)
            && project_value != &request.context.project_id
        {
            errors.push("record project_id must match RequestContext.project_id".to_string());
        }
    }

    let conflict_columns = if request.conflict_fields.is_empty() {
        table.primary_key.clone()
    } else {
        request
            .conflict_fields
            .iter()
            .map(|field| resolve_column(&resolver, field))
            .collect::<Vec<_>>()
    };
    if !request.insert_only && conflict_columns.is_empty() {
        errors.push("upsert requires conflict_fields or a manifest primary key".to_string());
    }
    for column in &conflict_columns {
        if !allowed.contains(column) {
            errors.push(format!("unknown conflict field {}", column));
        }
    }
    if !request.insert_only
        && !conflict_columns.is_empty()
        && !conflict_target_is_unique(table, &conflict_columns)
    {
        errors.push(format!(
            "conflict_fields ({}) must match the primary key or a declared unique index \
             (upsert ON CONFLICT needs a unique constraint on exactly those columns); \
             valid conflict targets: {}",
            conflict_columns.join(", "),
            describe_valid_conflict_targets(table),
        ));
    }
    if !request.insert_only {
        errors.extend(unmatchable_partitioned_conflict_target_error(
            table,
            &conflict_columns,
        ));
    }

    let update_columns = record_columns
        .iter()
        .filter(|column| {
            !conflict_columns.contains(column) && !is_update_excluded_column(table, column)
        })
        .cloned()
        .collect::<Vec<_>>();
    let uses_primary_conflict =
        request.conflict_fields.is_empty() || conflict_columns == table.primary_key;
    let conflict = if request.insert_only {
        ConflictStrategy::Error
    } else if update_columns.is_empty() {
        if !uses_primary_conflict {
            errors.push(
                "neutral IR cannot represent alternate-unique ON CONFLICT DO NOTHING yet"
                    .to_string(),
            );
        }
        ConflictStrategy::Ignore
    } else if uses_primary_conflict {
        ConflictStrategy::update(update_columns)
    } else {
        ConflictStrategy::update_on(update_columns, conflict_columns.clone())
    };

    if !errors.is_empty() {
        return Err(errors);
    }

    let return_fields = if request.return_record {
        table
            .columns
            .iter()
            .map(|column| column.column_name.clone())
            .collect()
    } else {
        Vec::new()
    };

    Ok(LogicalWrite {
        message_type: request.message_type.clone(),
        records: vec![logical_record],
        conflict,
        return_fields,
    })
}

/// Build the IR→SQL plan for a typed Delete.
///
/// #3 soft-delete-is-hard-delete: when the resolved table is annotated
/// `soft_delete`, the emitted statement is NOT a physical `DELETE` but an
/// `UPDATE … SET <soft_delete_column> = NOW()` that stamps a live row's
/// declared tombstone column using the SAME WHERE/tenant/project predicate the
/// physical delete would have used. The SET clause binds no parameter, so
/// `parameter_columns` and the `$N` filter numbering are byte-identical to the
/// physical-delete plan — the compare-and-swap precondition (enforced upstream
/// on the same normalized filter), tenant/project isolation, and the
/// affected-rows contract are all preserved. Malformed soft-delete metadata
/// fails closed (see [`resolve_soft_delete_column`]) and NEVER degrades to a
/// physical `DELETE`.
/// AND the VERIFIED caller tenant/project onto a planner-built WHERE clause.
///
/// The planner only checks that the caller MENTIONED the isolation columns
/// (`mandatory_and_columns`); the values in that filter are caller-supplied, so
/// presence alone lets `{tenant_id: <victim>}` address another tenant's rows.
///
/// On PostgreSQL the compiler predicate is the real isolation boundary: tables
/// are `enable_rls` but NOT `force_rls` by default and the broker connects as
/// the table owner, so DB row-level security is bypassed at runtime. Planner
/// SQL never passes through `ir::compile`, and several served paths reach it —
/// the BeginTx apply loop, the soft-delete fallback the bridged emitter
/// declines, Select filter shapes the bridged emitter declines, and Update,
/// which has no bridged emitter at all. Each must therefore carry the scope itself,
/// so a cross-tenant or cross-project filter matches ZERO rows.
///
/// Returns the values to bind, in the order their columns were appended to
/// `parameter_columns`. Appends nothing to an empty WHERE — callers reject an
/// unbounded mutation before this point.
fn append_verified_scope_predicates(
    sql: &mut String,
    parameter_columns: &mut Vec<String>,
    tenant_column: &str,
    project_column: &str,
    context: &RequestContext,
) -> Vec<String> {
    let mut bound = Vec::new();
    if sql.is_empty() {
        return bound;
    }
    for (column, value) in [
        (tenant_column, context.tenant_id.trim()),
        (project_column, context.project_id.trim()),
    ] {
        if column.is_empty() || value.is_empty() {
            continue;
        }
        let param = parameter_columns.len() + 1;
        sql.push_str(&format!(" AND {} = ${}", qi(column), param));
        parameter_columns.push(column.to_string());
        bound.push(value.to_string());
    }
    bound
}

pub fn build_delete_plan(
    manifest: &CatalogManifest,
    request: &DeletePlanRequest,
) -> SqlOperationPlan {
    let table = match resolve_table_for_message(manifest, &request.message_type) {
        Ok(table) => table,
        Err(error) => {
            return SqlOperationPlan {
                operation: "delete".to_string(),
                errors: vec![error.to_string()],
                ..SqlOperationPlan::default()
            };
        }
    };

    let mut errors = validate_write_context(&request.context);
    // C22: per-table ABAC on the write path.
    errors.extend(table_required_scope_error(&request.context, table));
    errors.extend(global_table_write_error(&request.context, table));
    let allowed = allowed_columns(table);
    // #117: resolve proto `field_name` aliases in the delete filter.
    let resolver = column_resolver(table);
    let filter = normalize_filter_keys(&resolver, &request.filter);
    let mut parameter_columns = Vec::new();
    let backend_kind = effective_sql_backend(&request.context);
    let encrypted = encrypted_filter_columns(table);
    let mut compiled = compile_filter_predicates(
        &filter,
        &allowed,
        &encrypted,
        &mut errors,
        &mut parameter_columns,
        1,
        &backend_kind,
    );
    let filter_columns = filter_columns(&filter, &allowed, &mut errors);
    let mandatory_columns = mandatory_and_columns(&filter, &allowed);
    let tenant = tenant_column(table);
    if tenant.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !mandatory_columns.contains(&tenant) {
        errors.push(format!("tenant isolation requires filter on {}", tenant));
    }
    let project = project_column(table);
    if !project.is_empty() && !mandatory_columns.contains(&project) {
        errors.push(format!("project isolation requires filter on {}", project));
    }
    if compiled.sql.is_empty() {
        errors.push("delete requires at least one safe filter predicate".to_string());
    }
    // The bridged neutral-IR emitter carries the verified scope for a hard
    // delete, but it DECLINES every soft-delete table (see
    // `build_delete_logical_delete`), and the BeginTx apply loop never consults
    // it at all — both land on this SQL, which until now trusted the caller's
    // own tenant/project values. Append the verified scope here so all three
    // consumers inherit it.
    let context_parameter_values = append_verified_scope_predicates(
        &mut compiled.sql,
        &mut parameter_columns,
        &tenant,
        &project,
        &request.context,
    );
    // #3: resolve the tombstone column (fail-closed on malformed metadata) BEFORE
    // emitting anything, so a soft-delete table can never fall through to a
    // physical DELETE.
    let soft_delete_column = resolve_soft_delete_column(table, &allowed, &mut errors);
    let where_clause = if compiled.sql.is_empty() {
        "FALSE".to_string()
    } else {
        compiled.sql
    };
    let sql = match (table.soft_delete, &soft_delete_column) {
        // Not a soft-delete table: ordinary physical delete (unchanged behavior).
        (false, _) => format!(
            "DELETE FROM {}.{} WHERE {}",
            qi(&table.schema),
            qi(&table.table),
            where_clause
        ),
        // Soft-delete table, valid metadata: stamp only live rows. A tombstone
        // is absent from ordinary reads and must not count as another deletion.
        // Group the caller predicate so OR cannot bypass the live-row guard.
        (true, Some(column)) => format!(
            "UPDATE {}.{} SET {} = NOW() WHERE ({}) AND {} IS NULL",
            qi(&table.schema),
            qi(&table.table),
            qi(column),
            where_clause,
            qi(column)
        ),
        // Soft-delete table, MALFORMED metadata: an error is already queued, so
        // fail closed with an inert (never-matching) UPDATE — we must never emit
        // a physical DELETE for a table declared soft-delete.
        (true, None) => {
            let inert = table.soft_delete_column.trim();
            let inert = if inert.is_empty() {
                "deleted_at"
            } else {
                inert
            };
            format!(
                "UPDATE {}.{} SET {} = NOW() WHERE FALSE",
                qi(&table.schema),
                qi(&table.table),
                qi(inert)
            )
        }
    };

    SqlOperationPlan {
        operation: "delete".to_string(),
        resource_uri: format!("sql://{}/{}", table.schema, table.table),
        sql,
        parameter_columns,
        filter_columns,
        cache_policy: build_cache_policy_plan(
            manifest,
            &CachePolicyRequest {
                message_type: request.message_type.clone(),
                operation: "delete".to_string(),
                ..CachePolicyRequest::default()
            },
        ),
        audit_event_type: "udb.sql.delete".to_string(),
        context_parameter_values,
        errors,
        ..SqlOperationPlan::default()
    }
}

/// Compile the partial-update verb: `UPDATE s.t SET a=$1[, cnt=cnt+$2] WHERE …`.
/// SET parameters come FIRST ($1..$k in `parameter_columns` order: changes then
/// increments), the filter predicate's parameters start at $k+1 — the executor
/// binds `changes ++ increments ++ filter` values in exactly that order. Shares
/// every safety property with the delete plan: field-name aliasing, tenant AND
/// project isolation on the MANDATORY column set, safe-predicate requirement,
/// and the encrypted-filter posture of `compile_filter_predicates`. Isolation
/// and primary-key columns are IMMUTABLE through this verb (identity changes
/// belong to Upsert), and increment columns must not also appear in `changes`.
pub fn build_update_plan(
    manifest: &CatalogManifest,
    request: &UpdatePlanRequest,
) -> SqlOperationPlan {
    let table = match resolve_table_for_message(manifest, &request.message_type) {
        Ok(table) => table,
        Err(error) => {
            return SqlOperationPlan {
                operation: "update".to_string(),
                errors: vec![error.to_string()],
                ..SqlOperationPlan::default()
            };
        }
    };

    let mut errors = validate_write_context(&request.context);
    // C22: per-table ABAC on the write path.
    errors.extend(table_required_scope_error(&request.context, table));
    errors.extend(global_table_write_error(&request.context, table));
    let allowed = allowed_columns(table);
    let resolver = column_resolver(table);
    let filter = normalize_filter_keys(&resolver, &request.filter);

    // ── SET clause: changes (typed binds by column) then increments ──────────
    let tenant = tenant_column(table);
    let project = project_column(table);
    let immutable: BTreeSet<String> = table
        .primary_key
        .iter()
        .cloned()
        .chain([tenant.clone(), project.clone()])
        .chain(
            table
                .columns
                .iter()
                .filter(|column| column.exclude_from_update || column.generated)
                .map(|column| column.column_name.clone()),
        )
        .filter(|column| !column.is_empty())
        .collect();
    let mut set_fragments: Vec<String> = Vec::new();
    let mut parameter_columns: Vec<String> = Vec::new();
    let mut next_param = 1usize;
    // `$n::TYPE` is Postgres syntax; every other SQL backend keeps the bare
    // placeholder it emits today.
    let update_casts_placeholders =
        effective_sql_backend(&request.context) == BackendKind::Postgres;
    // NORMALIZE-then-SORT: the executor rebuilds the bind-value order from the
    // normalized physical column names (BTreeMap iteration), so the plan must
    // order SET parameters by the NORMALIZED name — sorting raw keys would
    // diverge whenever a field alias sorts differently from its column.
    for (normalized, key) in normalized_update_changes(&request.changes, &resolver, &mut errors) {
        if !allowed.contains(&normalized) {
            errors.push(format!("unknown update column {key}"));
            continue;
        }
        if immutable.contains(&normalized) {
            errors.push(format!(
                "column {normalized} is immutable through Update (primary key, tenant, project, generated or exclude_from_update); use Upsert for identity changes"
            ));
            continue;
        }
        // Cast the assignment placeholder to the target column type, exactly as
        // the Postgres IR compiler does for the bridged SELECT/UPSERT/DELETE
        // paths. `Update` has no bridged emitter, so without this a column type
        // with no assignment cast from a bound `text` parameter — PostGIS
        // `GEOGRAPHY`/`GEOMETRY`, `INET`/`CIDR`/`MACADDR` — fails the statement
        // with SQLSTATE 42804, which is what made every served point move fail.
        // Sharing one classifier keeps Update and Upsert from drifting apart.
        let placeholder = format!("${next_param}");
        let placeholder = match column_sql_type(table, &normalized) {
            Some(sql_type) if update_casts_placeholders => {
                crate::ir::compile::postgres::cast_placeholder_to_column_type(
                    sql_type,
                    &placeholder,
                )
            }
            _ => placeholder,
        };
        set_fragments.push(format!("{} = {placeholder}", qi(&normalized)));
        parameter_columns.push(normalized);
        next_param += 1;
    }
    let change_columns: BTreeSet<String> = parameter_columns.iter().cloned().collect();
    for (column, _delta) in &request.increments {
        let normalized = resolver
            .get(&column.to_ascii_lowercase())
            .cloned()
            .unwrap_or_else(|| column.to_ascii_lowercase());
        if !allowed.contains(&normalized) {
            errors.push(format!("unknown increment column {column}"));
            continue;
        }
        if immutable.contains(&normalized) {
            errors.push(format!("column {normalized} is immutable through Update"));
            continue;
        }
        if change_columns.contains(&normalized) {
            errors.push(format!(
                "column {normalized} appears in both changes and increments"
            ));
            continue;
        }
        set_fragments.push(format!(
            "{col} = COALESCE({col}, 0) + ${next_param}",
            col = qi(&normalized)
        ));
        parameter_columns.push(normalized);
        next_param += 1;
    }
    if set_fragments.is_empty() {
        errors.push("update requires at least one change or increment".to_string());
    }

    // ── WHERE clause: identical machinery + isolation posture to delete ──────
    let backend_kind = effective_sql_backend(&request.context);
    let encrypted = encrypted_filter_columns(table);
    let mut compiled = compile_filter_predicates(
        &filter,
        &allowed,
        &encrypted,
        &mut errors,
        &mut parameter_columns,
        next_param,
        &backend_kind,
    );
    let filter_columns = filter_columns(&filter, &allowed, &mut errors);
    let mandatory_columns = mandatory_and_columns(&filter, &allowed);
    if tenant.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !mandatory_columns.contains(&tenant) {
        errors.push(format!("tenant isolation requires filter on {}", tenant));
    }
    if !project.is_empty() && !mandatory_columns.contains(&project) {
        errors.push(format!("project isolation requires filter on {}", project));
    }
    if compiled.sql.is_empty() {
        errors.push("update requires at least one safe filter predicate".to_string());
    }

    // RLS1 defense-in-depth: the legacy update planner trusts the body filter's
    // tenant value, so a served Update authenticated as tenant A that names a
    // FOREIGN tenant in the filter would mass-update B's rows. Append the
    // VERIFIED caller-tenant predicate (mirrors the select/delete IR-bridge
    // backstop) so a cross-tenant filter matches ZERO rows. `runtime.update`
    // binds the value from the verified context, keyed by this appended param
    // (`parameter_columns.len() + 1`).
    // Update has no bridged neutral-IR emitter at all, so this is its ONLY
    // isolation boundary. It previously scoped the tenant but not the project,
    // which let a caller in one project update another project's rows inside
    // its own tenant; the shared helper binds both.
    let context_parameter_values = append_verified_scope_predicates(
        &mut compiled.sql,
        &mut parameter_columns,
        &tenant,
        &project,
        &request.context,
    );

    // A deleted row is absent to Select and Delete, so it is absent here too, and the
    // caller gets the same not-found. Grouping stops an OR bypassing the guard. An
    // Update that writes the tombstone column itself addresses the tombstone on
    // purpose, which is how a row is restored. Malformed metadata fails closed.
    let soft_delete_column = resolve_soft_delete_column(table, &allowed, &mut errors);
    let where_clause = if compiled.sql.is_empty() {
        "FALSE".to_string()
    } else {
        match soft_delete_column.filter(|column| !change_columns.contains(column)) {
            Some(column) => format!("({}) AND {} IS NULL", compiled.sql, qi(&column)),
            None => compiled.sql,
        }
    };
    let sql = format!(
        "UPDATE {}.{} SET {} WHERE {}{}",
        qi(&table.schema),
        qi(&table.table),
        set_fragments.join(", "),
        where_clause,
        if request.return_record {
            " RETURNING *"
        } else {
            ""
        },
    );

    SqlOperationPlan {
        operation: "update".to_string(),
        resource_uri: format!("sql://{}/{}", table.schema, table.table),
        sql,
        parameter_columns,
        filter_columns,
        cache_policy: build_cache_policy_plan(
            manifest,
            &CachePolicyRequest {
                message_type: request.message_type.clone(),
                operation: "update".to_string(),
                ..CachePolicyRequest::default()
            },
        ),
        audit_event_type: "udb.sql.update".to_string(),
        context_parameter_values,
        errors,
        ..SqlOperationPlan::default()
    }
}

/// Normalize an Update `changes` object into `(physical_column, raw_key)`
/// pairs SORTED by physical column — the shared ordering contract between
/// [`build_update_plan`] (which numbers the SET parameters) and the executor
/// (which binds the values). Duplicate normalizations (a field alias and its
/// physical column both present) are an error, not a silent overwrite.
pub fn normalized_update_changes(
    changes: &Value,
    resolver: &std::collections::HashMap<String, String>,
    errors: &mut Vec<String>,
) -> Vec<(String, String)> {
    let mut out: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    match changes {
        Value::Object(map) => {
            for key in map.keys() {
                let normalized = resolver
                    .get(&key.to_ascii_lowercase())
                    .cloned()
                    .unwrap_or_else(|| key.to_ascii_lowercase());
                if let Some(previous) = out.insert(normalized.clone(), key.clone()) {
                    errors.push(format!(
                        "update changes name column {normalized} twice ({previous} and {key})"
                    ));
                }
            }
        }
        Value::Null => {}
        _ => errors.push("update changes must be a JSON object of column -> value".to_string()),
    }
    out.into_iter().collect()
}

/// Convert the data-plane Delete planner input into the canonical neutral
/// delete shape. The bridge keeps the data-plane tenant/project/scope checks and
/// refuses unbounded or planner-only Postgres filters rather than downgrading
/// them to a broader delete.
pub(crate) fn build_delete_logical_delete(
    manifest: &CatalogManifest,
    request: &DeletePlanRequest,
) -> Result<LogicalDelete, Vec<String>> {
    let table = resolve_table_for_message(manifest, &request.message_type)
        .map_err(|error| vec![error.to_string()])?;

    // #3: a soft-delete table must NOT lower to a neutral hard `DELETE`. Decline
    // so the served delete path (`bridged_pg_delete_statement` → `.ok()?`) falls
    // back to the planner's soft-delete UPDATE in `build_delete_plan`; direct
    // callers get a clear routing error instead of a silent physical delete.
    if table.soft_delete {
        return Err(vec![format!(
            "soft-delete table {}.{} does not lower to a neutral hard delete; \
             the planner emits a soft-delete UPDATE instead",
            table.schema, table.table
        )]);
    }

    let mut errors = validate_write_context(&request.context);
    // C22: per-table ABAC on the write path.
    errors.extend(table_required_scope_error(&request.context, table));
    errors.extend(global_table_write_error(&request.context, table));
    let allowed = allowed_columns(table);
    let resolver = column_resolver(table);
    let filter_json = normalize_filter_keys(&resolver, &request.filter);
    // Validate fields (incl. unknowns nested inside $or) via the broad scan, then
    // use the MANDATORY set for isolation (X-4) — the broad set counts a column
    // inside an $or branch, which does not isolate.
    let _ = filter_columns(&filter_json, &allowed, &mut errors);
    let mandatory_columns = mandatory_and_columns(&filter_json, &allowed);

    let tenant = tenant_column(table);
    if tenant.is_empty() {
        if table_requires_tenant_column(table) {
            errors.push(unresolved_tenant_column_error(table));
        }
    } else if !mandatory_columns.contains(&tenant) {
        errors.push(format!("tenant isolation requires filter on {}", tenant));
    }
    let project = project_column(table);
    if !project.is_empty() && !mandatory_columns.contains(&project) {
        errors.push(format!("project isolation requires filter on {}", project));
    }

    let postgres_escapes = effective_sql_backend(&request.context) == BackendKind::Postgres;
    let filter =
        logical_filter_from_planner_json(&filter_json, &allowed, &mut errors, postgres_escapes);
    if filter.is_none() {
        errors.push("delete requires at least one safe filter predicate".to_string());
    }
    if !errors.is_empty() {
        return Err(errors);
    }

    Ok(LogicalDelete {
        message_type: request.message_type.clone(),
        filter: filter.expect("checked above"),
        return_fields: Vec::new(),
    })
}

/// A read that names no fields never returns this column: the caller must ask
/// for a PII or encrypted column by name.
fn omitted_from_default_projection(column: &crate::generation::ManifestColumn) -> bool {
    column.security.is_pii || column.security.is_encrypted
}

/// The columns of `table` a read that names no fields leaves out, sorted.
pub(crate) fn default_projection_omits(table: &ManifestTable) -> Vec<String> {
    let mut omitted: Vec<String> = table
        .columns
        .iter()
        .filter(|column| omitted_from_default_projection(column))
        .map(|column| column.column_name.clone())
        .collect();
    omitted.sort();
    omitted
}

pub fn build_transaction_plan(
    manifest: &CatalogManifest,
    request: &TransactionPlanRequest,
) -> TransactionPlan {
    // No stream scope: the broker authorizes a transaction as its mutations, and
    // each mutation plan below requires the write scope.
    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".to_string());
    }
    if request.tx_id.trim().is_empty() {
        errors.push("tx_id is required".to_string());
    }
    if request.mutations.is_empty() {
        errors.push("transaction stream requires at least one mutation".to_string());
    }

    let mut mutation_plans = Vec::new();
    for mutation in &request.mutations {
        match mutation.operation.as_str() {
            "upsert" | "insert" => mutation_plans.push(build_upsert_plan(
                manifest,
                &UpsertPlanRequest {
                    context: request.context.clone(),
                    message_type: mutation.message_type.clone(),
                    record: mutation.record.clone(),
                    insert_only: mutation.operation == "insert",
                    ..UpsertPlanRequest::default()
                },
            )),
            "delete" => mutation_plans.push(build_delete_plan(
                manifest,
                &DeletePlanRequest {
                    context: request.context.clone(),
                    message_type: mutation.message_type.clone(),
                    filter: mutation.filter.clone(),
                },
            )),
            other => errors.push(format!("unsupported transaction mutation op {}", other)),
        }
    }
    for plan in &mutation_plans {
        errors.extend(plan.errors.iter().cloned());
    }

    TransactionPlan {
        tx_id: request.tx_id.clone(),
        state: if errors.is_empty() {
            if request.commit {
                "TX_STATE_COMMITTED".to_string()
            } else {
                "TX_STATE_OPEN".to_string()
            }
        } else {
            "TX_STATE_ERROR".to_string()
        },
        mutation_count: mutation_plans.len(),
        mutation_plans,
        errors,
    }
}

pub fn build_cache_policy_plan(
    manifest: &CatalogManifest,
    request: &CachePolicyRequest,
) -> CachePolicyPlan {
    let table = match resolve_table_for_message(manifest, &request.message_type) {
        Ok(table) => table,
        Err(error) => {
            return CachePolicyPlan {
                errors: vec![error.to_string()],
                ..CachePolicyPlan::default()
            };
        }
    };
    let Some(store) = manifest.stores.iter().find(|store| {
        store.store_kind == "cache"
            && store.owner_schema == table.schema
            && store.owner_table == table.table
    }) else {
        return CachePolicyPlan::default();
    };

    CachePolicyPlan {
        backend: store.backend.clone(),
        key_pattern: store_option(store, "key_pattern"),
        ttl_seconds: if request.ttl_seconds > 0 {
            request.ttl_seconds
        } else {
            store_option_i32(store, "ttl_seconds")
        },
        read_through: store_option_bool(store, "read_through") && !request.bypass_read,
        write_through: store_option_bool(store, "write_through") && !request.bypass_write,
        bypass_read: request.bypass_read,
        bypass_write: request.bypass_write,
        invalidates_on_mutation: matches!(request.operation.as_str(), "upsert" | "delete"),
        ..CachePolicyPlan::default()
    }
}

pub fn build_vector_search_plan(
    manifest: &CatalogManifest,
    request: &VectorSearchPlanRequest,
) -> VectorQueryPlan {
    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".to_string());
    }
    if !has_scope(&request.context, "udb:vector:read") {
        errors.push("scope udb:vector:read is required".to_string());
    }
    // Validate the caller filter BEFORE the collection lookup so an ad-hoc
    // (routed, manifest-undeclared) collection still gets the reserved-key and
    // raw-key checks.
    let filter_fields = vector_filter_fields(&request.filter, &mut errors);

    let Some(store) = manifest
        .stores
        .iter()
        .find(|store| store.store_kind == "vector" && store.resource_name == request.collection)
    else {
        // Keep the tenant/scope/filter errors gathered above: the runtime only
        // waives the "unknown vector collection" error for a routed ad-hoc
        // collection, so every other check must survive this early return.
        errors.push(format!("unknown vector collection {}", request.collection));
        return VectorQueryPlan {
            collection: request.collection.clone(),
            filter_fields,
            errors,
            ..VectorQueryPlan::default()
        };
    };

    let expected_dimension = store
        .options
        .iter()
        .find(|option| option.key == "dimension")
        .and_then(|option| option.value.parse::<i32>().ok())
        .unwrap_or_default();
    if expected_dimension > 0 && request.vector_dimension as i32 != expected_dimension {
        errors.push(format!(
            "vector dimension mismatch: got {}, expected {}",
            request.vector_dimension, expected_dimension
        ));
    }

    VectorQueryPlan {
        collection: request.collection.clone(),
        backend: store.backend.clone(),
        expected_dimension,
        filter_fields,
        errors,
    }
}

pub fn build_vector_upsert_plan(
    manifest: &CatalogManifest,
    request: &VectorUpsertPlanRequest,
) -> VectorUpsertPlan {
    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".to_string());
    }
    if !has_scope(&request.context, "udb:vector:write") {
        errors.push("scope udb:vector:write is required".to_string());
    }
    if request.point_dimensions.is_empty() {
        errors.push("at least one vector point is required".to_string());
    }

    let Some(store) = manifest
        .stores
        .iter()
        .find(|store| store.store_kind == "vector" && store.resource_name == request.collection)
    else {
        // Keep the tenant/scope/point-count errors gathered above: the runtime
        // only waives "unknown vector collection" for a routed ad-hoc collection.
        errors.push(format!("unknown vector collection {}", request.collection));
        return VectorUpsertPlan {
            collection: request.collection.clone(),
            errors,
            ..VectorUpsertPlan::default()
        };
    };

    let expected_dimension = store_option_i32(store, "dimension");
    for (idx, dimension) in request.point_dimensions.iter().enumerate() {
        if expected_dimension > 0 && *dimension as i32 != expected_dimension {
            errors.push(format!(
                "vector point {} dimension mismatch: got {}, expected {}",
                idx, dimension, expected_dimension
            ));
        }
    }
    let mut payload_fields = Vec::new();
    for payload in &request.payloads {
        collect_payload_fields(payload, &mut payload_fields);
    }
    payload_fields.sort();
    payload_fields.dedup();

    VectorUpsertPlan {
        collection: request.collection.clone(),
        backend: store.backend.clone(),
        expected_dimension,
        point_count: request.point_dimensions.len(),
        payload_fields,
        errors,
    }
}

/// Decide object access when the caller cannot show that its purpose came
/// from a verified credential. The planning `RequestContext` carries the
/// purpose as text only (it may come from the `x-purpose` header), so here a
/// stated purpose never unlocks a PII object: the caller needs the
/// `udb:object:pii` scope. Callers that hold the security context use
/// [`evaluate_object_access_with_verified_purpose`].
pub fn evaluate_object_access(
    manifest: &CatalogManifest,
    request: &ObjectAccessRequest,
) -> ObjectAccessDecision {
    evaluate_object_access_with_verified_purpose(manifest, request, false)
}

/// The purpose rule for PII objects, the same one
/// `security::privileged_purpose` applies to PII columns: export,
/// verification or audit counts only when the verified credential (a signed
/// token claim) asserted it. A header-only purpose is recorded but unlocks
/// nothing, since anyone can send a header.
fn object_purpose_is_privileged(purpose: &str, purpose_verified: bool) -> bool {
    purpose_verified && matches!(purpose, "export" | "verification" | "audit")
}

/// [`evaluate_object_access`] for a caller that knows whether
/// `request.context.purpose` came from its verified credential
/// (`SecurityContext::purpose_verified`).
pub fn evaluate_object_access_with_verified_purpose(
    manifest: &CatalogManifest,
    request: &ObjectAccessRequest,
    purpose_verified: bool,
) -> ObjectAccessDecision {
    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".to_string());
    }
    if request.presigned && !has_scope(&request.context, "udb:object:presign") {
        errors.push("scope udb:object:presign is required".to_string());
    }
    let method = request.method.to_ascii_uppercase();
    if !matches!(method.as_str(), "GET" | "PUT") {
        errors.push("object access method must be GET or PUT".to_string());
    }

    let Some(store) = manifest.stores.iter().find(|store| {
        matches!(store.store_kind.as_str(), "object" | "blob" | "storage")
            && store.resource_name == request.bucket
    }) else {
        return ObjectAccessDecision {
            resource_uri: format!("object://{}", request.bucket),
            errors: vec![format!("unknown object bucket {}", request.bucket)],
            ..ObjectAccessDecision::default()
        };
    };

    if request.presigned {
        let allowed_by_annotation = match method.as_str() {
            "GET" => store_option_bool(store, "presigned_read"),
            "PUT" => store_option_bool(store, "presigned_write"),
            _ => false,
        };
        if !allowed_by_annotation {
            errors.push(format!(
                "presigned {} is not enabled for bucket {}",
                method, request.bucket
            ));
        }
    }

    let column_name = store
        .options
        .iter()
        .find(|option| option.key == "column_name")
        .map(|option| option.value.as_str())
        .unwrap_or_default();
    let pii = manifest
        .table(&store.owner_schema, &store.owner_table)
        .and_then(|table| {
            table
                .columns
                .iter()
                .find(|column| column.column_name == column_name)
        })
        .map(|column| column.security.is_pii || column.security.is_encrypted)
        .unwrap_or(false);

    if pii
        && !object_purpose_is_privileged(&request.context.purpose, purpose_verified)
        && !has_scope(&request.context, "udb:object:pii")
    {
        errors.push(
            "PII object access requires purpose export, verification, or audit asserted by \
             the verified credential, or scope udb:object:pii"
                .to_string(),
        );
    }

    ObjectAccessDecision {
        allowed: errors.is_empty(),
        resource_uri: format!(
            "object://{}/{}",
            request.bucket,
            request.object_key.trim_start_matches('/')
        ),
        pii,
        errors,
    }
}

pub fn build_object_stream_plan(
    manifest: &CatalogManifest,
    request: &ObjectStreamPlanRequest,
) -> ObjectStreamPlan {
    let mut decision = evaluate_object_access(
        manifest,
        &ObjectAccessRequest {
            context: request.context.clone(),
            bucket: request.bucket.clone(),
            object_key: request.object_key.clone(),
            method: request.method.clone(),
            presigned: false,
        },
    );
    if !has_scope(&request.context, "udb:stream") {
        decision
            .errors
            .push("scope udb:stream is required".to_string());
    }
    if request.object_key.trim().is_empty() {
        decision.errors.push("object_key is required".to_string());
    }
    if request.method.eq_ignore_ascii_case("PUT") {
        if request.chunk_count == 0 {
            decision
                .errors
                .push("PUT stream requires at least one chunk".to_string());
        }
        if !request.final_chunk_seen {
            decision
                .errors
                .push("PUT stream must end with final_chunk=true".to_string());
        }
    }

    let store = manifest.stores.iter().find(|store| {
        matches!(store.store_kind.as_str(), "object" | "blob" | "storage")
            && store.resource_name == request.bucket
    });
    ObjectStreamPlan {
        allowed: decision.errors.is_empty(),
        resource_uri: decision.resource_uri,
        backend: store.map(|store| store.backend.clone()).unwrap_or_default(),
        method: request.method.to_ascii_uppercase(),
        requires_server_side_encryption: store
            .map(|store| store_option_bool(store, "server_side_encryption"))
            .unwrap_or(false),
        errors: decision.errors,
    }
}

/// Build the mutation audit event — or `None` when the mutation changed nothing.
///
/// A write that matched ZERO rows is not a mutation. Emitting an `update`/`delete`
/// event carrying a `resource_uri` and a `checksum_sha256` (which imply a specific
/// modified record and a computed post-state) for it puts a change that never
/// happened into the audit log — the artefact handed to a regulator. So
/// `affected_rows <= 0` yields `None` and the caller emits nothing.
pub fn build_audit_event(
    context: &RequestContext,
    event_type: &str,
    resource_uri: &str,
    checksum_sha256: &str,
    affected_rows: i64,
) -> Option<AuditEvent> {
    if affected_rows <= 0 {
        return None;
    }
    Some(AuditEvent {
        event_type: event_type.to_string(),
        tenant_id: context.tenant_id.clone(),
        user_id: context.user_id.clone(),
        correlation_id: context.correlation_id.clone(),
        purpose: context.purpose.clone(),
        resource_uri: resource_uri.to_string(),
        checksum_sha256: checksum_sha256.to_string(),
    })
}

pub fn build_generic_dispatch_plan(
    manifest: &CatalogManifest,
    request: &GenericDispatchRequest,
) -> GenericDispatchPlan {
    let mut errors = Vec::new();
    if request.context.tenant_id.trim().is_empty() {
        errors.push("tenant_id is required".to_string());
    }
    if request.context.purpose.trim().is_empty() {
        errors.push("purpose is required".to_string());
    }
    if !has_scope(&request.context, "udb:dispatch") {
        errors.push("scope udb:dispatch is required".to_string());
    }

    let store_kind = normalize_store_kind(&request.store_kind);
    let Some(store) = manifest.stores.iter().find(|store| {
        normalize_store_kind(&store.store_kind) == store_kind
            && (store.resource_name == request.resource_name
                || store.logical_name == request.resource_name)
    }) else {
        return GenericDispatchPlan {
            store_kind,
            operation: request.operation.clone(),
            errors: vec![format!(
                "unknown {} resource {}",
                request.store_kind, request.resource_name
            )],
            ..GenericDispatchPlan::default()
        };
    };

    GenericDispatchPlan {
        store_kind,
        backend: store.backend.clone(),
        resource_uri: format!(
            "{}://{}",
            normalize_store_kind(&store.store_kind),
            if store.namespace.trim().is_empty() {
                store.resource_name.clone()
            } else {
                format!("{}/{}", store.namespace, store.resource_name)
            }
        ),
        dsn_env_key: store.dsn_env_key.clone(),
        operation: request.operation.clone(),
        errors,
    }
}

// `table_for_message` moved to `crate::generation::manifest_index` so the
// WASM-portable `udb-portable` crate can resolve `crate::broker::table_for_message`
// (the one broker fn the IR→SQL compilers call) without this native module.
// Re-exported here so server call-sites (`crate::broker::table_for_message`,
// `crate::planning::broker::table_for_message`) are unchanged.
pub use crate::generation::manifest_index::{
    TableLookup, TableLookupError, describe_table_lookup_miss, resolve_table_for_message,
    table_for_message, table_lookup,
};

fn filter_columns(
    value: &Value,
    allowed: &BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Vec<String> {
    let mut out = Vec::new();
    collect_filter_columns(value, allowed, errors, &mut out);
    out.sort();
    out.dedup();
    out
}

fn collect_filter_columns(
    value: &Value,
    allowed: &BTreeSet<String>,
    errors: &mut Vec<String>,
    out: &mut Vec<String>,
) {
    match value {
        Value::Object(map) => {
            for (key, nested) in map {
                let normalized = key.to_ascii_lowercase();
                if matches!(normalized.as_str(), "$raw" | "raw" | "sql" | "where_sql") {
                    errors.push(format!("raw SQL filter key '{}' is not allowed", key));
                    continue;
                }
                if matches!(normalized.as_str(), "$and" | "$or" | "and" | "or") {
                    collect_filter_columns(nested, allowed, errors, out);
                    continue;
                }
                if allowed.contains(&normalized) {
                    if let Value::Object(operators) = nested {
                        for (operator, operand) in operators {
                            if operand.is_null()
                                && matches!(
                                    operator.to_ascii_lowercase().trim_start_matches('$'),
                                    "eq" | "ne" | "gt" | "gte" | "lt" | "lte"
                                )
                            {
                                errors.push(format!(
                                    "comparison with NULL on field '{normalized}' matches no \
                                     rows; use {{\"$is_null\": true}} or {{\"$not_null\": true}}"
                                ));
                            }
                        }
                    }
                    out.push(normalized);
                    collect_filter_columns(nested, allowed, errors, out);
                } else if !is_operator(&normalized) {
                    errors.push(format!("unknown filter field {}", key));
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_filter_columns(item, allowed, errors, out);
            }
        }
        _ => {}
    }
}

/// Columns that constrain EVERY row a read returns or a delete affects — i.e.
/// those in the top-level AND context, descending through `$and` but NOT `$or`.
///
/// Tenant/project isolation MUST check this set, not the broad `filter_columns`
/// (which collects a column appearing anywhere, including inside an `$or`
/// branch). A predicate inside `$or` does not isolate — `{"$or":[{tenant_id:a},
/// {status:open}]}` returns rows that satisfy EITHER arm, so it can leak rows of
/// other tenants while still "mentioning" `tenant_id` (X-4).
fn mandatory_and_columns(value: &Value, allowed: &BTreeSet<String>) -> Vec<String> {
    let mut out = Vec::new();
    collect_mandatory_and_columns(value, allowed, &mut out);
    out.sort();
    out.dedup();
    out
}

fn collect_mandatory_and_columns(value: &Value, allowed: &BTreeSet<String>, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (key, nested) in map {
                let normalized = key.to_ascii_lowercase();
                if matches!(normalized.as_str(), "$and" | "and") {
                    // Every arm of an AND constrains every row → still mandatory.
                    collect_mandatory_and_columns(nested, allowed, out);
                } else if matches!(normalized.as_str(), "$or" | "or") {
                    // An OR arm does NOT constrain every row → not mandatory. Skip.
                    continue;
                } else if allowed.contains(&normalized) {
                    out.push(normalized);
                }
            }
        }
        Value::Array(items) => {
            // Reached only as an `$and`'s array value → every item is mandatory.
            for item in items {
                collect_mandatory_and_columns(item, allowed, out);
            }
        }
        _ => {}
    }
}

fn is_operator(value: &str) -> bool {
    matches!(
        value,
        "$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte" | "$in" | "$nin" | "$between" | "$not"
            | "$like" | "$is_null"
            // GAP 6: PostgreSQL-specific operators
            | "$not_null" | "$ilike" | "$contains" | "$contained_by"
            | "$has_key" | "$overlaps" | "$overlap" | "$matches"
    )
}

fn tenant_column(table: &ManifestTable) -> String {
    resolve_tenant_column(table).unwrap_or_default().to_string()
}

/// Scope that lets a non-admin identity (a platform loader service account,
/// say) write rows of a shared table without holding full platform authority.
pub const GLOBAL_WRITE_SCOPE: &str = "udb:global:write";

// The shared-tenant marker lives in the portable manifest index so the
// browser/edge compilers (udb-portable) resolve it the same way.
pub use crate::generation::manifest_index::{SHARED_TENANT_MARKER, is_shared_tenant_marker};

/// A shared (global) table: it explicitly declares tenant isolation off
/// (`none`, `global`, `disabled` or `off`) and has no tenant column at all.
/// Its rows are reference data every tenant reads and only the platform
/// writes. A table that leaves the mode empty is NOT treated as shared, so
/// undeclared single-tenant tables keep their existing behaviour.
pub fn is_global_table(table: &ManifestTable) -> bool {
    let mode = table
        .table_security
        .tenant_isolation_mode
        .trim()
        .to_ascii_lowercase();
    matches!(mode.as_str(), "none" | "global" | "disabled" | "off")
        && resolve_tenant_column(table).is_none()
        && !table_requires_tenant_column(table)
}

/// Whether the caller may write rows of a shared table: an explicit platform
/// admin (the same rule the cross-tenant admin surfaces use) or a holder of
/// [`GLOBAL_WRITE_SCOPE`].
pub fn may_write_global_table(context: &RequestContext) -> bool {
    crate::runtime::service::method_security::has_cross_tenant_platform_authority(
        &context.tenant_id,
        &context.project_id,
        &context.scopes,
        &[],
    ) || has_scope(context, GLOBAL_WRITE_SCOPE)
}

/// The refusal for a write to a shared table by a caller who may not write it,
/// or for any write made under the reserved shared tenant marker. `None` when
/// the write may proceed. Every data-plane write planner calls this, so Upsert,
/// Update, Delete, batch upserts and transaction mutations share one rule.
pub fn global_table_write_error(context: &RequestContext, table: &ManifestTable) -> Option<String> {
    if is_shared_tenant_marker(&context.tenant_id) {
        return Some(format!(
            "permission denied: tenant id '{SHARED_TENANT_MARKER}' is reserved for shared data and cannot write"
        ));
    }
    if is_global_table(table) && !may_write_global_table(context) {
        return Some(format!(
            "permission denied: {}.{} is a shared table; writing it requires a platform admin or scope {GLOBAL_WRITE_SCOPE}",
            table.schema, table.table
        ));
    }
    None
}

/// The declared SQL type of a PHYSICAL column name, for placeholder casting.
fn column_sql_type<'a>(table: &'a ManifestTable, column_name: &str) -> Option<&'a str> {
    table
        .columns
        .iter()
        .find(|column| column.column_name == column_name)
        .map(|column| column.sql_type.as_str())
}

/// Resolve the project-isolation column for a table: the proto-declared
/// `project_column: true` designator first (authoritative), else the well-known
/// `project_id` name. Mirrors [`tenant_column`]. Empty when the table has no
/// project key.
fn project_column(table: &ManifestTable) -> String {
    resolve_project_column(table)
        .unwrap_or_default()
        .to_string()
}

/// Resolve the declared soft-delete (tombstone) column for a table, failing
/// closed on malformed soft-delete metadata (#3 delete rewrite / #4 read scope).
///
/// Returns:
///   * `None` when the table is NOT soft-delete — the caller emits an ordinary
///     physical delete / injects no live-row read predicate;
///   * `Some(column)` — the validated, declared soft-delete column (the physical
///     `column_name`, lowercased to match `allowed`), ready to quote with [`qi`];
///   * `None` **with an error pushed onto `errors`** when the table declares
///     `soft_delete` but its `soft_delete_column` is empty or is not a real
///     column. A soft-delete table that yields `None` MUST be treated as
///     fail-closed by the caller (the plan is rejected) and must NEVER fall
///     through to a physical `DELETE` (#3) or to a read that could surface
///     tombstoned rows (#4).
///
/// `build.rs` (`security_soft_delete_enabled` + the `soft_delete_column`
/// existence check) and `generation::lint` gate this at catalog-build time; the
/// runtime re-check makes a hand-built or corrupted manifest unable to physically
/// delete a soft-delete row or leak a tombstoned one.
fn resolve_soft_delete_column(
    table: &ManifestTable,
    allowed: &BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Option<String> {
    if !table.soft_delete {
        return None;
    }
    let column = table.soft_delete_column.trim().to_ascii_lowercase();
    if column.is_empty() {
        errors.push(format!(
            "soft-delete table {}.{} declares no soft_delete_column",
            table.schema, table.table
        ));
        return None;
    }
    if !allowed.contains(&column) {
        errors.push(format!(
            "soft-delete table {}.{} soft_delete_column '{}' is not a declared column",
            table.schema, table.table, table.soft_delete_column
        ));
        return None;
    }
    Some(column)
}

/// `include_deleted` on an entity without soft delete has no deleted rows to
/// add, so the request is refused rather than quietly read as a plain Select.
fn include_deleted_error(table: &ManifestTable, include_deleted: bool) -> Option<String> {
    (include_deleted && !table.soft_delete).then(|| {
        format!(
            "include_deleted: {}.{} has no soft delete, so it has no deleted rows to include",
            table.schema, table.table
        )
    })
}

/// The soft-delete column an `include_deleted` read marks each row with, or why
/// the entity cannot serve such a read (no soft delete, or a soft-delete column
/// that is not a declared column). The physical `column_name`.
pub(crate) fn soft_delete_read_column(table: &ManifestTable) -> Result<String, String> {
    if let Some(error) = include_deleted_error(table, true) {
        return Err(error);
    }
    let mut errors = Vec::new();
    resolve_soft_delete_column(table, &allowed_columns(table), &mut errors)
        .ok_or_else(|| errors.join("; "))
}

fn unresolved_tenant_column_error(table: &ManifestTable) -> String {
    format!(
        "tenant-scoped table {}.{} has no resolvable tenant column",
        table.schema, table.table
    )
}

/// Columns a plan reports as masked for a caller without `udb:pii:read`: PII,
/// mask-in-logs, and every encrypted column (the `security.is_encrypted` flag
/// and the legacy `encrypted` flag). This is the rule the runtime's client
/// output mask applies, so a plan never lists fewer masked columns than the
/// read actually masks; an encrypted column is decrypted on the way out and
/// would otherwise reach the caller in plaintext.
fn masked_columns(table: &ManifestTable) -> Vec<String> {
    table
        .columns
        .iter()
        .filter(|column| {
            column.security.is_pii
                || column.security.mask_in_logs
                || column.security.is_encrypted
                || column.encrypted
        })
        .map(|column| column.column_name.clone())
        .collect()
}

fn cache_key_pattern(manifest: &CatalogManifest, table: &ManifestTable) -> String {
    manifest
        .stores
        .iter()
        .find(|store| {
            store.store_kind == "cache"
                && store.owner_schema == table.schema
                && store.owner_table == table.table
        })
        .and_then(|store| {
            store
                .options
                .iter()
                .find(|option| option.key == "key_pattern")
                .map(|option| option.value.clone())
        })
        .unwrap_or_default()
}

fn has_scope(context: &RequestContext, required: &str) -> bool {
    context
        .scopes
        .iter()
        .any(|scope| scope == required || scope == "udb:*" || scope == "*")
}

fn vector_filter_fields(value: &Value, errors: &mut Vec<String>) -> Vec<String> {
    // The runtime ANDs the tenant/project scope around the caller filter, which
    // it can only do for a filter OBJECT; any other top-level shape would be
    // dropped (silently widening the query), so it is refused here.
    if !matches!(value, Value::Null | Value::Object(_)) {
        errors.push("vector filter must be a JSON object".to_string());
        return Vec::new();
    }
    let mut fields = Vec::new();
    collect_vector_filter_fields(value, errors, &mut fields);
    fields.sort();
    fields.dedup();
    fields
}

/// `_`-prefixed payload keys (`_tenant_id`, `_project_id`, `_source`, …) are the
/// server-stamped isolation/provenance namespace. A caller filter must never
/// address them: an `OR`/`any` on `_tenant_id` could widen past the scope the
/// runtime ANDs in on backends whose filter language merges keys.
fn reserved_vector_filter_key(key: &str) -> bool {
    key.trim_start().starts_with('_')
}

fn collect_vector_filter_fields(value: &Value, errors: &mut Vec<String>, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (key, nested) in map {
                let normalized = key.to_ascii_lowercase();
                if matches!(normalized.as_str(), "$raw" | "raw" | "sql" | "where_sql") {
                    errors.push(format!("raw vector filter key '{}' is not allowed", key));
                    continue;
                }
                if reserved_vector_filter_key(key) {
                    errors.push(format!(
                        "vector filter key '{key}' is reserved (tenant/project isolation is \
                         server-enforced)"
                    ));
                    continue;
                }
                // Qdrant-style condition: `{"key": "<payload field>", "match": …}`.
                if normalized == "key"
                    && let Some(field) = nested.as_str()
                    && reserved_vector_filter_key(field)
                {
                    errors.push(format!(
                        "vector filter key '{field}' is reserved (tenant/project isolation is \
                         server-enforced)"
                    ));
                    continue;
                }
                if !normalized.starts_with('$') {
                    out.push(normalized);
                }
                collect_vector_filter_fields(nested, errors, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_vector_filter_fields(item, errors, out);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod vector_plan_tests {
    use super::*;
    use serde_json::json;

    fn search_request(scopes: &[&str], tenant: &str, filter: Value) -> VectorSearchPlanRequest {
        VectorSearchPlanRequest {
            context: RequestContext {
                tenant_id: tenant.to_string(),
                scopes: scopes.iter().map(|scope| scope.to_string()).collect(),
                ..RequestContext::default()
            },
            collection: "adhoc_collection".to_string(),
            vector_dimension: 3,
            filter,
            limit: 5,
        }
    }

    #[test]
    fn unknown_collection_keeps_tenant_and_scope_errors() {
        // A routed ad-hoc collection waives ONLY the unknown-collection error, so
        // the missing tenant and scope must still be reported.
        let plan = build_vector_search_plan(
            &CatalogManifest::default(),
            &search_request(&[], "", Value::Null),
        );
        assert!(plan.errors.iter().any(|e| e == "tenant_id is required"));
        assert!(plan.errors.iter().any(|e| e.contains("udb:vector:read")));
        assert!(
            plan.errors
                .iter()
                .any(|e| e.starts_with("unknown vector collection "))
        );
    }

    #[test]
    fn unknown_collection_upsert_keeps_tenant_and_scope_errors() {
        let plan = build_vector_upsert_plan(
            &CatalogManifest::default(),
            &VectorUpsertPlanRequest {
                context: RequestContext::default(),
                collection: "adhoc_collection".to_string(),
                point_dimensions: vec![3],
                payloads: vec![Value::Null],
            },
        );
        assert!(plan.errors.iter().any(|e| e == "tenant_id is required"));
        assert!(plan.errors.iter().any(|e| e.contains("udb:vector:write")));
    }

    #[test]
    fn reserved_underscore_filter_keys_are_rejected() {
        for filter in [
            json!({"should": [{"key": "_tenant_id", "match": {"value": "other"}}]}),
            json!({"must": [{"must": [{"key": "_project_id", "match": {"any": ["p"]}}]}]}),
            json!({"_tenant_id": {"$eq": "other"}}),
        ] {
            let plan = build_vector_search_plan(
                &CatalogManifest::default(),
                &search_request(&["udb:vector:read"], "t1", filter.clone()),
            );
            assert!(
                plan.errors.iter().any(|e| e.contains("is reserved")),
                "reserved key not rejected for {filter}: {:?}",
                plan.errors
            );
        }
    }

    #[test]
    fn ordinary_filter_keys_and_values_are_accepted() {
        // An `_`-prefixed VALUE (not a key) is ordinary data.
        let plan = build_vector_search_plan(
            &CatalogManifest::default(),
            &search_request(
                &["udb:vector:read"],
                "t1",
                json!({"must": [{"key": "kind", "match": {"value": "_draft"}}]}),
            ),
        );
        assert_eq!(
            plan.errors,
            vec!["unknown vector collection adhoc_collection".to_string()]
        );
    }

    #[test]
    fn non_object_filter_is_rejected() {
        let plan = build_vector_search_plan(
            &CatalogManifest::default(),
            &search_request(&["udb:vector:read"], "t1", json!(["kind"])),
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("must be a JSON object"))
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct CompiledFilter {
    sql: String,
    next_param: usize,
}

fn compile_filter_predicates(
    value: &Value,
    allowed: &BTreeSet<String>,
    encrypted: &std::collections::BTreeMap<String, String>,
    errors: &mut Vec<String>,
    parameter_columns: &mut Vec<String>,
    start_param: usize,
    backend_kind: &BackendKind,
) -> CompiledFilter {
    match value {
        Value::Object(map) => {
            let mut parts = Vec::new();
            let mut next_param = start_param;
            for (key, nested) in map {
                let normalized = key.to_ascii_lowercase();
                if matches!(normalized.as_str(), "$raw" | "raw" | "sql" | "where_sql") {
                    errors.push(format!("raw SQL filter key '{}' is not allowed", key));
                    continue;
                }
                if matches!(normalized.as_str(), "$and" | "and" | "$or" | "or") {
                    let joiner = if normalized.contains("or") {
                        " OR "
                    } else {
                        " AND "
                    };
                    let compiled = compile_filter_group(
                        key,
                        nested,
                        allowed,
                        encrypted,
                        errors,
                        parameter_columns,
                        next_param,
                        joiner,
                        backend_kind,
                    );
                    next_param = compiled.next_param;
                    if !compiled.sql.is_empty() {
                        parts.push(format!("({})", compiled.sql));
                    }
                    continue;
                }
                if !allowed.contains(&normalized) {
                    errors.push(if is_operator(&normalized) {
                        format!(
                            "operator {key} must be inside a column, e.g. \
                             {{\"column\": {{\"{key}\": ...}}}}"
                        )
                    } else {
                        format!("unknown filter field {key}")
                    });
                    continue;
                }
                // W2: FAIL CLOSED on encrypted columns — AEAD ciphertext is
                // randomized, so this predicate silently matches nothing.
                if let Some(index_column) = encrypted.get(&normalized) {
                    if index_column.is_empty() {
                        errors.push(format!(
                            "filter on encrypted column \"{normalized}\" cannot match (AEAD \
                             ciphertext is randomized); declare a blind-index column to make \
                             this column filterable"
                        ));
                    } else {
                        errors.push(format!(
                            "filter on encrypted column \"{normalized}\" cannot match (AEAD \
                             ciphertext is randomized); filter on \"{index_column}\" (its blind \
                             index) instead"
                        ));
                    }
                    continue;
                }
                let compiled = compile_column_predicate(
                    &normalized,
                    nested,
                    errors,
                    parameter_columns,
                    next_param,
                    backend_kind,
                );
                next_param = compiled.next_param;
                if !compiled.sql.is_empty() {
                    parts.push(compiled.sql);
                }
            }
            CompiledFilter {
                sql: if parts.len() > 1 {
                    format!("({})", parts.join(" AND "))
                } else {
                    parts.join(" AND ")
                },
                next_param,
            }
        }
        _ => CompiledFilter {
            sql: String::new(),
            next_param: start_param,
        },
    }
}

/// `$and` / `$or` was given something else than a list. An unset list in the
/// caller's language arrives as `null`.
fn logical_operator_needs_array(operator: &str, value: &Value) -> String {
    let sent = match value {
        Value::Null => "null was sent: leave the operator out when there is no condition",
        Value::Object(_) => "one object was sent: put it in a list",
        Value::String(_) => "text was sent",
        Value::Number(_) => "a number was sent",
        Value::Bool(_) => "true or false was sent",
        Value::Array(_) => "a list was sent",
    };
    format!("the filter operator '{operator}' takes a list of conditions; {sent}")
}

fn compile_filter_group(
    operator_name: &str,
    value: &Value,
    allowed: &BTreeSet<String>,
    encrypted: &std::collections::BTreeMap<String, String>,
    errors: &mut Vec<String>,
    parameter_columns: &mut Vec<String>,
    start_param: usize,
    joiner: &str,
    backend_kind: &BackendKind,
) -> CompiledFilter {
    let mut parts = Vec::new();
    let mut next_param = start_param;
    if let Value::Array(items) = value {
        for item in items {
            let compiled = compile_filter_predicates(
                item,
                allowed,
                encrypted,
                errors,
                parameter_columns,
                next_param,
                backend_kind,
            );
            next_param = compiled.next_param;
            if !compiled.sql.is_empty() {
                parts.push(compiled.sql);
            }
        }
    } else {
        errors.push(logical_operator_needs_array(operator_name, value));
    }
    CompiledFilter {
        sql: parts.join(joiner),
        next_param,
    }
}

fn compile_column_predicate(
    column: &str,
    value: &Value,
    errors: &mut Vec<String>,
    parameter_columns: &mut Vec<String>,
    start_param: usize,
    backend_kind: &BackendKind,
) -> CompiledFilter {
    if let Value::Object(map) = value {
        let mut parts = Vec::new();
        let mut next_param = start_param;
        for (op, op_value) in map {
            let Some(sql_op) = sql_operator(op) else {
                errors.push(format!(
                    "unsupported filter operator {} (supported: $eq, $ne, $gt, $gte, $lt, $lte, $in, $nin, $between, $like, $ilike, $is_null, $not_null, $not, $contains, $contained_by, $overlaps, $has_key, $matches)",
                    op
                ));
                continue;
            };
            // Operators that need no bound parameter. `$is_null: false` means
            // IS NOT NULL (and `$not_null: false` IS NULL): the flag's value is
            // honoured, never ignored.
            if sql_op == "IS NULL" || sql_op == "IS NOT NULL" {
                let wants_null = (sql_op == "IS NULL") == op_value.as_bool().unwrap_or(true);
                parts.push(format!(
                    "{} {}",
                    qi(column),
                    if wants_null { "IS NULL" } else { "IS NOT NULL" }
                ));
                continue;
            }
            if sql_op == "NOT" {
                if !op_value.is_object() {
                    errors.push(format!(
                        "$not filter on {} requires an operator object, e.g. {{\"$in\": [...]}}",
                        column
                    ));
                    continue;
                }
                let inner = compile_column_predicate(
                    column,
                    op_value,
                    errors,
                    parameter_columns,
                    next_param,
                    backend_kind,
                );
                if !inner.sql.is_empty() {
                    parts.push(format!("NOT ({})", inner.sql));
                }
                next_param = inner.next_param;
                continue;
            }
            if sql_op == "NOT IN" {
                if !op_value.is_array() {
                    errors.push(format!("$nin filter on {} requires an array value", column));
                    continue;
                }
                parameter_columns.push(column.to_string());
                parts.push(format!("NOT ({} = ANY(${}))", qi(column), next_param));
                next_param += 1;
                continue;
            }
            if sql_op == "BETWEEN" {
                if op_value.as_array().map(Vec::len) != Some(2) {
                    errors.push(format!(
                        "$between filter on {} requires a two-element array [low, high]",
                        column
                    ));
                    continue;
                }
                parameter_columns.push(column.to_string());
                parameter_columns.push(column.to_string());
                parts.push(format!(
                    "{} BETWEEN ${} AND ${}",
                    qi(column),
                    next_param,
                    next_param + 1
                ));
                next_param += 2;
                continue;
            }
            if sql_op == "IN" {
                if !op_value.is_array() {
                    errors.push(format!("$in filter on {} requires an array value", column));
                    continue;
                }
                // PostgreSQL: col = ANY($N) where $N is bound as a text array
                parameter_columns.push(column.to_string());
                parts.push(format!("{} = ANY(${})", qi(column), next_param));
                next_param += 1;
                continue;
            }
            if matches!(sql_op, "@>" | "<@" | "?" | "@@" | "&&")
                && !matches!(backend_kind, &BackendKind::Postgres)
            {
                errors.push(format!(
                    "filter operator '{}' on column '{}' is PostgreSQL-only and cannot be used with backend '{}'",
                    sql_op,
                    column,
                    backend_kind.as_str()
                ));
                continue;
            }
            // GAP 6: JSONB containment, array containment and array overlap. The
            // value binds as this column's own type (JSON, or a typed array of the
            // column's element type), so no cast is needed in the SQL text.
            if matches!(sql_op, "@>" | "<@" | "&&") {
                parameter_columns.push(column.to_string());
                // The value binds as this column's own type, JSON or array.
                parts.push(format!("{} {} ${}", qi(column), sql_op, next_param));
                next_param += 1;
                continue;
            }
            // The key binds as a JSON string because this column binds as JSON, and `?`
            // takes text, so unwrap it.
            if sql_op == "?" {
                parameter_columns.push(column.to_string());
                parts.push(format!(
                    "jsonb_exists({}, (${}::jsonb #>> '{{}}'))",
                    qi(column),
                    next_param
                ));
                next_param += 1;
                continue;
            }
            // GAP 6: tsvector @@ operator — wrap RHS with to_tsquery
            if sql_op == "@@" {
                parameter_columns.push(column.to_string());
                parts.push(format!(
                    "{} @@ to_tsquery('simple', ${})",
                    qi(column),
                    next_param
                ));
                next_param += 1;
                continue;
            }
            let like = matches!(sql_op, "LIKE" | "ILIKE");
            if like
                && like_filter_pattern(
                    column,
                    op_value,
                    errors,
                    backend_kind == &BackendKind::Postgres,
                )
                .is_none()
            {
                continue;
            }
            parameter_columns.push(column.to_string());
            if like {
                parts.push(format!(
                    "{} {} ${} ESCAPE '\\'",
                    qi(column),
                    sql_op,
                    next_param
                ));
            } else {
                parts.push(format!("{} {} ${}", qi(column), sql_op, next_param));
            }
            next_param += 1;
        }
        CompiledFilter {
            sql: parts.join(" AND "),
            next_param,
        }
    } else if value.is_null() {
        // SQL surprise: `col = NULL` is always UNKNOWN and matches nothing — the
        // same trap the READ path (`ir/compile/sql_dialect::render_filter`) already
        // rejects. On the WRITE path (update/delete via `build_update_plan` /
        // `build_delete_plan`, which compile through here) a bare `col: null`
        // filter used to compile silently to `col = NULL`, so it matched zero rows
        // and the mutation reported success while changing nothing. Reject it
        // loudly, symmetric with reads, and direct callers to the IsNull operator.
        errors.push(format!(
            "comparison with NULL on field '{column}' matches no rows; use the IsNull \
             operator instead, e.g. {{\"{column}\": {{\"$is_null\": true}}}}"
        ));
        CompiledFilter {
            sql: String::new(),
            next_param: start_param,
        }
    } else {
        parameter_columns.push(column.to_string());
        CompiledFilter {
            sql: format!("{} = ${}", qi(column), start_param),
            next_param: start_param + 1,
        }
    }
}

fn effective_sql_backend(context: &RequestContext) -> BackendKind {
    if context.target_backend.trim().is_empty() {
        return BackendKind::Postgres;
    }
    BackendKind::from_store_kind("sql", &context.target_backend).unwrap_or(BackendKind::Postgres)
}

fn like_filter_pattern<'value>(
    column: &str,
    value: &'value Value,
    errors: &mut Vec<String>,
    postgres_escapes: bool,
) -> Option<&'value str> {
    let Some(pattern) = value.as_str() else {
        errors.push(format!(
            "$like/$ilike on column '{column}' requires a string value"
        ));
        return None;
    };
    match like_pattern::validate(pattern, postgres_escapes) {
        Ok(()) => {}
        // A leading wildcard is served only on a PostgreSQL column whose
        // trigram GIN index the runtime attested on the live connection, and
        // only when the pattern holds a literal run the index can use.
        Err(like_pattern::PatternError::LeadingWildcard)
            if postgres_escapes && trigram_admitted(column) =>
        {
            if like_pattern::interior_trigram_candidates(pattern).is_empty() {
                errors.push(format!(
                    "$like/$ilike pattern on column '{column}' starts with a wildcard and                      holds no run of 3 letters or digits the trigram index can use"
                ));
                return None;
            }
        }
        Err(error) => {
            errors.push(format!(
                "$like/$ilike pattern on column '{column}' {}",
                error.reason()
            ));
            return None;
        }
    }
    Some(pattern)
}

thread_local! {
    /// Physical columns whose leading-wildcard LIKE/ILIKE the runtime attested a
    /// live trigram GIN index for, set only for one synchronous planner call by
    /// [`build_select_query_plan_admitting`]. Empty everywhere else.
    static TRIGRAM_ADMITTED: std::cell::RefCell<BTreeSet<String>> =
        const { std::cell::RefCell::new(BTreeSet::new()) };
}

fn trigram_admitted(column: &str) -> bool {
    TRIGRAM_ADMITTED.with(|admitted| admitted.borrow().contains(column))
}

/// Plan a SELECT whose leading-wildcard LIKE/ILIKE on `admitted` columns is
/// served by an attested trigram index. Every other planner rule still applies.
/// The caller must have attested each column on the connection it will query
/// (see `runtime::core::trigram_admission`). Not cached: the admission is a
/// runtime fact, not part of the manifest.
pub(crate) fn build_select_query_plan_admitting(
    manifest: &CatalogManifest,
    request: &SelectPlanRequest,
    admitted: &BTreeSet<String>,
) -> QueryPlan {
    if admitted.is_empty() {
        return build_select_query_plan(manifest, request);
    }
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TRIGRAM_ADMITTED.with(|cell| cell.borrow_mut().clear());
        }
    }
    TRIGRAM_ADMITTED.with(|cell| *cell.borrow_mut() = admitted.clone());
    let _reset = Reset;
    build_select_query_plan_uncached(manifest, request)
}

/// Whether every planner refusal is a leading-wildcard LIKE/ILIKE, the only
/// refusal an attested trigram index can lift.
pub(crate) fn only_leading_wildcard_refusals(errors: &[String]) -> bool {
    !errors.is_empty()
        && errors
            .iter()
            .all(|error| error.ends_with(&like_pattern::PatternError::LeadingWildcard.reason()))
}

fn logical_value_from_json(value: &Value) -> LogicalValue {
    match value {
        Value::Null => LogicalValue::Null,
        Value::Bool(v) => LogicalValue::Bool(*v),
        Value::Number(n) => n
            .as_i64()
            .map(LogicalValue::Int)
            .or_else(|| n.as_f64().map(LogicalValue::Float))
            .unwrap_or_else(|| LogicalValue::Json(value.clone())),
        Value::String(v) => LogicalValue::String(v.clone()),
        Value::Array(values) => LogicalValue::Array(
            values
                .iter()
                .map(logical_value_from_json)
                .collect::<Vec<_>>(),
        ),
        Value::Object(_) => LogicalValue::Json(value.clone()),
    }
}

fn logical_filter_from_planner_json(
    value: &Value,
    allowed: &BTreeSet<String>,
    errors: &mut Vec<String>,
    postgres_escapes: bool,
) -> Option<LogicalFilter> {
    let Value::Object(map) = value else {
        return None;
    };
    let mut clauses = Vec::new();
    for (key, nested) in map {
        let normalized = key.to_ascii_lowercase();
        if matches!(normalized.as_str(), "$raw" | "raw" | "sql" | "where_sql") {
            errors.push(format!("raw SQL filter key '{}' is not allowed", key));
            continue;
        }
        if matches!(normalized.as_str(), "$and" | "and" | "$or" | "or") {
            let Some(items) = nested.as_array() else {
                errors.push(logical_operator_needs_array(key, nested));
                continue;
            };
            let mut branches = Vec::new();
            for item in items {
                if let Some(branch) =
                    logical_filter_from_planner_json(item, allowed, errors, postgres_escapes)
                {
                    branches.push(branch);
                }
            }
            clauses.push(if normalized.contains("or") {
                LogicalFilter::Or(branches)
            } else {
                LogicalFilter::And(branches)
            });
            continue;
        }
        if !allowed.contains(&normalized) {
            errors.push(if is_operator(&normalized) {
                format!(
                    "operator {key} must be inside a column, e.g. \
                     {{\"column\": {{\"{key}\": ...}}}}"
                )
            } else {
                format!("unknown filter field {key}")
            });
            continue;
        }
        if let Some(clause) =
            logical_column_filter_from_json(&normalized, nested, errors, postgres_escapes)
        {
            clauses.push(clause);
        }
    }

    match clauses.len() {
        0 => None,
        1 => clauses.into_iter().next(),
        _ => Some(LogicalFilter::And(clauses)),
    }
}

fn logical_column_filter_from_json(
    column: &str,
    value: &Value,
    errors: &mut Vec<String>,
    postgres_escapes: bool,
) -> Option<LogicalFilter> {
    let Value::Object(map) = value else {
        return Some(LogicalFilter::Comparison {
            field: column.to_string(),
            op: ComparisonOp::Eq,
            value: logical_value_from_json(value),
        });
    };

    let mut clauses = Vec::new();
    for (op, op_value) in map {
        let normalized = op.to_ascii_lowercase();
        match normalized.as_str() {
            "$eq" | "=" => clauses.push(LogicalFilter::Comparison {
                field: column.to_string(),
                op: ComparisonOp::Eq,
                value: logical_value_from_json(op_value),
            }),
            "$ne" | "!=" => clauses.push(LogicalFilter::Comparison {
                field: column.to_string(),
                op: ComparisonOp::Ne,
                value: logical_value_from_json(op_value),
            }),
            "$gt" | ">" => clauses.push(LogicalFilter::Comparison {
                field: column.to_string(),
                op: ComparisonOp::Gt,
                value: logical_value_from_json(op_value),
            }),
            "$gte" | ">=" => clauses.push(LogicalFilter::Comparison {
                field: column.to_string(),
                op: ComparisonOp::Ge,
                value: logical_value_from_json(op_value),
            }),
            "$lt" | "<" => clauses.push(LogicalFilter::Comparison {
                field: column.to_string(),
                op: ComparisonOp::Lt,
                value: logical_value_from_json(op_value),
            }),
            "$lte" | "<=" => clauses.push(LogicalFilter::Comparison {
                field: column.to_string(),
                op: ComparisonOp::Le,
                value: logical_value_from_json(op_value),
            }),
            "$like" | "like" | "$ilike" | "ilike" => {
                let Some(pattern) = like_filter_pattern(column, op_value, errors, postgres_escapes)
                else {
                    continue;
                };
                clauses.push(LogicalFilter::Comparison {
                    field: column.to_string(),
                    op: if normalized.contains("ilike") {
                        ComparisonOp::ILike
                    } else {
                        ComparisonOp::Like
                    },
                    value: LogicalValue::String(pattern.to_string()),
                });
            }
            "$in" | "in" => {
                let Some(values) = op_value.as_array() else {
                    errors.push(format!("$in filter on {} requires an array value", column));
                    continue;
                };
                clauses.push(LogicalFilter::InList {
                    field: column.to_string(),
                    values: values.iter().map(logical_value_from_json).collect(),
                });
            }
            "$is_null" | "is_null" | "$not_null" | "is_not_null" => {
                // The flag's value is honoured: `$is_null: false` = IS NOT NULL.
                let wants_null = normalized.contains("is_null") == op_value.as_bool().unwrap_or(true);
                let is_null = LogicalFilter::IsNull(column.to_string());
                clauses.push(if wants_null {
                    is_null
                } else {
                    LogicalFilter::Not(Box::new(is_null))
                });
            }
            "$nin" | "nin" => {
                let Some(values) = op_value.as_array() else {
                    errors.push(format!("$nin filter on {} requires an array value", column));
                    continue;
                };
                clauses.push(LogicalFilter::Not(Box::new(LogicalFilter::InList {
                    field: column.to_string(),
                    values: values.iter().map(logical_value_from_json).collect(),
                })));
            }
            "$between" | "between" => {
                let Some([low, high]) = op_value.as_array().map(Vec::as_slice).and_then(|items| {
                    <&[Value; 2]>::try_from(items).ok().map(|pair| pair.clone())
                }) else {
                    errors.push(format!(
                        "$between filter on {} requires a two-element array [low, high]",
                        column
                    ));
                    continue;
                };
                clauses.push(LogicalFilter::And(vec![
                    LogicalFilter::Comparison {
                        field: column.to_string(),
                        op: ComparisonOp::Ge,
                        value: logical_value_from_json(&low),
                    },
                    LogicalFilter::Comparison {
                        field: column.to_string(),
                        op: ComparisonOp::Le,
                        value: logical_value_from_json(&high),
                    },
                ]));
            }
            "$not" | "not" => {
                if !op_value.is_object() {
                    errors.push(format!("$not filter on {} requires an operator object", column));
                    continue;
                }
                if let Some(inner) =
                    logical_column_filter_from_json(column, op_value, errors, postgres_escapes)
                {
                    clauses.push(LogicalFilter::Not(Box::new(inner)));
                }
            }
            "$contains" | "contains" | "$contained_by" | "contained_by" | "$has_key"
            | "has_key" | "$overlaps" | "overlaps" | "$overlap" | "overlap" | "$matches"
            | "matches" => {
                errors.push(format!(
                    "filter operator '{}' on column '{}' has no neutral IR equivalent yet",
                    op, column
                ));
            }
            _ => errors.push(format!(
                "unsupported filter operator {} (supported: $eq, $ne, $gt, $gte, $lt, $lte, $in, $nin, $between, $like, $ilike, $is_null, $not_null, $not, $contains, $contained_by, $overlaps, $has_key, $matches)",
                op
            )),
        }
    }

    match clauses.len() {
        0 => None,
        1 => clauses.into_iter().next(),
        _ => Some(LogicalFilter::And(clauses)),
    }
}

// Phase I: broker.rs split into helper modules.
mod helpers;
mod like_pattern;
mod pg_trgm;
pub(crate) use helpers::*;
pub(crate) use pg_trgm::{PgTrgmIndexRequirement, select_pg_trgm_requirements};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_logical_operator_without_a_list_names_the_operator_and_what_was_sent() {
        for (value, sent) in [
            (Value::Null, "null was sent"),
            (serde_json::json!({"a": 1}), "one object was sent"),
            (serde_json::json!("x"), "text was sent"),
            (serde_json::json!(7), "a number was sent"),
            (serde_json::json!(true), "true or false was sent"),
        ] {
            let message = logical_operator_needs_array("$or", &value);
            assert!(message.contains("'$or' takes a list"), "{message}");
            assert!(message.contains(sent), "{message}");
        }
        // The caller's values are not echoed.
        let message = logical_operator_needs_array("$and", &serde_json::json!("s3cret"));
        assert!(!message.contains("s3cret"), "{message}");
    }

    // A zero-row mutation is not a write: build_audit_event must return None so no
    // `update`/`delete` event (with a resource_uri + checksum implying a modified
    // record) is written to the audit log for a change that never happened.
    #[test]
    fn no_audit_event_for_a_zero_row_mutation() {
        let ctx = RequestContext {
            tenant_id: "t1".to_string(),
            ..RequestContext::default()
        };
        // FIX: 0 affected rows -> no audit event.
        assert!(
            build_audit_event(&ctx, "update", "sql://fleet/driver_sessions", "sha256:x", 0)
                .is_none(),
            "a mutation that changed nothing must not produce an audit event"
        );
        // A real mutation (>0 rows) still audits, with its fields intact.
        let event = build_audit_event(&ctx, "update", "sql://fleet/driver_sessions", "sha256:x", 2)
            .expect("a 2-row update must produce an audit event");
        assert_eq!(event.event_type, "update");
        assert_eq!(event.resource_uri, "sql://fleet/driver_sessions");
    }

    // The `= NULL` trap: a bare-null filter value must be rejected on the WRITE
    // path (update/delete via compile_filter_predicates), symmetric with the read
    // path, instead of silently compiling to `col = NULL` (always UNKNOWN) and
    // no-op'ing the mutation.
    #[test]
    fn write_filter_rejects_bare_null_comparison() {
        use std::collections::{BTreeMap, BTreeSet};
        let allowed: BTreeSet<String> = ["ended_at".to_string()].into_iter().collect();
        let encrypted: BTreeMap<String, String> = BTreeMap::new();

        // FIX: `{"ended_at": null}` is rejected (no SQL, an IsNull-directing error).
        let mut errors = Vec::new();
        let mut params = Vec::new();
        let compiled = compile_filter_predicates(
            &serde_json::json!({ "ended_at": null }),
            &allowed,
            &encrypted,
            &mut errors,
            &mut params,
            1,
            &BackendKind::Postgres,
        );
        assert!(
            compiled.sql.is_empty(),
            "a null comparison must not compile to `col = NULL`, got: {}",
            compiled.sql
        );
        assert!(
            errors.iter().any(|e| e.contains("IsNull")),
            "the error must direct callers to IsNull, got: {errors:?}"
        );

        // A non-null equality still compiles cleanly.
        let mut ok_errors = Vec::new();
        let mut ok_params = Vec::new();
        let ok = compile_filter_predicates(
            &serde_json::json!({ "ended_at": "2026-08-02T00:00:00Z" }),
            &allowed,
            &encrypted,
            &mut ok_errors,
            &mut ok_params,
            1,
            &BackendKind::Postgres,
        );
        assert!(
            ok_errors.is_empty(),
            "a non-null equality must compile: {ok_errors:?}"
        );
        assert!(ok.sql.contains("ended_at"), "got: {}", ok.sql);
    }
    use crate::generation::{
        ManifestColumn, ManifestColumnSecurity, ManifestIndex, ManifestTableSecurity,
    };
    use crate::ir::compile::{
        CompileContext, CompileOperation, CompiledRendering, compile_for_backend,
    };
    use serde_json::json;

    // X-4: a tenant predicate inside `$or` must NOT satisfy isolation, because an
    // OR arm does not constrain every returned row.
    #[test]
    fn mandatory_and_columns_excludes_or_branches() {
        let allowed: BTreeSet<String> = ["tenant_id", "status", "id"]
            .into_iter()
            .map(String::from)
            .collect();

        // Top-level AND context: tenant_id is mandatory.
        let top = json!({"tenant_id": "t1", "status": "open"});
        assert!(mandatory_and_columns(&top, &allowed).contains(&"tenant_id".to_string()));

        // tenant_id ANDed with an $or group: still mandatory.
        let anded = json!({"tenant_id": "t1", "$or": [{"status": "open"}, {"id": 1}]});
        assert!(mandatory_and_columns(&anded, &allowed).contains(&"tenant_id".to_string()));

        // tenant_id buried INSIDE an $or: NOT mandatory (the leak X-4 closes).
        let in_or = json!({"$or": [{"tenant_id": "t1"}, {"status": "open"}]});
        assert!(!mandatory_and_columns(&in_or, &allowed).contains(&"tenant_id".to_string()));

        // Nested $and inside the tree keeps its columns mandatory.
        let nested_and = json!({"$and": [{"tenant_id": "t1"}, {"status": "open"}]});
        assert!(mandatory_and_columns(&nested_and, &allowed).contains(&"tenant_id".to_string()));
    }

    fn test_column(name: &str) -> ManifestColumn {
        ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            sql_type: "TEXT".to_string(),
            is_primary: name == "id",
            ..ManifestColumn::default()
        }
    }

    // ── W7: partial-update planner ───────────────────────────────────────────

    fn update_test_manifest() -> CatalogManifest {
        let mut attempts = test_column("login_attempts");
        attempts.sql_type = "INTEGER".to_string();
        let table = ManifestTable {
            columns: vec![
                test_column("id"),
                test_column("tenant_id"),
                test_column("status"),
                attempts,
            ],
            table_security: ManifestTableSecurity {
                tenant_column: "tenant_id".to_string(),
                ..ManifestTableSecurity::default()
            },
            ..ManifestTable::default()
        };
        test_manifest(table)
    }

    /// C22: a table declaring `required_scope` must be denied to a caller holding
    /// only the coarse verb scope, and allowed once the caller carries it.
    #[test]
    fn table_required_scope_is_enforced() {
        let mut manifest = update_test_manifest();
        manifest.tables[0].required_scope = "hr:write".to_string();
        let request = |scopes: Vec<String>| UpdatePlanRequest {
            context: RequestContext {
                tenant_id: "t1".to_string(),
                purpose: "unit-test".to_string(),
                scopes,
                ..RequestContext::default()
            },
            message_type: "acme.test.v1.Widget".to_string(),
            filter: json!({"id": "w1", "tenant_id": "t1"}),
            changes: json!({"status": "closed"}),
            increments: vec![],
            return_record: false,
        };
        let denied = build_update_plan(&manifest, &request(vec!["udb:write".to_string()]));
        assert!(
            denied
                .errors
                .iter()
                .any(|e| e.contains("scope hr:write is required")),
            "per-table scope must be required: {:?}",
            denied.errors
        );
        let allowed = build_update_plan(
            &manifest,
            &request(vec!["udb:write".to_string(), "hr:write".to_string()]),
        );
        assert!(
            !allowed.errors.iter().any(|e| e.contains("hr:write")),
            "carrying the table scope must clear the error: {:?}",
            allowed.errors
        );
    }

    /// A RANGE-partitioned table cannot carry a unique index that omits its
    /// partition key, so the arbiter is widened with it. When that column is
    /// server-owned the caller cannot supply it, every INSERT gets a fresh
    /// value, ON CONFLICT never matches, and the upsert silently writes a
    /// duplicate for a declared-unique key. Refuse instead.
    #[test]
    fn upsert_refuses_a_partitioned_conflict_target_the_caller_cannot_supply() {
        let mut created_at = test_column("created_at");
        created_at.sql_type = "TIMESTAMPTZ".to_string();
        created_at.exclude_from_insert = true;

        let mut manifest = update_test_manifest();
        manifest.tables[0].columns.push(created_at);
        manifest.tables[0].primary_key = vec!["id".to_string(), "tenant_id".to_string()];
        manifest.tables[0].partition_strategy = "RANGE".to_string();
        manifest.tables[0].partition_column = "created_at".to_string();

        let plan_for = |m: &CatalogManifest| {
            build_upsert_plan(
                m,
                &UpsertPlanRequest {
                    context: RequestContext {
                        tenant_id: "t1".to_string(),
                        purpose: "unit-test".to_string(),
                        scopes: vec!["udb:write".to_string()],
                        ..RequestContext::default()
                    },
                    message_type: "acme.test.v1.Widget".to_string(),
                    record: json!({"id": "w1", "tenant_id": "t1", "status": "open"}),
                    ..UpsertPlanRequest::default()
                },
            )
        };

        let refused = plan_for(&manifest);
        assert!(
            refused
                .errors
                .iter()
                .any(|e| e.contains("would never match") && e.contains("created_at")),
            "a server-owned partition column must refuse the upsert: {:?}",
            refused.errors
        );

        // Caller-supplied partition column: the widened arbiter is real and does
        // match, so this must still be allowed.
        let mut supplied = manifest.clone();
        supplied.tables[0]
            .columns
            .iter_mut()
            .find(|c| c.column_name == "created_at")
            .expect("created_at column")
            .exclude_from_insert = false;
        assert!(
            !plan_for(&supplied)
                .errors
                .iter()
                .any(|e| e.contains("would never match")),
            "a caller-supplied partition column must remain allowed"
        );

        // Unpartitioned tables are untouched.
        let mut plain = manifest.clone();
        plain.tables[0].partition_strategy = String::new();
        plain.tables[0].partition_column = String::new();
        assert!(
            !plan_for(&plain)
                .errors
                .iter()
                .any(|e| e.contains("would never match")),
            "an unpartitioned table must be unaffected"
        );
    }

    /// PostGIS `GEOGRAPHY` and `INET` have a canonical TEXT input form but no
    /// assignment cast from a bound `text` parameter. Upsert gets the cast from
    /// the IR compiler; Update has no bridged emitter, so the planner must emit
    /// it here or the statement dies with SQLSTATE 42804 and every served point
    /// move fails.
    #[test]
    fn update_plan_casts_placeholders_for_types_without_a_text_assignment_cast() {
        let mut manifest = update_test_manifest();
        let mut location = test_column("location");
        location.sql_type = "GEOGRAPHY(POINT,4326)".to_string();
        let mut last_seen_ip = test_column("last_seen_ip");
        last_seen_ip.sql_type = "INET".to_string();
        manifest.tables[0].columns.push(location);
        manifest.tables[0].columns.push(last_seen_ip);

        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                context: RequestContext {
                    tenant_id: "t1".to_string(),
                    purpose: "unit-test".to_string(),
                    scopes: vec!["udb:write".to_string()],
                    ..RequestContext::default()
                },
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"id": "w1", "tenant_id": "t1"}),
                changes: json!({
                    "location": "0101000020e6100000fc1873d7129a564080b74082e2c73740",
                    "last_seen_ip": "10.1.2.3",
                    "status": "closed",
                }),
                increments: vec![],
                return_record: false,
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(
            plan.sql.contains("\"location\" = $2::GEOGRAPHY"),
            "geography assignment must be cast: {}",
            plan.sql
        );
        assert!(
            plan.sql.contains("\"last_seen_ip\" = $1::INET"),
            "inet assignment must be cast: {}",
            plan.sql
        );
        // A plain TEXT column keeps its bare placeholder — the cast is applied
        // only where PostgreSQL actually needs one.
        assert!(
            plan.sql.contains("\"status\" = $3,") || plan.sql.contains("\"status\" = $3 "),
            "text assignment must stay uncast: {}",
            plan.sql
        );
    }

    #[test]
    fn update_plan_compiles_set_increment_where_with_isolation() {
        let manifest = update_test_manifest();
        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                context: RequestContext {
                    tenant_id: "t1".to_string(),
                    purpose: "unit-test".to_string(),
                    scopes: vec!["udb:write".to_string()],
                    ..RequestContext::default()
                },
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"id": "w1", "tenant_id": "t1"}),
                changes: json!({"status": "closed"}),
                increments: vec![("login_attempts".to_string(), 1.0)],
                return_record: false,
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        // SET params first (changes sorted by column, then increments), filter after.
        assert!(
            plan.sql.starts_with(
                "UPDATE \"public\".\"widgets\" SET \"status\" = $1, \"login_attempts\" = COALESCE(\"login_attempts\", 0) + $2 WHERE "
            ),
            "unexpected sql: {}",
            plan.sql
        );
        assert_eq!(
            plan.parameter_columns,
            // SET (status, login_attempts) + filter (id, tenant_id) + the RLS1
            // defense-in-depth caller-tenant backstop param appended last.
            ["status", "login_attempts", "id", "tenant_id", "tenant_id"]
        );
        assert!(
            plan.sql.ends_with("AND \"tenant_id\" = $5"),
            "update carries the RLS1 caller-tenant backstop: {}",
            plan.sql
        );
        assert!(!plan.sql.contains("RETURNING"));
        assert_eq!(plan.operation, "update");
        assert_eq!(plan.audit_event_type, "udb.sql.update");
    }

    #[test]
    fn filter_grammar_covers_nin_between_not_and_a_false_is_null() {
        let manifest = update_test_manifest();
        let filter = json!({
            "tenant_id": "t1",
            "status": {"$nin": ["closed", "void"]},
            "login_attempts": {"$between": [1, 5]},
            "id": {"$not": {"$in": ["w1", "w2"]}}
        });
        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                context: RequestContext {
                    tenant_id: "t1".to_string(),
                    purpose: "unit-test".to_string(),
                    scopes: vec!["udb:write".to_string()],
                    ..RequestContext::default()
                },
                message_type: "acme.test.v1.Widget".to_string(),
                filter: filter.clone(),
                changes: json!({"status": "open"}),
                increments: Vec::new(),
                return_record: false,
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(
            plan.sql.contains("NOT (\"status\" = ANY($"),
            "sql: {}",
            plan.sql
        );
        assert!(
            plan.sql.contains("\"login_attempts\" BETWEEN $"),
            "sql: {}",
            plan.sql
        );
        assert!(
            plan.sql.contains("NOT (\"id\" = ANY($"),
            "sql: {}",
            plan.sql
        );
        // One bound value per placeholder the filter compiled (changes + scope
        // backstop excluded): the `$between` pair binds as two values.
        let filter_values = crate::runtime::postgres_helpers::filter_bind_values(&filter);
        assert_eq!(filter_values.len(), 5, "{filter_values:?}");

        let mut errors = Vec::new();
        let mut columns = Vec::new();
        let not_null = compile_column_predicate(
            "deleted_at",
            &json!({"$is_null": false}),
            &mut errors,
            &mut columns,
            1,
            &BackendKind::Postgres,
        );
        assert_eq!(not_null.sql, "\"deleted_at\" IS NOT NULL");
        let unknown = compile_column_predicate(
            "deleted_at",
            &json!({"$regex": "x"}),
            &mut errors,
            &mut columns,
            1,
            &BackendKind::Postgres,
        );
        assert!(unknown.sql.is_empty());
        assert!(
            errors.iter().any(|e| e.contains("supported: $eq")),
            "{errors:?}"
        );
    }

    #[test]
    fn update_plan_return_record_appends_returning() {
        let manifest = update_test_manifest();
        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                context: RequestContext {
                    tenant_id: "t1".to_string(),
                    purpose: "unit-test".to_string(),
                    scopes: vec!["udb:write".to_string()],
                    ..RequestContext::default()
                },
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"id": "w1", "tenant_id": "t1"}),
                changes: json!({"status": "open"}),
                increments: Vec::new(),
                return_record: true,
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(plan.sql.ends_with(" RETURNING *"), "sql: {}", plan.sql);
    }

    #[test]
    fn update_plan_fail_closed_shapes() {
        let manifest = update_test_manifest();
        let base = UpdatePlanRequest {
            context: RequestContext {
                tenant_id: "t1".to_string(),
                purpose: "unit-test".to_string(),
                scopes: vec!["udb:write".to_string()],
                ..RequestContext::default()
            },
            message_type: "acme.test.v1.Widget".to_string(),
            filter: json!({"id": "w1", "tenant_id": "t1"}),
            changes: json!({"status": "x"}),
            increments: Vec::new(),
            return_record: false,
        };

        // Identity/isolation columns are immutable through Update.
        for immutable in ["id", "tenant_id"] {
            let plan = build_update_plan(
                &manifest,
                &UpdatePlanRequest {
                    changes: json!({ immutable: "nope" }),
                    ..base.clone()
                },
            );
            assert!(
                plan.errors.iter().any(|e| e.contains("immutable")),
                "{immutable}: {:?}",
                plan.errors
            );
        }

        // A column cannot be both set and incremented.
        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                changes: json!({"login_attempts": 5}),
                increments: vec![("login_attempts".to_string(), 1.0)],
                ..base.clone()
            },
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("both changes and increments")),
            "{:?}",
            plan.errors
        );

        // Unknown columns and empty updates are rejected.
        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                changes: json!({"no_such_column": 1}),
                ..base.clone()
            },
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("unknown update column")),
            "{:?}",
            plan.errors
        );
        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                changes: json!({}),
                ..base.clone()
            },
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("at least one change or increment")),
            "{:?}",
            plan.errors
        );

        // X-4 posture carries over: tenant inside $or does NOT satisfy isolation.
        let plan = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                filter: json!({"$or": [{"tenant_id": "t1"}, {"id": "w1"}]}),
                ..base.clone()
            },
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("tenant isolation requires filter on tenant_id")),
            "{:?}",
            plan.errors
        );
    }

    // W2 (tip 3 stage 1): equality on an encrypted column must FAIL CLOSED with
    // a typed error naming the blind-index sibling — never silently match
    // nothing. Applies at every depth of the filter tree and to every verb that
    // compiles filters (select/delete/update share the compiler).
    #[test]
    fn encrypted_filter_fails_closed_naming_blind_index() {
        let mut mobile = test_column("mobile_number");
        mobile.security = ManifestColumnSecurity {
            is_encrypted: true,
            ..ManifestColumnSecurity::default()
        };
        let mut mobile_idx = test_column("mobile_number_idx");
        mobile_idx.security = ManifestColumnSecurity {
            is_blind_index: true,
            ..ManifestColumnSecurity::default()
        };
        let mut ssn = test_column("ssn");
        ssn.security = ManifestColumnSecurity {
            is_encrypted: true,
            ..ManifestColumnSecurity::default()
        };
        let table = ManifestTable {
            columns: vec![
                test_column("id"),
                test_column("tenant_id"),
                mobile,
                mobile_idx,
                ssn,
            ],
            table_security: ManifestTableSecurity {
                tenant_column: "tenant_id".to_string(),
                ..ManifestTableSecurity::default()
            },
            ..ManifestTable::default()
        };
        let manifest = test_manifest(table);
        let request = |filter: Value| DeletePlanRequest {
            context: RequestContext {
                tenant_id: "t1".to_string(),
                purpose: "unit-test".to_string(),
                scopes: vec!["udb:write".to_string()],
                ..RequestContext::default()
            },
            message_type: "acme.test.v1.Widget".to_string(),
            filter,
        };

        // Top-level predicate on the encrypted column: typed error names the idx.
        let plan = build_delete_plan(
            &manifest,
            &request(json!({"tenant_id": "t1", "mobile_number": "+15550100"})),
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("encrypted column \"mobile_number\"")
                    && e.contains("\"mobile_number_idx\"")),
            "{:?}",
            plan.errors
        );

        // Nested inside $or: still caught.
        let plan = build_delete_plan(
            &manifest,
            &request(json!({"tenant_id": "t1", "$or": [{"mobile_number": "x"}, {"id": "w1"}]})),
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("encrypted column \"mobile_number\"")),
            "{:?}",
            plan.errors
        );

        // Encrypted column WITHOUT a blind index: generic guidance.
        let plan = build_delete_plan(&manifest, &request(json!({"tenant_id": "t1", "ssn": "x"})));
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("encrypted column \"ssn\"")
                    && e.contains("declare a blind-index column")),
            "{:?}",
            plan.errors
        );

        // Filtering on the blind-index sibling itself is legal.
        let plan = build_delete_plan(
            &manifest,
            &request(json!({"tenant_id": "t1", "mobile_number_idx": "hmac-token"})),
        );
        assert!(
            !plan.errors.iter().any(|e| e.contains("encrypted column")),
            "{:?}",
            plan.errors
        );
    }

    // ── #3/#4: soft-delete planner behavior ──────────────────────────────────

    fn soft_delete_test_manifest() -> CatalogManifest {
        test_manifest(ManifestTable {
            columns: vec![
                test_column("id"),
                test_column("tenant_id"),
                test_column("status"),
                test_column("deleted_at"),
            ],
            table_security: ManifestTableSecurity {
                tenant_column: "tenant_id".to_string(),
                ..ManifestTableSecurity::default()
            },
            soft_delete: true,
            soft_delete_column: "deleted_at".to_string(),
            ..ManifestTable::default()
        })
    }

    fn soft_delete_delete_request(filter: Value) -> DeletePlanRequest {
        DeletePlanRequest {
            context: RequestContext {
                tenant_id: "tenant-a".to_string(),
                purpose: "unit-test".to_string(),
                scopes: vec!["udb:write".to_string()],
                ..RequestContext::default()
            },
            message_type: "acme.test.v1.Widget".to_string(),
            filter,
        }
    }

    // #3: a Delete on a soft-delete table becomes an idempotent tombstone UPDATE
    // that reuses the exact delete WHERE (tenant isolation + `$N` numbering) and
    // never emits a physical DELETE. The SET binds no parameter, so
    // `parameter_columns` and the verb/audit/cache contract are unchanged.
    #[test]
    fn delete_plan_soft_delete_rewrites_to_tombstone_update() {
        let manifest = soft_delete_test_manifest();
        let plan = build_delete_plan(
            &manifest,
            &soft_delete_delete_request(json!({"id": "w1", "tenant_id": "tenant-a"})),
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert_eq!(
            plan.sql,
            // The trailing `AND "tenant_id" = $3` is the VERIFIED caller tenant
            // appended by `append_verified_scope_predicates`. The caller's own
            // `tenant_id` in the filter ($2) is attacker-controlled — presence of
            // the column was the only thing checked — so the soft-delete
            // tombstone, which the bridged emitter always declines and therefore
            // always lands on this SQL, carries the backstop too.
            "UPDATE \"public\".\"widgets\" SET \"deleted_at\" = NOW() WHERE ((\"id\" = $1 AND \"tenant_id\" = $2) AND \"tenant_id\" = $3) AND \"deleted_at\" IS NULL"
        );
        assert!(
            !plan.sql.to_ascii_uppercase().contains("DELETE FROM"),
            "soft-delete must never physically DELETE: {}",
            plan.sql
        );
        // Third entry is the appended verified-tenant backstop bind.
        assert_eq!(plan.parameter_columns, ["id", "tenant_id", "tenant_id"]);
        assert_eq!(plan.context_parameter_values, ["tenant-a"]);
        assert_eq!(plan.operation, "delete");
        assert_eq!(plan.audit_event_type, "udb.sql.delete");
    }

    // #3: tenant isolation is still enforced on the soft-delete path, and even a
    // rejected soft-delete plan must not be a physical DELETE.
    #[test]
    fn delete_plan_soft_delete_preserves_tenant_isolation() {
        let manifest = soft_delete_test_manifest();
        let plan = build_delete_plan(&manifest, &soft_delete_delete_request(json!({"id": "w1"})));
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("tenant isolation requires filter on tenant_id")),
            "{:?}",
            plan.errors
        );
        assert!(
            !plan.sql.to_ascii_uppercase().contains("DELETE FROM"),
            "even a rejected soft-delete plan must not physically DELETE: {}",
            plan.sql
        );
    }

    // #3: malformed soft-delete metadata fails closed BEFORE mutating and never
    // degrades to a physical DELETE.
    #[test]
    fn delete_plan_soft_delete_malformed_metadata_fails_closed() {
        // Declared column absent from the table.
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].soft_delete_column = "gone".to_string();
        let plan = build_delete_plan(
            &manifest,
            &soft_delete_delete_request(json!({"id": "w1", "tenant_id": "tenant-a"})),
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("soft_delete_column 'gone' is not a declared column")),
            "{:?}",
            plan.errors
        );
        assert!(
            !plan.sql.to_ascii_uppercase().contains("DELETE FROM"),
            "{}",
            plan.sql
        );

        // Empty column with soft_delete set.
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].soft_delete_column = String::new();
        let plan = build_delete_plan(
            &manifest,
            &soft_delete_delete_request(json!({"id": "w1", "tenant_id": "tenant-a"})),
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("declares no soft_delete_column")),
            "{:?}",
            plan.errors
        );
        assert!(
            !plan.sql.to_ascii_uppercase().contains("DELETE FROM"),
            "{}",
            plan.sql
        );
    }

    // #3: a non-soft-delete table still emits a physical DELETE (regression).
    #[test]
    fn delete_plan_non_soft_delete_still_physical() {
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].soft_delete = false;
        let plan = build_delete_plan(
            &manifest,
            &soft_delete_delete_request(json!({"id": "w1", "tenant_id": "tenant-a"})),
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(
            plan.sql
                .starts_with("DELETE FROM \"public\".\"widgets\" WHERE "),
            "{}",
            plan.sql
        );
    }

    // #3: the neutral-IR delete bridge declines for soft-delete tables so the
    // served path falls back to the planner's soft-delete UPDATE.
    #[test]
    fn delete_logical_delete_declines_for_soft_delete_table() {
        let manifest = soft_delete_test_manifest();
        let errors = build_delete_logical_delete(
            &manifest,
            &soft_delete_delete_request(json!({"id": "w1", "tenant_id": "tenant-a"})),
        )
        .expect_err("soft-delete table must not lower to a neutral hard delete");
        assert!(
            errors
                .iter()
                .any(|e| e.contains("does not lower to a neutral hard delete")),
            "{:?}",
            errors
        );
    }

    // #4: ordinary reads on a soft-delete table default-exclude tombstoned rows
    // via an injected `IS NULL`, composed with the caller/tenant filter. The
    // injection binds no parameter.
    #[test]
    fn select_plan_soft_delete_injects_live_row_predicate() {
        let mut manifest = soft_delete_test_manifest();
        manifest.checksum_sha256 = "sd-inject".to_string();
        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"tenant_id": "tenant-a"}),
                ..SelectPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        // `$2` is the verified caller tenant appended after the caller filter.
        assert!(
            plan.sql.ends_with(
                "WHERE \"tenant_id\" = $1 AND \"tenant_id\" = $2 AND \"deleted_at\" IS NULL"
            ),
            "{}",
            plan.sql
        );
        assert_eq!(plan.parameter_columns, ["tenant_id", "tenant_id"]);
        assert_eq!(plan.context_parameter_values, ["tenant-a"]);
    }

    // The fallback select SQL (served when the bridged emitter declines a filter
    // shape such as `$contains`, or is switched off) must bind the VERIFIED
    // caller tenant, not trust the tenant value named in the caller's filter.
    #[test]
    fn select_plan_fallback_binds_verified_tenant_not_filter_value() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let mut manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("payload")],
            ..ManifestTable::default()
        });
        manifest.checksum_sha256 = "select-verified-scope".to_string();
        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({
                    "tenant_id": "tenant-victim",
                    "payload": {"$contains": {"kind": "invoice"}},
                }),
                ..SelectPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        let backstop = format!("AND \"tenant_id\" = ${}", plan.parameter_columns.len());
        assert!(plan.sql.contains(&backstop), "{}", plan.sql);
        assert_eq!(
            plan.parameter_columns.last().map(String::as_str),
            Some("tenant_id")
        );
        assert_eq!(
            plan.context_parameter_values,
            ["tenant-a"],
            "the bound value is the verified context tenant, never the filter's"
        );
    }

    // Project isolation mirrors tenant on the fallback select.
    #[test]
    fn select_plan_fallback_binds_verified_project() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let mut project = test_column("project_id");
        project.is_project_column = true;
        let mut manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, project],
            ..ManifestTable::default()
        });
        manifest.checksum_sha256 = "select-verified-project".to_string();
        let mut context = read_context();
        context.project_id = "project-a".to_string();
        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context,
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"tenant_id": "tenant-a", "project_id": "project-victim"}),
                ..SelectPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(
            plan.sql
                .ends_with("AND \"tenant_id\" = $3 AND \"project_id\" = $4"),
            "{}",
            plan.sql
        );
        assert_eq!(plan.context_parameter_values, ["tenant-a", "project-a"]);
    }

    fn upsert_scope_manifest() -> CatalogManifest {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("status")],
            ..ManifestTable::default()
        })
    }

    // Cross-tenant takeover: the conflict branch never reassigns the tenant
    // column and only fires for a conflicting row already in the caller's tenant.
    #[test]
    fn upsert_plan_guards_conflict_update_by_tenant() {
        let manifest = upsert_scope_manifest();
        let plan = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                record: json!({"id": "w1", "tenant_id": "tenant-a", "status": "open"}),
                ..UpsertPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert_eq!(
            plan.sql,
            "INSERT INTO \"public\".\"widgets\" (\"id\", \"status\", \"tenant_id\") \
             VALUES ($1, $2, $3) ON CONFLICT (\"id\") DO UPDATE SET \"status\" = EXCLUDED.\"status\" \
             WHERE \"widgets\".\"tenant_id\" IS NOT DISTINCT FROM EXCLUDED.\"tenant_id\""
        );
        assert!(
            !plan.sql.contains("\"tenant_id\" = EXCLUDED"),
            "tenant column must never be reassigned: {}",
            plan.sql
        );
    }

    // A record carrying only key + tenant keeps a guarded no-op DO UPDATE, so a
    // same-tenant replay still reports its row and a foreign one affects 0.
    #[test]
    fn upsert_plan_isolation_only_record_keeps_guarded_no_op_update() {
        let manifest = upsert_scope_manifest();
        let plan = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                record: json!({"id": "w1", "tenant_id": "tenant-a"}),
                ..UpsertPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(
            plan.sql.ends_with(
                "DO UPDATE SET \"tenant_id\" = EXCLUDED.\"tenant_id\" \
                 WHERE \"widgets\".\"tenant_id\" IS NOT DISTINCT FROM EXCLUDED.\"tenant_id\""
            ),
            "{}",
            plan.sql
        );
    }

    // Soft-delete: an upsert onto a tombstoned key revives it instead of
    // reporting `affected=1` on a row every read hides.
    #[test]
    fn upsert_plan_soft_delete_revives_tombstoned_row() {
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].primary_key = vec!["id".to_string()];
        let plan = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                record: json!({"id": "w1", "tenant_id": "tenant-a", "status": "open"}),
                ..UpsertPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(
            plan.sql.contains(
                "DO UPDATE SET \"status\" = EXCLUDED.\"status\", \"deleted_at\" = NULL WHERE "
            ),
            "{}",
            plan.sql
        );
        // The neutral IR cannot express the revive, so the bridge declines.
        let errors = build_upsert_logical_write(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                record: json!({"id": "w1", "tenant_id": "tenant-a", "status": "open"}),
                ..UpsertPlanRequest::default()
            },
        )
        .expect_err("soft-delete upsert stays on the planner");
        assert!(
            errors
                .iter()
                .any(|e| e.contains("does not lower to a neutral upsert")),
            "{errors:?}"
        );
    }

    // #4: the injected predicate composes with a top-level $or (already
    // parenthesized) as a trailing mandatory conjunct.
    #[test]
    fn select_plan_soft_delete_composes_with_or() {
        let mut manifest = soft_delete_test_manifest();
        manifest.checksum_sha256 = "sd-or".to_string();
        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({
                    "tenant_id": "tenant-a",
                    "$or": [{"status": "open"}, {"status": "queued"}],
                }),
                ..SelectPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        assert!(
            plan.sql.contains(" OR "),
            "OR group preserved: {}",
            plan.sql
        );
        assert!(
            plan.sql.ends_with("AND \"deleted_at\" IS NULL"),
            "live-row predicate is the trailing mandatory conjunct: {}",
            plan.sql
        );
    }

    // #4: a non-soft-delete read is unchanged (no injected predicate).
    #[test]
    fn select_plan_non_soft_delete_has_no_live_row_predicate() {
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].soft_delete = false;
        manifest.checksum_sha256 = "sd-nonsoft".to_string();
        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"tenant_id": "tenant-a"}),
                ..SelectPlanRequest::default()
            },
        );
        assert!(!plan.sql.contains("IS NULL"), "{}", plan.sql);
    }

    // #4: the neutral-IR read bridge also default-excludes tombstoned rows.
    #[test]
    fn select_logical_read_soft_delete_injects_is_null() {
        let manifest = soft_delete_test_manifest();
        let read = build_select_logical_read(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"tenant_id": "tenant-a"}),
                ..SelectPlanRequest::default()
            },
        )
        .expect("soft-delete read lowers to neutral read");
        let mut fields = Vec::new();
        read.filter
            .as_ref()
            .expect("filter")
            .referenced_fields(&mut fields);
        fields.sort();
        assert_eq!(fields, vec!["deleted_at", "tenant_id"]);
    }

    // #4: malformed soft-delete metadata fails the read closed rather than
    // leaking tombstoned rows.
    #[test]
    fn select_plan_soft_delete_malformed_metadata_fails_closed() {
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].soft_delete_column = "gone".to_string();
        manifest.checksum_sha256 = "sd-read-malformed".to_string();
        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({"tenant_id": "tenant-a"}),
                ..SelectPlanRequest::default()
            },
        );
        assert!(
            plan.errors
                .iter()
                .any(|e| e.contains("soft_delete_column 'gone' is not a declared column")),
            "{:?}",
            plan.errors
        );
    }

    // include_deleted: the planner SQL and the neutral-IR read both leave the
    // live-row predicate out, the tenant predicates stay, and the plan cache
    // never hands a plain read the include_deleted plan (or the reverse).
    #[test]
    fn select_include_deleted_drops_only_the_live_row_predicate() {
        let mut manifest = soft_delete_test_manifest();
        manifest.checksum_sha256 = "sd-include-deleted".to_string();
        let request = |include_deleted| SelectPlanRequest {
            context: read_context(),
            message_type: "acme.test.v1.Widget".to_string(),
            filter: json!({"tenant_id": "tenant-a"}),
            include_deleted,
            ..SelectPlanRequest::default()
        };
        let plain = build_select_query_plan(&manifest, &request(false));
        let with_deleted = build_select_query_plan(&manifest, &request(true));
        assert_eq!(with_deleted.errors, Vec::<String>::new());
        assert!(
            plain.sql.contains("\"deleted_at\" IS NULL"),
            "{}",
            plain.sql
        );
        assert!(
            with_deleted
                .sql
                .ends_with("WHERE \"tenant_id\" = $1 AND \"tenant_id\" = $2"),
            "{}",
            with_deleted.sql
        );
        assert_eq!(with_deleted.context_parameter_values, ["tenant-a"]);
        assert_ne!(
            select_plan_cache_key(&manifest, &request(false)),
            select_plan_cache_key(&manifest, &request(true))
        );
        // The plain plan is still served after the include_deleted one was cached.
        assert_eq!(
            build_select_query_plan(&manifest, &request(false)).sql,
            plain.sql
        );

        let read = build_select_logical_read(&manifest, &request(true))
            .expect("an include_deleted read lowers to neutral read");
        let mut fields = Vec::new();
        read.filter
            .as_ref()
            .expect("filter")
            .referenced_fields(&mut fields);
        fields.sort();
        fields.dedup();
        assert_eq!(fields, vec!["tenant_id"]);
    }

    // include_deleted on an entity without soft delete is refused by both
    // builders, never read as a plain Select.
    #[test]
    fn select_include_deleted_on_a_table_without_soft_delete_is_refused() {
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].soft_delete = false;
        manifest.checksum_sha256 = "sd-include-deleted-nonsoft".to_string();
        let request = SelectPlanRequest {
            context: read_context(),
            message_type: "acme.test.v1.Widget".to_string(),
            filter: json!({"tenant_id": "tenant-a"}),
            include_deleted: true,
            ..SelectPlanRequest::default()
        };
        let plan = build_select_query_plan(&manifest, &request);
        assert!(
            plan.errors
                .iter()
                .any(|e| e.starts_with("include_deleted:")),
            "{:?}",
            plan.errors
        );
        let errors = build_select_logical_read(&manifest, &request)
            .expect_err("the neutral read refuses it too");
        assert!(
            errors.iter().any(|e| e.starts_with("include_deleted:")),
            "{errors:?}"
        );
        assert!(soft_delete_read_column(&manifest.tables[0]).is_err());
    }

    // The column an include_deleted read marks rows with is the declared
    // soft-delete column; malformed metadata is reported, not guessed.
    #[test]
    fn soft_delete_read_column_names_the_declared_column() {
        let mut manifest = soft_delete_test_manifest();
        assert_eq!(
            soft_delete_read_column(&manifest.tables[0]).as_deref(),
            Ok("deleted_at")
        );
        manifest.tables[0].soft_delete_column = "gone".to_string();
        let error = soft_delete_read_column(&manifest.tables[0]).expect_err("undeclared column");
        assert!(error.contains("'gone' is not a declared column"), "{error}");
    }

    fn test_manifest(mut table: ManifestTable) -> CatalogManifest {
        table.message_name = "acme.test.v1.Widget".to_string();
        table.schema = "public".to_string();
        table.table = "widgets".to_string();
        table.primary_key = vec!["id".to_string()];
        CatalogManifest {
            tables: vec![table],
            ..CatalogManifest::default()
        }
    }

    fn colliding_auth_catalog() -> CatalogManifest {
        let mut tables = Vec::new();
        for (package, schema) in [
            ("acme.authn.entity.v1", "acme_authn"),
            ("udb.core.authn.entity.v1", "udb_authn"),
        ] {
            for (message, physical) in [("OTP", "otps"), ("User", "users"), ("Session", "sessions")]
            {
                tables.push(ManifestTable {
                    message_name: message.to_string(),
                    proto_package: package.to_string(),
                    schema: schema.to_string(),
                    table: physical.to_string(),
                    primary_key: vec!["id".to_string()],
                    columns: vec![test_column("id"), test_column("status")],
                    ..ManifestTable::default()
                });
            }
        }
        CatalogManifest {
            checksum_sha256: "catalog-fqn-planner-acceptance".to_string(),
            tables,
            ..CatalogManifest::default()
        }
    }

    fn read_context() -> RequestContext {
        RequestContext {
            tenant_id: "tenant-a".to_string(),
            purpose: "test".to_string(),
            scopes: vec!["udb:read".to_string()],
            ..RequestContext::default()
        }
    }

    fn write_context() -> RequestContext {
        RequestContext {
            tenant_id: "tenant-a".to_string(),
            purpose: "test".to_string(),
            scopes: vec!["udb:write".to_string()],
            ..RequestContext::default()
        }
    }

    fn compile_pg_sql(
        manifest: &CatalogManifest,
        context: &RequestContext,
        op: CompileOperation<'_>,
    ) -> (String, Vec<LogicalValue>) {
        let compile_ctx = CompileContext::new(manifest)
            .with_tenant(&context.tenant_id)
            .with_project(&context.project_id);
        let rendering = compile_for_backend(&BackendKind::Postgres, op, &compile_ctx)
            .expect("Postgres compiler must be present in this build")
            .expect("data-plane bridge should compile for Postgres");
        match rendering {
            CompiledRendering::Sql {
                backend,
                statement,
                params,
            } => {
                assert_eq!(backend, BackendKind::Postgres);
                (statement, params)
            }
            other => panic!("expected Postgres SQL rendering, got {other:?}"),
        }
    }

    #[test]
    fn request_context_consistency_helpers() {
        let strong = RequestContext {
            consistency: "strong".to_string(),
            max_replica_lag_ms: 250,
            ..RequestContext::default()
        };
        assert!(strong.requires_primary_read());
        assert_eq!(
            strong.replica_lag_override(),
            Some(std::time::Duration::from_millis(250))
        );

        let eventual = RequestContext {
            consistency: "eventual".to_string(),
            ..RequestContext::default()
        };
        assert!(!eventual.requires_primary_read());
        assert_eq!(eventual.replica_lag_override(), None);
    }

    #[test]
    fn colliding_catalog_select_and_upsert_route_only_by_exact_fqn() {
        let manifest = colliding_auth_catalog();
        for (message_type, expected_schema) in [
            ("acme.authn.entity.v1.OTP", "acme_authn"),
            ("udb.core.authn.entity.v1.OTP", "udb_authn"),
        ] {
            let select = build_select_query_plan(
                &manifest,
                &SelectPlanRequest {
                    context: read_context(),
                    message_type: message_type.to_string(),
                    filter: json!({"status": "pending"}),
                    ..SelectPlanRequest::default()
                },
            );
            assert!(select.errors.is_empty(), "{:?}", select.errors);
            assert_eq!(select.schema, expected_schema);
            assert_eq!(select.table, "otps");

            let upsert = build_upsert_plan(
                &manifest,
                &UpsertPlanRequest {
                    context: write_context(),
                    message_type: message_type.to_string(),
                    record: json!({"id": "otp-1", "status": "pending"}),
                    ..UpsertPlanRequest::default()
                },
            );
            assert!(upsert.errors.is_empty(), "{:?}", upsert.errors);
            assert_eq!(upsert.resource_uri, format!("sql://{expected_schema}/otps"));
        }

        let ambiguous_select = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "OTP".to_string(),
                ..SelectPlanRequest::default()
            },
        );
        assert!(
            ambiguous_select
                .errors
                .iter()
                .any(|error| error.contains("ambiguous message type 'OTP'")
                    && error.contains("acme.authn.entity.v1.OTP")
                    && error.contains("udb.core.authn.entity.v1.OTP")),
            "{:?}",
            ambiguous_select.errors
        );

        let ambiguous_upsert = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "OTP".to_string(),
                record: json!({"id": "otp-1"}),
                ..UpsertPlanRequest::default()
            },
        );
        assert!(
            ambiguous_upsert
                .errors
                .iter()
                .any(|error| error.contains("ambiguous message type 'OTP'")),
            "{:?}",
            ambiguous_upsert.errors
        );
        assert!(ambiguous_upsert.resource_uri.is_empty());
    }

    fn global_widget_manifest() -> CatalogManifest {
        test_manifest(ManifestTable {
            table_security: ManifestTableSecurity {
                tenant_isolation_mode: "global".to_string(),
                ..ManifestTableSecurity::default()
            },
            columns: vec![test_column("id"), test_column("status")],
            ..ManifestTable::default()
        })
    }

    fn assert_shared_write_refused(errors: &[String]) {
        assert!(
            errors
                .iter()
                .any(|error| error.contains("is a shared table")
                    && error.contains(GLOBAL_WRITE_SCOPE)
                    && error.contains("public.widgets")),
            "{errors:?}"
        );
    }

    #[test]
    fn global_table_is_only_an_explicitly_declared_tenantless_table() {
        let manifest = global_widget_manifest();
        assert!(is_global_table(&manifest.tables[0]));

        // An undeclared mode keeps the old behaviour.
        let undeclared = test_manifest(ManifestTable {
            columns: vec![test_column("id"), test_column("status")],
            ..ManifestTable::default()
        });
        assert!(!is_global_table(&undeclared.tables[0]));

        // A tenant column wins over a "none" mode: the table is tenant-scoped.
        let with_tenant = test_manifest(ManifestTable {
            table_security: ManifestTableSecurity {
                tenant_isolation_mode: "none".to_string(),
                ..ManifestTableSecurity::default()
            },
            columns: vec![test_column("id"), test_column("tenant_id")],
            ..ManifestTable::default()
        });
        assert!(!is_global_table(&with_tenant.tables[0]));
    }

    #[test]
    fn tenant_writer_cannot_change_a_shared_table() {
        let manifest = global_widget_manifest();
        let upsert = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "Widget".to_string(),
                record: json!({"id": "w1", "status": "open"}),
                ..UpsertPlanRequest::default()
            },
        );
        assert_shared_write_refused(&upsert.errors);

        let delete = build_delete_plan(
            &manifest,
            &DeletePlanRequest {
                context: write_context(),
                message_type: "Widget".to_string(),
                filter: json!({"id": "w1"}),
            },
        );
        assert_shared_write_refused(&delete.errors);

        let update = build_update_plan(
            &manifest,
            &UpdatePlanRequest {
                context: write_context(),
                message_type: "Widget".to_string(),
                filter: json!({"id": "w1"}),
                changes: json!({"status": "closed"}),
                ..UpdatePlanRequest::default()
            },
        );
        assert_shared_write_refused(&update.errors);

        let tx = build_transaction_plan(
            &manifest,
            &TransactionPlanRequest {
                context: RequestContext {
                    scopes: vec!["udb:write".to_string(), "udb:stream".to_string()],
                    ..write_context()
                },
                tx_id: "tx-1".to_string(),
                mutations: vec![TransactionMutation {
                    operation: "upsert".to_string(),
                    message_type: "Widget".to_string(),
                    record: json!({"id": "w1", "status": "open"}),
                    ..TransactionMutation::default()
                }],
                ..TransactionPlanRequest::default()
            },
        );
        assert_shared_write_refused(&tx.errors);
    }

    #[test]
    fn platform_admin_or_global_write_scope_may_change_a_shared_table() {
        let manifest = global_widget_manifest();
        for scope in [GLOBAL_WRITE_SCOPE, "udb:platform_admin"] {
            let context = RequestContext {
                scopes: vec!["udb:write".to_string(), scope.to_string()],
                ..write_context()
            };
            let upsert = build_upsert_plan(
                &manifest,
                &UpsertPlanRequest {
                    context: context.clone(),
                    message_type: "Widget".to_string(),
                    record: json!({"id": "w1", "status": "open"}),
                    ..UpsertPlanRequest::default()
                },
            );
            assert!(upsert.errors.is_empty(), "{scope}: {:?}", upsert.errors);
            assert!(global_table_write_error(&context, &manifest.tables[0]).is_none());
        }
        // A tenant-bound admin scope is an action privilege inside its tenant,
        // not platform authority.
        let tenant_admin = RequestContext {
            scopes: vec!["udb:write".to_string(), "udb:admin".to_string()],
            ..write_context()
        };
        assert!(global_table_write_error(&tenant_admin, &manifest.tables[0]).is_some());
    }

    #[test]
    fn reads_of_a_shared_table_stay_open_to_tenants() {
        let manifest = global_widget_manifest();
        let select = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "Widget".to_string(),
                filter: json!({"status": "open"}),
                ..SelectPlanRequest::default()
            },
        );
        assert!(select.errors.is_empty(), "{:?}", select.errors);
    }

    #[test]
    fn the_shared_marker_is_never_a_writing_tenant() {
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), test_column("tenant_id")],
            ..ManifestTable::default()
        });
        let context = RequestContext {
            tenant_id: SHARED_TENANT_MARKER.to_string(),
            ..write_context()
        };
        let upsert = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                context,
                message_type: "Widget".to_string(),
                record: json!({"id": "w1", "tenant_id": SHARED_TENANT_MARKER}),
                ..UpsertPlanRequest::default()
            },
        );
        assert!(
            upsert.errors.iter().any(|error| error.contains("reserved")),
            "{:?}",
            upsert.errors
        );
    }

    #[test]
    fn planner_resolves_system_tenant_column() {
        let mut tenant = test_column("_tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            enable_rls: true,
            columns: vec![test_column("id"), tenant, test_column("status")],
            ..ManifestTable::default()
        });

        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "Widget".to_string(),
                filter: json!({"_tenant_id": "tenant-a"}),
                ..SelectPlanRequest::default()
            },
        );

        assert_eq!(plan.tenant_column, "_tenant_id");
        assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    }

    #[test]
    fn planner_fails_closed_for_scoped_table_without_tenant_column() {
        let manifest = test_manifest(ManifestTable {
            enable_rls: true,
            table_security: ManifestTableSecurity {
                tenant_isolation_mode: "tenant".to_string(),
                ..ManifestTableSecurity::default()
            },
            columns: vec![test_column("id"), test_column("status")],
            ..ManifestTable::default()
        });

        let select = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "Widget".to_string(),
                filter: json!({"status": "open"}),
                ..SelectPlanRequest::default()
            },
        );
        assert!(
            select
                .errors
                .iter()
                .any(|error| error.contains("no resolvable tenant column")),
            "{:?}",
            select.errors
        );

        let upsert = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "Widget".to_string(),
                record: json!({"id": "w1", "status": "open"}),
                ..UpsertPlanRequest::default()
            },
        );
        assert!(
            upsert
                .errors
                .iter()
                .any(|error| error.contains("no resolvable tenant column")),
            "{:?}",
            upsert.errors
        );

        let delete = build_delete_plan(
            &manifest,
            &DeletePlanRequest {
                context: write_context(),
                message_type: "Widget".to_string(),
                filter: json!({"status": "open"}),
            },
        );
        assert!(
            delete
                .errors
                .iter()
                .any(|error| error.contains("no resolvable tenant column")),
            "{:?}",
            delete.errors
        );
    }

    #[test]
    fn like_escape_clause_renders_single_backslash_character() {
        let manifest = CatalogManifest {
            tables: vec![ManifestTable {
                message_name: "Doc".to_string(),
                schema: "public".to_string(),
                table: "docs".to_string(),
                columns: vec![
                    ManifestColumn {
                        field_name: "tenant_id".to_string(),
                        column_name: "tenant_id".to_string(),
                        security: ManifestColumnSecurity::default(),
                        ..ManifestColumn::default()
                    },
                    ManifestColumn {
                        field_name: "name".to_string(),
                        column_name: "name".to_string(),
                        security: ManifestColumnSecurity::default(),
                        ..ManifestColumn::default()
                    },
                ],
                ..ManifestTable::default()
            }],
            ..CatalogManifest::default()
        };
        let mut request = SelectPlanRequest {
            context: RequestContext {
                tenant_id: "tenant-a".to_string(),
                purpose: "test".to_string(),
                scopes: vec!["udb:read".to_string()],
                ..RequestContext::default()
            },
            message_type: "Doc".to_string(),
            filter: json!({
                "tenant_id": "tenant-a",
                "name": {
                    "$like": "abc\\_%"
                }
            }),
            ..SelectPlanRequest::default()
        };

        let plan = build_select_query_plan(&manifest, &request);

        assert!(
            plan.errors.is_empty(),
            "unexpected planner errors: {:?}",
            plan.errors
        );
        assert!(
            plan.sql.contains("ESCAPE '\\'"),
            "rendered SQL should contain one backslash between quotes: {}",
            plan.sql
        );
        assert!(
            !plan.sql.contains("ESCAPE '\\\\'"),
            "rendered SQL should not contain two backslashes between quotes: {}",
            plan.sql
        );
        for pattern in [r"\%name%", r"\_name%", r"\\name%"] {
            request.filter["name"]["$like"] = json!(pattern);
            let plan = build_select_query_plan(&manifest, &request);
            assert!(plan.errors.is_empty(), "{pattern}: {:?}", plan.errors);
            assert!(
                build_select_logical_read(&manifest, &request).is_ok(),
                "{pattern}"
            );
        }
        for value in [
            json!("%name%"),
            json!("_name"),
            json!(12),
            json!("é".repeat(129)),
        ] {
            request.filter["name"]["$like"] = value.clone();
            let sql = build_select_query_plan(&manifest, &request);
            let logical = build_select_logical_read(&manifest, &request).unwrap_err();
            assert!(!sql.errors.is_empty(), "{value}");
            assert_eq!(sql.errors, logical, "{value}");
        }
    }

    #[test]
    fn select_planner_logical_read_preserves_wrapper_value_adds() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let mut email = test_column("email");
        email.security = ManifestColumnSecurity {
            is_pii: true,
            is_encrypted: true,
            mask_in_logs: true,
            ..ManifestColumnSecurity::default()
        };
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("status"), email],
            ..ManifestTable::default()
        });

        let read = build_select_logical_read(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({
                    "tenant_id": "tenant-a",
                    "status": {"$in": ["open", "queued"]},
                }),
                sort: vec![SortSpec {
                    field: "status".to_string(),
                    descending: true,
                }],
                limit: 25,
                ..SelectPlanRequest::default()
            },
        )
        .expect("planner request should lower to neutral read");

        assert_eq!(read.message_type, "acme.test.v1.Widget");
        assert_eq!(
            read.projection.expect("projection").fields,
            vec!["id", "tenant_id", "status"],
            "implicit data-plane reads must keep excluding PII/encrypted columns"
        );
        assert_eq!(read.sort.len(), 1);
        assert_eq!(read.sort[0].field, "status");
        assert_eq!(read.sort[0].direction, SortDirection::Desc);
        assert_eq!(read.pagination.expect("limit").limit, Some(25));
        let mut fields = Vec::new();
        read.filter
            .as_ref()
            .expect("filter")
            .referenced_fields(&mut fields);
        fields.sort();
        assert_eq!(fields, vec!["status", "tenant_id"]);
    }

    #[test]
    fn select_planner_bridge_matches_postgres_compiler_for_safe_subset() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("status")],
            ..ManifestTable::default()
        });
        let context = read_context();
        let request = SelectPlanRequest {
            context: context.clone(),
            message_type: "acme.test.v1.Widget".to_string(),
            filter: json!({
                "tenant_id": "tenant-a",
                "status": "open",
            }),
            fields: vec![
                "id".to_string(),
                "tenant_id".to_string(),
                "status".to_string(),
            ],
            sort: vec![SortSpec {
                field: "status".to_string(),
                descending: true,
            }],
            limit: 10,
            include_deleted: false,
        };

        let legacy_plan = build_select_query_plan(&manifest, &request);
        assert!(legacy_plan.errors.is_empty(), "{:?}", legacy_plan.errors);
        let read = build_select_logical_read(&manifest, &request)
            .expect("data-plane Select should lower to neutral read");
        let (compiled_sql, compiled_params) =
            compile_pg_sql(&manifest, &context, CompileOperation::Read(&read));

        // The neutral-IR bridge is the SERVED-DEFAULT emitter and carries F6/RLS1's
        // defense-in-depth tenant backstop (`AND "tenant_id" = $N`); the fallback
        // planner now appends the same verified backstop, but the two are not
        // byte-identical (parenthesization, casts). Assert the relationship instead of equality:
        // the IR keeps the caller's predicates, appends exactly the tenant backstop
        // as one extra positional param, and preserves projection/order/limit.
        //
        // The ORDER between the two caller predicates (status vs tenant_id) is a
        // `serde_json` object-iteration artifact — alphabetical without the
        // `preserve_order` feature (slim builds) but insertion-order with it (the
        // full-feature build enables it transitively via cloud/otel deps). Assert
        // presence / occurrence-count / last-positional-param, never a hardcoded
        // inter-column order.
        assert!(
            compiled_sql.contains("\"status\" = $"),
            "IR keeps the caller status predicate: {compiled_sql}"
        );
        assert_eq!(
            compiled_sql.matches("\"tenant_id\" = $").count(),
            2,
            "IR keeps the caller tenant_id predicate AND appends the RLS backstop: {compiled_sql}"
        );
        assert!(
            compiled_sql.contains(&format!("AND \"tenant_id\" = ${}", compiled_params.len())),
            "IR appends the tenant backstop as the last positional param: {compiled_sql}"
        );
        assert!(
            compiled_sql.ends_with("ORDER BY \"status\" DESC LIMIT 10"),
            "IR preserves order/limit: {compiled_sql}"
        );
        let mut param_cols = legacy_plan.parameter_columns.clone();
        param_cols.sort();
        assert_eq!(
            param_cols,
            vec![
                "status".to_string(),
                "tenant_id".to_string(),
                "tenant_id".to_string()
            ],
            "legacy planner filters on the caller columns plus the verified tenant backstop \
             (inter-column order is a map-iteration artifact)"
        );
        assert_eq!(
            legacy_plan.parameter_columns.last().map(String::as_str),
            Some("tenant_id"),
            "the verified tenant backstop is the planner's last positional param"
        );
        assert_eq!(legacy_plan.context_parameter_values, ["tenant-a"]);
        // Caller's 2 params + the 1 tenant backstop.
        assert_eq!(
            compiled_params.len(),
            3,
            "2 caller params + tenant backstop"
        );
    }

    #[test]
    fn select_planner_logical_read_rejects_unrepresented_pg_only_ops() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("payload")],
            ..ManifestTable::default()
        });

        let errors = build_select_logical_read(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({
                    "tenant_id": "tenant-a",
                    "payload": {"$contains": {"kind": "invoice"}},
                }),
                ..SelectPlanRequest::default()
            },
        )
        .expect_err("jsonb containment has no neutral filter equivalent yet");

        assert!(
            errors.iter().any(|error| error.contains(
                "filter operator '$contains' on column 'payload' has no neutral IR equivalent yet"
            )),
            "{errors:?}"
        );
    }

    fn array_column_manifest() -> CatalogManifest {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let mut tags = test_column("tags");
        tags.sql_type = "TEXT[]".to_string();
        let mut owner_ids = test_column("owner_ids");
        owner_ids.sql_type = "UUID[]".to_string();
        test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, tags, owner_ids],
            ..ManifestTable::default()
        })
    }

    // `$overlaps` renders like `$contains`: `col && $N`, the value bound as the
    // column's own (typed array) type, for TEXT[] and UUID[] columns alike.
    #[test]
    fn select_plan_overlaps_renders_array_overlap_for_text_and_uuid_arrays() {
        let manifest = array_column_manifest();
        let filter = json!({
            "tenant_id": "tenant-a",
            "tags": {"$overlaps": ["red", "blue"]},
            "owner_ids": {"$overlaps": ["7f1c2a4e-0000-4000-8000-000000000001"]},
        });
        let plan = build_select_query_plan(
            &manifest,
            &SelectPlanRequest {
                context: read_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: filter.clone(),
                ..SelectPlanRequest::default()
            },
        );
        assert_eq!(plan.errors, Vec::<String>::new());
        let tags_at = plan
            .parameter_columns
            .iter()
            .position(|c| c == "tags")
            .expect("tags binds a parameter")
            + 1;
        let owners_at = plan
            .parameter_columns
            .iter()
            .position(|c| c == "owner_ids")
            .expect("owner_ids binds a parameter")
            + 1;
        assert!(
            plan.sql.contains(&format!("\"tags\" && ${tags_at}")),
            "{}",
            plan.sql
        );
        assert!(
            plan.sql.contains(&format!("\"owner_ids\" && ${owners_at}")),
            "{}",
            plan.sql
        );
        assert!(!plan.sql.contains("&& $0"), "{}", plan.sql);
        // One bound value per caller placeholder: tenant + two arrays.
        let values = crate::runtime::postgres_helpers::filter_bind_values(&filter);
        assert_eq!(values.len(), 3, "{values:?}");
    }

    // `$overlap` is accepted as an alias of `$overlaps`, and the operator is
    // refused (not mis-rendered) on a non-PostgreSQL backend.
    #[test]
    fn overlap_alias_compiles_and_non_postgres_backend_refuses() {
        let mut errors = Vec::new();
        let mut columns = Vec::new();
        let compiled = compile_column_predicate(
            "tags",
            &json!({"$overlap": ["red"]}),
            &mut errors,
            &mut columns,
            4,
            &BackendKind::Postgres,
        );
        assert_eq!(errors, Vec::<String>::new());
        assert_eq!(compiled.sql, "\"tags\" && $4");
        assert_eq!(compiled.next_param, 5);
        assert_eq!(columns, ["tags"]);

        let contains = compile_column_predicate(
            "owner_ids",
            &json!({"$contains": ["7f1c2a4e-0000-4000-8000-000000000001"]}),
            &mut errors,
            &mut columns,
            1,
            &BackendKind::Postgres,
        );
        assert_eq!(contains.sql, "\"owner_ids\" @> $1");

        let mut errors = Vec::new();
        let refused = compile_column_predicate(
            "tags",
            &json!({"$overlaps": ["red"]}),
            &mut errors,
            &mut Vec::new(),
            1,
            &BackendKind::Mysql,
        );
        assert!(refused.sql.is_empty());
        assert!(
            errors.iter().any(|e| e.contains("PostgreSQL-only")),
            "{errors:?}"
        );
        assert!(is_operator("$overlap") && is_operator("$overlaps"));
    }

    #[test]
    fn upsert_planner_logical_write_preserves_wrapper_value_adds() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let mut status = test_column("status");
        status.field_name = "public_status".to_string();
        let mut created_at = test_column("created_at");
        created_at.exclude_from_insert = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![
                test_column("id"),
                tenant,
                test_column("code"),
                status,
                created_at,
            ],
            indexes: vec![ManifestIndex {
                name: "uniq_widget_code".to_string(),
                columns: vec!["code".to_string()],
                unique: true,
                ..ManifestIndex::default()
            }],
            ..ManifestTable::default()
        });

        let write = build_upsert_logical_write(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                record: json!({
                    "id": "w1",
                    "tenant_id": "tenant-a",
                    "code": "external-1",
                    "public_status": "open",
                    "created_at": "server-owned"
                }),
                conflict_fields: vec!["code".to_string()],
                return_record: true,
                ..UpsertPlanRequest::default()
            },
        )
        .expect("planner upsert should lower to neutral write");

        assert_eq!(write.records.len(), 1);
        let record = &write.records[0];
        assert_eq!(
            record.keys().cloned().collect::<Vec<_>>(),
            vec!["code", "id", "status", "tenant_id"],
            "server-owned columns are excluded and proto field aliases resolve to physical columns"
        );
        assert_eq!(
            write.conflict,
            ConflictStrategy::update_on(
                vec!["status".to_string(), "tenant_id".to_string()],
                vec!["code".to_string()]
            )
        );
        assert_eq!(
            write.return_fields,
            vec!["id", "tenant_id", "code", "status", "created_at"]
        );
    }

    #[test]
    fn upsert_planner_logical_write_rejects_unrepresented_alt_unique_do_nothing() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("code")],
            indexes: vec![ManifestIndex {
                name: "uniq_widget_tenant_code".to_string(),
                columns: vec!["tenant_id".to_string(), "code".to_string()],
                unique: true,
                ..ManifestIndex::default()
            }],
            ..ManifestTable::default()
        });

        let errors = build_upsert_logical_write(
            &manifest,
            &UpsertPlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                record: json!({
                    "tenant_id": "tenant-a",
                    "code": "external-1"
                }),
                conflict_fields: vec!["tenant_id".to_string(), "code".to_string()],
                ..UpsertPlanRequest::default()
            },
        )
        .expect_err("alternate-unique DO NOTHING is not represented by current IR");

        assert!(
            errors.iter().any(|error| error.contains(
                "neutral IR cannot represent alternate-unique ON CONFLICT DO NOTHING yet"
            )),
            "{errors:?}"
        );
    }

    #[test]
    fn insert_planner_and_bridge_preserve_create_only_semantics() {
        let mut manifest = soft_delete_test_manifest();
        manifest.tables[0].primary_key = vec!["id".into()];
        let context = write_context();
        let request = UpsertPlanRequest {
            context: context.clone(),
            message_type: "acme.test.v1.Widget".into(),
            record: json!({"id": "w1", "tenant_id": "tenant-a", "status": "open"}),
            insert_only: true,
            return_record: true,
            ..Default::default()
        };
        let plan = build_upsert_plan(&manifest, &request);
        assert!(plan.errors.is_empty(), "{:?}", plan.errors);
        assert!(!plan.sql.contains("ON CONFLICT"), "{}", plan.sql);
        assert!(plan.sql.ends_with(" RETURNING *"));
        let write = build_upsert_logical_write(&manifest, &request)
            .expect("soft-delete Insert must retain an ordinary INSERT");
        assert!(matches!(write.conflict, ConflictStrategy::Error));
        let (compiled_sql, _) =
            compile_pg_sql(&manifest, &context, CompileOperation::Write(&write));
        assert!(!compiled_sql.contains("ON CONFLICT"), "{compiled_sql}");
        // Default Upsert remains the explicit revive/replacement path.
        let upsert = build_upsert_plan(
            &manifest,
            &UpsertPlanRequest {
                insert_only: false,
                ..request
            },
        );
        assert!(upsert.sql.contains("ON CONFLICT"));
        assert!(upsert.sql.contains("\"deleted_at\" = NULL"));
    }

    #[test]
    fn upsert_planner_bridge_matches_postgres_compiler_for_safe_subset() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("status")],
            ..ManifestTable::default()
        });
        let context = write_context();
        let request = UpsertPlanRequest {
            context: context.clone(),
            message_type: "acme.test.v1.Widget".to_string(),
            record: json!({
                "id": "w1",
                "tenant_id": "tenant-a",
                "status": "open",
            }),
            return_record: false,
            ..UpsertPlanRequest::default()
        };

        let legacy_plan = build_upsert_plan(&manifest, &request);
        assert!(legacy_plan.errors.is_empty(), "{:?}", legacy_plan.errors);
        let write = build_upsert_logical_write(&manifest, &request)
            .expect("data-plane Upsert should lower to neutral write");
        let (compiled_sql, compiled_params) =
            compile_pg_sql(&manifest, &context, CompileOperation::Write(&write));

        assert_eq!(legacy_plan.sql, compiled_sql);
        assert_eq!(
            legacy_plan.parameter_columns,
            vec![
                "id".to_string(),
                "status".to_string(),
                "tenant_id".to_string()
            ]
        );
        assert_eq!(
            compiled_params,
            vec![
                LogicalValue::String("w1".to_string()),
                LogicalValue::String("open".to_string()),
                LogicalValue::String("tenant-a".to_string())
            ]
        );
    }

    #[test]
    fn delete_planner_logical_delete_preserves_wrapper_value_adds() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("status")],
            ..ManifestTable::default()
        });

        let delete = build_delete_logical_delete(
            &manifest,
            &DeletePlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({
                    "tenant_id": "tenant-a",
                    "status": {"$ne": "archived"}
                }),
            },
        )
        .expect("planner delete should lower to neutral delete");

        assert_eq!(delete.message_type, "acme.test.v1.Widget");
        let mut fields = Vec::new();
        delete.filter.referenced_fields(&mut fields);
        fields.sort();
        assert_eq!(fields, vec!["status", "tenant_id"]);
    }

    #[test]
    fn delete_planner_logical_delete_rejects_unrepresented_pg_only_ops() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("payload")],
            ..ManifestTable::default()
        });

        let errors = build_delete_logical_delete(
            &manifest,
            &DeletePlanRequest {
                context: write_context(),
                message_type: "acme.test.v1.Widget".to_string(),
                filter: json!({
                    "tenant_id": "tenant-a",
                    "payload": {"$contains": {"kind": "invoice"}}
                }),
            },
        )
        .expect_err("jsonb containment has no neutral filter equivalent yet");

        assert!(
            errors.iter().any(|error| error.contains(
                "filter operator '$contains' on column 'payload' has no neutral IR equivalent yet"
            )),
            "{errors:?}"
        );
    }

    #[test]
    fn delete_planner_bridge_matches_postgres_compiler_for_safe_subset() {
        let mut tenant = test_column("tenant_id");
        tenant.is_tenant_column = true;
        let manifest = test_manifest(ManifestTable {
            columns: vec![test_column("id"), tenant, test_column("status")],
            ..ManifestTable::default()
        });
        let context = write_context();
        let request = DeletePlanRequest {
            context: context.clone(),
            message_type: "acme.test.v1.Widget".to_string(),
            filter: json!({
                "tenant_id": "tenant-a",
                "status": "archived",
            }),
        };

        let legacy_plan = build_delete_plan(&manifest, &request);
        assert!(legacy_plan.errors.is_empty(), "{:?}", legacy_plan.errors);
        let delete = build_delete_logical_delete(&manifest, &request)
            .expect("data-plane Delete should lower to neutral delete");
        let (compiled_sql, compiled_params) =
            compile_pg_sql(&manifest, &context, CompileOperation::Delete(&delete));

        // Both emitters carry RLS1's defense-in-depth tenant backstop. The legacy
        // plan returns its trusted bind separately in `context_parameter_values`,
        // while neutral IR returns it in the compiled parameter list.
        // (`build_delete_logical_delete` declines for soft-delete tables, but
        // `widgets` here is non-soft, so this exercises a physical DELETE.)
        // The order between the two caller predicates is a `serde_json`
        // object-iteration artifact (see the select bridge test) — assert
        // presence / occurrence-count / last-positional-param, never a hardcoded
        // inter-column order.
        assert!(
            compiled_sql.starts_with("DELETE FROM \"public\".\"widgets\" WHERE "),
            "IR emits a physical DELETE for a non-soft table: {compiled_sql}"
        );
        assert!(
            compiled_sql.contains("\"status\" = $"),
            "IR keeps the caller status predicate: {compiled_sql}"
        );
        assert_eq!(
            compiled_sql.matches("\"tenant_id\" = $").count(),
            2,
            "IR keeps the caller tenant_id predicate AND appends the RLS backstop: {compiled_sql}"
        );
        assert!(
            compiled_sql.contains(&format!("AND \"tenant_id\" = ${}", compiled_params.len())),
            "IR appends the tenant backstop as the last positional param: {compiled_sql}"
        );
        let mut param_cols = legacy_plan.parameter_columns.clone();
        param_cols.sort();
        assert_eq!(
            param_cols,
            vec![
                "status".to_string(),
                "tenant_id".to_string(),
                "tenant_id".to_string()
            ],
            "legacy planner binds the caller columns PLUS the appended verified-tenant \
             backstop — the same shape the IR compiler produces, which is exactly what makes \
             this an A-B parity assertion (inter-column order is a map-iteration artifact)"
        );
        assert_eq!(legacy_plan.context_parameter_values, ["tenant-a"]);
        assert_eq!(
            compiled_params.len(),
            3,
            "2 caller params + tenant backstop"
        );
    }

    fn pii_object_manifest() -> CatalogManifest {
        let mut document = crate::generation::ManifestColumn {
            field_name: "document".to_string(),
            column_name: "document".to_string(),
            ..crate::generation::ManifestColumn::default()
        };
        document.security.is_pii = true;
        CatalogManifest {
            tables: vec![ManifestTable {
                schema: "kyc".to_string(),
                table: "applicants".to_string(),
                columns: vec![document],
                ..ManifestTable::default()
            }],
            stores: vec![crate::generation::ManifestStore {
                store_kind: "object".to_string(),
                resource_name: "pii_docs".to_string(),
                owner_schema: "kyc".to_string(),
                owner_table: "applicants".to_string(),
                options: vec![crate::generation::ManifestStoreOption {
                    key: "column_name".to_string(),
                    value: "document".to_string(),
                }],
                ..crate::generation::ManifestStore::default()
            }],
            ..CatalogManifest::default()
        }
    }

    fn pii_object_request(purpose: &str, scopes: &[&str]) -> ObjectAccessRequest {
        ObjectAccessRequest {
            context: RequestContext {
                tenant_id: "tenant-1".to_string(),
                purpose: purpose.to_string(),
                scopes: scopes.iter().map(|scope| scope.to_string()).collect(),
                ..RequestContext::default()
            },
            bucket: "pii_docs".to_string(),
            object_key: "tenant-1/doc.pdf".to_string(),
            method: "GET".to_string(),
            presigned: false,
        }
    }

    // A purpose stated only in the `x-purpose` header never unlocks a PII
    // object; a purpose the verified credential asserts does, as does the
    // `udb:object:pii` scope.
    #[test]
    fn pii_object_access_trusts_only_a_verified_purpose() {
        let manifest = pii_object_manifest();
        let header_only = evaluate_object_access(&manifest, &pii_object_request("export", &[]));
        assert!(header_only.pii);
        assert!(!header_only.allowed, "a header purpose must not unlock PII");

        let unverified = evaluate_object_access_with_verified_purpose(
            &manifest,
            &pii_object_request("audit", &[]),
            false,
        );
        assert!(!unverified.allowed);

        for purpose in ["export", "verification", "audit"] {
            let verified = evaluate_object_access_with_verified_purpose(
                &manifest,
                &pii_object_request(purpose, &[]),
                true,
            );
            assert!(verified.allowed, "{purpose}: {:?}", verified.errors);
        }
        let other = evaluate_object_access_with_verified_purpose(
            &manifest,
            &pii_object_request("processing", &[]),
            true,
        );
        assert!(!other.allowed, "only the privileged purposes count");

        let scoped =
            evaluate_object_access(&manifest, &pii_object_request("", &["udb:object:pii"]));
        assert!(scoped.allowed, "{:?}", scoped.errors);
    }

    // The plan's masked column list matches the runtime output mask: PII,
    // mask-in-logs, and both encrypted flags.
    #[test]
    fn masked_columns_include_encrypted_columns() {
        let column = |name: &str| crate::generation::ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            ..crate::generation::ManifestColumn::default()
        };
        let mut pii = column("email");
        pii.security.is_pii = true;
        let mut logged = column("phone");
        logged.security.mask_in_logs = true;
        let mut encrypted = column("national_id");
        encrypted.security.is_encrypted = true;
        let mut legacy = column("legacy_secret");
        legacy.encrypted = true;
        let table = ManifestTable {
            columns: vec![column("id"), pii, logged, encrypted, legacy],
            ..ManifestTable::default()
        };
        assert_eq!(
            masked_columns(&table),
            vec!["email", "phone", "national_id", "legacy_secret"]
        );
    }
}
