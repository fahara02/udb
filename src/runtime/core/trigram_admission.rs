//! Runtime admission for leading-wildcard `$like` / `$ilike` on PostgreSQL.
//!
//! The planner refuses a pattern that starts with a wildcard: a B-tree index
//! cannot serve it, so it would scan the whole table. A trigram GIN index
//! (`gin_trgm_ops`) can serve it when the pattern holds a literal run of three
//! letters or digits. The manifest only DECLARES such an index
//! ([`select_pg_trgm_requirements`]); this module proves it on the live
//! connection the read will use: the named index exists on that table and
//! column, is a plain single-column GIN `gin_trgm_ops` index, and is valid and
//! ready. Only then are the columns admitted for one planner call.
//!
//! The proof is cached for a short time per table/column/index set, so a hot
//! search path does not pay a catalogue round trip per call. A cached proof
//! can only ever admit a query the index was verified for moments ago; it never
//! changes results, only whether the query is allowed to run.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::generation::CatalogManifest;
use crate::planning::broker::{
    PgTrgmIndexRequirement, SelectPlanRequest, select_pg_trgm_requirements,
};

/// How long a live-index proof (or disproof) is reused.
const PROOF_TTL: Duration = Duration::from_secs(30);

fn proof_cache() -> &'static Mutex<HashMap<String, (bool, Instant)>> {
    static CACHE: OnceLock<Mutex<HashMap<String, (bool, Instant)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn proof_key(requirement: &PgTrgmIndexRequirement) -> String {
    format!(
        "{}\u{0}{}\u{0}{}\u{0}{}",
        requirement.schema,
        requirement.table,
        requirement.column,
        requirement.index_names.join("\u{1}")
    )
}

/// The physical columns of `request` whose leading-wildcard LIKE/ILIKE an
/// attested trigram index serves on `pool`. Empty when the request has no such
/// predicate, any branch is unsupported, any pattern has no usable trigram, or
/// any index is not proven live: the planner then refuses as before.
pub(crate) async fn admitted_columns(
    pool: &sqlx::PgPool,
    manifest: &CatalogManifest,
    request: &SelectPlanRequest,
) -> BTreeSet<String> {
    let Ok(requirements) = select_pg_trgm_requirements(manifest, request) else {
        return BTreeSet::new();
    };
    if requirements.is_empty() {
        return BTreeSet::new();
    }
    let mut admitted = BTreeSet::new();
    for requirement in &requirements {
        // A pattern with no literal run of 3 letters or digits gets no help
        // from the index; leave it to the planner's refusal.
        if requirement
            .patterns
            .values()
            .any(|candidates| candidates.is_empty())
        {
            return BTreeSet::new();
        }
        if !index_is_live(pool, requirement).await {
            return BTreeSet::new();
        }
        admitted.insert(requirement.column.clone());
    }
    admitted
}

async fn index_is_live(pool: &sqlx::PgPool, requirement: &PgTrgmIndexRequirement) -> bool {
    let key = proof_key(requirement);
    if let Ok(cache) = proof_cache().lock()
        && let Some((live, at)) = cache.get(&key)
        && at.elapsed() < PROOF_TTL
    {
        return *live;
    }
    let live = match query_index_is_live(pool, requirement).await {
        Ok(live) => live,
        Err(err) => {
            // A failed proof is not a proof: refuse, and do not cache it.
            tracing::warn!(
                error = %err,
                table = %format!("{}.{}", requirement.schema, requirement.table),
                column = %requirement.column,
                "trigram index proof failed; leading-wildcard LIKE stays refused"
            );
            return false;
        }
    };
    if let Ok(mut cache) = proof_cache().lock() {
        cache.insert(key, (live, Instant::now()));
    }
    live
}

async fn query_index_is_live(
    pool: &sqlx::PgPool,
    requirement: &PgTrgmIndexRequirement,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS ( \
           SELECT 1 FROM pg_catalog.pg_index i \
           JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid \
           JOIN pg_catalog.pg_class tc ON tc.oid = i.indrelid \
           JOIN pg_catalog.pg_namespace n ON n.oid = tc.relnamespace \
           JOIN pg_catalog.pg_am am ON am.oid = ic.relam \
           JOIN pg_catalog.pg_opclass oc ON oc.oid = i.indclass[0] \
           JOIN pg_catalog.pg_attribute a ON a.attrelid = tc.oid AND a.attnum = i.indkey[0] \
           WHERE n.nspname = $1 AND tc.relname = $2 AND a.attname = $3 \
             AND ic.relname = ANY($4) \
             AND am.amname = 'gin' AND oc.opcname = 'gin_trgm_ops' \
             AND i.indnatts = 1 AND i.indisvalid AND i.indisready \
             AND i.indpred IS NULL AND i.indexprs IS NULL)",
    )
    .bind(&requirement.schema)
    .bind(&requirement.table)
    .bind(&requirement.column)
    .bind(&requirement.index_names)
    .fetch_one(pool)
    .await
}

#[cfg(test)]
#[path = "trigram_admission_tests.rs"]
mod tests;
