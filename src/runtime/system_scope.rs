//! Row-security scope for the broker's own SQL.
//!
//! A database owner without `BYPASSRLS` is filtered by a `FORCE ROW LEVEL
//! SECURITY` table like any other role, so a statement with no context reads
//! nothing and changes nothing. Every setting here is transaction-local: it is
//! gone at COMMIT or ROLLBACK and never stays on a pooled connection.
//!
//! [`tenant`] scopes a statement to one tenant. [`system`] opens the
//! platform-admin clause of UDB's own policies; only broker work that is
//! already authorized and spans tenants (workers, purge, backup) may use it.
//! A superuser or `BYPASSRLS` role is filtered by nothing, so for it both run
//! the statement as is, in one round trip.
//!
//! The identity services (sign-in, sessions, keys, authorization) look rows up
//! before any tenant is known, on paths that must not pay an extra round trip.
//! When row security filters the role on an identity table, they get their own
//! pool whose sessions carry the platform-admin setting; see
//! [`establish_identity_pool`].

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{LazyLock, RwLock};

use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use sqlx::postgres::{PgPoolOptions, PgQueryResult, PgRow, PgStatement, PgTypeInfo};
use sqlx::{Either, Execute, Executor, PgConnection, PgPool, Postgres, Transaction};

/// The setting UDB's own policies test for cross-tenant system work.
pub(crate) const PLATFORM_ADMIN_SETTING: &str = "app.platform_admin";
pub(crate) const TENANT_SETTING: &str = "app.current_tenant_id";
pub(crate) const PROJECT_SETTING: &str = "app.current_project_id";

const SYSTEM_BEGIN: &str = "BEGIN; SELECT set_config('app.platform_admin', 'true', true)";

/// A pool whose every statement runs in its own transaction with one scope
/// installed. BEGIN and the setting travel in one round trip.
#[derive(Debug, Clone)]
pub(crate) struct Scoped<'p> {
    pool: &'p PgPool,
    begin: Cow<'static, str>,
}

/// Cross-tenant system work.
pub(crate) fn system(pool: &PgPool) -> Scoped<'_> {
    Scoped {
        pool,
        begin: Cow::Borrowed(SYSTEM_BEGIN),
    }
}

/// Work for one tenant: sees exactly what that tenant's policies allow.
pub(crate) fn tenant<'p>(pool: &'p PgPool, tenant_id: &str) -> Scoped<'p> {
    scoped(pool, &[(TENANT_SETTING, tenant_id)])
}

/// Work for one tenant's project, for tables whose policies test both.
pub(crate) fn tenant_project<'p>(
    pool: &'p PgPool,
    tenant_id: &str,
    project_id: &str,
) -> Scoped<'p> {
    scoped(
        pool,
        &[(TENANT_SETTING, tenant_id), (PROJECT_SETTING, project_id)],
    )
}

fn scoped<'p>(pool: &'p PgPool, settings: &[(&str, &str)]) -> Scoped<'p> {
    let begin = if settings.iter().any(|(_, value)| value.contains('\0')) {
        // No such id can exist; make the statement fail instead of running it
        // under a shortened one.
        "BEGIN; SELECT udb_scope_id_contains_a_nul_character()".to_string()
    } else {
        let settings: Vec<String> = settings
            .iter()
            .map(|(name, value)| format!("set_config('{name}', {}, true)", literal(value)))
            .collect();
        format!("BEGIN; SELECT {}", settings.join(", "))
    };
    Scoped {
        pool,
        begin: Cow::Owned(begin),
    }
}

/// `value` as an escape-string literal, which reads the same whatever
/// `standard_conforming_strings` is.
fn literal(value: &str) -> String {
    format!("E'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

impl<'p> Scoped<'p> {
    /// A transaction with the scope installed, for more than one statement.
    pub(crate) async fn begin(self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        if role_is_filtered(self.pool).await? {
            self.pool.begin_with(self.begin).await
        } else {
            self.pool.begin().await
        }
    }
}

/// One database as one role: what role attributes and the identity pool are
/// remembered by.
fn pool_key(pool: &PgPool) -> String {
    let options = pool.connect_options();
    format!(
        "{}@{}:{}/{}",
        options.get_username(),
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or_default()
    )
}

static FILTERED_ROLES: LazyLock<RwLock<HashMap<String, bool>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Whether row security applies to the pool's role at all. Asked once per pool;
/// a change of the role's attributes takes a restart.
pub(crate) async fn role_is_filtered(pool: &PgPool) -> Result<bool, sqlx::Error> {
    let key = pool_key(pool);
    if let Some(filtered) = FILTERED_ROLES
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
    {
        return Ok(*filtered);
    }
    let filtered: bool = sqlx::query_scalar(
        "SELECT NOT (rolsuper OR rolbypassrls) FROM pg_roles WHERE rolname = current_user",
    )
    .fetch_one(pool)
    .await?;
    FILTERED_ROLES
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key, filtered);
    Ok(filtered)
}

static IDENTITY_POOLS: LazyLock<RwLock<HashMap<String, PgPool>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// The native services whose statements run on the identity pool.
fn is_identity_service(service_id: &str) -> bool {
    matches!(service_id, "authn" | "authz" | "apikey" | "api_key" | "idp")
}

fn established(pool: &PgPool) -> Option<PgPool> {
    let pools = IDENTITY_POOLS
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // The usual deployment has none: do not build a key on each call.
    if pools.is_empty() {
        return None;
    }
    pools
        .get(&pool_key(pool))
        .filter(|identity| !identity.is_closed())
        .cloned()
}

/// Every test has its own runtime, and a pool does not outlive the one that
/// opened it: forget the identity pools of earlier tests.
#[cfg(test)]
pub(crate) fn forget_identity_pools() {
    IDENTITY_POOLS
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
}

/// The pool `service_id` uses in the database of `pool`: the identity pool for
/// an identity service where one is established, else `pool` itself. Data-plane
/// code never asks under an identity service id, so its connections stay
/// filtered on identity tables.
pub(crate) fn identity_pool(service_id: &str, pool: PgPool) -> PgPool {
    if !is_identity_service(service_id) {
        return pool;
    }
    established(&pool).unwrap_or(pool)
}

const ADMIN_IS_SET: &str =
    "SELECT COALESCE(current_setting('app.platform_admin', true), '') = 'true'";

/// Open the identity pool when row security filters the role of `pool` on any
/// existing identity table. Run after the native schema is migrated. Returns
/// whether an identity pool is in use.
pub(crate) async fn establish_identity_pool(pool: &PgPool) -> Result<bool, String> {
    if established(pool).is_some() {
        return Ok(true);
    }
    let filtered: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname IN ('udb_authn', 'udb_authz', 'udb_idp') AND c.relkind IN ('r', 'p') \
           AND row_security_active(c.oid))",
    )
    .fetch_one(pool)
    .await
    .map_err(|err| format!("read the row security of the identity tables: {err}"))?;
    if !filtered {
        return Ok(false);
    }
    let options = pool.options();
    let identity = PgPoolOptions::new()
        .max_connections(options.get_max_connections().max(2))
        .min_connections(0)
        .acquire_timeout(options.get_acquire_timeout())
        .idle_timeout(options.get_idle_timeout())
        .max_lifetime(options.get_max_lifetime())
        .test_before_acquire(false)
        .before_acquire(|conn, meta| Box::pin(crate::runtime::core::ping_if_idle(conn, meta)))
        .after_connect(|conn, _| {
            Box::pin(async move {
                // Keepalives are not available behind every proxy.
                let _ = conn.execute("SET tcp_keepalives_idle = 60").await;
                let _ = conn.execute("SET tcp_keepalives_interval = 10").await;
                let _ = conn.execute("SET tcp_keepalives_count = 5").await;
                conn.execute("SET statement_timeout = 30000").await?;
                conn.execute("SET app.platform_admin = 'true'").await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .map_err(|err| format!("open the identity pool: {err}"))?;
    if let Err(why) = verify_session_setting(pool, &identity).await {
        identity.close().await;
        return Err(why);
    }
    IDENTITY_POOLS
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(pool_key(pool), identity);
    tracing::info!(
        "row security filters the broker's role on identity tables; identity services use their own pool"
    );
    Ok(true)
}

/// Behind a proxy that pools per transaction a session setting is lost, or
/// lands on a server connection that the data plane is handed next. Look for
/// both: the identity connections must keep the setting across checkouts, and a
/// connection that never set it must not see it.
async fn verify_session_setting(plain: &PgPool, identity: &PgPool) -> Result<(), String> {
    let read = |err: sqlx::Error| format!("check the identity pool's session setting: {err}");
    let mut first = identity.acquire().await.map_err(read)?;
    // An open transaction holds one server connection, so a proxy has to serve
    // the identity reads below from others.
    let mut other = plain.begin().await.map_err(read)?;
    let leaked: bool = sqlx::query_scalar(ADMIN_IS_SET)
        .fetch_one(&mut *other)
        .await
        .map_err(read)?;
    let kept: bool = sqlx::query_scalar(ADMIN_IS_SET)
        .fetch_one(&mut *first)
        .await
        .map_err(read)?;
    let mut second = identity.acquire().await.map_err(read)?;
    let kept_again: bool = sqlx::query_scalar(ADMIN_IS_SET)
        .fetch_one(&mut *second)
        .await
        .map_err(read)?;
    other.rollback().await.map_err(read)?;
    if leaked {
        return Err(
            "app.platform_admin reads as true on a connection that did not set it: the \
             database is behind a transaction-pooling proxy, or the setting is defined on the \
             role or database. Connect directly or through session pooling, and remove any \
             ALTER ROLE or ALTER DATABASE setting of app.platform_admin"
                .to_string(),
        );
    }
    if !kept || !kept_again {
        return Err(
            "the identity pool's session setting did not persist: the database is behind a \
             transaction-pooling proxy. Row security on identity tables needs session pooling \
             or a direct connection"
                .to_string(),
        );
    }
    Ok(())
}

/// The shared connect step of offline identity commands: the identity pool of a
/// freshly connected pool, or the pool itself where none is needed.
pub async fn identity_offline(pool: PgPool) -> Result<PgPool, String> {
    establish_identity_pool(&pool).await?;
    Ok(identity_pool("authn", pool))
}

impl<'p> Executor<'p> for Scoped<'p> {
    type Database = Postgres;

    fn fetch_many<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, sqlx::Error>>
    where
        'p: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        let run = async move {
            let steps: Vec<Either<PgQueryResult, PgRow>> = if role_is_filtered(self.pool).await? {
                let mut tx = self.pool.begin_with(self.begin).await?;
                let steps = (&mut *tx).fetch_many(query).try_collect().await?;
                tx.commit().await?;
                steps
            } else {
                self.pool.fetch_many(query).try_collect().await?
            };
            Ok::<_, sqlx::Error>(stream::iter(steps.into_iter().map(Ok::<_, sqlx::Error>)))
        };
        stream::once(run).try_flatten().boxed()
    }

    fn fetch_optional<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxFuture<'e, Result<Option<PgRow>, sqlx::Error>>
    where
        'p: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        async move {
            if !role_is_filtered(self.pool).await? {
                return self.pool.fetch_optional(query).await;
            }
            let mut tx = self.pool.begin_with(self.begin).await?;
            let row = (&mut *tx).fetch_optional(query).await?;
            tx.commit().await?;
            Ok(row)
        }
        .boxed()
    }

    fn prepare_with<'e, 'q: 'e>(
        self,
        sql: &'q str,
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement<'q>, sqlx::Error>>
    where
        'p: 'e,
    {
        self.pool.prepare_with(sql, parameters)
    }

    fn describe<'e, 'q: 'e>(
        self,
        sql: &'q str,
    ) -> BoxFuture<'e, Result<sqlx::Describe<Postgres>, sqlx::Error>>
    where
        'p: 'e,
    {
        self.pool.describe(sql)
    }
}

/// What a system path is about to do with a table's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Read,
    Delete,
}

/// One policy that applies to the current role: permissive, `polcmd`, USING.
type Policy = (bool, String, String);

/// Refuse when row security would hide rows of `relation` from this role even
/// with `settings` installed. A purge, export or copy over such a table would
/// otherwise report success over the rows it could not see.
pub(crate) async fn ensure_rows_visible(
    connection: &mut PgConnection,
    relation: &str,
    access: Access,
    settings: &[&str],
) -> Result<(), String> {
    let active: bool = sqlx::query_scalar("SELECT row_security_active($1::regclass)")
        .bind(relation)
        .fetch_one(&mut *connection)
        .await
        .map_err(|err| format!("read the row-level security of {relation}: {err}"))?;
    if !active {
        return Ok(());
    }
    let policies: Vec<Policy> = sqlx::query_as(
        "SELECT p.polpermissive, p.polcmd::text, \
                COALESCE(pg_get_expr(p.polqual, p.polrelid), 'true') \
         FROM pg_policy p \
         WHERE p.polrelid = $1::regclass \
           AND EXISTS (SELECT 1 FROM unnest(p.polroles) AS r(role) \
                       WHERE CASE WHEN r.role = 0 THEN true \
                                  ELSE pg_has_role(r.role, 'USAGE') END)",
    )
    .bind(relation)
    .fetch_all(&mut *connection)
    .await
    .map_err(|err| format!("read the policies of {relation}: {err}"))?;
    if policies_admit(&policies, access, settings) {
        return Ok(());
    }
    Err(format!(
        "{relation}: row-level security hides rows from the broker's database role, so \
         nothing was done; add a policy clause \
         current_setting('app.platform_admin', true) = 'true' to this table"
    ))
}

fn policies_admit(policies: &[Policy], access: Access, settings: &[&str]) -> bool {
    let commands: &[&str] = match access {
        Access::Read => &["r"],
        Access::Delete => &["r", "d"],
    };
    commands.iter().all(|command| {
        let applies = |cmd: &str| cmd == "*" || cmd == *command;
        let mut permitted = false;
        for (permissive, cmd, qual) in policies {
            if !applies(cmd) {
                continue;
            }
            let open = opens(qual, settings);
            if *permissive {
                permitted |= open;
            } else if !open {
                return false;
            }
        }
        permitted
    })
}

/// Whether a USING expression lets through every row in question once
/// `settings` are installed. Anything it cannot tell is a no.
fn opens(qual: &str, settings: &[&str]) -> bool {
    let escape = [
        "'app.platform_admin'::text, true) = 'true'",
        "'app.platform_admin'::text) = 'true'",
    ];
    if settings.contains(&PLATFORM_ADMIN_SETTING) && escape.iter().any(|text| qual.contains(text)) {
        return true;
    }
    if qual.trim() == "true" {
        return true;
    }
    let named: Vec<&str> = qual
        .split("current_setting('")
        .skip(1)
        .filter_map(|rest| rest.split('\'').next())
        .collect();
    !named.is_empty()
        && named
            .iter()
            .all(|name| *name != PLATFORM_ADMIN_SETTING && settings.contains(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TENANT: &str = "(tenant_id = current_setting('app.current_tenant_id'::text, true))";
    const ESCAPED: &str = "((tenant_id = current_setting('app.current_tenant_id'::text, true)) \
         OR (current_setting('app.platform_admin'::text, true) = 'true'::text))";

    fn policy(permissive: bool, command: &str, qual: &str) -> Policy {
        (permissive, command.to_string(), qual.to_string())
    }

    #[test]
    fn a_tenant_policy_opens_only_with_that_tenant_setting() {
        let policies = [policy(true, "*", TENANT)];
        assert!(policies_admit(&policies, Access::Delete, &[TENANT_SETTING]));
        assert!(!policies_admit(
            &policies,
            Access::Read,
            &[PLATFORM_ADMIN_SETTING]
        ));
    }

    #[test]
    fn the_escape_clause_opens_for_system_work() {
        let policies = [policy(true, "*", ESCAPED)];
        assert!(policies_admit(
            &policies,
            Access::Read,
            &[PLATFORM_ADMIN_SETTING]
        ));
        assert!(!policies_admit(&policies, Access::Read, &[]));
    }

    #[test]
    fn hidden_rows_are_not_admitted() {
        assert!(!policies_admit(
            &[],
            Access::Read,
            &[PLATFORM_ADMIN_SETTING]
        ));
        let restricted = [
            policy(true, "*", ESCAPED),
            policy(false, "r", "(tenant_id = 'a'::text)"),
        ];
        assert!(!policies_admit(
            &restricted,
            Access::Read,
            &[PLATFORM_ADMIN_SETTING]
        ));
        let read_only = [policy(true, "r", ESCAPED)];
        assert!(!policies_admit(
            &read_only,
            Access::Delete,
            &[PLATFORM_ADMIN_SETTING]
        ));
    }

    #[test]
    fn a_tenant_id_cannot_break_out_of_its_literal() {
        assert_eq!(literal("a'; DROP \\"), "E'a''; DROP \\\\'");
    }
}
