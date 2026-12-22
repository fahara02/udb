//! Planned rotation of the JWT signing key: list, rotate with a grace period, retire.
//!
//! These run offline from `udb auth signing-key …` against the registry the brokers
//! read, so no broker restarts: each one re-reads the registry every
//! [`super::signing_keys::SIGNING_KEY_REFRESH_INTERVAL`]. A new key is therefore
//! published at once but signs only from its `not_before`, after every broker can
//! verify it; the key it replaces keeps signing until then, and keeps verifying until
//! its `not_after`. Private material never leaves the process: it is generated here
//! and stored sealed.

use super::signing_keys::{SIGNING_KEY_REFRESH_INTERVAL, signing_key_model};
use super::*;
use crate::runtime::authn::signing_keys as domain;
use rsa::pkcs8::{EncodePrivateKey as _, EncodePublicKey as _, LineEnding};
use sqlx::Row;

/// Longest grace period: a verify-only key that outlives this is not a rotation.
const MAX_GRACE_SECS: u64 = 30 * 86_400;
/// Transaction-scoped advisory lock serializing rotate and retire.
const ROTATION_LOCK: i64 = 0x7564_625f_6b65_7973;

/// How long a new key is published before it signs: two registry refreshes.
fn activation_lead_secs() -> u64 {
    2 * SIGNING_KEY_REFRESH_INTERVAL.as_secs()
}

fn refused(reason: &'static str, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::FailedPrecondition,
        "signing_key_rotation",
        reason,
        message,
    )
}

fn store_error(operation: &'static str) -> impl Fn(sqlx::Error) -> Status {
    move |err| crate::runtime::executor_utils::sqlx_error_to_status(operation, &err)
}

/// Registry id of a configured (`UDB_JWT_*`) key that was replaced while the registry
/// had no row for it. Derived from the key, so the same key always gets the same row.
fn configured_key_id(public_pem: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(crate::runtime::security::public_key_material(public_pem));
    let hex: String = digest.iter().take(12).map(|b| format!("{b:02x}")).collect();
    format!("env-{hex}")
}

impl AuthnServiceImpl {
    /// Every registry key, newest first. Key ids and dates only, never material.
    pub(crate) async fn list_signing_keys(&self) -> Result<serde_json::Value, Status> {
        let pool = self.require_pool()?;
        let m = signing_key_model();
        let stamp = |column: &str| {
            format!(
                "TO_CHAR({} AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS {column}",
                m.q(column)
            )
        };
        let rows = sqlx::query(&format!(
            "SELECT {kid}::TEXT AS key_id, {state}::TEXT AS state, {alg}::TEXT AS algorithm, \
                    COALESCE({by}, '') AS created_by, COALESCE({retired_by}, '') AS retired_by, \
                    COALESCE({reason}, '') AS rotation_reason, \
                    {created}, {nb}, {na}, {retired}, \
                    {live} AS verifies \
             FROM {rel} ORDER BY {m_created} DESC, {kid}",
            kid = m.q("key_id"),
            state = m.q("state"),
            alg = m.q("algorithm"),
            by = m.q("created_by"),
            retired_by = m.q("retired_by"),
            reason = m.q("rotation_reason"),
            created = stamp("created_at"),
            nb = stamp("not_before"),
            na = stamp("not_after"),
            retired = stamp("retired_at"),
            live = super::signing_keys::live_key_predicate(&m),
            rel = m.relation,
            m_created = m.q("created_at"),
        ))
        .fetch_all(pool)
        .await
        .map_err(store_error("list_signing_keys"))?;
        let signing = self.signing_key_id(pool).await?;
        let keys = rows
            .iter()
            .map(|row| {
                let text = |column: &str| {
                    row.try_get::<Option<String>, _>(column)
                        .ok()
                        .flatten()
                        .unwrap_or_default()
                };
                let key_id = text("key_id");
                serde_json::json!({
                    "signs": signing.as_deref() == Some(key_id.as_str()),
                    "key_id": key_id,
                    "state": text("state"),
                    "algorithm": text("algorithm"),
                    "verifies": row.try_get::<bool, _>("verifies").unwrap_or(false),
                    "created_at": text("created_at"),
                    "created_by": text("created_by"),
                    "not_before": text("not_before"),
                    "not_after": text("not_after"),
                    "retired_at": text("retired_at"),
                    "retired_by": text("retired_by"),
                    "rotation_reason": text("rotation_reason"),
                })
            })
            .collect::<Vec<_>>();
        Ok(serde_json::json!({
            "keys": keys,
            // No registry key signs: brokers sign with their configured key file.
            "signs_with_configured_key": signing.is_none(),
        }))
    }

    /// The registry key brokers sign with now, if it is a registry key with stored
    /// private material.
    async fn signing_key_id(&self, pool: &PgPool) -> Result<Option<String>, Status> {
        let m = signing_key_model();
        let row = sqlx::query(&super::signing_keys::current_signing_key_sql(&m))
            .fetch_optional(pool)
            .await
            .map_err(store_error("current_signing_key"))?;
        Ok(row.and_then(|row| {
            let stored: String = row
                .try_get("encrypted_private_material")
                .unwrap_or_default();
            (!stored.is_empty())
                .then(|| row.try_get("key_id").ok())
                .flatten()
        }))
    }

    /// Create a signing key and make it the ACTIVE one. The key it replaces (a
    /// registry key, or the configured key file when no registry key is ACTIVE)
    /// verifies for `grace_secs` more (0 = the access-token lifetime), then is refused.
    pub(crate) async fn rotate_signing_key(
        &self,
        grace_secs: u64,
        by: &str,
        reason: &str,
    ) -> Result<serde_json::Value, Status> {
        let kind = super::key_provider::selected_provider_kind();
        if kind != "env" {
            return Err(refused(
                "signing_key_provider_external",
                format!(
                    "UDB_SIGNING_KEY_PROVIDER={kind} holds the signing key, so UDB does not \
                     generate one; rotate it at the provider"
                ),
            ));
        }
        let grace_secs = if grace_secs == 0 {
            self.security.jwt_access_ttl_secs
        } else {
            grace_secs
        };
        if grace_secs > MAX_GRACE_SECS || reason.chars().count() > 120 {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "the grace period is at most 30 days and the reason at most 120 characters",
                [(
                    "grace_seconds",
                    "at most 2592000 (30 days); reason: at most 120 characters",
                )],
            ));
        }
        let runtime = self.runtime.as_ref().ok_or_else(|| {
            authn_capability_status(
                "rotate_signing_key",
                "broker_runtime",
                "rotating the signing key needs the runtime that seals it at rest",
            )
        })?;
        let (private, public) = tokio::task::spawn_blocking(|| {
            let key = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048)
                .map_err(|err| format!("generate signing key: {err}"))?;
            let private = key
                .to_pkcs8_pem(LineEnding::LF)
                .map_err(|err| format!("encode signing key: {err}"))?
                .to_string();
            let public = key
                .to_public_key()
                .to_public_key_pem(LineEnding::LF)
                .map_err(|err| format!("encode verification key: {err}"))?;
            Ok::<_, String>((private, public))
        })
        .await
        .map_err(|err| authn_internal_status("rotate_signing_key_generate", err.to_string()))?
        .map_err(|err| authn_internal_status("rotate_signing_key_generate", err))?;
        let sealed = runtime
            .encrypt_secret_at_rest(&private)
            .map_err(|err| refused("signing_key_not_sealable", err))?;

        let key_id = format!("udb-rs256-{}", &Uuid::new_v4().simple().to_string()[..16]);
        let lead = activation_lead_secs();
        let m = signing_key_model();
        let pool = self.require_pool()?;
        let mut tx = pool
            .begin()
            .await
            .map_err(store_error("rotate_signing_key"))?;
        self.lock_rotation(&mut tx).await?;
        if self.rotation_pending(&mut tx).await? {
            return Err(refused(
                "signing_key_rotation_pending",
                format!(
                    "the previous rotation is still taking effect; try again in {lead} seconds"
                ),
            ));
        }
        // The replaced registry key verifies for the grace period only.
        let mut replaced: Vec<String> = sqlx::query_scalar(&format!(
            "UPDATE {rel} SET {state} = $1, {retired_at} = NOW(), {retired_by} = $2, \
                    {reason} = $3, {na} = NOW() + make_interval(secs => $4::DOUBLE PRECISION) \
             WHERE {state} = $5 RETURNING {kid}::TEXT",
            rel = m.relation,
            state = m.q("state"),
            retired_at = m.q("retired_at"),
            retired_by = m.q("retired_by"),
            reason = m.q("rotation_reason"),
            na = m.q("not_after"),
            kid = m.q("key_id"),
        ))
        .bind(domain::STATE_VERIFYING)
        .bind(by)
        .bind(reason)
        .bind((lead + grace_secs) as i64)
        .bind(domain::STATE_ACTIVE)
        .fetch_all(&mut *tx)
        .await
        .map_err(store_error("rotate_signing_key_demote"))?;
        // Without one, brokers sign with the configured key. Record it, so it has a
        // grace period too and is refused afterwards instead of verifying for ever.
        if replaced.is_empty()
            && self.security.jwt_private_pem().is_some()
            && let Some(configured) = self.security.jwt_public_pem()
            && !self
                .refused_public_material()
                .await?
                .contains(&crate::runtime::security::public_key_material(&configured))
        {
            let configured_id = configured_key_id(&configured);
            sqlx::query(&format!(
                "INSERT INTO {rel} ({kid}, {alg}, {pubm}, {state}, {by}, {retired_at}, \
                                    {retired_by}, {reason}, {na}) \
                 VALUES ($1, $2, $3, $4, 'configured-key', NOW(), $5, $6, \
                         NOW() + make_interval(secs => $7::DOUBLE PRECISION)) \
                 ON CONFLICT ({kid}) DO UPDATE SET {state} = EXCLUDED.{state}, \
                    {retired_at} = EXCLUDED.{retired_at}, {retired_by} = EXCLUDED.{retired_by}, \
                    {reason} = EXCLUDED.{reason}, {na} = EXCLUDED.{na}",
                rel = m.relation,
                kid = m.q("key_id"),
                alg = m.q("algorithm"),
                pubm = m.q("public_material"),
                state = m.q("state"),
                by = m.q("created_by"),
                retired_at = m.q("retired_at"),
                retired_by = m.q("retired_by"),
                reason = m.q("rotation_reason"),
                na = m.q("not_after"),
            ))
            .bind(&configured_id)
            .bind(domain::DEFAULT_SIGNING_ALGORITHM)
            .bind(&configured)
            .bind(domain::STATE_VERIFYING)
            .bind(by)
            .bind(reason)
            .bind((lead + grace_secs) as i64)
            .execute(&mut *tx)
            .await
            .map_err(store_error("rotate_signing_key_configured"))?;
            replaced.push(configured_id);
        }
        // Nothing signs now (every key was revoked): the new key must not wait.
        let lead = if replaced.is_empty() { 0 } else { lead };
        sqlx::query(&format!(
            "INSERT INTO {rel} ({kid}, {alg}, {pubm}, {privm}, {state}, {by}, {nb}) \
             VALUES ($1, $2, $3, $4, $5, $6, NOW() + make_interval(secs => $7::DOUBLE PRECISION))",
            rel = m.relation,
            kid = m.q("key_id"),
            alg = m.q("algorithm"),
            pubm = m.q("public_material"),
            privm = m.q("encrypted_private_material"),
            state = m.q("state"),
            by = m.q("created_by"),
            nb = m.q("not_before"),
        ))
        .bind(&key_id)
        .bind(domain::DEFAULT_SIGNING_ALGORITHM)
        .bind(&public)
        .bind(&sealed)
        .bind(domain::STATE_ACTIVE)
        .bind(by)
        .bind(lead as i64)
        .execute(&mut *tx)
        .await
        .map_err(store_error("rotate_signing_key_insert"))?;
        self.emit_key_state(&mut tx, &key_id, "active", by, reason)
            .await?;
        for old in &replaced {
            self.emit_key_state(&mut tx, old, "verifying", by, reason)
                .await?;
        }
        tx.commit()
            .await
            .map_err(store_error("rotate_signing_key_commit"))?;
        Ok(serde_json::json!({
            "key_id": key_id,
            "signs_in_seconds": lead,
            "replaced_key_ids": replaced,
            "replaced_keys_verify_for_seconds": if replaced.is_empty() { 0 } else { lead + grace_secs },
        }))
    }

    /// Refuse every token signed by a replaced key now, before its grace period ends.
    pub(crate) async fn retire_signing_key(
        &self,
        key_id: &str,
        by: &str,
        reason: &str,
    ) -> Result<serde_json::Value, Status> {
        let m = signing_key_model();
        let pool = self.require_pool()?;
        let mut tx = pool
            .begin()
            .await
            .map_err(store_error("retire_signing_key"))?;
        self.lock_rotation(&mut tx).await?;
        let state: Option<String> = sqlx::query_scalar(&format!(
            "SELECT {state}::TEXT FROM {rel} WHERE {kid} = $1",
            state = m.q("state"),
            rel = m.relation,
            kid = m.q("key_id"),
        ))
        .bind(key_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(store_error("retire_signing_key_read"))?;
        match state.as_deref() {
            Some(domain::STATE_VERIFYING) if self.rotation_pending(&mut tx).await? => {
                return Err(refused(
                    "signing_key_rotation_pending",
                    format!(
                        "brokers may still sign with the replaced key; try again in {} seconds",
                        activation_lead_secs()
                    ),
                ));
            }
            Some(domain::STATE_VERIFYING) => {}
            Some(domain::STATE_RETIRED) => {
                return Ok(serde_json::json!({ "key_id": key_id, "state": "RETIRED" }));
            }
            Some(domain::STATE_ACTIVE) => {
                return Err(refused(
                    "signing_key_active",
                    "this key signs new tokens; rotate first (`udb auth signing-key rotate`), \
                     or use EmergencyRevoke if it leaked",
                ));
            }
            Some(other) => {
                return Err(refused(
                    "signing_key_not_verifying",
                    format!("the key is {other}; only a replaced (VERIFYING) key can be retired"),
                ));
            }
            None => {
                return Err(refused(
                    "signing_key_unknown",
                    format!("no signing key '{key_id}'; see `udb auth signing-key list`"),
                ));
            }
        }
        sqlx::query(&format!(
            "UPDATE {rel} SET {state} = $2, {retired_at} = NOW(), {retired_by} = $3, \
                    {reason} = $4 WHERE {kid} = $1",
            rel = m.relation,
            state = m.q("state"),
            retired_at = m.q("retired_at"),
            retired_by = m.q("retired_by"),
            reason = m.q("rotation_reason"),
            kid = m.q("key_id"),
        ))
        .bind(key_id)
        .bind(domain::STATE_RETIRED)
        .bind(by)
        .bind(reason)
        .execute(&mut *tx)
        .await
        .map_err(store_error("retire_signing_key"))?;
        self.emit_key_state(&mut tx, key_id, "retired", by, reason)
            .await?;
        tx.commit()
            .await
            .map_err(store_error("retire_signing_key_commit"))?;
        Ok(serde_json::json!({
            "key_id": key_id,
            "state": "RETIRED",
            "refused_everywhere_within_seconds": SIGNING_KEY_REFRESH_INTERVAL.as_secs(),
        }))
    }

    async fn lock_rotation(&self, conn: &mut sqlx::PgConnection) -> Result<(), Status> {
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(ROTATION_LOCK)
            .execute(conn)
            .await
            .map(|_| ())
            .map_err(store_error("signing_key_rotation_lock"))
    }

    /// Is an ACTIVE key still waiting for its `not_before`?
    async fn rotation_pending(&self, conn: &mut sqlx::PgConnection) -> Result<bool, Status> {
        let m = signing_key_model();
        sqlx::query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {rel} WHERE {state} = $1 AND {nb} > NOW())",
            rel = m.relation,
            state = m.q("state"),
            nb = m.q("not_before"),
        ))
        .bind(domain::STATE_ACTIVE)
        .fetch_one(conn)
        .await
        .map_err(store_error("signing_key_rotation_pending"))
    }

    async fn emit_key_state(
        &self,
        conn: &mut sqlx::PgConnection,
        key_id: &str,
        new_state: &str,
        by: &str,
        reason: &str,
    ) -> Result<(), Status> {
        self.emit_event_in_tx(
            conn,
            AuthEvent::new(
                topics::SIGNING_KEY_ROTATED,
                key_id.to_string(),
                String::new(),
                serde_json::json!({
                    "signing_key_id": key_id,
                    "new_state": new_state,
                    "rotation_reason": reason,
                }),
            )
            .with_compliance(ComplianceEnvelope {
                actor: by.to_string(),
                target_resource: format!("signing_key:{key_id}"),
                operation: "signing_key_rotated".to_string(),
                outcome: "success".to_string(),
                reason_code: format!("signing_key_{new_state}"),
                auth_method: "offline_operator".to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await
    }
}
