//! The quick-unlock PIN of a person at a shared screen: the app locks an open
//! session and the PIN unlocks it.
//!
//! A PIN is not a sign-in. [`AuthnServiceImpl::verify_quick_unlock_pin_impl`]
//! answers only that the calling, already open session may be unlocked: it
//! issues and extends no token, is no second factor, satisfies no step-up and
//! leaves `password_change_required` as it is.
//!
//! Tries are counted in the statement that hands out the hash, so parallel
//! guesses on several brokers cannot exceed the tenant's limit. A locked PIN
//! opens again for a session that signed in after the last try, or after a
//! tenant admin resets it.
//!
//! The PIN is cleared when the password or the account state changes. It is also
//! tied to the password it was set under, so a path that changes the password
//! without clearing it leaves a PIN that no longer counts.

use super::account_access::FailedProof;
use super::*;
use crate::runtime::native_catalog::{NativeModel, native_model};
use crate::runtime::service::method_security::{
    VerifiedClaimContext, authorize_action, claim_context_present, current_claim_context,
    enforce_body_tenant_matches_claim, is_person_sign_in,
};
use sqlx::Row;

const PIN_MSG: &str = "udb.core.authn.entity.v1.QuickUnlockPin";

/// The step-up action that proves a second factor for SetQuickUnlockPin.
pub(super) const SET_PIN_STEP_UP_ACTION: &str = "authn.quick_unlock_pin.set";

pub(super) const PIN_MIN_DIGITS: i32 = 4;
pub(super) const PIN_MAX_DIGITS: i32 = 12;
pub(super) const DEFAULT_PIN_ATTEMPTS: i32 = 5;
pub(super) const PIN_ATTEMPTS_RANGE: std::ops::RangeInclusive<i32> = 3..=10;

const AUTHN_ADMIN_RESET_PIN_PATH: &str =
    "/udb.core.authn.services.v1.AuthnService/AdminResetQuickUnlockPin";

/// The fewest digits and most wrong tries of a tenant; a policy written before
/// the fields existed reads as the defaults.
fn pin_rules(policy: &authn_entity_pb::TenantAuthPolicy) -> (i32, i32) {
    let min = match policy.pin_min_length {
        0 => PIN_MIN_DIGITS,
        min => min.clamp(PIN_MIN_DIGITS, PIN_MAX_DIGITS),
    };
    let attempts = match policy.pin_max_attempts {
        0 => DEFAULT_PIN_ATTEMPTS,
        max => max.clamp(*PIN_ATTEMPTS_RANGE.start(), *PIN_ATTEMPTS_RANGE.end()),
    };
    (min, attempts)
}

/// 4 to 12 ASCII digits: what any PIN of any tenant looks like.
fn pin_is_shaped(pin: &str) -> bool {
    (PIN_MIN_DIGITS as usize..=PIN_MAX_DIGITS as usize).contains(&pin.len())
        && pin.bytes().all(|digit| digit.is_ascii_digit())
}

/// Why `pin` may not be set; never quotes it.
fn pin_refusal(pin: &str, min: i32) -> Option<String> {
    if !pin_is_shaped(pin) || pin.len() < min as usize {
        return Some(format!("must be {min} to {PIN_MAX_DIGITS} digits"));
    }
    // The steps between neighbouring digits, counting 9 to 0 as one step up.
    let steps: Vec<u8> = pin
        .as_bytes()
        .windows(2)
        .map(|pair| (pair[1] + 10 - pair[0]) % 10)
        .collect();
    if steps.iter().all(|step| *step == 0) {
        return Some("must not repeat one digit".to_string());
    }
    if steps.iter().all(|step| *step == 1) || steps.iter().all(|step| *step == 9) {
        return Some("must not be a straight run of digits".to_string());
    }
    None
}

fn pin_status(code: tonic::Code, reason: &'static str, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::policy_status_with_code(code, "quick_unlock", reason, message)
}

fn pin_not_set_status() -> Status {
    pin_status(
        tonic::Code::FailedPrecondition,
        "quick_unlock_pin_not_set",
        "no quick-unlock PIN is set",
    )
}

fn pin_locked_status() -> Status {
    pin_status(
        tonic::Code::FailedPrecondition,
        "quick_unlock_pin_locked",
        "the PIN is locked after too many wrong tries: sign in again, or ask an administrator \
         to reset it",
    )
}

fn pin_internal(operation: &'static str, err: impl std::fmt::Display) -> Status {
    crate::runtime::executor_utils::internal_status("authn", operation, err.to_string())
}

fn person_required_status() -> Status {
    pin_status(
        tonic::Code::PermissionDenied,
        "quick_unlock_signed_in_person_required",
        "a quick-unlock PIN belongs to a signed-in person: call with the person's own \
         session token",
    )
}

/// The caller, as a person in a session of their own.
fn signed_in_caller() -> Result<VerifiedClaimContext, Status> {
    if !claim_context_present() {
        return Err(person_required_status());
    }
    let ctx = current_claim_context();
    if !ctx.authenticated
        || !ctx.service_identity.trim().is_empty()
        || Uuid::parse_str(ctx.subject.trim()).is_err()
        || !is_person_sign_in(ctx.credential_type, &ctx.credential_id)
    {
        return Err(person_required_status());
    }
    Ok(ctx)
}

struct PinRow {
    attempts: i64,
    last_attempt_at: i64,
    set_at: i64,
    fingerprint: String,
}

fn pin_model() -> NativeModel {
    native_model(
        PIN_MSG,
        &[
            "user_id",
            "tenant_id",
            "pin_hash",
            "password_fingerprint",
            "failed_attempts",
            "last_attempt_at",
            "set_at",
        ],
    )
}

/// Delete an account's PIN. Returns whether there was one.
pub(crate) async fn delete_pin<'c, E>(executor: E, user_id: &str) -> Result<bool, Status>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let m = pin_model();
    let sql = format!(
        "DELETE FROM {rel} WHERE {user} = $1::UUID",
        rel = m.relation,
        user = m.q("user_id"),
    );
    let done = sqlx::query(&sql)
        .bind(user_id)
        .execute(executor)
        .await
        .map_err(|err| pin_internal("quick_unlock_pin_delete", err))?;
    Ok(done.rows_affected() > 0)
}

fn pin_event(
    topic: &'static str,
    user_id: &str,
    tenant_id: &str,
    actor: &str,
    operation: &str,
    reason_code: &str,
    mut body: serde_json::Value,
) -> AuthEvent {
    body["user_id"] = serde_json::Value::from(user_id);
    body["tenant_id"] = serde_json::Value::from(tenant_id);
    AuthEvent::new(topic, user_id.to_string(), tenant_id.to_string(), body)
        .with_correlation(format!("quick_unlock_pin:{user_id}"))
        .with_compliance(ComplianceEnvelope {
            actor: actor.to_string(),
            target_resource: user_id.to_string(),
            target_tenant: tenant_id.to_string(),
            operation: operation.to_string(),
            outcome: "success".to_string(),
            reason_code: reason_code.to_string(),
            auth_method: "bearer".to_string(),
            ..ComplianceEnvelope::default()
        })
}

impl AuthnServiceImpl {
    fn pin_password_fingerprint(&self, user: &UserRecord) -> String {
        authn::hash_secret(&user.password_hash, &self.password_hash_key())
    }

    async fn pin_row(&self, user_id: &str, tenant_id: &str) -> Result<Option<PinRow>, Status> {
        let m = pin_model();
        let sql = format!(
            "SELECT {attempts}::BIGINT AS attempts, \
                    EXTRACT(EPOCH FROM {last})::BIGINT AS last_attempt_at, \
                    EXTRACT(EPOCH FROM {set_at})::BIGINT AS set_at, \
                    {fingerprint} AS fingerprint \
             FROM {rel} WHERE {user} = $1::UUID AND {tenant} = $2",
            attempts = m.q("failed_attempts"),
            last = m.q("last_attempt_at"),
            set_at = m.q("set_at"),
            fingerprint = m.q("password_fingerprint"),
            rel = m.relation,
            user = m.q("user_id"),
            tenant = m.q("tenant_id"),
        );
        let row = sqlx::query(&sql)
            .bind(user_id)
            .bind(tenant_id)
            .fetch_optional(self.require_pool()?)
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_load", err))?;
        let decode = |err: sqlx::Error| pin_internal("quick_unlock_pin_decode", err);
        row.map(|row| {
            Ok(PinRow {
                attempts: row.try_get("attempts").map_err(decode)?,
                last_attempt_at: row.try_get("last_attempt_at").map_err(decode)?,
                set_at: row.try_get("set_at").map_err(decode)?,
                fingerprint: row.try_get("fingerprint").map_err(decode)?,
            })
        })
        .transpose()
    }

    /// Remove the PIN after the password or the account state changed. The
    /// change is already stored, so a failure here is logged and not returned:
    /// a PIN set under another password no longer counts.
    pub(super) async fn forget_quick_unlock_pin(
        &self,
        user_id: &str,
        tenant_id: &str,
        reason: &str,
    ) {
        let Some(pool) = self.pg_pool.as_ref() else {
            return;
        };
        match delete_pin(pool, user_id).await {
            Ok(false) => {}
            Ok(true) => {
                // Whoever made the change; the person on the public reset paths.
                let caller = current_claim_context().subject;
                let actor = if caller.trim().is_empty() {
                    user_id
                } else {
                    caller.as_str()
                };
                self.emit_pin_removed(user_id, tenant_id, actor, reason)
                    .await
            }
            Err(err) => {
                tracing::error!(user_id = %user_id, error = %err, "quick-unlock PIN not removed")
            }
        }
    }

    /// [`Self::forget_quick_unlock_pin`] inside the transaction of the change.
    pub(super) async fn forget_quick_unlock_pin_in_tx(
        &self,
        conn: &mut sqlx::PgConnection,
        user_id: &str,
        tenant_id: &str,
        actor: &str,
        reason: &str,
    ) -> Result<(), Status> {
        if delete_pin(&mut *conn, user_id).await? {
            self.emit_event_in_tx(
                conn,
                pin_event(
                    topics::QUICK_UNLOCK_PIN_REMOVED,
                    user_id,
                    tenant_id,
                    actor,
                    "quick_unlock_pin_remove",
                    reason,
                    serde_json::json!({ "reason": reason }),
                ),
            )
            .await?;
        }
        Ok(())
    }

    async fn emit_pin_removed(&self, user_id: &str, tenant_id: &str, actor: &str, reason: &str) {
        self.emit_event(pin_event(
            topics::QUICK_UNLOCK_PIN_REMOVED,
            user_id,
            tenant_id,
            actor,
            "quick_unlock_pin_remove",
            reason,
            serde_json::json!({ "reason": reason }),
        ))
        .await;
    }

    async fn pin_person(&self, user_id: &str) -> Result<UserRecord, Status> {
        let user = self
            .users
            .get_user_by_id(user_id)
            .await
            .map_err(|err| pin_internal("quick_unlock_user_load", err))?
            .ok_or_else(super::authn_user_not_found_status)?;
        if user.account_kind != authn::AccountKind::Person {
            return Err(pin_status(
                tonic::Code::FailedPrecondition,
                "quick_unlock_person_only",
                "only a person has a quick-unlock PIN",
            ));
        }
        Ok(user)
    }

    /// The caller's own open login session: the one the token was issued for.
    async fn caller_session(&self, ctx: &VerifiedClaimContext) -> Result<SessionRecord, Status> {
        let closed = || {
            pin_status(
                tonic::Code::PermissionDenied,
                "quick_unlock_no_open_session",
                "this token has no open session to unlock: sign in again",
            )
        };
        let jti = ctx.credential_id.trim();
        let family = jti.strip_prefix("rtf_");
        let hash = match family {
            Some(family_id) => self.family_session_hash(family_id, &ctx.tenant_id).await,
            None => authn::session_hash_from_jti(jti, &self.hash_key()).unwrap_or_default(),
        };
        if hash.is_empty() {
            return Err(closed());
        }
        let now = now_unix();
        let session = self
            .sessions
            .get(&hash)
            .await
            .map_err(|err| pin_internal("quick_unlock_session_load", err))?
            .filter(|session| session.user_id == ctx.subject.trim() && !session.is_revoked())
            // A refresh family outlives the session row's own clock; a token
            // bound to the session itself does not.
            .filter(|session| {
                family.is_some()
                    || session.is_active_with_idle(now, self.config.session_idle_ttl_secs)
            })
            .ok_or_else(closed)?;
        Ok(session)
    }

    pub(super) async fn set_quick_unlock_pin_impl(
        &self,
        request: Request<authn_pb::SetQuickUnlockPinRequest>,
    ) -> Result<Response<authn_pb::SetQuickUnlockPinResponse>, Status> {
        if self.password_hash_key().is_empty() {
            return Err(pin_status(
                tonic::Code::FailedPrecondition,
                "quick_unlock_secret_missing",
                "no password hashing secret is configured",
            ));
        }
        let req = request.into_inner();
        let ctx = signed_in_caller()?;
        let password = !req.current_password.is_empty();
        let step_up = !req.step_up_token.trim().is_empty();
        if password == step_up {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "send exactly one of current_password or step_up_token",
                [("current_password", "exactly one proof is required")],
            ));
        }
        let user = self.pin_person(ctx.subject.trim()).await?;
        let (min, _) = pin_rules(&self.tenant_auth_policy(&user.tenant_id).await?);
        if let Some(why) = pin_refusal(&req.pin, min) {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                format!("pin {why}"),
                [("pin", why)],
            ));
        }
        let now = now_unix();
        if password {
            self.prove_pin_password(&user, &req.current_password, now)
                .await?;
        } else {
            let checked = self
                .check_step_up_impl(Request::new(authn_pb::CheckStepUpRequest {
                    action: SET_PIN_STEP_UP_ACTION.to_string(),
                    step_up_token: req.step_up_token.clone(),
                    ..Default::default()
                }))
                .await?
                .into_inner();
            if !checked.satisfied || checked.user_id != user.user_id {
                return Err(pin_status(
                    tonic::Code::PermissionDenied,
                    "quick_unlock_step_up_refused",
                    format!(
                        "the step-up token does not prove a fresh second factor for action \
                         '{SET_PIN_STEP_UP_ACTION}' ({})",
                        checked.reason
                    ),
                ));
            }
        }
        let hash = authn::password_cpu::hash(&req.pin, &self.password_hash_key())
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_hash", err))?;
        let m = pin_model();
        let sql = format!(
            "INSERT INTO {rel} ({user}, {tenant}, {hash}, {fingerprint}, {attempts}, {last}, {set_at}) \
             VALUES ($1::UUID, $2, $3, $4, 0, to_timestamp($5), to_timestamp($5)) \
             ON CONFLICT ({user}) DO UPDATE SET \
                {tenant} = EXCLUDED.{tenant}, {hash} = EXCLUDED.{hash}, \
                {fingerprint} = EXCLUDED.{fingerprint}, {attempts} = 0, \
                {last} = EXCLUDED.{last}, {set_at} = EXCLUDED.{set_at}",
            rel = m.relation,
            user = m.q("user_id"),
            tenant = m.q("tenant_id"),
            hash = m.q("pin_hash"),
            fingerprint = m.q("password_fingerprint"),
            attempts = m.q("failed_attempts"),
            last = m.q("last_attempt_at"),
            set_at = m.q("set_at"),
        );
        let mut tx = self
            .require_pool()?
            .begin()
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_tx_begin", err))?;
        sqlx::query(&sql)
            .bind(&user.user_id)
            .bind(&user.tenant_id)
            .bind(&hash)
            .bind(self.pin_password_fingerprint(&user))
            .bind(now as i64)
            .execute(&mut *tx)
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_store", err))?;
        self.emit_event_in_tx(
            &mut *tx,
            pin_event(
                topics::QUICK_UNLOCK_PIN_SET,
                &user.user_id,
                &user.tenant_id,
                &user.user_id,
                "quick_unlock_pin_set",
                if password { "password" } else { "step_up" },
                serde_json::json!({}),
            ),
        )
        .await?;
        tx.commit()
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_commit", err))?;
        Ok(Response::new(authn_pb::SetQuickUnlockPinResponse {
            set_at: timestamp_from_unix(now),
        }))
    }

    /// The current password, counted toward the same lockout as Login.
    async fn prove_pin_password(
        &self,
        user: &UserRecord,
        password: &str,
        now: u64,
    ) -> Result<(), Status> {
        let invalid = || {
            crate::runtime::executor_utils::unauthenticated_status(
                "invalid_current_password",
                "invalid current password",
            )
        };
        if user.password_hash.is_empty() {
            return Err(pin_status(
                tonic::Code::FailedPrecondition,
                "quick_unlock_no_password",
                "this account has no password; prove a second factor with step_up_token",
            ));
        }
        if user.locked_until_unix > now {
            return Err(invalid());
        }
        let right =
            authn::password_cpu::verify(password, &self.password_hash_key(), &user.password_hash)
                .await
                .map_err(|err| pin_internal("quick_unlock_password_verify", err))?;
        if right {
            return Ok(());
        }
        self.record_failed_proof(
            user.clone(),
            FailedProof {
                operation: "quick_unlock_pin_set",
                stage: "quick_unlock_pin_set",
                reason_code: "invalid_password",
                auth_method: "password",
                ip_address: "",
                user_agent: "",
            },
            now,
        )
        .await?;
        Err(invalid())
    }

    pub(super) async fn verify_quick_unlock_pin_impl(
        &self,
        request: Request<authn_pb::VerifyQuickUnlockPinRequest>,
    ) -> Result<Response<authn_pb::VerifyQuickUnlockPinResponse>, Status> {
        let req = request.into_inner();
        let ctx = signed_in_caller()?;
        // A value no tenant accepts is not a try.
        if !pin_is_shaped(&req.pin) {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "pin must be 4 to 12 digits",
                [("pin", "must be 4 to 12 digits")],
            ));
        }
        let user = self.pin_person(ctx.subject.trim()).await?;
        if !user.status.is_active() || user.password_change_required_at_unix > 0 {
            return Err(person_required_status());
        }
        let session = self.caller_session(&ctx).await?;
        let (_, max_attempts) = pin_rules(&self.tenant_auth_policy(&user.tenant_id).await?);
        let now = now_unix();
        // Take one try and the hash in one statement: the row lock makes
        // parallel guesses queue, and none passes the limit.
        let m = pin_model();
        let sql = format!(
            "UPDATE {rel} SET \
                {attempts} = CASE WHEN {last} < to_timestamp($4) THEN 1 ELSE {attempts} + 1 END, \
                {last} = to_timestamp($3) \
             WHERE {user} = $1::UUID AND {tenant} = $2 \
               AND ({attempts} < $5 OR {last} < to_timestamp($4)) \
             RETURNING {hash} AS pin_hash, {attempts}::BIGINT AS attempts, \
                       {fingerprint} AS fingerprint",
            rel = m.relation,
            attempts = m.q("failed_attempts"),
            last = m.q("last_attempt_at"),
            user = m.q("user_id"),
            tenant = m.q("tenant_id"),
            hash = m.q("pin_hash"),
            fingerprint = m.q("password_fingerprint"),
        );
        let row = sqlx::query(&sql)
            .bind(&user.user_id)
            .bind(&user.tenant_id)
            .bind(now as i64)
            .bind(session.created_at_unix as i64)
            .bind(max_attempts)
            .fetch_optional(self.require_pool()?)
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_try", err))?;
        let Some(row) = row else {
            return Err(match self.pin_row(&user.user_id, &user.tenant_id).await? {
                Some(_) => pin_locked_status(),
                None => pin_not_set_status(),
            });
        };
        let decode = |err: sqlx::Error| pin_internal("quick_unlock_pin_decode", err);
        let hash: String = row.try_get("pin_hash").map_err(decode)?;
        let attempts: i64 = row.try_get("attempts").map_err(decode)?;
        let fingerprint: String = row.try_get("fingerprint").map_err(decode)?;
        if fingerprint != self.pin_password_fingerprint(&user) {
            self.forget_quick_unlock_pin(&user.user_id, &user.tenant_id, "password_changed")
                .await;
            return Err(pin_not_set_status());
        }
        let right = authn::password_cpu::verify(&req.pin, &self.password_hash_key(), &hash)
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_verify", err))?;
        if right {
            let sql = format!(
                "UPDATE {rel} SET {attempts} = 0 WHERE {user} = $1::UUID AND {hash} = $2",
                rel = m.relation,
                attempts = m.q("failed_attempts"),
                user = m.q("user_id"),
                hash = m.q("pin_hash"),
            );
            sqlx::query(&sql)
                .bind(&user.user_id)
                .bind(&hash)
                .execute(self.require_pool()?)
                .await
                .map_err(|err| pin_internal("quick_unlock_pin_reset_tries", err))?;
            return Ok(Response::new(authn_pb::VerifyQuickUnlockPinResponse {
                unlocked: true,
                session_public_id: public_session_handle_from_hash(&session.session_id_hash),
            }));
        }
        if attempts < i64::from(max_attempts) {
            return Err(pin_status(
                tonic::Code::PermissionDenied,
                "quick_unlock_pin_wrong",
                format!(
                    "wrong PIN; {} tries left",
                    i64::from(max_attempts) - attempts
                ),
            ));
        }
        self.emit_event(pin_event(
            topics::QUICK_UNLOCK_PIN_LOCKED,
            &user.user_id,
            &user.tenant_id,
            &user.user_id,
            "quick_unlock_pin_lock",
            "too_many_wrong_tries",
            serde_json::json!({ "attempts": attempts }),
        ))
        .await;
        Err(pin_locked_status())
    }

    pub(super) async fn remove_quick_unlock_pin_impl(
        &self,
        _request: Request<authn_pb::RemoveQuickUnlockPinRequest>,
    ) -> Result<Response<authn_pb::RemoveQuickUnlockPinResponse>, Status> {
        let ctx = signed_in_caller()?;
        let user = self.pin_person(ctx.subject.trim()).await?;
        let removed = delete_pin(self.require_pool()?, &user.user_id).await?;
        if removed {
            self.emit_pin_removed(&user.user_id, &user.tenant_id, &user.user_id, "self")
                .await;
        }
        Ok(Response::new(authn_pb::RemoveQuickUnlockPinResponse {
            removed,
        }))
    }

    pub(super) async fn admin_reset_quick_unlock_pin_impl(
        &self,
        request: Request<authn_pb::AdminResetQuickUnlockPinRequest>,
    ) -> Result<Response<authn_pb::AdminResetQuickUnlockPinResponse>, Status> {
        let req = request.into_inner();
        let ctx = current_claim_context();
        authorize_action(
            &ctx,
            "authn.user.quick_unlock_pin.reset",
            &["udb:authn:admin-reset-quick-unlock-pin", "udb:authn:admin"],
        )?;
        let decision_id = self
            .decide_action_native(
                &ctx,
                AUTHN_ADMIN_RESET_PIN_PATH,
                "authn.user.quick_unlock_pin.reset",
            )
            .await?;
        Self::require_uuid_arg(&req.user_id, "user_id")?;
        let reason = req.reason.trim().to_string();
        if reason.is_empty() {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "reason is required: it is recorded with the reset",
                [("reason", "must not be empty")],
            ));
        }
        let user = self.pin_person(req.user_id.trim()).await?;
        enforce_body_tenant_matches_claim(&ctx, &user.tenant_id, &user.project_id)?;
        self.refuse_platform_authority_target(&user.user_id).await?;
        let mut tx = self
            .require_pool()?
            .begin()
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_reset_tx_begin", err))?;
        let removed = delete_pin(&mut *tx, &user.user_id).await?;
        if removed {
            let mut event = pin_event(
                topics::QUICK_UNLOCK_PIN_RESET,
                &user.user_id,
                &user.tenant_id,
                &ctx.subject,
                "quick_unlock_pin_reset",
                "admin_reset",
                serde_json::json!({ "reset_by": ctx.subject.clone(), "reason": reason }),
            );
            event.compliance.decision_id = decision_id;
            self.emit_event_in_tx(&mut *tx, event).await?;
        }
        tx.commit()
            .await
            .map_err(|err| pin_internal("quick_unlock_pin_reset_commit", err))?;
        Ok(Response::new(authn_pb::AdminResetQuickUnlockPinResponse {
            user_id: user.user_id,
            removed,
        }))
    }

    pub(super) async fn get_quick_unlock_pin_status_impl(
        &self,
        request: Request<authn_pb::GetQuickUnlockPinStatusRequest>,
    ) -> Result<Response<authn_pb::GetQuickUnlockPinStatusResponse>, Status> {
        let req = request.into_inner();
        let ctx = current_claim_context();
        let requested = req.user_id.trim();
        let own = requested.is_empty() || requested == ctx.subject.trim();
        let user = if own {
            let ctx = signed_in_caller()?;
            self.pin_person(ctx.subject.trim()).await?
        } else {
            authorize_action(
                &ctx,
                "authn.user.quick_unlock_pin.read",
                &["udb:authn:read-quick-unlock-pin", "udb:authn:admin"],
            )?;
            Self::require_uuid_arg(requested, "user_id")?;
            let user = self.pin_person(requested).await?;
            enforce_body_tenant_matches_claim(&ctx, &user.tenant_id, &user.project_id)?;
            user
        };
        let (min_length, max_attempts) =
            pin_rules(&self.tenant_auth_policy(&user.tenant_id).await?);
        // A PIN set under another password no longer counts.
        let row = self
            .pin_row(&user.user_id, &user.tenant_id)
            .await?
            .filter(|row| row.fingerprint == self.pin_password_fingerprint(&user));
        // A session that signed in after the last try may try again.
        let signed_in_at = match own {
            true => self
                .caller_session(&ctx)
                .await
                .map(|session| session.created_at_unix as i64)
                .unwrap_or(0),
            false => 0,
        };
        let locked = row.as_ref().is_some_and(|row| {
            row.attempts >= i64::from(max_attempts) && row.last_attempt_at >= signed_in_at
        });
        Ok(Response::new(authn_pb::GetQuickUnlockPinStatusResponse {
            user_id: user.user_id,
            is_set: row.is_some(),
            locked,
            set_at: row.and_then(|row| timestamp_from_unix(row.set_at.max(0) as u64)),
            min_length,
            max_length: PIN_MAX_DIGITS,
            max_attempts,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weak_and_misshaped_pins_are_refused_without_quoting_them() {
        for pin in [
            "",
            "123",
            "1234567890123",
            "12a4",
            "0000",
            "777777",
            "1234",
            "4321",
            "7890",
            "0987",
        ] {
            let why = pin_refusal(pin, PIN_MIN_DIGITS).expect("refused");
            assert!(pin.is_empty() || !why.contains(pin), "{why}");
        }
        for pin in ["1357", "1233", "2580", "903417", "120000000000"] {
            assert_eq!(pin_refusal(pin, PIN_MIN_DIGITS), None, "{pin}");
        }
        assert!(pin_refusal("1357", 6).is_some());
    }

    #[test]
    fn a_policy_without_pin_fields_reads_as_the_defaults() {
        let mut policy = authn_entity_pb::TenantAuthPolicy::default();
        assert_eq!(pin_rules(&policy), (4, 5));
        policy.pin_min_length = 8;
        policy.pin_max_attempts = 3;
        assert_eq!(pin_rules(&policy), (8, 3));
    }
}
