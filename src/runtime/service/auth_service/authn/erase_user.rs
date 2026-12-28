//! `EraseUser`: take a person out of the native services and keep the account id.

use std::collections::BTreeSet;

use super::*;
use crate::runtime::service::auth_service::erasure::{
    self, ACTION_DELETED, Person, PersonData, StoreCount,
};
use crate::runtime::service::method_security;

/// Accounts that stand for no person.
const NOT_PEOPLE: &[AccountKind] = &[
    AccountKind::ServiceAccount,
    AccountKind::Workload,
    AccountKind::System,
];

const AUTHN_ERASE_USER_PATH: &str = "/udb.core.authn.services.v1.AuthnService/EraseUser";

fn erase_invalid_field(
    message: &'static str,
    field: &'static str,
    description: &'static str,
) -> Status {
    crate::runtime::executor_utils::invalid_argument_fields(message, [(field, description)])
}

fn erase_precondition(message: impl Into<String>, description: &'static str) -> Status {
    crate::runtime::executor_utils::failed_precondition_fields(message, [("user_id", description)])
}

fn erase_internal(operation: &'static str, err: impl std::fmt::Display) -> Status {
    authn_internal_status(operation, format!("account erasure failed: {err}"))
}

/// Refuse a change to an account whose person was erased: it would give a
/// deactivated, nameless account an identity again.
pub(super) fn refuse_erased_account(user: &UserRecord) -> Result<(), Status> {
    if erasure::is_erased(&user.user_id, &user.username) {
        return Err(erase_precondition(
            "this account was erased; create a new account instead",
            "must name an account that was not erased",
        ));
    }
    Ok(())
}

impl AuthnServiceImpl {
    /// Attach the stores outside the auth database an erasure also reaches.
    pub(crate) fn with_person_data(mut self, data: PersonData) -> Self {
        self.person_data = Some(Arc::new(data));
        self
    }

    pub(super) async fn erase_user_impl(
        &self,
        request: Request<authn_pb::EraseUserRequest>,
    ) -> Result<Response<authn_pb::EraseUserResponse>, Status> {
        let req = request.into_inner();
        // Only the method's own scope or the authn admin scope: a grant to edit
        // or block accounts is not a grant to erase them.
        let claim_ctx = method_security::current_claim_context();
        method_security::authorize_action(
            &claim_ctx,
            "authn.user.erase",
            &["udb:authn:erase-user", "udb:authn:admin"],
        )?;
        let decision_id = self
            .decide_action_native(&claim_ctx, AUTHN_ERASE_USER_PATH, "authn.user.erase")
            .await?;
        let user_id = req.user_id.trim();
        if user_id.is_empty() {
            return Err(erase_invalid_field(
                "user_id is required",
                "user_id",
                "must name the account to erase",
            ));
        }
        if !req.dry_run {
            if req.confirm_user_id.trim() != user_id {
                return Err(erase_invalid_field(
                    "confirm_user_id must repeat user_id: an erasure cannot be undone",
                    "confirm_user_id",
                    "must equal user_id",
                ));
            }
            if req.reason.trim().is_empty() {
                return Err(erase_invalid_field(
                    "reason is required: it is recorded with the erasure",
                    "reason",
                    "must not be empty",
                ));
            }
        }
        // A deleted account too: its row still names the person, and an erasure can
        // be repeated.
        let user = self
            .users
            .get_user_by_id_with_deleted(user_id)
            .await
            .map_err(|err| erase_internal("erase_user_load", err))?
            .ok_or_else(authn_user_not_found_status)?;
        method_security::enforce_body_tenant_matches_claim(
            &claim_ctx,
            &user.tenant_id,
            &user.project_id,
        )?;
        self.refuse_platform_authority_target(&user.user_id).await?;
        if NOT_PEOPLE.contains(&user.account_kind) {
            return Err(erase_precondition(
                "EraseUser erases a person; a service account holds no personal data and is \
                 ended with ChangeUserStatus DEACTIVATED",
                "must name a person",
            ));
        }

        let person = Person::new(&user.tenant_id, &user.user_id, &user.email, &user.phone)?;
        let already_erased = erasure::is_erased(&user.user_id, &user.username);
        let now = now_unix();
        let pool = self.require_pool()?;
        let mut tx = crate::runtime::system_scope::system(pool)
            .begin()
            .await
            .map_err(|err| erase_internal("erase_user_begin", err))?;
        self.refuse_last_tenant_admin(&mut tx, &user).await?;
        if !req.dry_run {
            // Redis sessions end here; the rows of Postgres ones go below.
            self.sessions
                .revoke_all_for_principal_in_tx(&mut *tx, &user.user_id, now)
                .await
                .map_err(|err| erase_internal("erase_user_sessions", err))?;
        }
        let (mut stores, scopes) =
            erasure::clear_person_rows(&mut tx, &person, req.dry_run, &claim_ctx.subject).await?;
        let foreign_rules = erasure::foreign_rules(&mut tx, &person).await?;
        if req.dry_run {
            tx.rollback()
                .await
                .map_err(|err| erase_internal("erase_user_dry_run", err))?;
        } else {
            erasure::scrub_account(
                &mut tx,
                &person,
                Uuid::parse_str(claim_ctx.subject.trim()).ok(),
            )
            .await?;
            for (tenant, project) in &scopes {
                self.emit_event_in_tx(
                    &mut *tx,
                    AuthEvent::new(
                        topics::POLICY_BUNDLE_INVALIDATED,
                        format!("{tenant}/{project}"),
                        tenant.clone(),
                        serde_json::json!({
                            "tenant_id": tenant,
                            "project_id": project,
                            "reason": "account_erased",
                            "changed_by": claim_ctx.subject.clone(),
                        }),
                    )
                    .with_correlation(format!("erase_user:{}", user.user_id))
                    .with_compliance(self.erasure_envelope(
                        &claim_ctx,
                        &user,
                        &decision_id,
                    )),
                )
                .await?;
            }
            // Written again on a repeat only when that repeat removed something.
            if !already_erased || stores.iter().any(|store| store.rows > 0) {
                self.emit_event_in_tx(
                    &mut *tx,
                    AuthEvent::new(
                        topics::USER_ERASED,
                        user.user_id.clone(),
                        user.tenant_id.clone(),
                        serde_json::json!({
                            "user_id": user.user_id.clone(),
                            "tenant_id": user.tenant_id.clone(),
                            "erased_by": claim_ctx.subject.clone(),
                            "reason": req.reason.trim(),
                            "rows": stores
                                .iter()
                                .map(|store| (store.store.to_string(), store.rows.into()))
                                .collect::<serde_json::Map<String, serde_json::Value>>(),
                        }),
                    )
                    .with_correlation(format!("erase_user:{}", user.user_id))
                    .with_compliance(self.erasure_envelope(
                        &claim_ctx,
                        &user,
                        &decision_id,
                    )),
                )
                .await?;
            }
            tx.commit()
                .await
                .map_err(|err| erase_internal("erase_user_commit", err))?;
            self.deny_principal_tokens(&user.user_id, now).await;
        }

        let mut remaining = Vec::new();
        if foreign_rules > 0 {
            remaining.push(format!(
                "authorization: {foreign_rules} rule(s) outside this tenant name the person; a \
                 platform admin removes them"
            ));
        }
        if crate::runtime::service::auth_service::authz::governed_mode_enabled() {
            remaining.push(
                "authorization: a published policy version is immutable and may still name the \
                 account id; publish a version without it"
                    .to_string(),
            );
        }
        self.erase_outside_auth(
            &person,
            req.delete_files,
            req.dry_run,
            &mut stores,
            &mut remaining,
        )
        .await?;
        remaining.extend(
            erasure::ALWAYS_REMAINING
                .iter()
                .map(|line| line.to_string()),
        );

        Ok(Response::new(authn_pb::EraseUserResponse {
            user_id: user.user_id,
            dry_run: req.dry_run,
            already_erased,
            stores: stores
                .into_iter()
                .map(|store| authn_pb::ErasedStore {
                    store: store.store.to_string(),
                    action: store.action.to_string(),
                    rows: store.rows,
                })
                .collect(),
            remaining,
            erased_at: if req.dry_run {
                None
            } else if already_erased && user.deleted_at_unix > 0 {
                timestamp_from_unix(user.deleted_at_unix)
            } else {
                timestamp_from_unix(now)
            },
        }))
    }

    fn erasure_envelope(
        &self,
        caller: &method_security::VerifiedClaimContext,
        user: &UserRecord,
        decision_id: &str,
    ) -> ComplianceEnvelope {
        ComplianceEnvelope {
            actor: caller.subject.clone(),
            actor_project: caller.project_id.clone(),
            target_resource: user.user_id.clone(),
            target_tenant: user.tenant_id.clone(),
            target_project: user.project_id.clone(),
            operation: "erase".to_string(),
            outcome: "success".to_string(),
            reason_code: "authz_allow".to_string(),
            decision_id: decision_id.to_string(),
            ..ComplianceEnvelope::default()
        }
    }

    /// Row revisions, messages and files. The account is already erased and
    /// committed here, so a failure says so and names the repeat as the way on.
    async fn erase_outside_auth(
        &self,
        person: &Person,
        delete_files: bool,
        dry_run: bool,
        stores: &mut Vec<StoreCount>,
        remaining: &mut Vec<String>,
    ) -> Result<(), Status> {
        let unfinished = |status: Status| {
            if dry_run {
                return status;
            }
            tracing::error!(
                user_id = %person.user_id,
                tenant_id = %person.tenant_id,
                error = %status,
                "account erased, but its data in another store was not; repeat EraseUser"
            );
            crate::runtime::executor_utils::retryable_status(
                "authn",
                "erase_user_other_stores",
                crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                format!(
                    "the account is erased, but not all of its messages and files: {}. Repeat \
                     the same call to finish",
                    status.message()
                ),
            )
        };
        if !dry_run && let Some(pool) = self.runtime.as_ref().and_then(|rt| rt.pg_pool_clone()) {
            crate::runtime::core::setup_data::clear_revision_row_keys(&pool, &person.tenant_id)
                .await
                .map_err(unfinished)?;
        }
        match &self.person_data {
            Some(data) => data
                .erase(person, delete_files, dry_run, stores, remaining)
                .await
                .map_err(unfinished),
            None => {
                remaining.push(
                    "messages and files: this service runs without those stores and did not \
                     check them"
                        .to_string(),
                );
                Ok(())
            }
        }
    }

    /// Tokens issued before now stop on every node at once. The account's status
    /// refuses them as well, so a cache that is down only delays it.
    async fn deny_principal_tokens(&self, user_id: &str, now: u64) {
        #[cfg(feature = "redis")]
        if let Some(denylist) = self.jti_denylist.as_ref()
            && let Err(err) = denylist.deny_principal_after(user_id, now).await
        {
            tracing::warn!(user_id = %user_id, error = %err, "principal cutoff was not recorded");
        }
        #[cfg(not(feature = "redis"))]
        let _ = (user_id, now);
    }

    /// Refuse to leave a tenant without an active admin. Concurrent erasures in
    /// one tenant wait for each other here, so two last admins cannot both go.
    async fn refuse_last_tenant_admin(
        &self,
        conn: &mut sqlx::PgConnection,
        user: &UserRecord,
    ) -> Result<(), Status> {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("udb:erase-user:{}", user.tenant_id))
            .execute(&mut *conn)
            .await
            .map_err(|err| erase_internal("erase_user_lock", err))?;
        let admins = self.tenant_admin_subjects(&user.tenant_id);
        if !admins.contains(&user.user_id) || !user.status.is_active() {
            return Ok(());
        }
        let others: Vec<Uuid> = admins
            .iter()
            .filter(|subject| **subject != user.user_id)
            .filter_map(|subject| Uuid::parse_str(subject).ok())
            .collect();
        let m = crate::runtime::native_catalog::native_model(
            "udb.core.authn.entity.v1.User",
            &["user_id", "status", "account_kind"],
        );
        let active: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {rel} WHERE {id} = ANY($1) AND {tenant} = $2 \
               AND {status} = $3 AND {kind} <> ALL($4)",
            rel = m.relation,
            id = m.q("user_id"),
            tenant = m.q("tenant_id"),
            status = m.q("status"),
            kind = m.q("account_kind"),
        ))
        .bind(&others)
        .bind(&user.tenant_id)
        .bind(AccountStatus::Active.to_db())
        .bind(
            NOT_PEOPLE
                .iter()
                .map(|kind| kind.to_db())
                .collect::<Vec<_>>(),
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(|err| erase_internal("erase_user_admins", err))?;
        if active == 0 {
            return Err(erase_precondition(
                "this person is the last active admin of the tenant; make somebody else an \
                 admin first",
                "must not be the tenant's last active admin",
            ));
        }
        Ok(())
    }

    /// Accounts bound to a role that carries the tenant's admin scope.
    fn tenant_admin_subjects(&self, tenant_id: &str) -> BTreeSet<String> {
        let Some(cell) = self.authz_snapshot.as_ref() else {
            return BTreeSet::new();
        };
        let snapshot = cell.load();
        snapshot
            .role_bindings
            .iter()
            .filter(|binding| binding.tenant == tenant_id)
            .filter(|binding| {
                binding.role.eq_ignore_ascii_case("organization_owner")
                    || snapshot.role_token_scopes.iter().any(|configured| {
                        configured.role == binding.role
                            && configured.tenant == binding.tenant
                            && configured
                                .scopes
                                .iter()
                                .any(|scope| matches!(scope.trim(), "udb:admin" | "udb:*" | "*"))
                    })
            })
            .map(|binding| binding.subject.trim().to_string())
            .collect()
    }
}

/// The delete counts of an erasure as the fields of its event.
pub(crate) fn deleted_counts(stores: &[StoreCount]) -> serde_json::Map<String, serde_json::Value> {
    stores
        .iter()
        .map(|store| {
            let verb = if store.action == ACTION_DELETED {
                "deleted"
            } else {
                store.action
            };
            (format!("{verb}_{}", store.store), store.rows.into())
        })
        .collect()
}
