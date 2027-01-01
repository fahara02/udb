//! Removing one person from the native stores.
//!
//! [`clear_person_rows`] deletes the rows that sign the person in, grant them
//! something or were sent to them, and takes their name and address out of
//! invitations. [`scrub_account`] replaces what the account row says about them.
//! `EraseUser` runs both and keeps the row, so records of the project that name
//! the account id stay valid; a SCIM delete removes the row as well.
//!
//! Every statement runs on the caller's transaction and names the tenant. A
//! table this deployment never created holds nothing and is skipped.

use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use crate::runtime::native_catalog::{NativeModel, native_model};
use crate::runtime::service::messaging_service::{MessagingErasure, MessagingServiceImpl};
use crate::runtime::service::storage_service::StorageServiceImpl;
use crate::runtime::system_scope;

const USER_MSG: &str = "udb.core.authn.entity.v1.User";
const INVITATION_MSG: &str = "udb.core.authn.entity.v1.Invitation";
const USER_ROLE_MSG: &str = "udb.core.authz.entity.v1.UserRole";
const POLICY_RULE_MSG: &str = "udb.core.authz.entity.v1.PolicyRule";
const POLICY_TUPLE_MSG: &str = "udb.core.authz.entity.v1.PolicyTuple";
const AUTHZ_REVISION_MSG: &str = "udb.core.authz.entity.v1.AuthzRevision";
const NOTIFICATION_MSG: &str = "udb.core.notification.entity.v1.Notification";
const NOTIFICATION_ATTEMPT_MSG: &str =
    "udb.core.notification.entity.v1.NotificationDeliveryAttempt";
const NOTIFICATION_LOG_MSG: &str = "udb.core.notification.entity.v1.NotificationLog";

pub(crate) const ACTION_DELETED: &str = "deleted";
pub(crate) const ACTION_CLEARED: &str = "cleared";
pub(crate) const ACTION_KEPT: &str = "kept";

fn erasure_status(operation: &'static str, err: impl std::fmt::Display) -> Status {
    crate::runtime::executor_utils::internal_status(
        "authn",
        operation,
        format!("account erasure failed: {err}"),
    )
}

/// The person as the stores name them.
#[derive(Debug, Clone)]
pub(crate) struct Person {
    pub tenant_id: String,
    pub user_id: Uuid,
    /// Lower-case email and phone, empty ones left out.
    pub addresses: Vec<String>,
}

impl Person {
    pub(crate) fn new(
        tenant_id: &str,
        user_id: &str,
        email: &str,
        phone: &str,
    ) -> Result<Self, Status> {
        let user_id = Uuid::parse_str(user_id.trim()).map_err(|_| {
            crate::runtime::executor_utils::invalid_argument_fields(
                "user_id must be a UUID",
                [("user_id", "must be the account's id")],
            )
        })?;
        Ok(Self {
            tenant_id: tenant_id.trim().to_string(),
            user_id,
            addresses: [email, phone]
                .into_iter()
                .map(|address| address.trim().to_ascii_lowercase())
                .filter(|address| !address.is_empty())
                .collect(),
        })
    }

    /// The spellings a rule or relationship may use for this person. A username
    /// is not one: it may equal a role code, and no rule is evaluated by it.
    fn rule_names(&self) -> Vec<String> {
        let id = self.user_id.to_string();
        let mut names = vec![format!("user:{id}"), id];
        names.extend(
            self.addresses
                .iter()
                .filter(|address| address.contains('@'))
                .cloned(),
        );
        names
    }
}

/// What happened (or, on a dry run, would happen) to one store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoreCount {
    pub store: &'static str,
    pub action: &'static str,
    pub rows: i64,
}

impl StoreCount {
    pub(crate) fn new(store: &'static str, action: &'static str, rows: i64) -> Self {
        Self {
            store,
            action,
            rows,
        }
    }
}

/// How a table names the account.
enum By {
    Uuid(&'static str),
    Text(&'static str),
}

/// Tables whose rows are the person's and are deleted.
const PERSON_TABLES: &[(&str, &str, &[By])] = &[
    (
        "external_identities",
        "udb.core.idp.entity.v1.ExternalIdentity",
        &[By::Uuid("user_id")],
    ),
    (
        "api_keys",
        "udb.core.apikey.entity.v1.ApiKey",
        &[By::Text("owner_id")],
    ),
    (
        "token_families",
        "udb.core.authn.entity.v1.TokenFamily",
        &[By::Text("user_id"), By::Text("principal_id")],
    ),
    (
        "sessions",
        "udb.core.authn.entity.v1.Session",
        &[By::Uuid("user_id"), By::Text("principal_id")],
    ),
    (
        "devices",
        "udb.core.authn.entity.v1.Device",
        &[By::Text("user_id")],
    ),
    (
        "mfa_challenges",
        "udb.core.authn.entity.v1.MfaChallenge",
        &[By::Text("user_id")],
    ),
    (
        "otps",
        "udb.core.authn.entity.v1.OTP",
        &[By::Uuid("user_id")],
    ),
    (
        "recovery_codes",
        "udb.core.authn.entity.v1.RecoveryCode",
        &[By::Uuid("user_id")],
    ),
    (
        "quick_unlock_pins",
        "udb.core.authn.entity.v1.QuickUnlockPin",
        &[By::Uuid("user_id")],
    ),
    (
        "webauthn_credentials",
        "udb.core.authn.entity.v1.WebAuthnCredential",
        &[By::Uuid("user_id")],
    ),
    (
        "webauthn_challenges",
        "udb.core.authn.entity.v1.WebAuthnChallenge",
        &[By::Uuid("user_id")],
    ),
    (
        "certificate_bindings",
        "udb.core.authn.entity.v1.CertificateBinding",
        &[By::Uuid("user_id")],
    ),
    (
        "device_authorizations",
        "udb.core.authn.entity.v1.DeviceAuthorization",
        &[By::Uuid("decided_by_user_id")],
    ),
    (
        "notification_preferences",
        "udb.core.notification.entity.v1.NotificationPreference",
        &[By::Uuid("user_id")],
    ),
];

/// One transaction's erasure work.
struct Eraser<'a> {
    conn: &'a mut PgConnection,
    person: &'a Person,
    dry_run: bool,
    counts: Vec<StoreCount>,
}

/// `$1` tenant, `$2` account id, `$3` account id as text, `$4` addresses,
/// `$5` the names a rule may use.
macro_rules! bind_person {
    ($query:expr, $person:expr) => {
        $query
            .bind(&$person.tenant_id)
            .bind($person.user_id)
            .bind($person.user_id.to_string())
            .bind(&$person.addresses)
            .bind($person.rule_names())
    };
}

impl Eraser<'_> {
    /// The table, when it exists here and its rows are visible to this role.
    async fn table(
        &mut self,
        message: &str,
        fields: &[&str],
    ) -> Result<Option<NativeModel>, Status> {
        let model = native_model(message, fields);
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&model.relation)
            .fetch_one(&mut *self.conn)
            .await
            .map_err(|err| erasure_status("erase_find_table", err))?;
        if !exists {
            return Ok(None);
        }
        system_scope::ensure_rows_visible(
            &mut *self.conn,
            &model.relation,
            system_scope::Access::Delete,
            &[
                system_scope::PLATFORM_ADMIN_SETTING,
                system_scope::TENANT_SETTING,
            ],
        )
        .await
        .map_err(|why| {
            crate::runtime::executor_utils::failed_precondition_fields(
                format!("account erasure refused: {why}"),
                [("row_level_security".to_string(), why.clone())],
            )
        })?;
        Ok(Some(model))
    }

    async fn delete(
        &mut self,
        store: &'static str,
        model: &NativeModel,
        condition: &str,
    ) -> Result<(), Status> {
        let relation = &model.relation;
        let sql = if self.dry_run {
            format!("SELECT COUNT(*) FROM {relation} WHERE {condition}")
        } else {
            format!(
                "WITH gone AS (DELETE FROM {relation} WHERE {condition} RETURNING 1) \
                 SELECT COUNT(*) FROM gone"
            )
        };
        let rows: i64 = bind_person!(sqlx::query_scalar(&sql), self.person)
            .fetch_one(&mut *self.conn)
            .await
            .map_err(|err| erasure_status("erase_delete_rows", format!("{store}: {err}")))?;
        self.counts
            .push(StoreCount::new(store, ACTION_DELETED, rows));
        Ok(())
    }

    /// Tenant and project of the rows `condition` selects in an authz table.
    async fn scopes(
        &mut self,
        model: &NativeModel,
        project: &str,
        condition: &str,
    ) -> Result<Vec<(String, String)>, Status> {
        let sql = format!(
            "SELECT DISTINCT COALESCE({tenant}::text, ''), {project} FROM {relation} \
             WHERE {condition}",
            tenant = model.q("tenant_id"),
            relation = model.relation,
        );
        let rows = bind_person!(sqlx::query(&sql), self.person)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(|err| erasure_status("erase_rule_scopes", err))?;
        rows.iter()
            .map(|row| Ok((row.try_get::<String, _>(0)?, row.try_get::<String, _>(1)?)))
            .collect::<Result<_, sqlx::Error>>()
            .map_err(|err| erasure_status("erase_rule_scopes", err))
    }
}

/// Delete the person's rows in the auth, identity-provider, authorization and
/// notification tables of this database, and take their name and address out of
/// invitations. With `dry_run` the same rows are counted only.
///
/// Returns the counts and every (tenant, project) whose rules changed: their
/// authorization revision has been advanced, so every node reloads them.
pub(crate) async fn clear_person_rows(
    conn: &mut PgConnection,
    person: &Person,
    dry_run: bool,
    actor: &str,
) -> Result<(Vec<StoreCount>, Vec<(String, String)>), Status> {
    let mut eraser = Eraser {
        conn,
        person,
        dry_run,
        counts: Vec::new(),
    };

    for (store, message, columns) in PERSON_TABLES {
        let Some(model) = eraser.table(message, &["tenant_id"]).await? else {
            continue;
        };
        let owner = columns
            .iter()
            .map(|column| match column {
                By::Uuid(field) => format!("{} = $2", model.q(field)),
                By::Text(field) => format!("{} = $3", model.q(field)),
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        let condition = format!("{}::text = $1 AND ({owner})", model.q("tenant_id"));
        eraser.delete(store, &model, &condition).await?;
    }

    // An address may be shared, so a row that names another account is not
    // this person's even when the address matches.
    if let Some(notifications) = eraser
        .table(NOTIFICATION_MSG, &["notification_id", "recipient_id"])
        .await?
    {
        let own = format!(
            "{}::text = $1 AND {} = $2",
            notifications.q("tenant_id"),
            notifications.q("recipient_id")
        );
        if let Some(attempts) = eraser
            .table(NOTIFICATION_ATTEMPT_MSG, &["notification_id", "tenant_id"])
            .await?
        {
            let condition = format!(
                "{}::text = $1 AND {} IN (SELECT {} FROM {} WHERE {own})",
                attempts.q("tenant_id"),
                attempts.q("notification_id"),
                notifications.q("notification_id"),
                notifications.relation,
            );
            eraser
                .delete("notification_delivery_attempts", &attempts, &condition)
                .await?;
        }
        eraser.delete("notifications", &notifications, &own).await?;
    }
    if let Some(logs) = eraser
        .table(NOTIFICATION_LOG_MSG, &["recipient_id", "recipient_address"])
        .await?
    {
        let condition = format!(
            "{tenant}::text = $1 AND ({recipient} = $2 \
              OR ({recipient} IS NULL AND lower({address}) = ANY($4)))",
            tenant = logs.q("tenant_id"),
            recipient = logs.q("recipient_id"),
            address = logs.q("recipient_address"),
        );
        eraser
            .delete("notification_logs", &logs, &condition)
            .await?;
    }

    clear_invitations(&mut eraser).await?;

    let mut scopes = Vec::new();
    if let Some(roles) = eraser
        .table(USER_ROLE_MSG, &["user_id", "tenant_id"])
        .await?
    {
        // Every tenant: the account is gone everywhere.
        let condition = format!("{} = $2", roles.q("user_id"));
        scopes.extend(eraser.scopes(&roles, "''", &condition).await?);
        eraser
            .delete("role_assignments", &roles, &condition)
            .await?;
    }
    for (store, message, fields) in [
        ("policy_rules", POLICY_RULE_MSG, &["subject"][..]),
        (
            "relationship_tuples",
            POLICY_TUPLE_MSG,
            &["subject", "object"][..],
        ),
    ] {
        let Some(model) = eraser.table(message, fields).await? else {
            continue;
        };
        let names = fields
            .iter()
            .map(|field| format!("lower({}) = ANY($5)", model.q(field)))
            .collect::<Vec<_>>()
            .join(" OR ");
        let condition = format!("{}::text = $1 AND ({names})", model.q("tenant_id"));
        let project = format!("COALESCE({}, '')", model.q("project_id"));
        scopes.extend(eraser.scopes(&model, &project, &condition).await?);
        eraser.delete(store, &model, &condition).await?;
    }
    scopes.sort();
    scopes.dedup();
    if !dry_run {
        for (tenant, project) in &scopes {
            advance_authz_revision(&mut *eraser.conn, tenant, project, actor).await?;
        }
    }
    Ok((eraser.counts, scopes))
}

/// An invitation stays as the record that somebody was invited, without saying
/// who. An open one is revoked: its link would recreate the account.
async fn clear_invitations(eraser: &mut Eraser<'_>) -> Result<(), Status> {
    let Some(m) = eraser
        .table(
            INVITATION_MSG,
            &[
                "address",
                "full_name",
                "invitee_user_id",
                "accepted_user_id",
            ],
        )
        .await?
    else {
        return Ok(());
    };
    let condition = format!(
        "{tenant}::text = $1 AND ({invitee} = $2 OR {accepted} = $2 \
          OR ({invitee} IS NULL AND {accepted} IS NULL AND lower({address}) = ANY($4)))",
        tenant = m.q("tenant_id"),
        invitee = m.q("invitee_user_id"),
        accepted = m.q("accepted_user_id"),
        address = m.q("address"),
    );
    let sql = if eraser.dry_run {
        format!("SELECT COUNT(*) FROM {} WHERE {condition}", m.relation)
    } else {
        format!(
            "WITH cleared AS (UPDATE {rel} SET {address} = '', {name} = '', \
                {reason} = CASE WHEN {status} = 'PENDING' THEN 'account erased' ELSE {reason} END, \
                {status} = CASE WHEN {status} = 'PENDING' THEN 'REVOKED' ELSE {status} END, \
                {updated} = now() \
             WHERE {condition} RETURNING 1) SELECT COUNT(*) FROM cleared",
            rel = m.relation,
            address = m.q("address"),
            name = m.q("full_name"),
            reason = m.q("revoke_reason"),
            status = m.q("status"),
            updated = m.q("updated_at"),
        )
    };
    let rows: i64 = bind_person!(sqlx::query_scalar(&sql), eraser.person)
        .fetch_one(&mut *eraser.conn)
        .await
        .map_err(|err| erasure_status("erase_invitations", err))?;
    eraser
        .counts
        .push(StoreCount::new("invitations", ACTION_CLEARED, rows));
    Ok(())
}

/// Append the next authorization revision of a scope in the caller's
/// transaction. Every node compares it before it trusts its loaded rules.
async fn advance_authz_revision(
    conn: &mut PgConnection,
    tenant: &str,
    project: &str,
    actor: &str,
) -> Result<(), Status> {
    let m = native_model(
        AUTHZ_REVISION_MSG,
        &["tenant_id", "project_id", "policy_revision"],
    );
    let sql = format!(
        "INSERT INTO {rel} ({id}, {tenant}, {project}, {policy}, {relationship}, {hash}, \
                            {changed_by}, {change_type}) \
         SELECT gen_random_uuid(), $1, $2, COALESCE(MAX({policy}), 0) + 1, \
                COALESCE(MAX({relationship}), 0) + 1, 'account-erased', $3, \
                'AUTHZ_CHANGE_TYPE_ROLE_ASSIGNMENT' \
         FROM {rel} WHERE {tenant} = $1 AND {project} = $2",
        rel = m.relation,
        id = m.q("revision_id"),
        tenant = m.q("tenant_id"),
        project = m.q("project_id"),
        policy = m.q("policy_revision"),
        relationship = m.q("relationship_revision"),
        hash = m.q("content_hash"),
        changed_by = m.q("changed_by"),
        change_type = m.q("change_type"),
    );
    sqlx::query(&sql)
        .bind(tenant)
        .bind(project)
        .bind(actor)
        .execute(&mut *conn)
        .await
        .map(|_| ())
        .map_err(|err| erasure_status("erase_authz_revision", err))
}

/// The username an erased account carries: unique, and says nothing.
pub(crate) fn erased_username(user_id: &Uuid) -> String {
    format!("erased-{}", user_id.simple())
}

/// Whether `username` marks the account `user_id` as erased.
pub(crate) fn is_erased(user_id: &str, username: &str) -> bool {
    Uuid::parse_str(user_id.trim()).is_ok_and(|id| erased_username(&id) == username.trim())
}

/// Replace everything the account row says about the person. The id, tenant,
/// project and creation time stay; the username and email become free. The
/// account can never sign in again.
pub(crate) async fn scrub_account(
    conn: &mut PgConnection,
    person: &Person,
    erased_by: Option<Uuid>,
) -> Result<(), Status> {
    let m = native_model(USER_MSG, &["user_id", "username", "email", "status"]);
    let cleared_text =
        ["email", "full_name", "password_hash"].map(|field| format!("{} = ''", m.q(field)));
    let cleared_null = [
        "totp_secret_enc",
        "locked_until",
        "email_verified_at",
        "last_login_at",
        "external_provider_id",
        "external_subject",
        "locale",
        "timezone",
        "phone",
        "phone_verified_at",
        "password_change_required_at",
        "sms_mfa_enrolled_at",
    ]
    .map(|field| format!("{} = NULL", m.q(field)));
    let sql = format!(
        "UPDATE {rel} SET {username} = $3, {texts}, {nulls}, {mfa} = FALSE, {failed} = 0, \
                {profile} = '{{}}'::jsonb, {references} = '[]'::jsonb, \
                {status} = 'DEACTIVATED', {deleted_at} = COALESCE({deleted_at}, now()), \
                {deleted_by} = COALESCE({deleted_by}, $4), {updated} = now() \
         WHERE {tenant} = $1 AND {id} = $2",
        rel = m.relation,
        username = m.q("username"),
        texts = cleared_text.join(", "),
        nulls = cleared_null.join(", "),
        mfa = m.q("mfa_enabled"),
        failed = m.q("failed_login_count"),
        profile = m.q("profile_attributes_json"),
        references = m.q("external_references_json"),
        status = m.q("status"),
        deleted_at = m.q("deleted_at"),
        deleted_by = m.q("deleted_by"),
        updated = m.q("updated_at"),
        tenant = m.q("tenant_id"),
        id = m.q("user_id"),
    );
    let changed = sqlx::query(&sql)
        .bind(&person.tenant_id)
        .bind(person.user_id)
        .bind(erased_username(&person.user_id))
        .bind(erased_by)
        .execute(&mut *conn)
        .await
        .map_err(|err| erasure_status("erase_account_row", err))?
        .rows_affected();
    if changed != 1 {
        return Err(erasure_status(
            "erase_account_row",
            format!("{changed} account rows changed, expected 1"),
        ));
    }
    Ok(())
}

/// Delete the account row itself, for a directory that owns the account.
pub(crate) async fn delete_account_row(
    conn: &mut PgConnection,
    person: &Person,
) -> Result<u64, Status> {
    let m = native_model(USER_MSG, &["user_id", "tenant_id"]);
    sqlx::query(&format!(
        "DELETE FROM {} WHERE {} = $1 AND {} = $2",
        m.relation,
        m.q("tenant_id"),
        m.q("user_id")
    ))
    .bind(&person.tenant_id)
    .bind(person.user_id)
    .execute(&mut *conn)
    .await
    .map(|done| done.rows_affected())
    .map_err(|err| erasure_status("erase_delete_account", err))
}

/// Rules of other tenants that name the person. They are not this caller's to
/// change, so they are only counted.
pub(crate) async fn foreign_rules(conn: &mut PgConnection, person: &Person) -> Result<i64, Status> {
    let m = native_model(POLICY_RULE_MSG, &["subject", "tenant_id"]);
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(&m.relation)
        .fetch_one(&mut *conn)
        .await
        .map_err(|err| erasure_status("erase_find_table", err))?;
    if !exists {
        return Ok(0);
    }
    sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {} WHERE COALESCE({}::text, '') <> $1 AND lower({}) = ANY($2)",
        m.relation,
        m.q("tenant_id"),
        m.q("subject")
    ))
    .bind(&person.tenant_id)
    .bind(person.rule_names())
    .fetch_one(&mut *conn)
    .await
    .map_err(|err| erasure_status("erase_foreign_rules", err))
}

/// The stores outside the auth database that hold a person's data.
#[derive(Clone)]
pub(crate) struct PersonData {
    pub messaging: MessagingServiceImpl,
    pub storage: StorageServiceImpl,
}

impl PersonData {
    /// Erase the person's messaging rows and, with `delete_files`, the files
    /// they uploaded. What stays is added to `remaining`.
    ///
    /// Runs after the account's own transaction: the person can no longer sign
    /// in and add to it. Repeating it is safe.
    pub(crate) async fn erase(
        &self,
        person: &Person,
        delete_files: bool,
        dry_run: bool,
        counts: &mut Vec<StoreCount>,
        remaining: &mut Vec<String>,
    ) -> Result<(), Status> {
        let subject = person.user_id.to_string();
        let context = crate::RequestContext {
            tenant_id: person.tenant_id.clone(),
            ..crate::RequestContext::default()
        };
        match self
            .messaging
            .erase_subject(&context, &subject, dry_run)
            .await?
        {
            MessagingErasure::Covered {
                tables,
                hinted_groups,
            } => {
                counts.push(StoreCount::new(
                    "messaging",
                    ACTION_DELETED,
                    tables.iter().map(|table| table.deleted).sum(),
                ));
                if hinted_groups > 0 {
                    remaining.push(format!(
                        "messaging: {hinted_groups} group(s) list the erased devices until a \
                         remaining member commits their removal"
                    ));
                }
            }
            MessagingErasure::NotCovered(reason) => {
                tracing::debug!(%reason, "account erasure: no messaging rows to erase");
            }
        }

        let uploads = crate::runtime::service::storage_service::erase_uploads(
            &self.storage,
            &person.tenant_id,
            person.user_id,
            delete_files && !dry_run,
        )
        .await?;
        counts.push(StoreCount::new(
            "files",
            if delete_files {
                ACTION_DELETED
            } else {
                ACTION_KEPT
            },
            uploads.found,
        ));
        if !delete_files && uploads.found > 0 {
            remaining.push(format!(
                "files: {} file(s) this person uploaded are kept; ask again with delete_files to \
                 delete them",
                uploads.found
            ));
        }
        if uploads.bytes_pending > 0 {
            remaining.push(format!(
                "files: the bytes of {} file(s) could not be removed yet; the storage sweep \
                 retries them",
                uploads.bytes_pending
            ));
        }
        Ok(())
    }
}

/// What an erasure never reaches, whatever the account held.
pub(crate) const ALWAYS_REMAINING: &[&str] = &[
    "project data: tables of your own schema are erased with PurgeSubject (`udb subject purge`)",
    "audit trail and event history: entries about the account keep its id, and older ones may \
     carry its username, email, phone or network address until their retention ends",
    "backups: expire on the backup retention schedule",
];

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "3f0e8a52-0d5b-4c0e-9a52-6f2b8f1f7a10";

    #[test]
    fn an_erased_username_is_valid_and_recognised() {
        let id = Uuid::parse_str(ID).unwrap();
        let name = erased_username(&id);
        assert_eq!(name, "erased-3f0e8a520d5b4c0e9a526f2b8f1f7a10");
        assert!(name.len() <= 80);
        assert!(is_erased(ID, &name));
        assert!(!is_erased(ID, "alice"));
        assert!(!is_erased("11111111-1111-4111-8111-111111111111", &name));
    }

    #[test]
    fn a_rule_is_matched_by_id_or_email_and_never_by_phone_or_username() {
        let person = Person::new("acme", ID, " Alice@Example.test ", "+8801700000000").unwrap();
        assert_eq!(
            person.addresses,
            vec!["alice@example.test", "+8801700000000"]
        );
        assert_eq!(
            person.rule_names(),
            vec![
                format!("user:{ID}"),
                ID.to_string(),
                "alice@example.test".to_string()
            ]
        );
    }

    #[test]
    fn an_account_without_email_or_phone_matches_no_empty_address() {
        let person = Person::new("acme", ID, "", " ").unwrap();
        assert!(person.addresses.is_empty());
        assert!(Person::new("acme", "not-a-uuid", "", "").is_err());
    }

    /// Every table and column the erasure names exists in the native schema.
    #[test]
    fn every_person_table_resolves() {
        for (_, message, columns) in PERSON_TABLES {
            let model = native_model(message, &["tenant_id"]);
            for column in *columns {
                match column {
                    By::Uuid(field) | By::Text(field) => assert!(!model.q(field).is_empty()),
                }
            }
        }
    }
}
