//! The non-database-credential `VaultService` RPC handlers (KV
//! put/get/list/delete/undelete/
//! destroy, transit create/rotate/encrypt/decrypt/batch-encrypt/batch-decrypt/
//! sign/verify/hmac + envelope generate-data-key/rewrap + ed25519
//! get-transit-public-key and seal-status), extracted from the trait impl as free
//! `pub(crate) async fn`s taking `svc` where the trait method took `&self`.
//! `mod.rs` delegates one line to each. Bodies are verbatim — the same seal gate,
//! cross-tenant guard, admission, envelope crypto, versioned CAS, rotation
//! overlap, redaction, and audit-emit (including the V-1 audit calls in
//! encrypt/sign/hmac/verify/list_secrets) as the former god file.
//!
//! CRITICAL: no crypto/encryption/decryption/signing/HMAC/wrap/envelope/seal
//! logic is altered — only the `self` → `svc` receiver rename.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use sqlx::Row;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::ir::ConflictStrategy;
use crate::proto::udb::core::vault::services::v1 as vault_pb;
use crate::runtime::channels::OperationChannel;

use super::super::native_helpers::{
    admit_on as native_admit_on, metadata_tenant_id, non_empty_json,
    project_scoped_native_service_context, validate_request_tenant,
};
use super::VaultServiceImpl;
use super::config::{
    DEFAULT_TRANSIT_ALGORITHM, KEY_STATE_ACTIVE, KEY_STATE_VERIFYING, MAX_LIST_SECRETS,
    STATE_ACTIVE, STATE_DELETED, TOPIC_DATA_KEY_GENERATED, TOPIC_KEY_CREATED, TOPIC_KEY_ROTATED,
    TOPIC_SECRET_ACCESSED, TOPIC_SECRET_DELETED, TOPIC_SECRET_DESTROYED, TOPIC_SECRET_LISTED,
    TOPIC_SECRET_PUT, TOPIC_SECRET_RESTORED, TOPIC_TRANSIT_DECRYPTED, TOPIC_TRANSIT_ENCRYPTED,
    TOPIC_TRANSIT_HMAC, TOPIC_TRANSIT_REWRAPPED, TOPIC_TRANSIT_SIGNED, TOPIC_TRANSIT_VERIFIED,
    VAULT_ED25519_PREFIX, VAULT_HMAC_PREFIX, VAULT_SECRET_MSG, VAULT_TRANSIT_KEY_MSG,
    max_batch_decrypt_items, max_batch_encrypt_items,
};
use super::crypto::{
    DataKey, PlaintextSecret, constant_time_eq, dek_open, dek_seal, ed25519_public_key_b64,
    ed25519_sign_b64, ed25519_verify_b64, hmac_sha256, parse_ed25519_envelope, parse_mac_envelope,
    parse_transit_envelope, require_encryption_algorithm, require_hmac_algorithm,
    require_signing_algorithm, transit_payload, unwrap_dek, validate_transit_algorithm, wrap_dek,
};
use super::errors::{
    is_duplicate_conflict, vault_confirmation_token_mismatch_status,
    vault_confirmation_token_required_status, vault_field_violation, vault_internal_status,
    vault_required_key_name, vault_required_secret_path, vault_schema_already_exists_status,
    vault_schema_not_found_status, vault_secret_cas_conflict_status,
};
use super::events::enqueue_vault_event_in_tx;
use super::model::{StoredTransitKey, active_transit, select_readable_secret, transit_version};
use super::path_rules::VaultRight;
use super::quota::admit_transit_op;
use super::store::{
    like_prefix_pattern, secret_conflict, secret_count_distinct_paths_sql, secret_list_page_sql,
    secret_record, secret_shred_all_sql, transit_demote_active_sql, transit_insert_rotated_sql,
    transit_key_conflict, transit_key_record,
};

// ── KV engine ─────────────────────────────────────────────────────────────

pub(crate) async fn put_secret(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::PutSecretRequest>,
) -> Result<Response<vault_pb::PutSecretResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    // Seal gate FIRST: a sealed vault never serves a degraded write.
    svc.check_seal()?;
    // Cross-tenant guard: the body tenant_id must match the verified claim.
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let secret_path = req.secret_path.trim().to_string();
    svc.authorize_name(VaultRight::WriteSecret, &secret_path)
        .await?;
    if secret_path.is_empty() {
        return Err(vault_required_secret_path());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "put_secret")?;

    let versions = svc
        .read_secret_versions(runtime, &context, &tenant_id, &secret_path)
        .await?;
    let current_latest = versions.iter().map(|s| s.version).max().unwrap_or(0);
    // Compare-and-swap: refuse to clobber a concurrent writer.
    if i64::from(req.expected_version) != current_latest {
        return Err(super::errors::vault_version_conflict(
            crate::runtime::executor_utils::retryable_aborted_status(
                "vault",
                "secret version CAS",
                0,
                format!(
                    "CAS conflict: expected version {} but current latest is {current_latest}",
                    req.expected_version
                ),
            ),
        ));
    }
    let new_version = current_latest + 1;

    // Envelope-encrypt: fresh DEK seals the value; master KEK wraps the DEK.
    let plaintext = PlaintextSecret(req.secret_value);
    let dek = DataKey::generate();
    let ciphertext = dek_seal(&dek, new_version, plaintext.0.as_bytes())?;
    let wrapped = wrap_dek(runtime, &dek)?;
    let metadata_json = non_empty_json(&req.metadata_json);

    // The version pre-check above is a fast-path TOCTOU guard; the AUTHORITATIVE
    // compare-and-swap is the unique `(tenant_id, secret_path, version)` index.
    // Insert with `ConflictStrategy::Error` so a concurrent writer that already
    // committed `new_version` collides at the database, and map that typed
    // `AlreadyExists` to the `ABORTED` the proto promises (retryable) rather than
    // leaking a raw Postgres `23505`.
    // Built before the write so a Postgres target commits both together.
    let event_extra = serde_json::json!({
        "tenant_id": tenant_id,
        "secret_path": secret_path,
        "version": new_version,
    });
    let event_op = svc.emit_transaction_op(
        &context,
        TOPIC_SECRET_PUT,
        &secret_path,
        "put",
        &secret_path,
        event_extra.clone(),
    );
    let had_event = event_op.is_some();
    let co_committed = match runtime
        .native_entity_write_co_commit_for_service(
            "vault",
            &context,
            VAULT_SECRET_MSG,
            secret_record(
                &Uuid::new_v4().to_string(),
                &tenant_id,
                &secret_path,
                new_version,
                &ciphertext,
                &wrapped,
                STATE_ACTIVE,
                &metadata_json,
            ),
            ConflictStrategy::Error,
            event_op,
        )
        .await
    {
        Ok(co_committed) => co_committed,
        Err(status) => {
            if is_duplicate_conflict(&status) {
                return Err(vault_secret_cas_conflict_status(new_version));
            }
            return Err(status);
        }
    };
    if had_event && !co_committed {
        // Target is not Postgres, so the outbox row cannot join the write's
        // transaction. Keep the best-effort emit for that backend.
        svc.emit(
            &context,
            TOPIC_SECRET_PUT,
            &secret_path,
            "put",
            &secret_path,
            event_extra,
        )
        .await;
    }

    Ok(Response::new(vault_pb::PutSecretResponse {
        secret_path,
        version: new_version as i32,
        message: "secret stored".to_string(),
        error: None,
    }))
}

pub(crate) async fn get_secret(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::GetSecretRequest>,
) -> Result<Response<vault_pb::GetSecretResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let secret_path = req.secret_path.trim().to_string();
    svc.authorize_name(VaultRight::ReadSecret, &secret_path)
        .await?;
    if secret_path.is_empty() {
        return Err(vault_required_secret_path());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "get_secret")?;

    let versions = svc
        .read_secret_versions(runtime, &context, &tenant_id, &secret_path)
        .await?;
    // A soft-DELETED (or DESTROYED) version is not a readable value, whether or
    // not the caller names an explicit version — `version = 0` and `version = N`
    // both require ACTIVE (see `select_readable_secret`).
    let secret = select_readable_secret(&versions, i64::from(req.version)).ok_or_else(|| {
        vault_schema_not_found_status("get_secret", "vault_secret_not_found", "secret not found")
    })?;

    let dek = unwrap_dek(runtime, &secret.data_key_wrapped)?;
    let bytes = dek_open(&dek, transit_payload(&secret.ciphertext)?)?;
    let plaintext = PlaintextSecret(String::from_utf8(bytes).map_err(|_| {
        vault_internal_status(
            "get_secret_decode_plaintext",
            "vault secret is not valid UTF-8",
        )
    })?);

    // Sensitive READ — audit it (no plaintext in the payload).
    svc.emit(
        &context,
        TOPIC_SECRET_ACCESSED,
        &secret_path,
        "read",
        &secret_path,
        serde_json::json!({
            "tenant_id": tenant_id,
            "secret_path": secret_path,
            "version": secret.version,
        }),
    )
    .await;

    Ok(Response::new(vault_pb::GetSecretResponse {
        secret_path,
        version: secret.version as i32,
        secret_value: plaintext.0,
        metadata_json: secret.metadata_json.clone(),
        message: "ok".to_string(),
        error: None,
    }))
}

/// One keyset (seek) page: latest version and state per path, ordered by path, so the
/// last row's path is the next cursor.
async fn secret_page(
    pool: &sqlx::PgPool,
    tenant_id: &str,
    prefix: &str,
    after: &str,
    limit: usize,
) -> Result<Vec<vault_pb::SecretSummary>, Status> {
    let sql = secret_list_page_sql(!prefix.is_empty(), !after.is_empty());
    let mut query = sqlx::query(&sql).bind(tenant_id);
    if !prefix.is_empty() {
        query = query.bind(like_prefix_pattern(prefix));
    }
    if !after.is_empty() {
        query = query.bind(after);
    }
    let rows = query
        .bind(limit as i64)
        .fetch_all(pool)
        .await
        .map_err(|err| vault_internal_status("list_secrets_page", err.to_string()))?;
    let decode = |err: sqlx::Error| vault_internal_status("list_secrets_decode", err.to_string());
    rows.iter()
        .map(|row| {
            Ok(vault_pb::SecretSummary {
                secret_path: row.try_get("secret_path").map_err(decode)?,
                latest_version: row.try_get("latest_version").map_err(decode)?,
                state: row.try_get("state").map_err(decode)?,
            })
        })
        .collect()
}

pub(crate) async fn list_secrets(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::ListSecretsRequest>,
) -> Result<Response<vault_pb::ListSecretsResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, pool) = svc.resolve_project_store(context, true, "list_secrets")?;

    let prefix = req.path_prefix.trim();
    let cursor = req.page_token.trim();
    // Page size: the request `page_size` (default 50) clamped to the per-list cap.
    let page_size = if req.page_size > 0 {
        (req.page_size as usize).min(MAX_LIST_SECRETS as usize)
    } else {
        50usize.min(MAX_LIST_SECRETS as usize)
    };

    let rules = svc.name_rules(VaultRight::ListSecret);
    let (secrets, total_count, next_page_token) = if rules.is_limited() {
        // Neither the page nor the total may tell that other names exist, so both come
        // from the names the caller may list.
        let mut allowed = Vec::new();
        let mut after = String::new();
        loop {
            let batch =
                secret_page(&pool, &tenant_id, prefix, &after, MAX_LIST_SECRETS as usize).await?;
            let full = batch.len() == MAX_LIST_SECRETS as usize;
            if let Some(last) = batch.last() {
                after.clone_from(&last.secret_path);
            }
            for secret in batch {
                if rules.allows(&secret.secret_path).await {
                    allowed.push(secret);
                }
            }
            if !full {
                break;
            }
        }
        // The database orders by its collation; the cursor below compares bytes.
        allowed.sort_by(|a: &vault_pb::SecretSummary, b| a.secret_path.cmp(&b.secret_path));
        let total = allowed.len() as i32;
        let mut rest = allowed
            .into_iter()
            .filter(|secret| cursor.is_empty() || secret.secret_path.as_str() > cursor);
        let page: Vec<_> = rest.by_ref().take(page_size).collect();
        let next = match (page.last(), rest.next()) {
            (Some(last), Some(_)) => last.secret_path.clone(),
            _ => String::new(),
        };
        (page, total, next)
    } else {
        // Correct DISTINCT-path total (no in-memory truncation at the version-scan
        // cap): computed in the store over ALL matching versions.
        let count_sql = secret_count_distinct_paths_sql(!prefix.is_empty());
        let mut count_query =
            sqlx::query_scalar::<sqlx::Postgres, i64>(&count_sql).bind(&tenant_id);
        if !prefix.is_empty() {
            count_query = count_query.bind(like_prefix_pattern(prefix));
        }
        let total = count_query
            .fetch_one(&pool)
            .await
            .map_err(|err| vault_internal_status("list_secrets_count", err.to_string()))?
            as i32;
        let page = secret_page(&pool, &tenant_id, prefix, cursor, page_size).await?;
        // A full page means there may be more; the cursor is the last path returned.
        let next = match page.last() {
            Some(last) if page.len() == page_size => last.secret_path.clone(),
            _ => String::new(),
        };
        (page, total, next)
    };
    let returned_count = secrets.len() as i64;

    // Fulfil the declared `udb.vault.secret.listed.v1` event contract (was
    // declared in the proto but never emitted). Metadata only — counts and the
    // requested prefix; NEVER any secret path value or secret material.
    svc.emit(
        &context,
        TOPIC_SECRET_LISTED,
        &tenant_id,
        "list",
        prefix,
        serde_json::json!({
            "tenant_id": tenant_id,
            "path_prefix": prefix,
            "returned_count": returned_count,
            "total_count": total_count,
        }),
    )
    .await;

    Ok(Response::new(vault_pb::ListSecretsResponse {
        secrets,
        total_count,
        error: None,
        next_page_token,
    }))
}

pub(crate) async fn delete_secret(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::DeleteSecretRequest>,
) -> Result<Response<vault_pb::DeleteSecretResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let secret_path = req.secret_path.trim().to_string();
    svc.authorize_name(VaultRight::DeleteSecret, &secret_path)
        .await?;
    if secret_path.is_empty() {
        return Err(vault_required_secret_path());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "delete_secret")?;

    let versions = svc
        .read_secret_versions(runtime, &context, &tenant_id, &secret_path)
        .await?;
    let Some(latest) = versions
        .iter()
        .max_by_key(|s| s.version)
        .filter(|s| s.state == STATE_ACTIVE)
    else {
        // Idempotent: the secret is deleted already, or never was.
        return Ok(Response::new(vault_pb::DeleteSecretResponse {
            message: "secret not found".to_string(),
            error: None,
        }));
    };
    // Soft delete: keep the ciphertext, flip the state on the same row.
    // Built before the write so a Postgres target commits both together.
    let event_extra = serde_json::json!({
        "tenant_id": tenant_id,
        "secret_path": secret_path,
        "version": latest.version,
    });
    let event_op = svc.emit_transaction_op(
        &context,
        TOPIC_SECRET_DELETED,
        &secret_path,
        "delete",
        &secret_path,
        event_extra.clone(),
    );
    let had_event = event_op.is_some();
    let co_committed = runtime
        .native_entity_write_co_commit_for_service(
            "vault",
            &context,
            VAULT_SECRET_MSG,
            secret_record(
                &latest.secret_id,
                &tenant_id,
                &secret_path,
                latest.version,
                &latest.ciphertext,
                &latest.data_key_wrapped,
                STATE_DELETED,
                &latest.metadata_json,
            ),
            secret_conflict(),
            event_op,
        )
        .await?;
    if had_event && !co_committed {
        // Target is not Postgres, so the outbox row cannot join the
        // write's transaction. Keep the best-effort emit for that backend.
        svc.emit(
            &context,
            TOPIC_SECRET_DELETED,
            &secret_path,
            "delete",
            &secret_path,
            event_extra,
        )
        .await;
    }

    Ok(Response::new(vault_pb::DeleteSecretResponse {
        message: "secret soft-deleted".to_string(),
        error: None,
    }))
}

pub(crate) async fn undelete_secret(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::UndeleteSecretRequest>,
) -> Result<Response<vault_pb::UndeleteSecretResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let secret_path = req.secret_path.trim().to_string();
    svc.authorize_name(VaultRight::DeleteSecret, &secret_path)
        .await?;
    if secret_path.is_empty() {
        return Err(vault_required_secret_path());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "undelete_secret")?;

    let versions = svc
        .read_secret_versions(runtime, &context, &tenant_id, &secret_path)
        .await?;
    // Restore the latest SOFT-deleted version. A crypto-shredded (DESTROYED)
    // version is never eligible — its key material is gone, so recovery is
    // impossible; fail closed rather than "restore" an unopenable row.
    let Some(deleted) = versions
        .iter()
        .filter(|s| s.state == STATE_DELETED)
        .max_by_key(|s| s.version)
    else {
        return Err(vault_schema_not_found_status(
            "undelete_secret",
            "vault_secret_not_found",
            "no soft-deleted secret version to restore (a destroyed secret cannot be recovered)",
        ));
    };
    // The soft delete kept the ciphertext + wrapped DEK, so flip the same row back
    // to ACTIVE for an exact recovery.
    // Built before the write so a Postgres target commits both together.
    let event_extra = serde_json::json!({
        "tenant_id": tenant_id,
        "secret_path": secret_path,
        "version": deleted.version,
    });
    let event_op = svc.emit_transaction_op(
        &context,
        TOPIC_SECRET_RESTORED,
        &secret_path,
        "undelete",
        &secret_path,
        event_extra.clone(),
    );
    let had_event = event_op.is_some();
    let co_committed = runtime
        .native_entity_write_co_commit_for_service(
            "vault",
            &context,
            VAULT_SECRET_MSG,
            secret_record(
                &deleted.secret_id,
                &tenant_id,
                &secret_path,
                deleted.version,
                &deleted.ciphertext,
                &deleted.data_key_wrapped,
                STATE_ACTIVE,
                &deleted.metadata_json,
            ),
            secret_conflict(),
            event_op,
        )
        .await?;
    if had_event && !co_committed {
        // Target is not Postgres, so the outbox row cannot join the
        // write's transaction. Keep the best-effort emit for that backend.
        svc.emit(
            &context,
            TOPIC_SECRET_RESTORED,
            &secret_path,
            "undelete",
            &secret_path,
            event_extra,
        )
        .await;
    }

    Ok(Response::new(vault_pb::UndeleteSecretResponse {
        secret_path,
        version: deleted.version as i32,
        message: "secret restored".to_string(),
        error: None,
    }))
}

pub(crate) async fn destroy_secret(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::DestroySecretRequest>,
) -> Result<Response<vault_pb::DestroySecretResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    // Irreversible: empty confirmation fails closed (DESTRUCTIVE).
    if req.confirmation_token.trim().is_empty() {
        return Err(vault_confirmation_token_required_status());
    }
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let secret_path = req.secret_path.trim().to_string();
    svc.authorize_name(VaultRight::DeleteSecret, &secret_path)
        .await?;
    if secret_path.is_empty() {
        return Err(vault_required_secret_path());
    }
    // Bind the confirmation to the path itself (Vault's own UX): an irreversible
    // crypto-shred must name the exact secret_path it destroys — a merely
    // non-empty token is not enough authorization.
    if req.confirmation_token.trim() != secret_path {
        return Err(vault_confirmation_token_mismatch_status());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    // The whole service requires the native runtime/store; gate on it here so a
    // misconfigured deployment fails closed with the runtime capability detail
    // (rather than a bare "no pool") before touching the store.
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, pool) = svc.resolve_project_store(context, true, "destroy_secret")?;

    // ATOMIC multi-version crypto-shred: clear the ciphertext + wrapped DEK and
    // flip every non-DESTROYED version to DESTROYED in ONE statement, inside a
    // transaction. The former per-version loop could fail mid-way, leaving a
    // partial shred and an undercounted result; `rows_affected` is now the exact
    // destroyed count.
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| vault_internal_status("destroy_begin_tx", err.to_string()))?;
    let shred = sqlx::query(&secret_shred_all_sql())
        .bind(&tenant_id)
        .bind(&secret_path)
        .execute(&mut *tx)
        .await
        .map_err(|err| vault_internal_status("destroy_shred_versions", err.to_string()))?;
    let destroyed = shred.rows_affected() as u32;
    enqueue_vault_event_in_tx(
        &mut *tx,
        svc.outbox_relation.as_deref(),
        TOPIC_SECRET_DESTROYED,
        &secret_path,
        &context.tenant_id,
        &context.project_id,
        "destroy",
        &secret_path,
        serde_json::json!({
            "tenant_id": &tenant_id,
            "secret_path": &secret_path,
            "destroyed_versions": destroyed,
        }),
    )
    .await
    .map_err(|err| vault_internal_status("destroy_enqueue_event", err))?;
    tx.commit()
        .await
        .map_err(|err| vault_internal_status("destroy_commit_tx", err.to_string()))?;

    Ok(Response::new(vault_pb::DestroySecretResponse {
        destroyed_versions: destroyed,
        message: "secret destroyed".to_string(),
        error: None,
    }))
}

// ── Transit engine ────────────────────────────────────────────────────────

pub(crate) async fn create_transit_key(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::CreateTransitKeyRequest>,
) -> Result<Response<vault_pb::CreateTransitKeyResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::ManageKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Honor the requested algorithm: accept only primitives the crypto stack
    // actually implements; reject anything else instead of silently coercing
    // it to the default. Does not alter primitive selection.
    let algorithm = validate_transit_algorithm(&req.algorithm)?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "create_transit_key")?;

    let existing = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    if !existing.is_empty() {
        return Err(vault_schema_already_exists_status(
            "create_transit_key",
            "vault_transit_key_already_exists",
            "transit key already exists",
        ));
    }

    let dek = DataKey::generate();
    let wrapped = wrap_dek(runtime, &dek)?;
    // Built before the write so a Postgres target commits both together.
    let event_extra =
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "version": 1});
    let event_op = svc.emit_transaction_op(
        &context,
        TOPIC_KEY_CREATED,
        &key_name,
        "create_key",
        &key_name,
        event_extra.clone(),
    );
    let had_event = event_op.is_some();
    let co_committed = runtime
        .native_entity_write_co_commit_for_service(
            "vault",
            &context,
            VAULT_TRANSIT_KEY_MSG,
            transit_key_record(
                &Uuid::new_v4().to_string(),
                &tenant_id,
                &key_name,
                1,
                &algorithm,
                &wrapped,
                KEY_STATE_ACTIVE,
            ),
            transit_key_conflict(),
            event_op,
        )
        .await?;
    if had_event && !co_committed {
        // Target is not Postgres, so the outbox row cannot join the
        // write's transaction. Keep the best-effort emit for that backend.
        svc.emit(
            &context,
            TOPIC_KEY_CREATED,
            &key_name,
            "create_key",
            &key_name,
            event_extra,
        )
        .await;
    }

    Ok(Response::new(vault_pb::CreateTransitKeyResponse {
        key_name,
        version: 1,
        message: "transit key created".to_string(),
        error: None,
    }))
}

pub(crate) async fn rotate_transit_key(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::RotateTransitKeyRequest>,
) -> Result<Response<vault_pb::RotateTransitKeyResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::ManageKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, pool) = svc.resolve_project_store(context, true, "rotate_transit_key")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    if versions.is_empty() {
        return Err(vault_schema_not_found_status(
            "rotate_transit_key",
            "vault_transit_key_not_found",
            "transit key not found",
        ));
    }
    // Carry the ACTIVE version's purpose/algorithm forward to the new version.
    let algorithm = active_transit(&versions)
        .map(|k| k.algorithm.clone())
        .unwrap_or_else(|| DEFAULT_TRANSIT_ALGORITHM.to_string());

    // Mint the new version's wrapped DEK before opening the transaction (the
    // master-KEK wrap is fallible and must not hold a DB tx open).
    let dek = DataKey::generate();
    let wrapped = wrap_dek(runtime, &dek)?;
    let new_key_id = Uuid::new_v4().to_string();

    // ATOMIC rotation: demote every ACTIVE version to VERIFYING AND insert the new
    // ACTIVE version in ONE transaction, so a concurrent Encrypt/Sign can never
    // observe zero ACTIVE versions between the demote and the insert (the old
    // per-write loop left that window open). The new version number is computed
    // as `MAX(version)+1` inside the tx, so concurrent rotations cannot collide.
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| vault_internal_status("rotate_begin_tx", err.to_string()))?;
    sqlx::query(&transit_demote_active_sql())
        .bind(&tenant_id)
        .bind(&key_name)
        .execute(&mut *tx)
        .await
        .map_err(|err| vault_internal_status("rotate_demote_active", err.to_string()))?;
    let new_version: i32 = sqlx::query_scalar(&transit_insert_rotated_sql())
        .bind(&new_key_id)
        .bind(&tenant_id)
        .bind(&key_name)
        .bind(&algorithm)
        .bind(&wrapped)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| vault_internal_status("rotate_insert_active", err.to_string()))?;
    // The rotation and its audit commit together. A key rotation that became
    // durable while its `key.rotated` event was lost leaves consumers still
    // treating the demoted version as active, with nothing to re-derive from.
    super::events::enqueue_vault_event_in_tx(
        &mut *tx,
        svc.outbox_relation.as_deref(),
        TOPIC_KEY_ROTATED,
        &key_name,
        &context.tenant_id,
        &context.project_id,
        "rotate_key",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "version": new_version}),
    )
    .await
    .map_err(|err| vault_internal_status("rotate_key_event", err))?;
    tx.commit()
        .await
        .map_err(|err| vault_internal_status("rotate_commit_tx", err.to_string()))?;

    Ok(Response::new(vault_pb::RotateTransitKeyResponse {
        key_name,
        version: new_version,
        message: "transit key rotated".to_string(),
        error: None,
    }))
}

pub(crate) async fn encrypt(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::EncryptRequest>,
) -> Result<Response<vault_pb::EncryptResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED) before any
    // admission, DB read, or master-key unwrap.
    admit_transit_op(&tenant_id, "encrypt")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "encrypt")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    let active = active_transit(&versions).ok_or_else(|| {
        vault_schema_not_found_status(
            "encrypt",
            "vault_transit_active_key_not_found",
            "transit key not found or has no active version",
        )
    })?;
    require_encryption_algorithm(&active.algorithm, "encrypt")?;
    let dek = unwrap_dek(runtime, &active.wrapped_key_material)?;
    let plaintext = PlaintextSecret(req.plaintext);
    let ciphertext = dek_seal(&dek, active.version, plaintext.0.as_bytes())?;

    // Audit the crypto operation (no plaintext/ciphertext/key material — only
    // the tenant/key/version metadata).
    svc.emit(
        &context,
        TOPIC_TRANSIT_ENCRYPTED,
        &key_name,
        "encrypt",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "key_version": active.version}),
    )
    .await;

    Ok(Response::new(vault_pb::EncryptResponse {
        ciphertext,
        key_version: active.version as i32,
        message: "ok".to_string(),
        error: None,
    }))
}

pub(crate) async fn decrypt(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::DecryptRequest>,
) -> Result<Response<vault_pb::DecryptResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    let (version, encoded) = parse_transit_envelope(&req.ciphertext).ok_or_else(|| {
        vault_field_violation(
            "ciphertext",
            "must match udb-vault:v<version>:<base64>",
            "not a vault transit ciphertext envelope",
        )
    })?;
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED). Decrypt
    // unwraps the master KEK, so it is charged like the other transit ops.
    admit_transit_op(&tenant_id, "decrypt")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "decrypt")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    // ACTIVE + VERIFYING decrypt during the rotation overlap (signing-key model).
    let key = transit_version(&versions, version, &[KEY_STATE_ACTIVE, KEY_STATE_VERIFYING])
        .ok_or_else(|| {
            vault_schema_not_found_status(
                "decrypt",
                "vault_transit_key_version_not_found",
                "transit key version not found or retired",
            )
        })?;
    require_encryption_algorithm(&key.algorithm, "decrypt")?;
    let dek = unwrap_dek(runtime, &key.wrapped_key_material)?;
    let bytes = dek_open(&dek, encoded)?;
    let plaintext = PlaintextSecret(String::from_utf8(bytes).map_err(|_| {
        vault_internal_status(
            "decrypt_transit_plaintext",
            "decrypted payload is not valid UTF-8",
        )
    })?);

    // Sensitive READ — audit it (no plaintext in the payload).
    svc.emit(
        &context,
        TOPIC_TRANSIT_DECRYPTED,
        &key_name,
        "decrypt",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "key_version": version}),
    )
    .await;

    Ok(Response::new(vault_pb::DecryptResponse {
        plaintext: plaintext.0,
        key_version: version as i32,
        message: "ok".to_string(),
        error: None,
    }))
}

pub(crate) async fn batch_encrypt(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::BatchEncryptRequest>,
) -> Result<Response<vault_pb::BatchEncryptResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Bound the batch before any admission/crypto work: an unbounded plaintexts
    // vector otherwise drives a `Vec::with_capacity` allocation and N seals.
    let batch_cap = max_batch_encrypt_items();
    if req.plaintexts.len() > batch_cap {
        return Err(vault_field_violation(
            "plaintexts",
            "must not exceed the configured batch-encrypt item cap",
            format!(
                "batch_encrypt accepts at most {} plaintexts per request (got {})",
                batch_cap,
                req.plaintexts.len()
            ),
        ));
    }
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED). Charged
    // once per BatchEncrypt request (one admission decision), consistent with the
    // single-op transit RPCs.
    admit_transit_op(&tenant_id, "batch_encrypt")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "batch_encrypt")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    let active = active_transit(&versions).ok_or_else(|| {
        vault_schema_not_found_status(
            "batch_encrypt",
            "vault_transit_active_key_not_found",
            "transit key not found or has no active version",
        )
    })?;
    require_encryption_algorithm(&active.algorithm, "batch_encrypt")?;
    // Unwrap the DEK ONCE and seal every plaintext with it — the batch amortizes
    // the master-key unwrap over N items. Order-preserving.
    let dek = unwrap_dek(runtime, &active.wrapped_key_material)?;
    let mut ciphertexts = Vec::with_capacity(req.plaintexts.len());
    for plaintext in &req.plaintexts {
        let secret = PlaintextSecret(plaintext.clone());
        ciphertexts.push(dek_seal(&dek, active.version, secret.0.as_bytes())?);
    }

    svc.emit(
        &context,
        TOPIC_TRANSIT_ENCRYPTED,
        &key_name,
        "batch_encrypt",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "key_version": active.version, "count": req.plaintexts.len()}),
    )
    .await;

    Ok(Response::new(vault_pb::BatchEncryptResponse {
        ciphertexts,
        key_version: active.version as i32,
        message: "ok".to_string(),
        error: None,
    }))
}

pub(crate) async fn batch_decrypt(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::BatchDecryptRequest>,
) -> Result<Response<vault_pb::BatchDecryptResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Bound the batch before any admission/crypto work: an unbounded ciphertexts
    // vector otherwise drives a `Vec::with_capacity` allocation and N master-key
    // unwrap/open ops. Mirrors the BatchEncrypt cap.
    let batch_cap = max_batch_decrypt_items();
    if req.ciphertexts.len() > batch_cap {
        return Err(vault_field_violation(
            "ciphertexts",
            "must not exceed the configured batch-decrypt item cap",
            format!(
                "batch_decrypt accepts at most {} ciphertexts per request (got {})",
                batch_cap,
                req.ciphertexts.len()
            ),
        ));
    }
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED). Charged
    // once per BatchDecrypt request, consistent with BatchEncrypt and the
    // single-op transit RPCs.
    admit_transit_op(&tenant_id, "batch_decrypt")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "batch_decrypt")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    // Guard key purpose once (every ciphertext shares the named key). An empty
    // key set falls through to the per-item version lookup, which fails closed.
    let algorithm = versions
        .first()
        .map(|key| key.algorithm.clone())
        .unwrap_or_default();
    require_encryption_algorithm(&algorithm, "batch_decrypt")?;

    let mut plaintexts = Vec::with_capacity(req.ciphertexts.len());
    for ciphertext in &req.ciphertexts {
        let (version, encoded) = parse_transit_envelope(ciphertext).ok_or_else(|| {
            vault_field_violation(
                "ciphertexts",
                "each entry must match udb-vault:v<version>:<base64>",
                "batch contains an entry that is not a vault transit ciphertext envelope",
            )
        })?;
        let key = transit_version(&versions, version, &[KEY_STATE_ACTIVE, KEY_STATE_VERIFYING])
            .ok_or_else(|| {
                vault_schema_not_found_status(
                    "batch_decrypt",
                    "vault_transit_key_version_not_found",
                    "transit key version not found or retired",
                )
            })?;
        let dek = unwrap_dek(runtime, &key.wrapped_key_material)?;
        let bytes = dek_open(&dek, encoded)?;
        let text = String::from_utf8(bytes).map_err(|_| {
            vault_internal_status(
                "batch_decrypt_transit_plaintext",
                "a decrypted payload is not valid UTF-8",
            )
        })?;
        plaintexts.push(text);
    }

    svc.emit(
        &context,
        TOPIC_TRANSIT_DECRYPTED,
        &key_name,
        "batch_decrypt",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "count": req.ciphertexts.len()}),
    )
    .await;

    Ok(Response::new(vault_pb::BatchDecryptResponse {
        plaintexts,
        message: "ok".to_string(),
        error: None,
    }))
}

pub(crate) async fn generate_data_key(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::GenerateDataKeyRequest>,
) -> Result<Response<vault_pb::GenerateDataKeyResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED). Minting a
    // data key unwraps the master KEK, so it is charged like the other transit ops.
    admit_transit_op(&tenant_id, "generate_data_key")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "generate_data_key")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    let active = active_transit(&versions).ok_or_else(|| {
        vault_schema_not_found_status(
            "generate_data_key",
            "vault_transit_active_key_not_found",
            "transit key not found or has no active version",
        )
    })?;
    // Envelope encryption: mint a fresh random 256-bit DEK, wrap it under the
    // transit key (same seal path as Encrypt). The plaintext DEK is returned ONCE
    // for the caller's local use and is never persisted broker-side.
    require_encryption_algorithm(&active.algorithm, "generate_data_key")?;
    let transit_dek = unwrap_dek(runtime, &active.wrapped_key_material)?;
    let new_dek = DataKey::generate();
    let ciphertext = dek_seal(&transit_dek, active.version, &new_dek.0)?;
    let plaintext = new_dek.to_b64();

    // Audit the key generation on its OWN topic (no key material — only
    // tenant/key/version); previously conflated under `transit.encrypted`.
    svc.emit(
        &context,
        TOPIC_DATA_KEY_GENERATED,
        &key_name,
        "generate_data_key",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "key_version": active.version}),
    )
    .await;

    Ok(Response::new(vault_pb::GenerateDataKeyResponse {
        plaintext,
        ciphertext,
        key_version: active.version as i32,
        message: "ok".to_string(),
        error: None,
    }))
}

pub(crate) async fn rewrap(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::RewrapRequest>,
) -> Result<Response<vault_pb::RewrapResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    let (version, encoded) = parse_transit_envelope(&req.ciphertext).ok_or_else(|| {
        vault_field_violation(
            "ciphertext",
            "must match udb-vault:v<version>:<base64>",
            "not a vault transit ciphertext envelope",
        )
    })?;
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED). Rewrap
    // unwraps the master KEK twice (old + active), so it is charged like the other
    // transit ops.
    admit_transit_op(&tenant_id, "rewrap")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "rewrap")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    // Open with the version embedded in the envelope (ACTIVE + VERIFYING during a
    // rotation overlap), then re-seal under the CURRENT active version — the
    // post-rotation migration primitive. Operate on raw bytes: a rewrapped payload
    // may be a binary data key, not UTF-8.
    let old_key = transit_version(&versions, version, &[KEY_STATE_ACTIVE, KEY_STATE_VERIFYING])
        .ok_or_else(|| {
            vault_schema_not_found_status(
                "rewrap",
                "vault_transit_key_version_not_found",
                "transit key version not found or retired",
            )
        })?;
    require_encryption_algorithm(&old_key.algorithm, "rewrap")?;
    let old_dek = unwrap_dek(runtime, &old_key.wrapped_key_material)?;
    let raw = dek_open(&old_dek, encoded)?;

    let active = active_transit(&versions).ok_or_else(|| {
        vault_schema_not_found_status(
            "rewrap",
            "vault_transit_active_key_not_found",
            "transit key not found or has no active version",
        )
    })?;
    let active_dek = unwrap_dek(runtime, &active.wrapped_key_material)?;
    let ciphertext = dek_seal(&active_dek, active.version, &raw)?;

    // Audit the rewrap on its OWN topic (no key material — only tenant/key/old+new
    // version); previously conflated under `transit.encrypted`.
    svc.emit(
        &context,
        TOPIC_TRANSIT_REWRAPPED,
        &key_name,
        "rewrap",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "from_version": version, "key_version": active.version}),
    )
    .await;

    Ok(Response::new(vault_pb::RewrapResponse {
        ciphertext,
        key_version: active.version as i32,
        message: "ok".to_string(),
        error: None,
    }))
}

pub(crate) async fn get_transit_public_key(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::GetTransitPublicKeyRequest>,
) -> Result<Response<vault_pb::GetTransitPublicKeyResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::ReadKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "get_transit_public_key")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    if versions.is_empty() {
        return Err(vault_schema_not_found_status(
            "get_transit_public_key",
            "vault_transit_key_not_found",
            "transit key not found",
        ));
    }
    let algorithm = versions
        .first()
        .map(|key| key.algorithm.clone())
        .unwrap_or_default();
    // Only an Ed25519 signing key has a public half to export.
    require_signing_algorithm(&algorithm, "get_transit_public_key")?;

    // One public key per usable version (ACTIVE + the rotation-overlap VERIFYING),
    // so a verifier can check a signature produced under any live version. The
    // private seed never leaves the broker.
    let mut public_keys = Vec::new();
    for key in versions
        .iter()
        .filter(|key| key.state == KEY_STATE_ACTIVE || key.state == KEY_STATE_VERIFYING)
    {
        let dek = unwrap_dek(runtime, &key.wrapped_key_material)?;
        public_keys.push(vault_pb::TransitPublicKey {
            version: key.version as i32,
            public_key: ed25519_public_key_b64(&dek.0),
            state: key.state.clone(),
        });
    }

    Ok(Response::new(vault_pb::GetTransitPublicKeyResponse {
        key_name,
        algorithm,
        public_keys,
        message: "ok".to_string(),
        error: None,
    }))
}

/// Version numbers, states and creation times of one transit key. It never
/// unwraps: `wrapped_key_material` is not touched.
pub(crate) async fn get_transit_key(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::GetTransitKeyRequest>,
) -> Result<Response<vault_pb::GetTransitKeyResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = match req.tenant_id.trim() {
        "" => metadata_tenant_id(&metadata).unwrap_or_default(),
        tenant_id => tenant_id.to_string(),
    };
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::ReadKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "get_transit_key")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    Ok(Response::new(describe_transit_key(key_name, &versions)))
}

/// The public view of a key's stored versions.
pub(crate) fn describe_transit_key(
    key_name: String,
    versions: &[StoredTransitKey],
) -> vault_pb::GetTransitKeyResponse {
    let mut infos: Vec<vault_pb::TransitKeyVersionInfo> = versions
        .iter()
        .map(|key| vault_pb::TransitKeyVersionInfo {
            version: key.version as i32,
            state: key.state.clone(),
            created_at: key.created_at,
        })
        .collect();
    infos.sort_by_key(|info| std::cmp::Reverse(info.version));
    vault_pb::GetTransitKeyResponse {
        exists: !versions.is_empty(),
        key_name,
        algorithm: versions
            .iter()
            .max_by_key(|key| key.version)
            .map(|key| key.algorithm.clone())
            .unwrap_or_default(),
        active_version: active_transit(versions).map_or(0, |key| key.version as i32),
        versions: infos,
        error: None,
    }
}

pub(crate) async fn sign(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::SignRequest>,
) -> Result<Response<vault_pb::SignResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED).
    admit_transit_op(&tenant_id, "sign")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "sign")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    let active = active_transit(&versions).ok_or_else(|| {
        vault_schema_not_found_status(
            "sign",
            "vault_transit_active_key_not_found",
            "transit key not found or has no active version",
        )
    })?;
    // Key separation: Sign requires an Ed25519 signing key. A symmetric key is
    // refused here rather than cross-purposed onto the signing path.
    require_signing_algorithm(&active.algorithm, "sign")?;
    let dek = unwrap_dek(runtime, &active.wrapped_key_material)?;
    // A real Ed25519 asymmetric signature (the 32-byte material is the seed). The
    // `udb-vsig:` envelope prefix records the primitive so Verify dispatches
    // correctly and requires the same signing-key purpose.
    let signature = format!(
        "{VAULT_ED25519_PREFIX}{}:{}",
        active.version,
        ed25519_sign_b64(&dek.0, req.input.as_bytes())
    );

    // Audit the crypto operation (no input/signature/key material — only the
    // tenant/key/version metadata).
    svc.emit(
        &context,
        TOPIC_TRANSIT_SIGNED,
        &key_name,
        "sign",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "key_version": active.version}),
    )
    .await;

    Ok(Response::new(vault_pb::SignResponse {
        signature,
        key_version: active.version as i32,
        message: "ok".to_string(),
        error: None,
    }))
}

pub(crate) async fn verify(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::VerifyRequest>,
) -> Result<Response<vault_pb::VerifyResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Accept either an Ed25519 signature envelope or the HMAC envelope; the
    // prefix selects the verification primitive below (an old HMAC signature
    // still verifies exactly as before).
    let Some((version, signature_b64, is_ed25519)) = parse_ed25519_envelope(&req.signature)
        .map(|(v, s)| (v, s, true))
        .or_else(|| parse_mac_envelope(&req.signature).map(|(v, s)| (v, s, false)))
    else {
        return Ok(Response::new(vault_pb::VerifyResponse {
            valid: false,
            message: "not a vault signature envelope".to_string(),
            error: None,
        }));
    };
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED). Verify
    // unwraps the master KEK, so it is charged like the other transit ops.
    admit_transit_op(&tenant_id, "verify")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "verify")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    let key = transit_version(&versions, version, &[KEY_STATE_ACTIVE, KEY_STATE_VERIFYING])
        .ok_or_else(|| {
            vault_schema_not_found_status(
                "verify",
                "vault_transit_key_version_not_found",
                "transit key version not found or retired",
            )
        })?;
    // Key separation: the envelope selects the primitive, and the key's stored
    // purpose must match it. An Ed25519 signature must verify under an ed25519
    // signing key; an HMAC envelope must verify under a dedicated hmac-sha256 key.
    // A cross-purpose key is refused rather than silently returning a meaningless
    // boolean.
    if is_ed25519 {
        require_signing_algorithm(&key.algorithm, "verify")?;
    } else {
        require_hmac_algorithm(&key.algorithm, "verify")?;
    }
    let dek = unwrap_dek(runtime, &key.wrapped_key_material)?;
    let valid = if is_ed25519 {
        ed25519_verify_b64(&dek.0, req.input.as_bytes(), signature_b64)
    } else {
        let expected = hmac_sha256(&dek.0, req.input.as_bytes());
        let provided = BASE64_STANDARD.decode(signature_b64).unwrap_or_default();
        constant_time_eq(&expected, &provided)
    };

    // Audit the verification (no input/signature/key material — only the
    // tenant/key/version metadata and the boolean outcome).
    svc.emit(
        &context,
        TOPIC_TRANSIT_VERIFIED,
        &key_name,
        "verify",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "key_version": version, "valid": valid}),
    )
    .await;

    Ok(Response::new(vault_pb::VerifyResponse {
        valid,
        message: if valid { "valid" } else { "invalid" }.to_string(),
        error: None,
    }))
}

pub(crate) async fn hmac(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::HmacRequest>,
) -> Result<Response<vault_pb::HmacResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    svc.check_seal()?;
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let tenant_id = req.tenant_id.trim().to_string();
    let key_name = req.key_name.trim().to_string();
    svc.authorize_name(VaultRight::UseKey, &key_name).await?;
    if key_name.is_empty() {
        return Err(vault_required_key_name());
    }
    // Per-tenant transit-op volume cap (fail-closed RESOURCE_EXHAUSTED).
    admit_transit_op(&tenant_id, "hmac")?;
    let _admit = native_admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Admin,
        &tenant_id,
        None,
    )
    .await?;
    let runtime = svc.require_runtime()?;
    let context = project_scoped_native_service_context(&metadata, &tenant_id);
    let (context, _pool) = svc.resolve_project_store(context, true, "hmac")?;

    let versions = svc
        .read_transit_versions(runtime, &context, &tenant_id, &key_name)
        .await?;
    let active = active_transit(&versions).ok_or_else(|| {
        vault_schema_not_found_status(
            "hmac",
            "vault_transit_active_key_not_found",
            "transit key not found or has no active version",
        )
    })?;
    // Key separation: Hmac requires the dedicated hmac-sha256 key; an encryption
    // key (aes256-gcm-siv) and an Ed25519 signing key are both refused rather than
    // cross-purposed as a MAC key. The three transit purposes are fully isolated.
    require_hmac_algorithm(&active.algorithm, "hmac")?;
    let dek = unwrap_dek(runtime, &active.wrapped_key_material)?;
    let mac = hmac_sha256(&dek.0, req.input.as_bytes());
    let hmac_value = format!(
        "{VAULT_HMAC_PREFIX}{}:{}",
        active.version,
        BASE64_STANDARD.encode(mac)
    );

    // Audit the crypto operation (no input/MAC/key material — only the
    // tenant/key/version metadata).
    svc.emit(
        &context,
        TOPIC_TRANSIT_HMAC,
        &key_name,
        "hmac",
        &key_name,
        serde_json::json!({"tenant_id": tenant_id, "key_name": key_name, "key_version": active.version}),
    )
    .await;

    Ok(Response::new(vault_pb::HmacResponse {
        hmac: hmac_value,
        key_version: active.version as i32,
        message: "ok".to_string(),
        error: None,
    }))
}

// ── Seal engine ─────────────────────────────────────────────────────────

pub(crate) async fn seal_status(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::SealStatusRequest>,
) -> Result<Response<vault_pb::SealStatusResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    // SealStatus REPORTS the seal state — it must answer even when sealed, so
    // it does not call the seal gate. It still enforces the tenant scope.
    validate_request_tenant(&metadata, &req.tenant_id)?;
    let sealed = svc.is_sealed();
    let kek_configured = svc.kek_configured();
    Ok(Response::new(vault_pb::SealStatusResponse {
        sealed,
        kek_configured,
        message: if sealed {
            "vault is sealed: master key unavailable".to_string()
        } else if kek_configured {
            "vault is unsealed (master KEK configured)".to_string()
        } else {
            "vault is unsealed (dev passthrough — no master KEK configured)".to_string()
        },
        without_name_rules: svc.kinds_without_rules(),
        error: None,
    }))
}
