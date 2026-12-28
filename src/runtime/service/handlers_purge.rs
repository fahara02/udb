//! PurgeSubject (D4): erase one data subject inside the caller's tenant and
//! return a signed receipt.
//!
//! The rows go through the normal data-plane delete (`DataBrokerRuntime::delete`),
//! so vector points, graph nodes, search documents, caches and CDC consumers
//! follow exactly as they do for any delete; soft-delete tables then lose their
//! tombstones too, since an erased subject must not survive as a "deleted" row.
//! Tables are found by their `owner_field` columns. The native messaging
//! service's rows (devices, KeyPackages, inbox, group memberships, backups) are
//! erased through the messaging store, and the groups the subject was in get a
//! removal hint. udb's other own entities (users, files) have dedicated erasure
//! RPCs and are listed in `not_covered`.

use super::*;
use crate::proto::{PurgeSubjectRequest, PurgeSubjectResponse, PurgedSubjectTable};

/// Stores this purge does not reach, and how to erase the subject there.
const NOT_COVERED: &[&str] = &[
    "udb user accounts: erase the account with AuthnService.EraseUser (`udb auth user erase`)",
    "stored files: delete them with StorageService.DeleteFile mode HARD (bytes are collected)",
    "event history: CDC journal and Kafka retention expire on their configured schedules",
    "backups: expire on the backup retention schedule",
];

impl DataBrokerService {
    pub(crate) async fn purge_subject_inner(
        &self,
        request: Request<PurgeSubjectRequest>,
    ) -> Result<Response<PurgeSubjectResponse>, Status> {
        let (started, security) = authorized_call!(self, request, "PurgeSubject");
        if let Err(err) = require_admin_scope(&security) {
            return self.record_grpc("PurgeSubject", started, Err(err));
        }
        let req = request.into_inner();
        let result = self.purge_subject_run(&security, req).await;
        self.record_grpc("PurgeSubject", started, result.map(Response::new))
    }

    async fn purge_subject_run(
        &self,
        security: &SecurityContext,
        req: PurgeSubjectRequest,
    ) -> Result<PurgeSubjectResponse, Status> {
        let subject = req.subject_id.trim().to_string();
        if subject.is_empty() {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "subject_id is required",
                [(
                    "subject_id",
                    "the value the subject's rows carry in their owner_field columns",
                )],
            ));
        }
        if req.confirm_subject_id.trim() != subject {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "confirm_subject_id must repeat subject_id: an erasure cannot be undone",
                [("confirm_subject_id", "must equal subject_id")],
            ));
        }
        let tenant = security.tenant_id.trim().to_string();
        if tenant.is_empty() {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "PurgeSubject runs inside one tenant; the caller has none",
                [("tenant_id", "authenticate with a tenant-scoped credential")],
            ));
        }
        let catalog = self.catalog.active_for(&security.project_id);
        let manifest = &catalog.manifest;
        let runtime = self.runtime_snapshot();
        let context = security.request_context_with_decision("");
        let signer =
            crate::runtime::security::ErasureReceiptSigner::configured().map_err(|err| {
                crate::runtime::executor_utils::failed_precondition_fields(
                    err,
                    [(
                        "receipt_jws",
                        "a valid signing key is required before erasure",
                    )],
                )
            })?;

        // Each delete filters on an owner column, and its affected-row count
        // tells the caller whether rows with that value exist, exactly as a
        // Delete filter does. So the same filter export rule applies: an owner
        // column that is PII, encrypted or masked needs `udb:pii:read` (or a
        // verified privileged purpose). Checked for every table BEFORE any row
        // is deleted, so a refusal never leaves a half-done erasure, and on a
        // dry run too, so the dry run predicts the refusal.
        enforce_purge_filter_export_controls(manifest, security, &subject)?;

        let mut tables = Vec::new();
        let mut total = 0i64;
        let mut not_covered: Vec<String> = NOT_COVERED.iter().map(|s| s.to_string()).collect();
        for table in &manifest.tables {
            let owners: Vec<&crate::generation::ManifestColumn> = table
                .columns
                .iter()
                .filter(|column| column.security.owner_field)
                .collect();
            if !owners.is_empty()
                && crate::runtime::postgres_helpers::tenant_column_ref(table).is_none()
            {
                not_covered.push(format!(
                    "{}: no tenant column; the caller's ownership cannot be established",
                    table.message_fqn()
                ));
                continue;
            }
            for owner in owners {
                let mut deleted = 0i64;
                if !req.dry_run {
                    let filter = serde_json::json!({ owner.field_name.clone(): subject.clone() });
                    let response = runtime
                        .delete(
                            manifest,
                            &table.message_fqn(),
                            filter,
                            context.clone(),
                            String::new(),
                            None,
                            crate::runtime::core::setup_data::MutationGuards::default(),
                        )
                        .await?;
                    deleted = response.affected_rows;
                    if table.soft_delete {
                        deleted = hard_delete_tombstones(
                            &runtime, &context, table, owner, &tenant, &subject,
                        )
                        .await?;
                    }
                }
                total += deleted;
                tables.push(PurgedSubjectTable {
                    message_type: table.message_fqn(),
                    column: owner.column_name.clone(),
                    deleted,
                });
            }
        }

        // Native messaging (E2EE): the subject's devices, KeyPackages, inbox
        // rows, group memberships and backups, plus a removal hint to every
        // group the subject was in.
        let messaging = self.build_messaging_service();
        match messaging
            .erase_subject(&context, &subject, req.dry_run)
            .await?
        {
            messaging_service::MessagingErasure::Covered {
                tables: erased,
                hinted_groups,
            } => {
                for table in erased {
                    total += table.deleted;
                    tables.push(PurgedSubjectTable {
                        message_type: table.message_type.to_string(),
                        column: table.column.to_string(),
                        deleted: table.deleted,
                    });
                }
                if hinted_groups > 0 {
                    not_covered.push(format!(
                        "messaging group state: {hinted_groups} group(s) keep the erased devices' leaves \
                         (their credentials name the subject) in the public ratchet tree until a \
                         remaining member commits the removal the hint asked for"
                    ));
                }
            }
            messaging_service::MessagingErasure::NotCovered(reason) => not_covered.push(reason),
        }

        // Revision counters of the erased rows stay, without the key values an
        // earlier version stored beside them.
        if !req.dry_run
            && let Some(pool) = runtime.pg_pool_clone()
        {
            crate::runtime::core::setup_data::clear_revision_row_keys(&pool, &tenant).await?;
        }

        let receipt = serde_json::json!({
            "typ": "udb.erasure-receipt.v1",
            "receipt_id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": tenant,
            "project_id": security.project_id,
            // The subject is identified by a digest: the receipt must not carry
            // the very identifier the erasure removed.
            "subject_sha256": format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(subject.as_bytes())),
            "reason": req.reason,
            "requested_by": security.user_id,
            "dry_run": req.dry_run,
            "tables": tables.iter().map(|t| serde_json::json!({
                "message_type": t.message_type,
                "column": t.column,
                "deleted": t.deleted,
            })).collect::<Vec<_>>(),
            "total_deleted": total,
            "not_covered": not_covered,
            "purged_at": chrono::Utc::now().to_rfc3339(),
        });
        let receipt_jws = signer.sign(&receipt).map_err(|err| {
            crate::runtime::executor_utils::internal_status("PurgeSubject", "sign_receipt", err)
        })?;
        Ok(PurgeSubjectResponse {
            tables,
            not_covered,
            total_deleted: total,
            dry_run: req.dry_run,
            receipt_jws,
            receipt_json: receipt.to_string(),
        })
    }
}

/// Remove soft-deleted rows of the subject that the data-plane delete left as
/// tombstones, inside the tenant's session settings.
async fn hard_delete_tombstones(
    runtime: &crate::runtime::DataBrokerRuntime,
    context: &crate::RequestContext,
    table: &crate::generation::ManifestTable,
    owner: &crate::generation::ManifestColumn,
    tenant: &str,
    subject: &str,
) -> Result<i64, Status> {
    let Some(pool) = runtime.pg_pool_clone() else {
        return Ok(0);
    };
    let Some(tenant_column) = crate::runtime::postgres_helpers::tenant_column_ref(table) else {
        return Ok(0);
    };
    let quote = |ident: &str| format!("\"{}\"", ident.replace('"', "\"\""));
    let relation = format!("{}.{}", quote(&table.schema), quote(&table.table));
    let project_filter = crate::generation::sql::resolve_project_column(table)
        .map(|column| format!(" AND {}::TEXT = $3", quote(column)))
        .unwrap_or_default();
    let mut tx = pool.begin().await.map_err(|err| {
        crate::runtime::executor_utils::internal_status("PurgeSubject", "begin", err.to_string())
    })?;
    crate::runtime::core::set_request_local_settings(&mut tx, context)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::internal_status(
                "PurgeSubject",
                "session",
                err.to_string(),
            )
        })?;
    let mut settings = Vec::new();
    if !context.tenant_id.trim().is_empty() {
        settings.push(crate::runtime::system_scope::TENANT_SETTING);
    }
    if !context.project_id.trim().is_empty() {
        settings.push(crate::runtime::system_scope::PROJECT_SETTING);
    }
    crate::runtime::system_scope::ensure_rows_visible(
        &mut *tx,
        &relation,
        crate::runtime::system_scope::Access::Delete,
        &settings,
    )
    .await
    .map_err(|why| {
        crate::runtime::executor_utils::failed_precondition_fields(
            format!("subject purge refused: {why}"),
            [("row_level_security".to_string(), why.clone())],
        )
    })?;
    let sql = format!(
        "DELETE FROM {relation} WHERE {tenant}::TEXT = $1 AND {owner}::TEXT = $2{project_filter} AND {tombstone} IS NOT NULL",
        tenant = quote(&tenant_column.column_name),
        owner = quote(&owner.column_name),
        tombstone = quote(&table.soft_delete_column),
    );
    let mut query = sqlx::query(&sql).bind(tenant).bind(subject);
    if !project_filter.is_empty() {
        query = query.bind(&context.project_id);
    }
    let result = query.execute(&mut *tx).await.map_err(|err| {
        crate::runtime::executor_utils::internal_status(
            "PurgeSubject",
            "hard_delete_tombstones",
            err.to_string(),
        )
    })?;
    tx.commit().await.map_err(|err| {
        crate::runtime::executor_utils::internal_status("PurgeSubject", "commit", err.to_string())
    })?;
    Ok(result.rows_affected() as i64)
}

/// Apply the Delete filter export rule to every owner-column filter the purge
/// will run: `{<owner field>: <subject>}` per covered table. The tables the
/// loop skips (no tenant column) run no delete and are not checked.
fn enforce_purge_filter_export_controls(
    manifest: &crate::generation::CatalogManifest,
    security: &SecurityContext,
    subject: &str,
) -> Result<(), Status> {
    for table in &manifest.tables {
        if crate::runtime::postgres_helpers::tenant_column_ref(table).is_none() {
            continue;
        }
        for owner in table
            .columns
            .iter()
            .filter(|column| column.security.owner_field)
        {
            let filter = prost_types::Struct {
                fields: std::iter::once((
                    owner.field_name.clone(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::StringValue(subject.to_string())),
                    },
                ))
                .collect(),
            };
            crate::runtime::security::enforce_write_predicate_export_controls(
                manifest,
                security,
                &table.message_fqn(),
                Some(&filter),
                None,
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod purge_filter_export_tests {
    use super::*;

    fn manifest(owner_is_pii: bool) -> crate::generation::CatalogManifest {
        let column = |name: &str| crate::generation::ManifestColumn {
            field_name: name.to_string(),
            column_name: name.to_string(),
            ..crate::generation::ManifestColumn::default()
        };
        let mut owner = column("owner_email");
        owner.security.owner_field = true;
        owner.security.is_pii = owner_is_pii;
        let table = crate::generation::ManifestTable {
            schema: "crm".to_string(),
            table: "contacts".to_string(),
            message_name: "Contact".to_string(),
            columns: vec![column("id"), column("tenant_id"), owner],
            ..crate::generation::ManifestTable::default()
        };
        crate::generation::CatalogManifest {
            tables: vec![table],
            ..crate::generation::CatalogManifest::default()
        }
    }

    fn admin(scopes: &[&str]) -> SecurityContext {
        SecurityContext {
            tenant_id: "tenant-a".to_string(),
            scopes: scopes.iter().map(|scope| scope.to_string()).collect(),
            ..SecurityContext::default()
        }
    }

    // A purge filters on the owner column the same way a Delete does, so a
    // PII owner column needs `udb:pii:read`, like a Delete filter on it.
    #[test]
    fn purge_on_a_pii_owner_column_follows_the_delete_filter_rule() {
        let pii = manifest(true);
        assert!(
            crate::runtime::postgres_helpers::tenant_column_ref(&pii.tables[0]).is_some(),
            "fixture table must be covered by the purge"
        );
        let error = enforce_purge_filter_export_controls(&pii, &admin(&["udb:admin"]), "a@x.test")
            .expect_err("an admin without udb:pii:read must not filter on a PII owner");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);

        enforce_purge_filter_export_controls(
            &pii,
            &admin(&["udb:admin", "udb:pii:read"]),
            "a@x.test",
        )
        .expect("udb:pii:read allows the owner filter");

        enforce_purge_filter_export_controls(&manifest(false), &admin(&["udb:admin"]), "user-1")
            .expect("a plain owner column needs no PII scope");
    }
}
