//! What the vault holds, without what is inside: key names, secret versions and
//! issued database logins. No key material, value or password is ever read here.
//!
//! Each page is filled with names the caller may see ([`super::path_rules`]), so a
//! page never tells that other names exist.

use sqlx::Row;
use tonic::{Request, Response, Status};

use super::super::native_helpers::{
    admit_on, metadata_tenant_id, project_scoped_native_service_context, validate_request_scope,
};
use super::VaultServiceImpl;
use super::errors::{vault_field_violation, vault_internal_status, vault_required_secret_path};
use super::lifecycle::list_leases;
use super::path_rules::VaultRight;
use super::store::{like_prefix_pattern, secret_versions_sql, transit_key_page_sql};
use crate::proto::udb::core::vault::services::v1 as vault_pb;
use crate::runtime::channels::OperationChannel;

const MAX_PAGE: usize = 500;

fn page_size(asked: i32) -> usize {
    match usize::try_from(asked) {
        Ok(0) | Err(_) => 50,
        Ok(size) => size.min(MAX_PAGE),
    }
}

fn internal(operation: &'static str) -> impl Fn(sqlx::Error) -> Status + Copy {
    move |err| vault_internal_status(operation, err.to_string())
}

struct Listing {
    tenant_id: String,
    context: crate::RequestContext,
    pool: sqlx::PgPool,
    /// Held until the call ends: it is the tenant's share of running reads.
    _admitted: Option<crate::runtime::channels::ChannelPermit>,
}

/// The checks every listing shares: unsealed, own tenant, fair admission, store.
async fn open(
    svc: &VaultServiceImpl,
    metadata: &tonic::metadata::MetadataMap,
    tenant_id: &str,
    project_id: &str,
    operation: &'static str,
) -> Result<Listing, Status> {
    svc.check_seal()?;
    let tenant_id = match tenant_id.trim() {
        "" => metadata_tenant_id(metadata).unwrap_or_default(),
        tenant_id => tenant_id.to_string(),
    };
    validate_request_scope(metadata, &tenant_id, project_id)?;
    let _admitted = admit_on(
        svc.channels.as_ref(),
        &svc.metrics,
        "vault",
        OperationChannel::Read,
        &tenant_id,
        None,
    )
    .await?;
    let mut context = project_scoped_native_service_context(metadata, &tenant_id);
    if context.project_id.trim().is_empty() {
        context.project_id = project_id.trim().to_string();
    }
    let (context, pool) = svc.resolve_project_store(context, true, operation)?;
    Ok(Listing {
        tenant_id,
        context,
        pool,
        _admitted,
    })
}

pub(crate) async fn list_transit_keys(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::ListTransitKeysRequest>,
) -> Result<Response<vault_pb::ListTransitKeysResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    let store = open(svc, &metadata, &req.tenant_id, "", "list_transit_keys").await?;
    let rules = svc.name_rules(VaultRight::ReadKey);
    let size = page_size(req.page_size);
    let failed = internal("list_transit_keys");
    let sql = transit_key_page_sql();
    let mut after = req.page_token.trim().to_string();
    let mut keys = Vec::new();
    let mut more = false;
    'pages: loop {
        let rows = sqlx::query(&sql)
            .bind(&store.tenant_id)
            .bind(like_prefix_pattern(req.name_prefix.trim()))
            .bind(&after)
            .bind(MAX_PAGE as i64)
            .fetch_all(&store.pool)
            .await
            .map_err(failed)?;
        for row in &rows {
            let key_name: String = row.try_get("key_name").map_err(failed)?;
            after.clone_from(&key_name);
            if !rules.allows(&key_name).await {
                continue;
            }
            if keys.len() == size {
                more = true;
                break 'pages;
            }
            keys.push(vault_pb::TransitKeySummary {
                key_name,
                algorithm: row.try_get("algorithm").map_err(failed)?,
                active_version: row.try_get("active_version").map_err(failed)?,
                latest_version: row.try_get("latest_version").map_err(failed)?,
                version_count: row.try_get("version_count").map_err(failed)?,
            });
        }
        if rows.len() < MAX_PAGE {
            break;
        }
    }
    let next_page_token = keys
        .last()
        .filter(|_| more)
        .map(|key| key.key_name.clone())
        .unwrap_or_default();
    Ok(Response::new(vault_pb::ListTransitKeysResponse {
        keys,
        next_page_token,
        error: None,
    }))
}

pub(crate) async fn list_secret_versions(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::ListSecretVersionsRequest>,
) -> Result<Response<vault_pb::ListSecretVersionsResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    let secret_path = req.secret_path.trim().to_string();
    if secret_path.is_empty() {
        return Err(vault_required_secret_path());
    }
    svc.authorize_name(VaultRight::ListSecret, &secret_path)
        .await?;
    let before: i32 = match req.page_token.trim() {
        "" => 0,
        token => token
            .parse()
            .ok()
            .filter(|version| *version > 0)
            .ok_or_else(|| {
                vault_field_violation(
                    "page_token",
                    "must be the next_page_token of the previous page",
                    "page_token is not one this call returned",
                )
            })?,
    };
    let size = page_size(req.page_size);
    let store = open(svc, &metadata, &req.tenant_id, "", "list_secret_versions").await?;
    let failed = internal("list_secret_versions");
    let rows = sqlx::query(&secret_versions_sql())
        .bind(&store.tenant_id)
        .bind(&secret_path)
        .bind(before)
        .bind(size as i64 + 1)
        .fetch_all(&store.pool)
        .await
        .map_err(failed)?;
    let versions = rows
        .iter()
        .take(size)
        .map(|row| {
            let created_at: Option<chrono::DateTime<chrono::Utc>> =
                row.try_get("created_at").map_err(failed)?;
            Ok(vault_pb::SecretVersionInfo {
                version: row.try_get("version").map_err(failed)?,
                state: row.try_get("state").map_err(failed)?,
                created_at: created_at.map(timestamp),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let next_page_token = versions
        .last()
        .filter(|_| rows.len() > size)
        .map(|oldest: &vault_pb::SecretVersionInfo| oldest.version.to_string())
        .unwrap_or_default();
    Ok(Response::new(vault_pb::ListSecretVersionsResponse {
        secret_path,
        versions,
        error: None,
        next_page_token,
    }))
}

pub(crate) async fn list_database_credentials(
    svc: &VaultServiceImpl,
    request: Request<vault_pb::ListDatabaseCredentialsRequest>,
) -> Result<Response<vault_pb::ListDatabaseCredentialsResponse>, Status> {
    let metadata = request.metadata().clone();
    let req = request.into_inner();
    let store = open(
        svc,
        &metadata,
        &req.tenant_id,
        &req.project_id,
        "list_database_credentials",
    )
    .await?;
    let rules = svc.name_rules(VaultRight::ListDbLogin);
    let size = page_size(req.page_size);
    let mut after = req.page_token.trim().to_string();
    if !after.is_empty() && uuid::Uuid::parse_str(&after).is_err() {
        return Err(vault_field_violation(
            "page_token",
            "must be the next_page_token of the previous page",
            "page_token is not one this call returned",
        ));
    }
    let mut credentials: Vec<vault_pb::DatabaseCredentialSummary> = Vec::new();
    let mut more = false;
    'pages: loop {
        let leases = list_leases(
            &store.pool,
            &store.tenant_id,
            &store.context.project_id,
            req.role_name.trim(),
            req.include_revoked,
            &after,
            MAX_PAGE,
        )
        .await?;
        let full = leases.len() == MAX_PAGE;
        for lease in leases {
            after.clone_from(&lease.lease_id);
            if !rules.allows(&lease.role_name).await {
                continue;
            }
            if credentials.len() == size {
                more = true;
                break 'pages;
            }
            credentials.push(vault_pb::DatabaseCredentialSummary {
                lease_id: lease.lease_id,
                role_name: lease.role_name,
                username: lease.username,
                state: lease.state,
                target_instance: lease.target_instance,
                expires_at: Some(timestamp(lease.expires_at)),
            });
        }
        if !full {
            break;
        }
    }
    let next_page_token = credentials
        .last()
        .filter(|_| more)
        .map(|login| login.lease_id.clone())
        .unwrap_or_default();
    Ok(Response::new(vault_pb::ListDatabaseCredentialsResponse {
        credentials,
        next_page_token,
        error: None,
    }))
}

fn timestamp(at: chrono::DateTime<chrono::Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: at.timestamp(),
        nanos: at.timestamp_subsec_nanos() as i32,
    }
}
