//! Access-decision audit reads.

use super::*;

fn decision_source_from_db(value: &str) -> i32 {
    match value {
        "ROLE_POLICY" | "DECISION_SOURCE_ROLE_POLICY" => {
            authz_entity_pb::DecisionSource::RolePolicy as i32
        }
        "DIRECT_POLICY" | "DECISION_SOURCE_DIRECT_POLICY" => {
            authz_entity_pb::DecisionSource::DirectPolicy as i32
        }
        "NO_MATCH" | "DECISION_SOURCE_NO_MATCH" => authz_entity_pb::DecisionSource::NoMatch as i32,
        _ => authz_entity_pb::DecisionSource::Unspecified as i32,
    }
}

fn redact_audit_text(value: String) -> String {
    let lower = value.to_ascii_lowercase();
    let sensitive = lower.contains("hmac-sha256:")
        || lower.contains("argon2id$")
        || lower.contains("password")
        || lower.contains("session_token")
        || lower.contains("csrf_token")
        || lower.contains("api_key")
        || lower.contains("key_hash")
        || lower.contains("totp_secret")
        || lower.contains("recovery_code")
        || lower.contains("bearer ")
        || lower.starts_with("sess_")
        || (lower.starts_with("udbk_") && lower.contains('.'));
    if sensitive {
        "[REDACTED]".to_string()
    } else {
        value
    }
}

fn audit_select_projection(model: &NativeModel) -> String {
    [
        model.text("decision_audit_id"),
        model.text("user_id"),
        model.text_or_empty("domain"),
        model.text_or_empty("object"),
        model.text_or_empty("action"),
        model.select("effect"),
        model.select("decision_source"),
        model.text_or_empty("matched_rule"),
        model.text_or_empty("reason"),
        model.text_or_empty("ip_address"),
        model.text_or_empty("correlation_id"),
        model.text_or_empty("tenant_id"),
        // Phase L3 task4 expanded compliance columns.
        model.text_or_empty("decision_id"),
        model.text_or_empty("policy_version"),
        model.text_or_empty("relationship_version"),
        model.text_or_empty("purpose"),
        model.text_or_empty("scopes"),
        model.text_or_empty("project_id"),
        model.text_or_empty("actor_kind"),
        model.text_or_empty("resource_type"),
        model.text_or_empty("trace_id"),
        model.text_or_empty("span_id"),
        model.text_or_empty("user_agent_hash"),
        // matched_policy_ids is a TEXT[] — read it as an array below; the JSONB
        // decision_input is rendered to text.
        format!(
            "COALESCE({}, ARRAY[]::TEXT[]) AS matched_policy_ids",
            model.q("matched_policy_ids")
        ),
        model.json_text_as("decision_input", "decision_input"),
        model.text_or_empty("evaluated_by"),
        model.text_or_empty("evaluated_by_service_identity"),
    ]
    .join(", ")
}

/// Map an `access_decision_audits` row to the `AccessDecisionAudit` entity.
fn audit_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<authz_entity_pb::AccessDecisionAudit, Status> {
    let map = |e: sqlx::Error| {
        crate::runtime::executor_utils::sqlx_error_to_status("decode_access_audit", &e)
    };
    Ok(authz_entity_pb::AccessDecisionAudit {
        decision_audit_id: row.try_get("decision_audit_id").map_err(map)?,
        user_id: row.try_get("user_id").map_err(map)?,
        domain: row.try_get("domain").map_err(map)?,
        object: row.try_get("object").map_err(map)?,
        action: row.try_get("action").map_err(map)?,
        effect: effect_from_db(&row.try_get::<String, _>("effect").map_err(map)?),
        decision_source: decision_source_from_db(
            &row.try_get::<String, _>("decision_source").map_err(map)?,
        ),
        matched_rule: redact_audit_text(row.try_get("matched_rule").map_err(map)?),
        reason: redact_audit_text(row.try_get("reason").map_err(map)?),
        ip_address: row.try_get("ip_address").map_err(map)?,
        correlation_id: redact_audit_text(row.try_get("correlation_id").map_err(map)?),
        decided_at: None,
        tenant_id: row.try_get("tenant_id").map_err(map)?,
        // Phase L3 task4 expanded compliance columns. These were written through
        // the redacting decision-input path, so they carry no credential material;
        // text columns still pass through `redact_audit_text` as defense in depth.
        decision_id: row.try_get("decision_id").map_err(map)?,
        policy_version: row.try_get("policy_version").map_err(map)?,
        relationship_version: row.try_get("relationship_version").map_err(map)?,
        purpose: row.try_get("purpose").map_err(map)?,
        scopes: row.try_get("scopes").map_err(map)?,
        matched_policy_ids: row
            .try_get::<Vec<String>, _>("matched_policy_ids")
            .map_err(map)?,
        project_id: row.try_get("project_id").map_err(map)?,
        actor_kind: row.try_get("actor_kind").map_err(map)?,
        resource_type: row.try_get("resource_type").map_err(map)?,
        trace_id: row.try_get("trace_id").map_err(map)?,
        span_id: row.try_get("span_id").map_err(map)?,
        user_agent_hash: row.try_get("user_agent_hash").map_err(map)?,
        decision_input: redact_audit_text(row.try_get("decision_input").map_err(map)?),
        // Set only on delegated CheckAccess rows (empty otherwise).
        evaluated_by: row.try_get("evaluated_by").map_err(map)?,
        evaluated_by_service_identity: row.try_get("evaluated_by_service_identity").map_err(map)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
    use tonic::Code;

    fn decode_detail(status: &Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail trailer is present");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    #[test]
    fn audit_text_redacts_credential_shaped_values() {
        assert_eq!(
            redact_audit_text("hmac-sha256:abc".to_string()),
            "[REDACTED]"
        );
        assert_eq!(redact_audit_text("sess_raw".to_string()), "[REDACTED]");
        assert_eq!(
            redact_audit_text("policy denied".to_string()),
            "policy denied"
        );
    }

    #[test]
    fn audit_context_masks_ip_hashes_ua_and_redacts_input() {
        use std::collections::BTreeMap;
        let mut attrs = BTreeMap::new();
        attrs.insert("ip_address".to_string(), "203.0.113.9".to_string());
        attrs.insert("user_agent".to_string(), "Mozilla/5.0 secret".to_string());
        attrs.insert("correlation_id".to_string(), "corr-7".to_string());
        attrs.insert("trace_id".to_string(), "trace-7".to_string());
        // A credential-shaped attribute MUST be scrubbed from decision_input.
        attrs.insert("api_key".to_string(), "udbk_live.abc".to_string());
        attrs.insert("region".to_string(), "us-east".to_string());

        let ctx = super::super::AuditContext::from_attributes(&attrs, "billing");
        // IP masked to /24, never verbatim.
        assert_eq!(ctx.source_ip, "203.0.113.0/24");
        assert!(!ctx.source_ip.contains(".9"));
        // UA hashed.
        assert!(ctx.user_agent.starts_with("ua_"));
        assert!(!ctx.user_agent.contains("Mozilla"));
        assert_eq!(ctx.correlation_id, "corr-7");
        assert_eq!(ctx.trace_id, "trace-7");
        assert_eq!(ctx.purpose, "billing");
        // decision_input keeps non-sensitive attrs and redacts credentials, and
        // never carries the raw IP / UA / correlation id.
        assert!(ctx.decision_input.contains("us-east"));
        assert!(ctx.decision_input.contains("[REDACTED]"));
        assert!(!ctx.decision_input.contains("udbk_live.abc"));
        assert!(!ctx.decision_input.contains("203.0.113.9"));
    }

    #[tokio::test]
    #[ignore = "requires live Postgres"]
    async fn access_audit_decode_refuses_missing_decision_id_live() {
        let pool = crate::runtime::service::live_tests::support::live_pg_pool().await;
        let row = sqlx::query(
            "SELECT ''::TEXT AS decision_audit_id, ''::TEXT AS user_id, \
             ''::TEXT AS domain, ''::TEXT AS object, ''::TEXT AS action, \
             'ALLOW'::TEXT AS effect, 'NO_MATCH'::TEXT AS decision_source, \
             ''::TEXT AS matched_rule, ''::TEXT AS reason, ''::TEXT AS ip_address, \
             ''::TEXT AS correlation_id, ''::TEXT AS tenant_id, \
             NULL::TEXT AS decision_id, ''::TEXT AS policy_version, \
             ''::TEXT AS relationship_version, ''::TEXT AS purpose, \
             ''::TEXT AS scopes, ARRAY[]::TEXT[] AS matched_policy_ids, \
             ''::TEXT AS project_id, ''::TEXT AS actor_kind, \
             ''::TEXT AS resource_type, ''::TEXT AS trace_id, ''::TEXT AS span_id, \
             ''::TEXT AS user_agent_hash, '{}'::TEXT AS decision_input, \
             ''::TEXT AS evaluated_by, ''::TEXT AS evaluated_by_service_identity",
        )
        .fetch_one(&pool)
        .await
        .expect("live audit decoder fixture");
        let status =
            audit_from_row(&row).expect_err("audit decode must retain the decision id refusal");
        assert_eq!(status.code(), Code::Internal);
        let detail = decode_detail(&status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.operation, "decode_access_audit");
        assert_eq!(
            detail.reason,
            crate::runtime::error_reasons::DECODE_FAILED.code
        );
        assert_eq!(detail.column, "decision_id");
        assert!(!detail.retryable);
        pool.close().await;
    }
}

impl AuthzServiceImpl {
    pub(super) async fn list_access_decision_audits_impl(
        &self,
        request: Request<authz_pb::ListAccessDecisionAuditsRequest>,
    ) -> Result<Response<authz_pb::ListAccessDecisionAuditsResponse>, Status> {
        let req = request.into_inner();
        let pool = self.require_pool()?;
        let audit_model = self.audits_model();
        let rel = audit_model.relation.clone();
        let projection = audit_select_projection(&audit_model);
        let user_filter = if req.user_id.trim().is_empty() {
            None
        } else {
            Some(stable_uuid_from_subject(&req.user_id))
        };
        // Honor the caller's page request with a hard cap so a single call can
        // neither ignore pagination nor pull an unbounded result set.
        const MAX_PAGE_SIZE: i32 = 500;
        let page_size = req
            .page
            .as_ref()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(100)
            .min(MAX_PAGE_SIZE) as i64;
        let page_num = req
            .page
            .as_ref()
            .map(|p| p.page)
            .filter(|&n| n > 0)
            .unwrap_or(1) as i64;
        let offset = (page_num - 1).max(0) * page_size;
        // Every filter is optional, so without this an empty request listed the
        // decisions of every tenant.
        let tenant_scope = super::authz_record_tenant_scope();
        let rows = sqlx::query(&format!(
            "SELECT {projection} \
             FROM {rel} \
             WHERE ($1::UUID IS NULL OR {user_id} = $1) \
               AND ($2 = '' OR {domain_col} = $2) \
               AND ($3 = '' OR {correlation_id} = $3) \
               AND ($6::TEXT IS NULL OR {tenant_id} = $6) \
             ORDER BY {decided_at} DESC \
             LIMIT $4 OFFSET $5",
            user_id = audit_model.q("user_id"),
            domain_col = audit_model.q("domain"),
            correlation_id = audit_model.q("correlation_id"),
            decided_at = audit_model.q("decided_at"),
            tenant_id = audit_model.q("tenant_id"),
        ))
        .bind(user_filter)
        .bind(&req.domain)
        .bind(&req.correlation_id)
        .bind(page_size)
        .bind(offset)
        .bind(&tenant_scope)
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("list_access_audits", &err)
        })?;
        let mut all = Vec::with_capacity(rows.len());
        for row in &rows {
            all.push(audit_from_row(row)?);
        }
        // The SQL already applied LIMIT/OFFSET, so `all` IS this page — do NOT
        // re-paginate in memory (that returned empty for page >= 2). Total comes
        // from a COUNT over the same filters so has_next is correct.
        let total: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {rel} \
             WHERE ($1::UUID IS NULL OR {user_id} = $1) \
               AND ($2 = '' OR {domain_col} = $2) \
               AND ($3 = '' OR {correlation_id} = $3) \
               AND ($4::TEXT IS NULL OR {tenant_id} = $4)",
            user_id = audit_model.q("user_id"),
            domain_col = audit_model.q("domain"),
            correlation_id = audit_model.q("correlation_id"),
            tenant_id = audit_model.q("tenant_id"),
        ))
        .bind(user_filter)
        .bind(&req.domain)
        .bind(&req.correlation_id)
        .bind(&tenant_scope)
        .fetch_one(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("count_access_audits", &err)
        })?;
        Ok(Response::new(authz_pb::ListAccessDecisionAuditsResponse {
            page: Some(page_response(total as usize, req.page.as_ref())),
            audits: all,
        }))
    }
}
