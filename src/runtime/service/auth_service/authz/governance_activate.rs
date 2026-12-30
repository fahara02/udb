//! Phase K activation / rollback: the ONLY paths that mutate the live
//! authorization snapshot in governed mode. Applying a version replaces the
//! tenant/project-scoped policy / role-binding / relationship rows with the
//! version's frozen document, bumps the durable [`AuthzRevision`], invalidates
//! the local snapshot cache, and emits a durable cluster-invalidation event so
//! every node reloads immediately instead of waiting for the TTL (K2.4).

use super::governance_logic::PolicyDocument;
use super::governance_store::version_state_to_db;
use super::*;
use crate::proto::udb::core::authz::entity::v1 as authz_entity_pb;
use crate::proto::udb::core::authz::services::v1 as authz_pb;

fn activation_required_field(
    field: &'static str,
    description: &'static str,
    message: &'static str,
) -> Status {
    crate::runtime::executor_utils::invalid_argument_fields(message, [(field, description)])
}

fn activation_field_violation(
    field: &'static str,
    description: impl Into<String>,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::invalid_argument_fields(
        message,
        [(field.to_string(), description.into())],
    )
}

fn activation_policy_status(
    operation: &'static str,
    policy_decision_id: &'static str,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::policy_status(operation, policy_decision_id, message)
}

fn activation_internal_status(operation: impl Into<String>, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::internal_status("authz", operation, message)
}

fn policy_version_not_activatable_status(state: authz_entity_pb::PolicyVersionState) -> Status {
    activation_policy_status(
        "policy_version_activate",
        "policy_version_not_activatable",
        format!(
            "only an approved (or previously-active) version may be activated; version is {state:?}"
        ),
    )
}

fn rollback_target_required_status() -> Status {
    activation_policy_status(
        "policy_version_rollback",
        "rollback_target_required",
        "no rollback target: supply target_version_id or activate a second version first",
    )
}

fn policy_version_not_canariable_status(state: authz_entity_pb::PolicyVersionState) -> Status {
    activation_policy_status(
        "policy_canary_activate",
        "policy_version_not_canariable",
        format!(
            "only an approved (or previously-active) version may be canaried; version is {state:?}"
        ),
    )
}

fn canary_not_active_status(state: authz_entity_pb::CanaryState) -> Status {
    activation_policy_status(
        "policy_canary_promote",
        "canary_not_active",
        format!("only an ACTIVE canary can be promoted; canary is {state:?}"),
    )
}

fn canary_not_promote_eligible_status() -> Status {
    activation_policy_status(
        "policy_canary_promote",
        "canary_not_promote_eligible",
        "canary is not promote-eligible yet: its success window has not elapsed",
    )
}

fn validate_unique_document_policy_ids(document: &PolicyDocument) -> Result<(), Status> {
    let mut seen_policy_ids = std::collections::HashSet::new();
    for p in &document.policies {
        if !p.id.trim().is_empty() && !seen_policy_ids.insert(p.id.as_str()) {
            return Err(activation_field_violation(
                "policies.id",
                format!("duplicate policy id {}", p.id),
                format!("duplicate policy id in version document: {}", p.id),
            ));
        }
    }
    Ok(())
}

fn validate_canary_scope(scope: &CanaryScope) -> Result<(), Status> {
    match scope {
        CanaryScope::Nodes(ids) | CanaryScope::Tenants(ids) if ids.is_empty() => {
            Err(activation_field_violation(
                "scope_values",
                "must be non-empty for NODE or TENANT canary scope",
                "canary scope_values must be non-empty for NODE/TENANT scope",
            ))
        }
        CanaryScope::Percent(0) => Err(activation_field_violation(
            "scope_percent",
            "must be in the range 1..=100",
            "canary PERCENT scope must be 1..=100 (0 includes nobody)",
        )),
        _ => Ok(()),
    }
}

impl AuthzServiceImpl {
    pub(super) async fn activate_policy_version_impl(
        &self,
        request: Request<authz_pb::ActivatePolicyVersionRequest>,
    ) -> Result<Response<authz_pb::ActivationResponse>, Status> {
        let now = now_unix() as i64;
        let req = request.into_inner();
        let actor = self
            .authorize_governance(
                req.actor.as_ref(),
                "ActivatePolicyVersion",
                "governance.version.activate",
                &[super::governance::SCOPE_AUTHZ_ADMIN],
                now,
            )
            .await?;
        if req.policy_version_id.trim().is_empty() {
            return Err(activation_required_field(
                "policy_version_id",
                "must be a non-empty policy version id",
                "policy_version_id is required",
            ));
        }
        let version = self.load_version(&req.policy_version_id).await?;
        // A3: bind the caller claim to the VERSION's tenant/project before the
        // replace-all (canary) activation — a tenant-A `authz:admin` must not
        // activate/replace tenant B's live policy set. Cross-tenant admins still
        // pass; no-op in-process.
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &crate::runtime::service::method_security::current_claim_context(),
            &version.tenant_id,
            &version.project_id,
        )?;
        let state =
            authz_entity_pb::PolicyVersionState::try_from(version.state).unwrap_or_default();
        if !matches!(
            state,
            authz_entity_pb::PolicyVersionState::Approved
                | authz_entity_pb::PolicyVersionState::Superseded
                | authz_entity_pb::PolicyVersionState::RolledBack
        ) {
            return Err(policy_version_not_activatable_status(state));
        }
        // Optimistic concurrency over the version's own revision.
        if req.expected_revision != 0 && req.expected_revision != version.revision {
            return Err(crate::runtime::executor_utils::retryable_aborted_status(
                "authz",
                "policy version expected revision",
                0,
                "policy version changed concurrently (expected_revision mismatch)",
            ));
        }
        // Optimistic concurrency over the live authz revision counters.
        let (cur_policy, cur_rel, _) = self
            .current_authz_revision(&version.tenant_id, &version.project_id)
            .await?;
        if req.expected_policy_revision != 0 && req.expected_policy_revision != cur_policy {
            return Err(crate::runtime::executor_utils::retryable_aborted_status(
                "authz",
                "live policy revision",
                0,
                "live authz policy revision changed concurrently",
            ));
        }
        if req.expected_relationship_revision != 0 && req.expected_relationship_revision != cur_rel
        {
            return Err(crate::runtime::executor_utils::retryable_aborted_status(
                "authz",
                "live relationship revision",
                0,
                "live authz relationship revision changed concurrently",
            ));
        }

        let document = self.load_version_document(&req.policy_version_id).await?;
        let (policy_rev, rel_rev) = self
            .apply_document_and_activate(&version, &document, &actor, false)
            .await?;

        self.emit_event(AuthEvent::new(
            topics::POLICY_VERSION_ACTIVATED,
            version.policy_version_id.clone(),
            version.tenant_id.clone(),
            serde_json::json!({
                "policy_version_id": version.policy_version_id,
                "policy_set_id": version.policy_set_id,
                "version_number": version.version_number,
                "activated_by": actor,
                "policy_revision": policy_rev,
            }),
        ))
        .await;
        self.emit_bundle_invalidation(
            &version.tenant_id,
            &version.project_id,
            policy_rev,
            rel_rev,
            "policy version activated",
            &actor,
        )
        .await;

        let activated = self.load_version(&req.policy_version_id).await?;
        Ok(Response::new(authz_pb::ActivationResponse {
            version: Some(activated),
            policy_set: self
                .load_policy_set(&version.policy_set_id)
                .await
                .ok()
                .flatten(),
            policy_revision: policy_rev,
            relationship_revision: rel_rev,
            content_hash: document.content_hash(),
        }))
    }

    pub(super) async fn rollback_policy_version_impl(
        &self,
        request: Request<authz_pb::RollbackPolicyVersionRequest>,
    ) -> Result<Response<authz_pb::ActivationResponse>, Status> {
        let now = now_unix() as i64;
        let req = request.into_inner();
        let actor = self
            .authorize_governance(
                req.actor.as_ref(),
                "RollbackPolicyVersion",
                "governance.version.rollback",
                &[super::governance::SCOPE_AUTHZ_ADMIN],
                now,
            )
            .await?;
        if req.policy_set_id.trim().is_empty() {
            return Err(activation_required_field(
                "policy_set_id",
                "must be a non-empty policy set id",
                "policy_set_id is required",
            ));
        }
        let policy_set = self
            .load_policy_set(&req.policy_set_id)
            .await?
            .ok_or_else(|| {
                authz_not_found_status(
                    "load_policy_set",
                    "policy_set_not_found",
                    "policy set not found",
                )
            })?;
        // Target = explicit target, else the set's recorded rollback_version_id.
        let target_id = if req.target_version_id.trim().is_empty() {
            policy_set.rollback_version_id.clone()
        } else {
            req.target_version_id.clone()
        };
        if target_id.trim().is_empty() {
            return Err(rollback_target_required_status());
        }
        let target = self.load_version(&target_id).await?;
        if target.policy_set_id != policy_set.policy_set_id
            || target.tenant_id != policy_set.tenant_id
            || target.project_id != policy_set.project_id
        {
            return Err(authz_not_found_status(
                "rollback_policy_version",
                "policy_version_not_found",
                "policy version not found in the selected policy set",
            ));
        }
        // A3: bind the caller claim to the TARGET version's tenant/project before
        // rollback replaces the live policy set (cross-tenant admins still pass).
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &crate::runtime::service::method_security::current_claim_context(),
            &target.tenant_id,
            &target.project_id,
        )?;
        let document = self.load_version_document(&target_id).await?;
        // Rollback restores the target document and records the rollback lineage.
        let (policy_rev, rel_rev) = self
            .apply_document_and_activate(&target, &document, &actor, true)
            .await?;

        self.emit_event(AuthEvent::new(
            topics::POLICY_VERSION_ROLLED_BACK,
            target.policy_version_id.clone(),
            target.tenant_id.clone(),
            serde_json::json!({
                "policy_set_id": req.policy_set_id,
                "restored_version_id": target.policy_version_id,
                "rolled_back_by": actor,
                "reason": req.change_reason,
                "policy_revision": policy_rev,
            }),
        ))
        .await;
        self.emit_bundle_invalidation(
            &target.tenant_id,
            &target.project_id,
            policy_rev,
            rel_rev,
            "policy version rolled back",
            &actor,
        )
        .await;

        Ok(Response::new(authz_pb::ActivationResponse {
            version: Some(self.load_version(&target_id).await?),
            policy_set: self
                .load_policy_set(&req.policy_set_id)
                .await
                .ok()
                .flatten(),
            policy_revision: policy_rev,
            relationship_revision: rel_rev,
            content_hash: document.content_hash(),
        }))
    }

    /// Replace the tenant/project-scoped live authz rows with `document`, flip
    /// version/state bookkeeping, bump the durable authz revision, and
    /// invalidate the local snapshot cache. `is_rollback` records the lineage.
    ///
    /// Invariant: a `PolicyVersion` payload is the COMPLETE authz document for
    /// its tenant/project (drafts branch from the full active snapshot via
    /// `branch_from_active`, and the legacy migration carries the whole rule
    /// set). Activation is therefore a transactional replace of every
    /// tenant/project-scoped policy + role-binding + relationship row, not a
    /// merge — so a single governed policy set owns the tenant/project authz
    /// state. Run one policy set per tenant/project under governed mode.
    async fn apply_document_and_activate(
        &self,
        version: &authz_entity_pb::PolicyVersion,
        document: &PolicyDocument,
        actor: &str,
        is_rollback: bool,
    ) -> Result<(i64, i64), Status> {
        if document
            .role_bindings
            .iter()
            .any(|binding| is_reserved_platform_role(&binding.role))
        {
            return Err(reserved_platform_role_status(
                "activate_policy_version",
                "stored governance document contains a provenance-free reserved platform role binding",
            ));
        }
        self.require_pool()?;
        let tenant = version.tenant_id.clone();
        let project = version.project_id.clone();
        super::enforce_authz_body_scope(&tenant, &project)?;
        validate_unique_document_policy_ids(document)?;
        let prior_active = self
            .policy_set_active_version(&version.policy_set_id)
            .await?;
        let eq = |field: &str, value: &str| LogicalFilter::Comparison {
            field: field.to_string(),
            op: ComparisonOp::Eq,
            value: LogicalValue::String(value.to_string()),
        };
        // Preserve the old COALESCE(project_id, '') scope on legacy NULL rows.
        let project_filter = if project.is_empty() {
            LogicalFilter::Or(vec![
                eq("project_id", &project),
                LogicalFilter::IsNull("project_id".to_string()),
            ])
        } else {
            eq("project_id", &project)
        };
        let scope = LogicalFilter::And(vec![eq("tenant_id", &tenant), project_filter]);
        let mut ops = Vec::new();
        // Replacing every row remains load-bearing: a manual policy absent from
        // the governed document must disappear, in the same revision transaction.
        ops.push(NativeEntityTransactionOp::Delete(LogicalDelete {
            message_type: "udb.core.authz.entity.v1.PolicyRule".to_string(),
            filter: scope.clone(),
            return_fields: Vec::new(),
        }));
        for policy in &document.policies {
            let mut attributes = serde_json::Map::new();
            for (key, value) in &policy.conditions {
                attributes.insert(key.clone(), serde_json::Value::String(value.clone()));
            }
            for (key, value) in [
                ("priority", policy.priority.to_string()),
                ("role", policy.role.clone()),
                ("purpose", policy.purpose.clone()),
                ("relationship", policy.relationship.clone()),
                ("required_scopes", scopes_to_db(&policy.required_scopes)),
            ] {
                attributes.insert(key.to_string(), serde_json::Value::String(value));
            }
            let policy_id = if policy.id.trim().is_empty() {
                Uuid::new_v4().to_string()
            } else {
                policy.id.clone()
            };
            let policy_tenant = if policy.tenant.trim().is_empty() {
                &tenant
            } else {
                &policy.tenant
            };
            let policy_project = if policy.project.trim().is_empty() {
                &project
            } else {
                &policy.project
            };
            let record = LogicalRecord::from([
                ("policy_id".to_string(), LogicalValue::String(policy_id)),
                (
                    "subject".to_string(),
                    LogicalValue::String(policy.subject.clone()),
                ),
                (
                    "domain".to_string(),
                    LogicalValue::String(policy_tenant.clone()),
                ),
                (
                    "object".to_string(),
                    LogicalValue::String(policy.resource.clone()),
                ),
                (
                    "action".to_string(),
                    LogicalValue::String(policy.action.clone()),
                ),
                (
                    "effect".to_string(),
                    LogicalValue::String(effect_to_db(policy.effect).to_string()),
                ),
                ("condition".to_string(), LogicalValue::String(String::new())),
                (
                    "description".to_string(),
                    LogicalValue::String(String::new()),
                ),
                ("is_active".to_string(), LogicalValue::Bool(policy.enabled)),
                (
                    "tenant_id".to_string(),
                    LogicalValue::String(policy_tenant.clone()),
                ),
                (
                    "project_id".to_string(),
                    LogicalValue::String(policy_project.clone()),
                ),
                (
                    "attributes_json".to_string(),
                    LogicalValue::Json(serde_json::Value::Object(attributes)),
                ),
            ]);
            ops.push(NativeEntityTransactionOp::Write(LogicalWrite {
                message_type: "udb.core.authz.entity.v1.PolicyRule".to_string(),
                records: vec![record],
                conflict: ConflictStrategy::Error,
                return_fields: Vec::new(),
            }));
        }
        ops.push(NativeEntityTransactionOp::Delete(LogicalDelete {
            message_type: "udb.core.authz.entity.v1.PolicyTuple".to_string(),
            filter: scope,
            return_fields: Vec::new(),
        }));
        for binding in &document.role_bindings {
            let scope_tenant = if binding.tenant.trim().is_empty() {
                &tenant
            } else {
                &binding.tenant
            };
            let scope_project = if binding.project.trim().is_empty() {
                &project
            } else {
                &binding.project
            };
            ops.push(NativeEntityTransactionOp::Write(LogicalWrite {
                message_type: "udb.core.authz.entity.v1.PolicyTuple".to_string(),
                records: vec![super::tuples::policy_tuple_record(
                    "grouping",
                    &binding.subject,
                    scope_tenant,
                    "",
                    &binding.role,
                    "",
                    "{}",
                    scope_tenant,
                    scope_project,
                )],
                conflict: ConflictStrategy::Ignore,
                return_fields: Vec::new(),
            }));
        }
        for tuple in &document.tuples {
            let scope_tenant = if tuple.tenant.trim().is_empty() {
                &tenant
            } else {
                &tuple.tenant
            };
            let scope_project = if tuple.project.trim().is_empty() {
                &project
            } else {
                &tuple.project
            };
            ops.push(NativeEntityTransactionOp::Write(LogicalWrite {
                message_type: "udb.core.authz.entity.v1.PolicyTuple".to_string(),
                records: vec![super::tuples::policy_tuple_record(
                    "relationship",
                    &tuple.subject,
                    scope_tenant,
                    &tuple.object,
                    &tuple.relation,
                    "",
                    "{}",
                    scope_tenant,
                    scope_project,
                )],
                conflict: ConflictStrategy::Ignore,
                return_fields: Vec::new(),
            }));
        }
        if let Some(prior) = &prior_active {
            if prior != &version.policy_version_id {
                ops.push(NativeEntityTransactionOp::Update(LogicalUpdate {
                    message_type: "udb.core.authz.entity.v1.PolicyVersion".to_string(),
                    filter: eq("policy_version_id", prior),
                    assignments: BTreeMap::from([(
                        "state".to_string(),
                        LogicalAssignment::Set {
                            value: LogicalValue::String(
                                version_state_to_db(
                                    authz_entity_pb::PolicyVersionState::Superseded,
                                )
                                .to_string(),
                            ),
                        },
                    )]),
                    return_fields: Vec::new(),
                    require_affected: true,
                }));
            }
        }
        let new_state = if is_rollback {
            authz_entity_pb::PolicyVersionState::RolledBack
        } else {
            authz_entity_pb::PolicyVersionState::Active
        };
        let assignments = BTreeMap::from([
            (
                "state".to_string(),
                LogicalAssignment::Set {
                    value: LogicalValue::String(version_state_to_db(new_state).to_string()),
                },
            ),
            (
                "activated_by".to_string(),
                LogicalAssignment::Set {
                    value: LogicalValue::String(actor.to_string()),
                },
            ),
            ("activated_at".to_string(), LogicalAssignment::ServerNow),
            (
                "revision".to_string(),
                LogicalAssignment::Increment {
                    by: LogicalValue::Int(1),
                },
            ),
            (
                "rollback_of".to_string(),
                LogicalAssignment::Set {
                    value: prior_active
                        .as_ref()
                        .map(|value| LogicalValue::String(value.clone()))
                        .unwrap_or(LogicalValue::Null),
                },
            ),
        ]);
        ops.push(NativeEntityTransactionOp::Update(LogicalUpdate {
            message_type: "udb.core.authz.entity.v1.PolicyVersion".to_string(),
            filter: LogicalFilter::And(vec![
                eq("policy_version_id", &version.policy_version_id),
                LogicalFilter::Comparison {
                    field: "revision".to_string(),
                    op: ComparisonOp::Eq,
                    value: LogicalValue::Int(version.revision),
                },
            ]),
            assignments,
            return_fields: Vec::new(),
            require_affected: true,
        }));
        let expected_pointer = match &prior_active {
            Some(value) => eq("active_version_id", value),
            None => LogicalFilter::IsNull("active_version_id".to_string()),
        };
        ops.push(NativeEntityTransactionOp::Update(LogicalUpdate {
            message_type: "udb.core.authz.entity.v1.PolicySet".to_string(),
            filter: LogicalFilter::And(vec![
                eq("policy_set_id", &version.policy_set_id),
                expected_pointer,
            ]),
            assignments: BTreeMap::from([
                (
                    "active_version_id".to_string(),
                    LogicalAssignment::Set {
                        value: LogicalValue::String(version.policy_version_id.clone()),
                    },
                ),
                (
                    "rollback_version_id".to_string(),
                    LogicalAssignment::Set {
                        value: prior_active
                            .as_ref()
                            .map(|value| LogicalValue::String(value.clone()))
                            .unwrap_or(LogicalValue::Null),
                    },
                ),
            ]),
            return_fields: Vec::new(),
            require_affected: true,
        }));
        let change_type = if is_rollback {
            authz_entity_pb::AuthzChangeType::Rollback
        } else {
            authz_entity_pb::AuthzChangeType::Activation
        };
        let (policy_revision, relationship_revision, _) = self
            .mutate_authz_with_revision(
                &tenant,
                &project,
                change_type,
                &document.content_hash(),
                actor,
                ops,
            )
            .await?;
        Ok((policy_revision, relationship_revision))
    }

    /// The policy set's currently-active version id, if any.
    async fn policy_set_active_version(
        &self,
        policy_set_id: &str,
    ) -> Result<Option<String>, Status> {
        let pool = self.require_pool()?;
        let m = self.policy_sets_model();
        let rel = m.relation.clone();
        let row = sqlx::query(&format!(
            "SELECT COALESCE({active_version_id}::TEXT, '') AS active FROM {rel} WHERE {policy_set_id} = $1::UUID",
            active_version_id = m.q("active_version_id"),
            policy_set_id = m.q("policy_set_id"),
        ))
        .bind(policy_set_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("read_active_version", &err)
        })?;
        Ok(row
            .map(|r| {
                r.try_get::<String, _>("active").map_err(|err| {
                    crate::runtime::executor_utils::sqlx_error_to_status(
                        "decode_active_version",
                        &err,
                    )
                })
            })
            .transpose()?
            .filter(|s| !s.trim().is_empty()))
    }
}

// ── Phase 9: progressive rollout (canary + metric-based auto-rollback) ──────
//
// A canary activates a candidate `PolicyVersion` to a SUBSET of the fleet (node
// ids / tenant ids / a percentage) and is watched by the background evaluator
// (`control_plane::canary::spawn_canary_evaluator`). A metric breach inside the
// bake window auto-rolls back to the policy set's prior version BEFORE the bad
// policy reaches the whole fleet; an inconclusive signal pauses; a healthy bake
// makes the canary promote-eligible (an explicit `PromoteCanary` flips it
// fleet-wide). Every transition is audited.

use crate::runtime::service::auth_service::control_plane::canary as canarylib;
use canarylib::{CanaryExecutor, CanaryMetricSource, CanaryScope};

impl AuthzServiceImpl {
    /// The shared metrics recorder (so the parent can spawn the canary evaluator
    /// against the SAME recorder this service uses, without duplicating it).
    pub(crate) fn canary_metrics(&self) -> Arc<dyn crate::metrics::MetricsRecorder> {
        self.metrics.clone()
    }

    /// Build the production node-state-backed metric source for the canary
    /// evaluator, when a Postgres pool is configured. Returns `None` (→ caller
    /// falls back to [`canarylib::NoSignalSource`], i.e. zero-sample canaries
    /// keep baking and remain explicitly promotable) when there is no pool.
    pub(crate) fn build_canary_metric_source(&self) -> Option<Arc<dyn CanaryMetricSource>> {
        self.pg_pool
            .clone()
            .map(|pool| Arc::new(NackRateMetricSource::new(pool)) as Arc<dyn CanaryMetricSource>)
    }

    /// Spawn the Phase-9 canary evaluator background task. It periodically reads
    /// each ACTIVE canary's success signal and — per `evaluate_canary` —
    /// auto-rolls-back breaching canaries (restoring the prior version BEFORE
    /// fleet-wide promotion), PAUSES low-sample inconclusive ones, and leaves
    /// healthy or zero-sample canaries to bake until an operator promotes.
    /// Detached; runs for the process lifetime.
    /// The parent calls this once in `serve()` against the built `AuthzServiceImpl`.
    pub(crate) fn spawn_canary_evaluator(&self) -> tokio::task::JoinHandle<()> {
        let executor: Arc<dyn CanaryExecutor> = Arc::new(self.clone());
        let recorder = self.canary_metrics();
        let source = self
            .build_canary_metric_source()
            .unwrap_or_else(|| Arc::new(canarylib::NoSignalSource) as Arc<dyn CanaryMetricSource>);
        canarylib::spawn_canary_evaluator(
            executor,
            source,
            recorder,
            canarylib::CANARY_EVAL_INTERVAL,
            Arc::new(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs() as i64)
                    .unwrap_or(0)
            }),
        )
    }

    /// Native model for the `policy_canaries` table (proto is source of truth).
    pub(super) fn policy_canaries_model(&self) -> NativeModel {
        native_model(
            "udb.core.authz.entity.v1.PolicyCanary",
            &[
                "canary_id",
                "policy_set_id",
                "policy_version_id",
                "scope_kind",
                "scope_values",
                "state",
                "success_window_secs",
                "metric_threshold",
                "created_by",
                "tenant_id",
                "project_id",
                "min_samples",
                "rollback_version_id",
                "outcome_reason",
                "revision",
            ],
        )
    }

    // ── ActivateCanary ──────────────────────────────────────────────────────

    pub(super) async fn activate_canary_impl(
        &self,
        request: Request<authz_pb::ActivateCanaryRequest>,
    ) -> Result<Response<authz_pb::CanaryResponse>, Status> {
        let now = now_unix() as i64;
        let req = request.into_inner();
        let actor = self
            .authorize_governance(
                req.actor.as_ref(),
                "ActivateCanary",
                "governance.canary.activate",
                &[super::governance::SCOPE_AUTHZ_ADMIN],
                now,
            )
            .await?;
        if req.policy_version_id.trim().is_empty() {
            return Err(activation_required_field(
                "policy_version_id",
                "must be a non-empty policy version id",
                "policy_version_id is required",
            ));
        }
        let version = self.load_version(&req.policy_version_id).await?;
        // A3: bind the caller claim to the VERSION's tenant/project before the
        // replace-all (canary) activation — a tenant-A `authz:admin` must not
        // activate/replace tenant B's live policy set. Cross-tenant admins still
        // pass; no-op in-process.
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &crate::runtime::service::method_security::current_claim_context(),
            &version.tenant_id,
            &version.project_id,
        )?;
        let state =
            authz_entity_pb::PolicyVersionState::try_from(version.state).unwrap_or_default();
        if !matches!(
            state,
            authz_entity_pb::PolicyVersionState::Approved
                | authz_entity_pb::PolicyVersionState::Superseded
                | authz_entity_pb::PolicyVersionState::RolledBack
        ) {
            return Err(policy_version_not_canariable_status(state));
        }
        if req.expected_revision != 0 && req.expected_revision != version.revision {
            return Err(crate::runtime::executor_utils::retryable_aborted_status(
                "authz",
                "canary policy version expected revision",
                0,
                "policy version changed concurrently (expected_revision mismatch)",
            ));
        }

        // Decode + validate the requested scope (fails closed on an empty/garbage
        // scope so a canary is never silently fleet-wide).
        let scope_kind = authz_entity_pb::CanaryScopeKind::try_from(req.scope_kind)
            .unwrap_or(authz_entity_pb::CanaryScopeKind::Unspecified);
        let scope = CanaryScope::from_row(scope_kind, &req.scope_values);
        validate_canary_scope(&scope)?;

        // The version a breach rolls back to = the policy set's current active
        // version (the prior good state). May be empty for a first-ever activation.
        let rollback_target = self
            .policy_set_active_version(&version.policy_set_id)
            .await?
            .unwrap_or_default();

        let window = if req.success_window_secs > 0 {
            req.success_window_secs
        } else {
            DEFAULT_CANARY_WINDOW_SECS
        };
        let threshold = if req.metric_threshold.is_finite() && req.metric_threshold >= 0.0 {
            req.metric_threshold
        } else {
            DEFAULT_CANARY_THRESHOLD
        };
        let min_samples = req.min_samples.max(1);

        let scope_values_json =
            serde_json::to_string(&scope.values()).unwrap_or_else(|_| "[]".to_string());

        let pool = self.require_pool()?;
        let m = self.policy_canaries_model();
        let canary_id: String = sqlx::query(&format!(
            "INSERT INTO {rel} \
                ({policy_set_id}, {policy_version_id}, {scope_kind}, {scope_values}, {state}, \
                 {success_window_secs}, {metric_threshold}, {created_by}, {tenant_id}, {project_id}, \
                 {min_samples}, {rollback_version_id}, {outcome_reason}) \
             VALUES ($1::UUID, $2::UUID, $3, $4::JSONB, $5, $6, $7, $8, $9, $10, $11, $12::UUID, '') \
             RETURNING {canary_id}::TEXT AS canary_id",
            rel = m.relation,
            policy_set_id = m.q("policy_set_id"),
            policy_version_id = m.q("policy_version_id"),
            scope_kind = m.q("scope_kind"),
            scope_values = m.q("scope_values"),
            state = m.q("state"),
            success_window_secs = m.q("success_window_secs"),
            metric_threshold = m.q("metric_threshold"),
            created_by = m.q("created_by"),
            tenant_id = m.q("tenant_id"),
            project_id = m.q("project_id"),
            min_samples = m.q("min_samples"),
            rollback_version_id = m.q("rollback_version_id"),
            outcome_reason = m.q("outcome_reason"),
            canary_id = m.q("canary_id"),
        ))
        .bind(&version.policy_set_id)
        .bind(&version.policy_version_id)
        .bind(canary_scope_kind_to_db(scope.kind()))
        .bind(scope_values_json)
        .bind(canary_state_to_db(authz_entity_pb::CanaryState::Active))
        .bind(window)
        .bind(threshold)
        .bind(&actor)
        .bind(&version.tenant_id)
        .bind(&version.project_id)
        .bind(min_samples)
        .bind(if rollback_target.is_empty() {
            None
        } else {
            Some(rollback_target.clone())
        })
        .fetch_one(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("create_canary", &err)
        })?
        .try_get("canary_id")
        .map_err(|err| {
            activation_internal_status(
                "create_canary_id_decode",
                format!("create canary returned no id: {err}"),
            )
        })?;

        let canary = self.load_canary(&canary_id).await?;
        self.emit_canary_event(
            topics::POLICY_CANARY_ACTIVATED,
            &canary,
            &actor,
            "canary activated to subset scope",
        )
        .await;

        Ok(Response::new(authz_pb::CanaryResponse {
            canary: Some(canary),
            version: Some(self.load_version(&req.policy_version_id).await?),
            policy_set: self
                .load_policy_set(&version.policy_set_id)
                .await
                .ok()
                .flatten(),
        }))
    }

    // ── PromoteCanary ───────────────────────────────────────────────────────

    pub(super) async fn promote_canary_impl(
        &self,
        request: Request<authz_pb::PromoteCanaryRequest>,
    ) -> Result<Response<authz_pb::CanaryResponse>, Status> {
        let now = now_unix() as i64;
        let req = request.into_inner();
        let actor = self
            .authorize_governance(
                req.actor.as_ref(),
                "PromoteCanary",
                "governance.canary.promote",
                &[super::governance::SCOPE_AUTHZ_ADMIN],
                now,
            )
            .await?;
        if req.canary_id.trim().is_empty() {
            return Err(activation_required_field(
                "canary_id",
                "must be a non-empty policy canary id",
                "canary_id is required",
            ));
        }
        let canary = self.load_canary(&req.canary_id).await?;
        if req.expected_revision != 0 && req.expected_revision != canary.revision {
            return Err(crate::runtime::executor_utils::retryable_aborted_status(
                "authz",
                "canary expected revision",
                0,
                "canary changed concurrently (expected_revision mismatch)",
            ));
        }
        if canary.state != authz_entity_pb::CanaryState::Active as i32 {
            let st = authz_entity_pb::CanaryState::try_from(canary.state).unwrap_or_default();
            return Err(canary_not_active_status(st));
        }
        if !canarylib::promote_eligible(&canary, now) {
            return Err(canary_not_promote_eligible_status());
        }

        // Promote = the real Phase-K fleet-wide activation of the canaried
        // version. Reuse the governance activation path so PolicySet pointers,
        // version state, authz revision, and cluster invalidation all flip.
        let version = self.load_version(&canary.policy_version_id).await?;
        // A3: bind the caller claim to the version's tenant/project before promote
        // runs the fleet-wide activation (cross-tenant admins still pass).
        crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
            &crate::runtime::service::method_security::current_claim_context(),
            &version.tenant_id,
            &version.project_id,
        )?;
        let document = self
            .load_version_document(&canary.policy_version_id)
            .await?;
        let (policy_rev, rel_rev) = self
            .apply_document_and_activate(&version, &document, &actor, false)
            .await?;

        self.set_canary_state(
            &canary,
            authz_entity_pb::CanaryState::Promoted,
            "promoted fleet-wide after healthy bake",
        )
        .await?;
        let promoted = self.load_canary(&canary.canary_id).await?;
        self.emit_canary_event(
            topics::POLICY_CANARY_PROMOTED,
            &promoted,
            &actor,
            "canary promoted fleet-wide",
        )
        .await;
        self.emit_bundle_invalidation(
            &version.tenant_id,
            &version.project_id,
            policy_rev,
            rel_rev,
            "canary promoted fleet-wide",
            &actor,
        )
        .await;

        Ok(Response::new(authz_pb::CanaryResponse {
            canary: Some(promoted),
            version: Some(self.load_version(&canary.policy_version_id).await?),
            policy_set: self
                .load_policy_set(&version.policy_set_id)
                .await
                .ok()
                .flatten(),
        }))
    }

    // ── GetCanaryStatus ─────────────────────────────────────────────────────

    pub(super) async fn get_canary_status_impl(
        &self,
        request: Request<authz_pb::GetCanaryStatusRequest>,
    ) -> Result<Response<authz_pb::GetCanaryStatusResponse>, Status> {
        let now = now_unix() as i64;
        let req = request.into_inner();
        self.authorize_governance(
            req.actor.as_ref(),
            "GetCanaryStatus",
            "governance.canary.read",
            &[
                super::governance::SCOPE_POLICY_READ,
                super::governance::SCOPE_AUTHZ_ADMIN,
            ],
            now,
        )
        .await?;
        if req.canary_id.trim().is_empty() {
            return Err(activation_required_field(
                "canary_id",
                "must be a non-empty policy canary id",
                "canary_id is required",
            ));
        }
        let canary = self.load_canary(&req.canary_id).await?;
        let promote_eligible = canarylib::promote_eligible(&canary, now);
        let window_remaining_secs = canarylib::window_remaining_secs(&canary, now);
        Ok(Response::new(authz_pb::GetCanaryStatusResponse {
            canary: Some(canary),
            promote_eligible,
            window_remaining_secs,
        }))
    }

    // ── durable load / state transition ─────────────────────────────────────

    /// Load one canary row as the proto entity.
    pub(super) async fn load_canary(
        &self,
        canary_id: &str,
    ) -> Result<authz_entity_pb::PolicyCanary, Status> {
        let pool = self.require_pool()?;
        let m = self.policy_canaries_model();
        let rel = m.relation.clone();
        let row = sqlx::query(&format!(
            "SELECT {canary_id}::TEXT AS canary_id, {policy_set_id}::TEXT AS policy_set_id, \
                    {policy_version_id}::TEXT AS policy_version_id, {scope_kind}, \
                    {scope_values}::TEXT AS scope_values, {state}, {success_window_secs}, \
                    {metric_threshold}, COALESCE({created_by}, '') AS created_by, \
                    {tenant_id}::TEXT AS tenant_id, COALESCE({project_id}, '') AS project_id, \
                    {min_samples}, COALESCE({rollback_version_id}::TEXT, '') AS rollback_version_id, \
                    COALESCE({outcome_reason}, '') AS outcome_reason, {revision}, \
                    EXTRACT(EPOCH FROM {started_at})::BIGINT AS started_at_unix \
             FROM {rel} WHERE {canary_id} = $1::UUID",
            canary_id = m.q("canary_id"),
            policy_set_id = m.q("policy_set_id"),
            policy_version_id = m.q("policy_version_id"),
            scope_kind = m.q("scope_kind"),
            scope_values = m.q("scope_values"),
            state = m.q("state"),
            success_window_secs = m.q("success_window_secs"),
            metric_threshold = m.q("metric_threshold"),
            created_by = m.q("created_by"),
            tenant_id = m.q("tenant_id"),
            project_id = m.q("project_id"),
            min_samples = m.q("min_samples"),
            rollback_version_id = m.q("rollback_version_id"),
            outcome_reason = m.q("outcome_reason"),
            revision = m.q("revision"),
            started_at = m.q("started_at"),
            rel = rel,
        ))
        .bind(canary_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("load_canary", &err)
        })?
        .ok_or_else(|| {
            authz_not_found_status(
                "load_canary",
                "policy_canary_not_found",
                "canary not found",
            )
        })?;
        let canary = canary_from_row(&row)?;
        if !super::caller_owns_tenant_record(&canary.tenant_id) {
            return Err(authz_not_found_status(
                "load_canary",
                "policy_canary_not_found",
                "canary not found",
            ));
        }
        Ok(canary)
    }

    /// Every ACTIVE canary (evaluator input).
    pub(super) async fn load_active_canaries(
        &self,
    ) -> Result<Vec<authz_entity_pb::PolicyCanary>, Status> {
        let pool = self.require_pool()?;
        let m = self.policy_canaries_model();
        let rel = m.relation.clone();
        let rows = sqlx::query(&format!(
            "SELECT {canary_id}::TEXT AS canary_id, {policy_set_id}::TEXT AS policy_set_id, \
                    {policy_version_id}::TEXT AS policy_version_id, {scope_kind}, \
                    {scope_values}::TEXT AS scope_values, {state}, {success_window_secs}, \
                    {metric_threshold}, COALESCE({created_by}, '') AS created_by, \
                    {tenant_id}::TEXT AS tenant_id, COALESCE({project_id}, '') AS project_id, \
                    {min_samples}, COALESCE({rollback_version_id}::TEXT, '') AS rollback_version_id, \
                    COALESCE({outcome_reason}, '') AS outcome_reason, {revision}, \
                    EXTRACT(EPOCH FROM {started_at})::BIGINT AS started_at_unix \
             FROM {rel} WHERE {state} = $1 ORDER BY {started_at} ASC",
            canary_id = m.q("canary_id"),
            policy_set_id = m.q("policy_set_id"),
            policy_version_id = m.q("policy_version_id"),
            scope_kind = m.q("scope_kind"),
            scope_values = m.q("scope_values"),
            state = m.q("state"),
            success_window_secs = m.q("success_window_secs"),
            metric_threshold = m.q("metric_threshold"),
            created_by = m.q("created_by"),
            tenant_id = m.q("tenant_id"),
            project_id = m.q("project_id"),
            min_samples = m.q("min_samples"),
            rollback_version_id = m.q("rollback_version_id"),
            outcome_reason = m.q("outcome_reason"),
            revision = m.q("revision"),
            started_at = m.q("started_at"),
            rel = rel,
        ))
        .bind(canary_state_to_db(authz_entity_pb::CanaryState::Active))
        .fetch_all(pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("list_active_canaries", &err)
        })?;
        rows.iter().map(canary_from_row).collect()
    }

    /// Transition a canary to `new_state` (revision-bumped, records the reason).
    /// Only honored while the canary is still ACTIVE so two evaluator cycles (or
    /// an evaluator + a promote) cannot double-transition.
    pub(super) async fn set_canary_state(
        &self,
        canary: &authz_entity_pb::PolicyCanary,
        new_state: authz_entity_pb::CanaryState,
        reason: &str,
    ) -> Result<bool, Status> {
        let runtime = self.runtime.as_ref().ok_or_else(|| {
            authz_capability_status(
                "canary_persistence",
                "runtime_native_entity_dispatch",
                "native authz requires runtime-backed canary persistence",
            )
        })?;
        // P6.10 Wave 1: typed conditional UPDATE (was raw). `state=$4` (ACTIVE) guard
        // keeps the single-transition semantic; revision bumps via Increment.
        let mut assignments = std::collections::BTreeMap::new();
        assignments.insert(
            "state".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::String(canary_state_to_db(new_state).to_string()),
            },
        );
        assignments.insert(
            "outcome_reason".to_string(),
            LogicalAssignment::Set {
                value: LogicalValue::String(reason.to_string()),
            },
        );
        assignments.insert(
            "revision".to_string(),
            LogicalAssignment::Increment {
                by: LogicalValue::Int(1),
            },
        );
        let (affected, _) = runtime
            .native_entity_update_for_service(
                "authz",
                &crate::RequestContext {
                    tenant_id: canary.tenant_id.clone(),
                    project_id: canary.project_id.clone(),
                    ..crate::RequestContext::default()
                },
                LogicalUpdate {
                    message_type: "udb.core.authz.entity.v1.PolicyCanary".to_string(),
                    filter: LogicalFilter::And(vec![
                        LogicalFilter::Comparison {
                            field: "canary_id".to_string(),
                            op: ComparisonOp::Eq,
                            value: LogicalValue::String(canary.canary_id.clone()),
                        },
                        LogicalFilter::Comparison {
                            field: "state".to_string(),
                            op: ComparisonOp::Eq,
                            value: LogicalValue::String(
                                canary_state_to_db(authz_entity_pb::CanaryState::Active)
                                    .to_string(),
                            ),
                        },
                    ]),
                    assignments,
                    return_fields: Vec::new(),
                    require_affected: false,
                },
            )
            .await
            .map_err(|err| {
                crate::runtime::executor_utils::prefix_status("update canary state failed", err)
            })?;
        Ok(affected > 0)
    }

    /// Emit a governance audit event for a canary transition.
    pub(super) async fn emit_canary_event(
        &self,
        topic: &'static str,
        canary: &authz_entity_pb::PolicyCanary,
        actor: &str,
        reason: &str,
    ) {
        let severity = if topic == topics::POLICY_CANARY_ROLLED_BACK {
            "high"
        } else {
            "info"
        };
        self.emit_event(AuthEvent::new(
            topic,
            canary.canary_id.clone(),
            canary.tenant_id.clone(),
            serde_json::json!({
                "canary_id": canary.canary_id,
                "policy_set_id": canary.policy_set_id,
                "policy_version_id": canary.policy_version_id,
                "rollback_version_id": canary.rollback_version_id,
                "state": canary.state,
                "scope_kind": canary.scope_kind,
                "tenant_id": canary.tenant_id,
                "project_id": canary.project_id,
                "actor": actor,
                "reason": reason,
                "severity": severity,
            }),
        ))
        .await;
    }

    /// The auto-rollback executed by the evaluator on a metric breach: flip the
    /// canary to ROLLED_BACK, restore the policy set's prior version through the
    /// real governance rollback path, and emit the high-severity audit +
    /// cluster-invalidation events. Idempotent (no-op once not ACTIVE).
    pub(super) async fn canary_auto_rollback(
        &self,
        canary: &authz_entity_pb::PolicyCanary,
        reason: &str,
    ) -> Result<(), Status> {
        // Claim the transition first so a second evaluator cycle can't double-roll.
        if !self
            .set_canary_state(canary, authz_entity_pb::CanaryState::RolledBack, reason)
            .await?
        {
            return Ok(());
        }
        let actor = "system:canary-evaluator";

        // Restore the prior version. When the policy set had a prior active
        // version we restore it; otherwise the canary never reached fleet-wide
        // (subset only) and there is nothing to restore beyond marking it rolled
        // back — the bad version simply never gets promoted.
        if !canary.rollback_version_id.trim().is_empty() {
            let target = self.load_version(&canary.rollback_version_id).await?;
            let document = self
                .load_version_document(&canary.rollback_version_id)
                .await?;
            let (policy_rev, rel_rev) = self
                .apply_document_and_activate(&target, &document, actor, true)
                .await?;
            self.emit_event(AuthEvent::new(
                topics::POLICY_VERSION_ROLLED_BACK,
                target.policy_version_id.clone(),
                target.tenant_id.clone(),
                serde_json::json!({
                    "policy_set_id": canary.policy_set_id,
                    "restored_version_id": target.policy_version_id,
                    "rolled_back_by": actor,
                    "reason": reason,
                    "policy_revision": policy_rev,
                    "trigger": "canary_auto_rollback",
                }),
            ))
            .await;
            self.emit_bundle_invalidation(
                &target.tenant_id,
                &target.project_id,
                policy_rev,
                rel_rev,
                "canary auto-rollback",
                actor,
            )
            .await;
        }

        let rolled = self.load_canary(&canary.canary_id).await?;
        self.emit_canary_event(topics::POLICY_CANARY_ROLLED_BACK, &rolled, actor, reason)
            .await;
        Ok(())
    }

    /// The pause executed by the evaluator on an inconclusive signal: flip the
    /// canary to PAUSED + audit, only on the first transition out of ACTIVE.
    pub(super) async fn canary_pause(
        &self,
        canary: &authz_entity_pb::PolicyCanary,
        reason: &str,
    ) -> Result<(), Status> {
        if !self
            .set_canary_state(canary, authz_entity_pb::CanaryState::Paused, reason)
            .await?
        {
            return Ok(());
        }
        let paused = self.load_canary(&canary.canary_id).await?;
        self.emit_canary_event(
            topics::POLICY_CANARY_PAUSED,
            &paused,
            "system:canary-evaluator",
            reason,
        )
        .await;
        Ok(())
    }
}

/// Service-default bake window / breach threshold (used when the request leaves
/// them zero). Named constants — no magic numbers at the call site.
const DEFAULT_CANARY_WINDOW_SECS: i64 = 300;
const DEFAULT_CANARY_THRESHOLD: f64 = 0.05;

/// `AuthzServiceImpl` is the production [`CanaryExecutor`]: it drives the real
/// governance rollback path and durable transitions. The background evaluator
/// holds it as `Arc<dyn CanaryExecutor>`.
#[async_trait::async_trait]
impl CanaryExecutor for AuthzServiceImpl {
    async fn list_active_canaries(&self) -> Vec<authz_entity_pb::PolicyCanary> {
        match self.load_active_canaries().await {
            Ok(canaries) => canaries,
            Err(err) => {
                tracing::warn!(error = %err, "canary evaluator: list_active_canaries failed");
                Vec::new()
            }
        }
    }

    async fn auto_rollback(&self, canary: &authz_entity_pb::PolicyCanary, reason: &str) {
        if let Err(err) = self.canary_auto_rollback(canary, reason).await {
            tracing::error!(
                canary_id = %canary.canary_id,
                error = %err,
                "canary auto-rollback failed"
            );
        }
    }

    async fn pause(&self, canary: &authz_entity_pb::PolicyCanary, reason: &str) {
        if let Err(err) = self.canary_pause(canary, reason).await {
            tracing::warn!(canary_id = %canary.canary_id, error = %err, "canary pause failed");
        }
    }
}

/// A [`CanaryMetricSource`] backed by the control-plane node-state NACK ledger:
/// the success metric for a canary is the fraction of its in-scope nodes that
/// currently hold a NACK (rejected the pushed policy). A high NACK fraction is a
/// real, conservative breach signal ("nodes are rejecting this policy"). When no
/// in-scope node has reported yet, `samples == 0` → the evaluator PAUSES rather
/// than promoting on no evidence.
#[derive(Clone)]
pub struct NackRateMetricSource {
    pool: PgPool,
}

impl NackRateMetricSource {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait::async_trait]
impl CanaryMetricSource for NackRateMetricSource {
    async fn read(
        &self,
        canary: &authz_entity_pb::PolicyCanary,
        _window_secs: i64,
    ) -> canarylib::CanarySignal {
        let kind = authz_entity_pb::CanaryScopeKind::try_from(canary.scope_kind)
            .unwrap_or(authz_entity_pb::CanaryScopeKind::Unspecified);
        let values: Vec<String> =
            serde_json::from_str(canary.scope_values.trim()).unwrap_or_default();
        let scope = CanaryScope::from_row(kind, &values);

        // Pull the node-state ledger (admin view) and project onto in-scope nodes.
        self.nack_fraction_in_scope(&scope)
            .await
            .unwrap_or(canarylib::CanarySignal {
                value: 0.0,
                samples: 0,
            })
    }
}

impl NackRateMetricSource {
    async fn nack_fraction_in_scope(
        &self,
        scope: &CanaryScope,
    ) -> Result<canarylib::CanarySignal, Status> {
        // The node-state ledger lives under control_plane; read it via its model
        // so we never reach into private store internals.
        let m = native_model(
            "udb.core.control.entity.v1.ControlPlaneNodeState",
            &["node_id", "nack_error_detail"],
        );
        let rel = m.relation.clone();
        let rows = sqlx::query(&format!(
            "SELECT {node_id} AS node_id, \
                    (COALESCE({nack}, '') <> '') AS nacked \
             FROM {rel}",
            node_id = m.q("node_id"),
            nack = m.q("nack_error_detail"),
            rel = rel,
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status("read_node_state_ledger", &err)
        })?;

        let mut samples = 0i64;
        let mut nacked = 0i64;
        let map = |err: sqlx::Error| {
            crate::runtime::executor_utils::sqlx_error_to_status("decode_node_state_ledger", &err)
        };
        for row in &rows {
            let node_id: String = row.try_get("node_id").map_err(map)?;
            // Percent/Node scoping selects nodes; tenant-scoped canaries have no
            // node projection here, so they yield no node samples (→ PAUSE until a
            // metric backend with tenant-addressed signal is wired). The
            // `ControlPlaneNodeState` ledger is node-addressed (no tenant column),
            // so `CanaryScope::tenant_in_scope` cannot be applied against these
            // rows; it is reached only by a future tenant-addressed signal source.
            if matches!(scope, CanaryScope::Tenants(_)) {
                continue;
            }
            if !scope.node_in_scope(&node_id) {
                continue;
            }
            samples += 1;
            if row.try_get::<bool, _>("nacked").map_err(map)? {
                nacked += 1;
            }
        }
        let value = if samples > 0 {
            nacked as f64 / samples as f64
        } else {
            0.0
        };
        Ok(canarylib::CanarySignal { value, samples })
    }
}

// ── row decode / enum mapping ───────────────────────────────────────────────

fn canary_from_row(row: &sqlx::postgres::PgRow) -> Result<authz_entity_pb::PolicyCanary, Status> {
    let map = |err: sqlx::Error| {
        crate::runtime::executor_utils::sqlx_error_to_status("decode_canary_row", &err)
    };
    let started_at_unix: i64 = row.try_get("started_at_unix").map_err(map)?;
    Ok(authz_entity_pb::PolicyCanary {
        canary_id: row.try_get("canary_id").map_err(map)?,
        policy_set_id: row.try_get("policy_set_id").map_err(map)?,
        policy_version_id: row.try_get("policy_version_id").map_err(map)?,
        scope_kind: canary_scope_kind_from_db(
            &row.try_get::<String, _>("scope_kind").map_err(map)?,
        ),
        scope_values: row.try_get("scope_values").map_err(map)?,
        state: canary_state_from_db(&row.try_get::<String, _>("state").map_err(map)?),
        started_at: timestamp_from_unix(started_at_unix.max(0) as u64),
        success_window_secs: row.try_get("success_window_secs").map_err(map)?,
        metric_threshold: row.try_get("metric_threshold").map_err(map)?,
        created_by: row.try_get("created_by").map_err(map)?,
        tenant_id: row.try_get("tenant_id").map_err(map)?,
        project_id: row.try_get("project_id").map_err(map)?,
        min_samples: row.try_get("min_samples").map_err(map)?,
        rollback_version_id: row.try_get("rollback_version_id").map_err(map)?,
        outcome_reason: row.try_get("outcome_reason").map_err(map)?,
        revision: row.try_get("revision").map_err(map)?,
    })
}

fn canary_state_to_db(state: authz_entity_pb::CanaryState) -> &'static str {
    use authz_entity_pb::CanaryState as S;
    match state {
        S::Unspecified => "CANARY_STATE_UNSPECIFIED",
        S::Active => "CANARY_STATE_ACTIVE",
        S::Promoted => "CANARY_STATE_PROMOTED",
        S::RolledBack => "CANARY_STATE_ROLLED_BACK",
        S::Paused => "CANARY_STATE_PAUSED",
    }
}

fn canary_state_from_db(value: &str) -> i32 {
    use authz_entity_pb::CanaryState as S;
    let v = match value {
        "CANARY_STATE_ACTIVE" | "ACTIVE" => S::Active,
        "CANARY_STATE_PROMOTED" | "PROMOTED" => S::Promoted,
        "CANARY_STATE_ROLLED_BACK" | "ROLLED_BACK" => S::RolledBack,
        "CANARY_STATE_PAUSED" | "PAUSED" => S::Paused,
        _ => S::Unspecified,
    };
    v as i32
}

fn canary_scope_kind_to_db(kind: authz_entity_pb::CanaryScopeKind) -> &'static str {
    use authz_entity_pb::CanaryScopeKind as K;
    match kind {
        K::Unspecified => "CANARY_SCOPE_KIND_UNSPECIFIED",
        K::Node => "CANARY_SCOPE_KIND_NODE",
        K::Tenant => "CANARY_SCOPE_KIND_TENANT",
        K::Percent => "CANARY_SCOPE_KIND_PERCENT",
    }
}

fn canary_scope_kind_from_db(value: &str) -> i32 {
    use authz_entity_pb::CanaryScopeKind as K;
    let v = match value {
        "CANARY_SCOPE_KIND_NODE" | "NODE" => K::Node,
        "CANARY_SCOPE_KIND_TENANT" | "TENANT" => K::Tenant,
        "CANARY_SCOPE_KIND_PERCENT" | "PERCENT" => K::Percent,
        _ => K::Unspecified,
    };
    v as i32
}

#[cfg(test)]
mod tests {
    use super::super::governance::SCOPE_AUTHZ_ADMIN;
    use super::*;
    use crate::proto::udb::core::authz::services::v1::authz_service_server::AuthzService;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::authz::{AuthzPolicy, AuthzSnapshot};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;
    use tonic::{Code, Request, Status};

    fn decode_detail(status: &Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail trailer is present");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    fn assert_validation_field(status: &Status, field: &str, description: &str) {
        assert_eq!(status.code(), Code::InvalidArgument);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, field);
        assert_eq!(detail.field_violations[0].description, description);
    }

    fn assert_policy_detail(
        status: &Status,
        operation: &str,
        policy_decision_id: &str,
        message: &str,
    ) {
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    fn assert_internal_detail(status: &Status, operation: &str, message: &str) {
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(status.message(), message);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, "authz");
        assert_eq!(detail.operation, operation);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    fn admin_actor() -> authz_pb::GovernanceActor {
        authz_pb::GovernanceActor {
            subject: "policy-admin".to_string(),
            tenant_id: "tenant-a".to_string(),
            scopes: vec![SCOPE_AUTHZ_ADMIN.to_string()],
            ..Default::default()
        }
    }

    fn svc() -> AuthzServiceImpl {
        AuthzServiceImpl::new(AuthzSnapshot::default())
    }

    #[tokio::test]
    #[ignore = "requires live Postgres"]
    async fn canary_decode_refuses_missing_samples_or_revision_live() {
        let pool = crate::runtime::service::live_tests::support::live_pg_pool().await;
        for (samples, revision, column) in [
            ("NULL::BIGINT", "9::BIGINT", Some("min_samples")),
            ("3::BIGINT", "NULL::BIGINT", Some("revision")),
            ("3::BIGINT", "9::BIGINT", None),
        ] {
            let row = sqlx::query(&format!(
                "SELECT 1::BIGINT AS started_at_unix, ''::TEXT AS canary_id, \
                 ''::TEXT AS policy_set_id, ''::TEXT AS policy_version_id, \
                 'CANARY_SCOPE_KIND_NODE'::TEXT AS scope_kind, '[]'::TEXT AS scope_values, \
                 'CANARY_STATE_ACTIVE'::TEXT AS state, 300::BIGINT AS success_window_secs, \
                 0.1::DOUBLE PRECISION AS metric_threshold, ''::TEXT AS created_by, \
                 ''::TEXT AS tenant_id, ''::TEXT AS project_id, {samples} AS min_samples, \
                 ''::TEXT AS rollback_version_id, ''::TEXT AS outcome_reason, {revision} AS revision"
            ))
            .fetch_one(&pool)
            .await
            .expect("live canary decoder fixture");
            if let Some(column) = column {
                let err = canary_from_row(&row).expect_err("corrupt canary must refuse");
                assert_eq!(err.code(), Code::Internal);
                let detail = decode_detail(&err);
                assert_eq!(
                    detail.reason,
                    crate::runtime::error_reasons::DECODE_FAILED.code
                );
                assert_eq!(detail.column, column);
                assert!(!detail.retryable);
            } else {
                let canary = canary_from_row(&row).expect("valid canary must remain readable");
                assert_eq!(canary.min_samples, 3);
                assert_eq!(canary.revision, 9);
            }
        }
        pool.close().await;
    }

    #[test]
    fn activation_internal_status_carries_typed_detail() {
        let status =
            activation_internal_status("activate_version", "activate version failed: store closed");
        assert_internal_detail(
            &status,
            "activate_version",
            "activate version failed: store closed",
        );
    }

    #[tokio::test]
    async fn activate_policy_version_missing_policy_version_id_carries_field_violation() {
        let err = svc()
            .activate_policy_version(Request::new(authz_pb::ActivatePolicyVersionRequest {
                actor: Some(admin_actor()),
                policy_version_id: " ".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing policy_version_id must fail before version loading");

        assert_eq!(err.message(), "policy_version_id is required");
        assert_validation_field(
            &err,
            "policy_version_id",
            "must be a non-empty policy version id",
        );
    }

    #[tokio::test]
    async fn rollback_policy_version_missing_policy_set_id_carries_field_violation() {
        let err = svc()
            .rollback_policy_version(Request::new(authz_pb::RollbackPolicyVersionRequest {
                actor: Some(admin_actor()),
                policy_set_id: " ".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing policy_set_id must fail before policy-set loading");

        assert_eq!(err.message(), "policy_set_id is required");
        assert_validation_field(&err, "policy_set_id", "must be a non-empty policy set id");
    }

    #[tokio::test]
    async fn activate_canary_missing_policy_version_id_carries_field_violation() {
        let err = svc()
            .activate_canary(Request::new(authz_pb::ActivateCanaryRequest {
                actor: Some(admin_actor()),
                policy_version_id: " ".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing policy_version_id must fail before version loading");

        assert_eq!(err.message(), "policy_version_id is required");
        assert_validation_field(
            &err,
            "policy_version_id",
            "must be a non-empty policy version id",
        );
    }

    #[tokio::test]
    async fn promote_canary_missing_canary_id_carries_field_violation() {
        let err = svc()
            .promote_canary(Request::new(authz_pb::PromoteCanaryRequest {
                actor: Some(admin_actor()),
                canary_id: " ".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("missing canary_id must fail before canary loading");

        assert_eq!(err.message(), "canary_id is required");
        assert_validation_field(&err, "canary_id", "must be a non-empty policy canary id");
    }

    #[tokio::test]
    async fn get_canary_status_missing_canary_id_carries_field_violation() {
        let err = svc()
            .get_canary_status(Request::new(authz_pb::GetCanaryStatusRequest {
                actor: Some(admin_actor()),
                canary_id: " ".to_string(),
            }))
            .await
            .expect_err("missing canary_id must fail before canary loading");

        assert_eq!(err.message(), "canary_id is required");
        assert_validation_field(&err, "canary_id", "must be a non-empty policy canary id");
    }

    #[test]
    fn activation_lifecycle_denials_carry_policy_detail() {
        assert_policy_detail(
            &policy_version_not_activatable_status(authz_entity_pb::PolicyVersionState::Draft),
            "policy_version_activate",
            "policy_version_not_activatable",
            "only an approved (or previously-active) version may be activated; version is Draft",
        );
        assert_policy_detail(
            &rollback_target_required_status(),
            "policy_version_rollback",
            "rollback_target_required",
            "no rollback target: supply target_version_id or activate a second version first",
        );
        assert_policy_detail(
            &policy_version_not_canariable_status(authz_entity_pb::PolicyVersionState::Rejected),
            "policy_canary_activate",
            "policy_version_not_canariable",
            "only an approved (or previously-active) version may be canaried; version is Rejected",
        );
        assert_policy_detail(
            &canary_not_active_status(authz_entity_pb::CanaryState::Paused),
            "policy_canary_promote",
            "canary_not_active",
            "only an ACTIVE canary can be promoted; canary is Paused",
        );
        assert_policy_detail(
            &canary_not_promote_eligible_status(),
            "policy_canary_promote",
            "canary_not_promote_eligible",
            "canary is not promote-eligible yet: its success window has not elapsed",
        );
    }

    #[test]
    fn duplicate_policy_id_validation_carries_field_violation() {
        let document = PolicyDocument {
            policies: vec![
                AuthzPolicy {
                    id: "11111111-1111-1111-1111-111111111111".to_string(),
                    ..Default::default()
                },
                AuthzPolicy {
                    id: "11111111-1111-1111-1111-111111111111".to_string(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let err = validate_unique_document_policy_ids(&document)
            .expect_err("duplicate policy IDs must fail before activation writes");
        assert_eq!(
            err.message(),
            "duplicate policy id in version document: 11111111-1111-1111-1111-111111111111"
        );
        assert_validation_field(
            &err,
            "policies.id",
            "duplicate policy id 11111111-1111-1111-1111-111111111111",
        );
    }

    #[test]
    fn canary_scope_validation_carries_field_violations() {
        let empty_nodes = validate_canary_scope(&CanaryScope::Nodes(Vec::new()))
            .expect_err("empty node canary scope must fail");
        assert_eq!(
            empty_nodes.message(),
            "canary scope_values must be non-empty for NODE/TENANT scope"
        );
        assert_validation_field(
            &empty_nodes,
            "scope_values",
            "must be non-empty for NODE or TENANT canary scope",
        );

        let percent_zero = validate_canary_scope(&CanaryScope::Percent(0))
            .expect_err("zero-percent canary scope must fail");
        assert_eq!(
            percent_zero.message(),
            "canary PERCENT scope must be 1..=100 (0 includes nobody)"
        );
        assert_validation_field(
            &percent_zero,
            "scope_percent",
            "must be in the range 1..=100",
        );
    }
}
