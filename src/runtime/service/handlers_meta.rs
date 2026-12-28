//! service.rs split — meta RPC handlers (Phase G).
use super::*;
use crate::protocol::BackendCapabilityDescriptor;
use crate::runtime::schema_registry::{LookupError, NegotiationOutcome, SchemaRegistry};

// Perf: `GetHealthReport` with `with_probes=true` fans out a serial round-trip to
// every configured backend (~13) plus a per-native-service store self-check — the
// dominant ~143ms cost of the RPC. The two awaited loops are now run concurrently
// (see `get_health_report_inner`), and the fully-assembled response is cached for a
// SHORT TTL keyed by (project_scope, with_probes). The TTL is deliberately tiny so a
// newly-failing required fact (bad signing key, missing PG) can't be masked for more
// than a few seconds — health must stay responsive (directive: no capability lies).
const HEALTH_REPORT_CACHE_TTL_SECS: u64 = 3;

fn catalog_version_incompatible_status(operation: &'static str, reason: String) -> Status {
    crate::runtime::executor_utils::schema_status(
        tonic::Code::FailedPrecondition,
        "catalog",
        operation,
        "catalog_version_incompatible",
        reason,
    )
}

fn message_schema_not_found_status(message_type: &str, project_id: &str) -> Status {
    crate::runtime::executor_utils::schema_status(
        tonic::Code::NotFound,
        "catalog",
        "LookupMessageSchema",
        "message_schema_not_found",
        format!("message schema '{message_type}' not found for project '{project_id}'"),
    )
}

fn exact_catalog_required_status(operation: &'static str) -> Status {
    crate::runtime::executor_utils::schema_status(
        tonic::Code::FailedPrecondition,
        "catalog",
        operation,
        "catalog_project_not_active",
        "message schema discovery requires an exact ACTIVE project catalog",
    )
}

#[allow(clippy::type_complexity)]
fn health_report_cache() -> &'static std::sync::Mutex<
    std::collections::HashMap<(String, bool), (std::time::Instant, HealthReportResponse)>,
> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<
            std::collections::HashMap<(String, bool), (std::time::Instant, HealthReportResponse)>,
        >,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

impl DataBrokerService {
    pub(crate) async fn get_capabilities_inner(
        &self,
        request: Request<CapabilitiesRequest>,
    ) -> Result<Response<CapabilitiesResponse>, Status> {
        let (started, security) = authorized_call!(self, request, "GetCapabilities");
        if let Err(err) = require_admin_scope(&security) {
            return self.record_grpc("GetCapabilities", started, Err(err));
        }
        let req = request.into_inner();
        let project_scope = match super::handlers_catalog::resolve_catalog_mutation_project(
            &security,
            &req.project_id,
            "GetCapabilities",
        ) {
            Ok(project_id) => project_id,
            Err(err) => return self.record_grpc("GetCapabilities", started, Err(err)),
        };
        let active_catalog = match self.catalog.active_exact_for(&project_scope) {
            Some(active) => active,
            None => {
                return self.record_grpc(
                    "GetCapabilities",
                    started,
                    Err(crate::runtime::executor_utils::schema_status(
                        tonic::Code::FailedPrecondition,
                        "catalog",
                        "GetCapabilities",
                        "catalog_project_not_active",
                        "capabilities require an exact ACTIVE catalog for the requested project",
                    )),
                );
            }
        };
        let runtime = self.runtime_snapshot();
        let project_backend_instances = runtime.backend_instances_for_project(&project_scope);
        let configured_backends: std::collections::HashSet<String> = project_backend_instances
            .iter()
            .filter(|instance| instance.enabled && instance.configured)
            .map(|instance| instance.backend.clone())
            .collect();
        let mut enabled_backends: Vec<String> = project_backend_instances
            .iter()
            .filter(|instance| {
                instance.enabled
                    && instance.configured
                    && instance.connected
                    && instance.healthy
                    && !instance.circuit_open
            })
            .map(|instance| instance.backend.clone())
            .collect();
        let project_backend_statuses: Vec<_> = project_backend_instances
            .into_iter()
            .map(backend_instance_status)
            .collect();
        let enabled_set: std::collections::HashSet<String> =
            enabled_backends.iter().cloned().collect();
        let mut degraded_backends: Vec<String> = crate::backend::all_plugins()
            .into_iter()
            .map(|plugin| plugin.kind().as_str().to_string())
            .filter(|backend| !enabled_set.contains(backend))
            .collect();
        enabled_backends.sort();
        enabled_backends.dedup();
        degraded_backends.sort();
        degraded_backends.dedup();
        let manifest_checksum = if !active_catalog.manifest.checksum_sha256.is_empty() {
            active_catalog.manifest.checksum_sha256.clone()
        } else {
            // Fallback for older manifests built without a stored checksum: hash the
            // full manifest instead of only message names so schema changes are visible.
            use sha2::Digest;
            let mut hasher = sha2::Sha256::new();
            if let Ok(bytes) = serde_json::to_vec(&active_catalog.manifest) {
                hasher.update(bytes);
            }
            format!("{:x}", hasher.finalize())
        };
        let sys_cfg = crate::runtime::system::SystemCatalogConfig::default();
        let sys_schema = &sys_cfg.cdc.system_schema;
        let qi = |s: &str| format!("\"{s}\"");
        let qrel = |schema: &str, table: &str| format!("{}.{}", qi(schema), qi(table));
        let mut system_catalog_relations: Vec<String> = vec![
            qrel(sys_schema, &sys_cfg.cdc.outbox_table),
            qrel(sys_schema, &sys_cfg.cdc.offsets_table),
            qrel(sys_schema, &sys_cfg.cdc.lock_log_table),
            qrel(sys_schema, &sys_cfg.saga_table),
            qrel(&sys_cfg.abac_schema, &sys_cfg.abac_table),
        ];
        // Historical version labels are diagnostics only. Exact ACTIVE authority
        // was resolved above; public catalog APIs separately verify provenance.
        // Keep this fresh metadata query and omit the labels on query failure.
        if let Ok(versions) = self
            .runtime_snapshot()
            .catalog_version_labels_for_capabilities(&project_scope)
            .await
        {
            for version in versions {
                system_catalog_relations.push(format!("project:{project_scope}:catalog:{version}"));
            }
        }
        let supported_rpcs: Vec<String> = SUPPORTED_RPC_NAMES
            .iter()
            .map(|name| (*name).to_string())
            .collect();

        // ── V2 protocol negotiation (additive fields 9/10) ──────────────────
        // Derive the negotiation block from the same constants the V1 fields
        // use, so a V2-aware client can feature-detect without parsing the V1
        // surface. This block never alters fields 1-8.
        //
        // Compression: the DataBroker server does not currently configure
        // tonic transport compression negotiation (no accept_compressed /
        // send_compressed on the server builder), so we advertise none. If
        // compression is wired later, populate this from that config.
        //
        // Max message bytes: the server sets an explicit decode/encode limit
        // (`UDB_GRPC_MAX_RECV_BYTES`, default 10 MB), so report the real value.
        // It used to report 0 while relying on tonic's 4 MiB default, which is
        // smaller than a real catalog manifest — StageCatalog was refused on
        // large deployments and nothing advertised why.
        // urgent_fix #37: annotate the compile-time capability matrix with which
        // backends are actually CONFIGURED on this node (have a live instance/DSN),
        // so `GetCapabilities` advertises real deployment capability, not merely
        // "the binary was compiled with this backend".
        let advertised_max_message_bytes = i64::try_from(
            self.runtime_snapshot()
                .config()
                .service
                .grpc_max_message_bytes,
        )
        .unwrap_or(0);
        let backend_caps = crate::backend::capability_matrix_configured(&configured_backends);
        let backend_protocol_support: Vec<crate::proto::BackendProtocolSupport> = backend_caps
            .iter()
            .map(|entry| {
                let kind = crate::backend::BackendKind::from_token(&entry.backend);
                let v2 = kind.map(|kind| kind.capabilities_v2());
                let supports_streaming_reads =
                    v2.as_ref().is_some_and(|cap| cap.supports_streaming);
                let supports_object_streaming = v2.as_ref().is_some_and(|cap| cap.is_object_store);
                crate::proto::BackendProtocolSupport {
                    backend: entry.backend.clone(),
                    supports_streaming_reads,
                    supports_object_streaming,
                    // Empty => inherits server-wide ProtocolSupport.encodings.
                    encodings: Vec::new(),
                }
            })
            .collect();
        let protocol_support = Some(crate::proto::ProtocolSupport {
            // Single-version server today: min == max == UDB_PROTOCOL_VERSION.
            min_protocol_version: UDB_PROTOCOL_VERSION.to_string(),
            max_protocol_version: UDB_PROTOCOL_VERSION.to_string(),
            // V1 row encoding plus the additive typed columnar encoding served
            // by the SelectV2 RPC (A.4). Clients pick V2 only when they support
            // it and otherwise fall back to record_set_v1.
            encodings: vec!["record_set_v1".to_string(), "record_batch_v2".to_string()],
            // No transport compression negotiation configured (see comment).
            compression: Vec::new(),
            // The runtime provides default streaming impls for query reads and
            // object payloads (see executors::QueryExecutor::query_stream /
            // ObjectExecutor::get_object_stream).
            supports_streaming_reads: true,
            supports_object_streaming: true,
            // The server now sets an explicit limit on both directions, so
            // advertise it: a client that has to decide whether a large payload
            // (a catalog manifest, a bulk batch) will fit should not have to
            // guess at tonic's default.
            max_recv_message_bytes: advertised_max_message_bytes,
            max_send_message_bytes: advertised_max_message_bytes,
            supported_rpcs: supported_rpcs.clone(),
        });
        let native_services: Vec<crate::proto::NativeServiceStatus> =
            crate::runtime::service::native_registry::resolved_native_service_statuses(
                self.runtime_snapshot().config(),
            )
            .into_iter()
            .map(crate::runtime::service::native_registry::status_to_proto)
            .collect();

        let startup_summary = format!(
            "[UDB] capabilities: {} table(s), {} store(s), {} backend(s) enabled, {} degraded",
            active_catalog.manifest.tables.len(),
            active_catalog.manifest.stores.len(),
            enabled_backends.len(),
            degraded_backends.len()
        );
        tracing::info!("{startup_summary}");

        self.record_grpc(
            "GetCapabilities",
            started,
            Ok(Response::new(CapabilitiesResponse {
                schema_checksum: manifest_checksum,
                protocol_version: UDB_PROTOCOL_VERSION.to_string(),
                enabled_backends,
                degraded_backends,
                system_catalog_relations,
                supported_rpcs,
                backend_instances: project_backend_statuses,
                backend_capabilities: backend_caps
                    .into_iter()
                    .map(|entry| BackendCapabilityDescriptor {
                        backend: entry.backend,
                        tier: entry.tier,
                        operations: entry.operations,
                        unsupported_error_code: entry.unsupported_error_code,
                        consistency_model: entry.consistency_model,
                        max_payload_bytes: entry.max_payload_bytes as i64,
                        supports_xa: entry.supports_xa,
                        supports_two_phase_commit: entry.supports_two_phase_commit,
                    })
                    .collect(),
                protocol_support,
                backend_protocol_support,
                native_services,
                // master-plan 3.5: surface the operator-declared deployment tier
                // resolved ONCE at startup (the same OnceLock the startup floor
                // gate uses). Empty string when no tier was declared.
                deployment_tier: crate::runtime::core::declared_deployment_tier()
                    .map(|tier| tier.as_str().to_string())
                    .unwrap_or_default(),
            })),
        )
    }

    pub(crate) async fn get_health_report_inner(
        &self,
        request: Request<HealthReportRequest>,
    ) -> Result<Response<HealthReportResponse>, Status> {
        let (started, security) = authorized_call!(self, request, "GetHealthReport");
        // Admin scope is enforced on EVERY call, BEFORE any cache return, so cached
        // health data is never served to an unauthorized caller.
        if let Err(err) = require_admin_scope(&security) {
            return self.record_grpc("GetHealthReport", started, Err(err));
        }
        let request = request.into_inner();
        let project_scope = match super::handlers_catalog::resolve_catalog_mutation_project(
            &security,
            &request.project_id,
            "GetHealthReport",
        ) {
            Ok(project_id) => project_id,
            Err(err) => return self.record_grpc("GetHealthReport", started, Err(err)),
        };

        // Fast path: serve a recently-assembled report within the short TTL. Keyed by
        // (project_scope, with_probes) so scoped/probe variants don't collide.
        let cache_key = (project_scope.clone(), request.with_probes);
        let ttl = std::time::Duration::from_secs(HEALTH_REPORT_CACHE_TTL_SECS);
        if let Ok(cache) = health_report_cache().lock() {
            if let Some((stored_at, cached)) = cache.get(&cache_key) {
                if stored_at.elapsed() < ttl {
                    return self.record_grpc(
                        "GetHealthReport",
                        started,
                        Ok(Response::new(cached.clone())),
                    );
                }
            }
        }

        let init = self.runtime_snapshot().current_init_report();
        let mut errors = Vec::new();
        let mut warnings = init.warnings.clone();

        // W4: surface a degraded rate limiter (Redis unreachable; serving under
        // the declared `local`/`open` failure mode) so operators see the
        // degradation from the health report, Stripe-style, until it recovers.
        if self
            .rate_limit_degraded
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            warnings.push(format!(
                "rate limiter DEGRADED: Redis unreachable; serving under \
                 rate_limit_failure_mode='{}' fallback",
                self.runtime_snapshot()
                    .config()
                    .service
                    .rate_limit_failure_mode
            ));
        }

        // Privilege check
        let priv_report = if init.postgres_configured {
            let pr = self.runtime_snapshot().check_postgres_privileges().await;
            if pr.role_superuser || pr.role_bypassrls {
                warnings.push(
                    "PG role is a superuser or has BYPASSRLS: database row security does not \
                     restrict the broker"
                        .into(),
                );
            }
            if !pr.forced_identity_tables.is_empty() && !pr.identity_pool {
                warnings.push(format!(
                    "FORCE ROW LEVEL SECURITY on {} hides rows from the broker: restart it so \
                     the identity services get their own pool",
                    pr.forced_identity_tables.join(", ")
                ));
            }
            Some(pr)
        } else {
            errors.push("PostgreSQL is required: UDB_PG_DSN / DATABASE_URL is not set".into());
            None
        };

        // Native-service statuses — single source, reused by the readiness probe
        // loop below and the unified readiness contract further down.
        let native_statuses =
            crate::runtime::service::native_registry::resolved_native_service_statuses(
                self.runtime_snapshot().config(),
            );

        // Live probes
        let mut probes = Vec::new();
        if request.with_probes {
            let snapshot = self.runtime_snapshot();
            let postgres_probe_started = std::time::Instant::now();
            match snapshot
                .project_postgres_write_target(&project_scope, None)
                .await
            {
                Ok(target) => probes.push(crate::runtime::core::BackendProbeResult {
                    backend: format!("postgres:{}", target.instance),
                    ok: true,
                    latency_ms: postgres_probe_started.elapsed().as_millis() as u64,
                    error: None,
                }),
                Err(err) => {
                    errors.push(format!(
                        "project '{project_scope}': PostgreSQL write authority probe failed: {}",
                        err.message()
                    ));
                    probes.push(crate::runtime::core::BackendProbeResult {
                        backend: "postgres:project-write-authority".to_string(),
                        ok: false,
                        latency_ms: postgres_probe_started.elapsed().as_millis() as u64,
                        error: Some(err.message().to_string()),
                    });
                }
            }
            // Perf: each `probe_backend` / `native_store_self_check` is an independent
            // network round-trip. Awaiting them in series made this RPC's dominant cost.
            // Collect the futures and drive them concurrently with
            // `futures::future::join_all` (matches the `futures` idiom used elsewhere in
            // src/runtime, e.g. core/catalog_sql.rs). `configured_probe_backends` returns
            // a deterministic order; `join_all` preserves input order in its output, so
            // the probe order in the report stays deterministic.
            let backend_probe_targets: Vec<(String, String)> = snapshot
                .backend_instances_for_project(&project_scope)
                .into_iter()
                .filter(|instance| {
                    instance.backend != "postgres"
                        && instance.enabled
                        && instance.configured
                        && crate::backend::BackendKind::from_token(&instance.backend)
                            .is_some_and(|kind| kind.has_runtime_probe())
                })
                .map(|instance| (instance.backend.clone(), instance.name.clone()))
                .collect();
            let backend_probe_futs: Vec<_> = backend_probe_targets
                .into_iter()
                .map(|(backend, instance)| {
                    let snapshot = snapshot.clone();
                    async move {
                        let started = std::time::Instant::now();
                        match snapshot
                            .ping_backend_target(&backend, Some(&instance))
                            .await
                        {
                            Ok(()) => crate::runtime::core::BackendProbeResult {
                                backend: format!("{backend}:{instance}"),
                                ok: true,
                                latency_ms: started.elapsed().as_millis() as u64,
                                error: None,
                            },
                            Err(err) => crate::runtime::core::BackendProbeResult {
                                backend: format!("{backend}:{instance}"),
                                ok: false,
                                latency_ms: started.elapsed().as_millis() as u64,
                                error: Some(err.message().to_string()),
                            },
                        }
                    }
                })
                .collect();
            probes.extend(futures::future::join_all(backend_probe_futs).await);
            #[cfg(feature = "kafka")]
            probes.push(self.runtime_snapshot().probe_kafka_metadata());

            // Native-store writability (P6.2): probe EVERY mounted native service
            // that declares a canonical persistence backing — a real KV round-trip
            // on the backend its proto `native_service` binding resolves to, not a
            // capability claim (directive #4). Previously only "storage" was probed,
            // so the other mounted native services' persistence was never verified.
            // Degraded → per-service warning, never fatal.
            //
            // These self-checks are likewise independent round-trips: collect them
            // (keeping each service_id alongside its future) and join concurrently,
            // then fold the Ok/Err results into `warnings` with the SAME message
            // format strings, in the deterministic native-status iteration order.
            let self_check_futs: Vec<_> = native_statuses
                .iter()
                .filter(|s| {
                    s.mounted
                        && crate::runtime::service::native_store_binding::native_service_store_backend(
                            &s.service_id,
                        )
                        .is_some()
                })
                .map(|status| {
                    let service_id = status.service_id.clone();
                    let snapshot = self.runtime_snapshot();
                    let project_scope = project_scope.clone();
                    async move {
                        let outcome = snapshot
                            .native_store_self_check(&service_id, &project_scope)
                            .await;
                        (service_id, outcome)
                    }
                })
                .collect();
            for (service_id, outcome) in futures::future::join_all(self_check_futs).await {
                match outcome {
                    Ok(backend) => warnings.push(format!(
                        "native store [{service_id}]: persistence verified on '{backend}'"
                    )),
                    Err(err) => warnings.push(format!(
                        "native store [{service_id}]: persistence self-check failed: {}",
                        err.message()
                    )),
                }
            }
        }

        // Annotate MongoDB transport in warnings.
        if let Some(transport) = self.runtime_snapshot().mongodb_transport_kind() {
            warnings.push(format!(
                "mongodb: transport={transport}; native wire-protocol not supported"
            ));
        }

        // Surface both raw catalog history and the exact proven authority. A
        // raw ACTIVE row without its matching binding/reload evidence is a
        // health error, never a healthy active catalog.
        if !project_scope.is_empty() {
            let proven_active = self.catalog.active_exact_for(&project_scope);
            match self
                .runtime_snapshot()
                .get_catalog_versions(&project_scope)
                .await
            {
                Ok(versions) if versions.is_empty() => match proven_active {
                    Some(active) => warnings.push(format!(
                        "project '{project_scope}': bootstrap catalog '{}' is active without durable catalog history",
                        active.metadata.version
                    )),
                    None => errors.push(format!(
                        "project '{project_scope}': no catalog versions or exact active authority found"
                    )),
                },
                Ok(versions) => {
                    let raw_active: Vec<_> = versions
                        .iter()
                        .filter(|version| version["status"].as_str() == Some("ACTIVE"))
                        .collect();
                    match proven_active {
                        Some(active) => {
                            let exact_match = raw_active.iter().any(|version| {
                                version["version"].as_str()
                                    == Some(active.metadata.version.as_str())
                                    && version["checksum_sha256"].as_str()
                                        == Some(active.metadata.checksum.as_str())
                            });
                            if exact_match && raw_active.len() == 1 {
                                warnings.push(format!(
                                    "project '{project_scope}': {} catalog version(s), exact active='{}'",
                                    versions.len(),
                                    active.metadata.version
                                ));
                            } else {
                                errors.push(format!(
                                    "project '{project_scope}': raw ACTIVE catalog history does not match the single proven binding/reload authority"
                                ));
                            }
                        }
                        None if raw_active.is_empty() => errors.push(format!(
                            "project '{project_scope}': {} catalog version(s), no exact active authority",
                            versions.len()
                        )),
                        None => errors.push(format!(
                            "project '{project_scope}': {} unproven raw ACTIVE catalog row(s) refused by exact authority",
                            raw_active.len()
                        )),
                    }
                }
                Err(_) => {
                    errors.push(format!(
                        "project '{project_scope}': catalog version query failed"
                    ));
                }
            }
        }

        let privileges_json = priv_report
            .as_ref()
            .and_then(|p| serde_json::to_vec(p).ok())
            .unwrap_or_default();
        // A probe's `ok` flag was serialized into `probes_json` and never read, so
        // `passed: errors.is_empty()` below reported a HEALTHY broker while a
        // configured backend was unreachable. Only the Postgres write-authority
        // probe folded into `errors`; Redis, Qdrant, S3 and Kafka did not.
        //
        // A probe only runs for a backend the operator CONFIGURED, so a failure is
        // a real fault rather than an absent optional: it belongs in the channel
        // that decides `passed`. Deduped because the Postgres branch already
        // recorded its own message.
        for probe in probes.iter().filter(|p| !p.ok) {
            let detail = probe.error.as_deref().unwrap_or("probe failed");
            let message = format!("backend probe failed for {}: {detail}", probe.backend);
            if !errors.contains(&message) {
                errors.push(message);
            }
        }

        // Durable audit degradation is a health fault, not a log line. The same
        // outcome — every audit event falling back to stdout while the broker
        // reported ready — reached production twice through two different
        // mechanisms, because nothing here ever asked. Now it does, so any FUTURE
        // mechanism surfaces without needing its own wiring. Recorded on the
        // metrics recorder too, so it alerts without anyone reading the report.
        // The fault is evaluated over a trailing WINDOW (not the lifetime
        // total), so the report — and the gRPC health probe, which reads the
        // same signal — recovers once the sink is durable again; an older,
        // recovered degradation is kept visible as a warning.
        if let Some((degraded_events, reason, last_unix)) =
            crate::runtime::core::audit::audit_degradation_snapshot()
        {
            let window_secs = crate::runtime::core::audit::audit_degraded_health_window_secs();
            let recent = crate::runtime::core::audit::audit_degraded_events_within(window_secs);
            if recent > 0 {
                self.metrics.record_audit_sink_failure("data_plane_audit");
                errors.push(format!(
                    "durable audit sink is DEGRADED: {recent} audit event(s) in the last \
                     {window_secs}s ({degraded_events} since start) could not be durably stored \
                     (most recent reason: {reason}, at unix {last_unix}). Audit events are going \
                     to stdout and are NOT retained"
                ));
            } else {
                warnings.push(format!(
                    "durable audit sink recovered: {degraded_events} audit event(s) earlier in \
                     this process could not be durably stored (last reason: {reason}, at unix \
                     {last_unix}); none in the last {window_secs}s"
                ));
            }
        }

        let probes_json = serde_json::to_vec(&probes).unwrap_or_default();

        // ── Phase 10: unified readiness contract ──────────────────────────────
        // GetHealthReport, `udb native doctor`, the gRPC health service, and the
        // auth-plane readiness checks all derive their facts from the same
        // `slo::ReadinessFacts` shape so the four surfaces agree (the acceptance
        // criterion). Reuse the existing auth-plane checks rather than
        // re-deriving signing-key / casbin / JWKS posture here.
        let auth_report = crate::runtime::service::auth_service::readiness::check_auth_readiness(
            &crate::runtime::security::SecurityConfig::current(),
        )
        .await;
        let auth_triples: Vec<(String, bool, String)> = auth_report
            .checks
            .iter()
            .map(|c| (c.name.clone(), c.ok, c.detail.clone()))
            .collect();
        let readiness =
            crate::runtime::slo::build_readiness_facts(&init, &native_statuses, &auth_triples);
        // Fold the shared facts into the report's error/warning channels so a
        // failing required fact (e.g. a bad signing key, missing PG) fails the
        // health report exactly as it fails doctor and flips gRPC health.
        for err in readiness.errors() {
            if !errors.contains(&err) {
                errors.push(err);
            }
        }
        for warn in readiness.warnings() {
            if !warnings.contains(&warn) {
                warnings.push(warn);
            }
        }

        let native_services: Vec<crate::proto::NativeServiceStatus> = native_statuses
            .into_iter()
            .map(crate::runtime::service::native_registry::status_to_proto)
            .collect();

        let project_backend_statuses: Vec<_> = self
            .runtime_snapshot()
            .backend_instances_for_project(&project_scope)
            .into_iter()
            .map(backend_instance_status)
            .collect();
        let response = HealthReportResponse {
            passed: errors.is_empty(),
            postgres_configured: init.postgres_configured,
            redis_configured: init.redis_configured,
            qdrant_configured: init.qdrant_configured,
            s3_configured: init.s3_configured,
            errors,
            warnings,
            privileges_json,
            probes_json,
            backend_instances: project_backend_statuses,
            native_services,
        };

        // Cache the freshly-assembled report for the short TTL. Clear the map if it
        // grows (project-scope churn) rather than letting it accumulate — same bounded
        // strategy as the catalog-manifest cache.
        if let Ok(mut cache) = health_report_cache().lock() {
            if cache.len() > 8 {
                cache.clear();
            }
            cache.insert(cache_key, (std::time::Instant::now(), response.clone()));
        }

        self.record_grpc("GetHealthReport", started, Ok(Response::new(response)))
    }

    pub(crate) async fn lookup_message_schema_inner(
        &self,
        request: Request<MessageSchemaLookupRequest>,
    ) -> Result<Response<MessageSchemaLookupResponse>, Status> {
        let (started, security) = authorized_call!(self, request, "LookupMessageSchema");
        let req = request.into_inner();
        let project_id = match super::handlers_catalog::resolve_catalog_mutation_project(
            &security,
            &req.project_id,
            "LookupMessageSchema",
        ) {
            Ok(project_id) => project_id,
            Err(err) => return self.record_grpc("LookupMessageSchema", started, Err(err)),
        };
        if self.catalog.active_exact_for(&project_id).is_none() {
            return self.record_grpc(
                "LookupMessageSchema",
                started,
                Err(exact_catalog_required_status("LookupMessageSchema")),
            );
        }
        let client_version = non_empty(&req.client_catalog_version)
            .unwrap_or(&security.client_catalog_version)
            .to_string();
        let registry = SchemaRegistry::new(self.catalog.clone());
        let descriptor =
            match registry.lookup_message(&project_id, &req.message_type, &client_version) {
                Ok(descriptor) => descriptor,
                Err(LookupError::MessageNotFound { message_type, .. }) => {
                    return self.record_grpc(
                        "LookupMessageSchema",
                        started,
                        Err(message_schema_not_found_status(&message_type, &project_id)),
                    );
                }
                Err(LookupError::MessageAmbiguous {
                    message_type,
                    candidates,
                    ..
                }) => {
                    return self.record_grpc(
                        "LookupMessageSchema",
                        started,
                        Err(crate::runtime::executor_utils::invalid_argument_fields(
                            format!(
                                "ambiguous message type '{message_type}': [{}]",
                                candidates.join(", ")
                            ),
                            [(
                                "message_type",
                                "must use a fully-qualified protobuf name or schema.table",
                            )],
                        )),
                    );
                }
                Err(LookupError::Incompatible { reason, .. }) => {
                    return self.record_grpc(
                        "LookupMessageSchema",
                        started,
                        Err(catalog_version_incompatible_status(
                            "LookupMessageSchema",
                            reason,
                        )),
                    );
                }
            };

        self.record_grpc(
            "LookupMessageSchema",
            started,
            Ok(Response::new(MessageSchemaLookupResponse {
                schema: Some(message_descriptor_to_proto(descriptor)),
            })),
        )
    }

    pub(crate) async fn list_message_schemas_inner(
        &self,
        request: Request<MessageSchemaListRequest>,
    ) -> Result<Response<MessageSchemaListResponse>, Status> {
        let (started, security) = authorized_call!(self, request, "ListMessageSchemas");
        let req = request.into_inner();
        let project_id = match super::handlers_catalog::resolve_catalog_mutation_project(
            &security,
            &req.project_id,
            "ListMessageSchemas",
        ) {
            Ok(project_id) => project_id,
            Err(err) => return self.record_grpc("ListMessageSchemas", started, Err(err)),
        };
        let active = match self.catalog.active_exact_for(&project_id) {
            Some(active) => active,
            None => {
                return self.record_grpc(
                    "ListMessageSchemas",
                    started,
                    Err(exact_catalog_required_status("ListMessageSchemas")),
                );
            }
        };
        let client_version = non_empty(&req.client_catalog_version)
            .unwrap_or(&security.client_catalog_version)
            .to_string();
        let registry = SchemaRegistry::new(self.catalog.clone());
        let outcome = registry.negotiate_version(&project_id, &client_version);
        if let NegotiationOutcome::Incompatible { reason, .. } = outcome {
            return self.record_grpc(
                "ListMessageSchemas",
                started,
                Err(catalog_version_incompatible_status(
                    "ListMessageSchemas",
                    reason,
                )),
            );
        }
        self.record_grpc(
            "ListMessageSchemas",
            started,
            Ok(Response::new(MessageSchemaListResponse {
                project_id,
                catalog_version: active.metadata.version.clone(),
                manifest_checksum: active.metadata.checksum.clone(),
                message_types: registry.list_messages(&active.metadata.project_id),
            })),
        )
    }
}

/// Which listener a health service is being built for. Each UDB listener gets
/// its own `tonic_health` service so a health probe on one port reports only the
/// gRPC services actually mounted on that port (per the gRPC health spec, the
/// empty service name `""` is overall-server health for that listener).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthPlane {
    /// The public DataBroker listener.
    DataBroker,
    /// The internal native control-plane listener (`UDB_AUTH_GRPC_ADDR`):
    /// authn/authz/apikey/idp/tenant/notification/analytics/storage/asset and
    /// the WebRTC *control* services.
    NativeControlPlane,
    /// The peer-facing WebRTC listener (`UDB_WEBRTC_GRPC_ADDR`).
    WebRtcPeer,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;

    fn decode_detail(status: &Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed detail trailer is present");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    #[test]
    fn catalog_version_incompatible_carries_schema_detail() {
        let err = catalog_version_incompatible_status(
            "LookupMessageSchema",
            "client catalog version 1 is incompatible with active version 2".to_string(),
        );
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            err.message(),
            "client catalog version 1 is incompatible with active version 2"
        );
        let detail = decode_detail(&err);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "catalog");
        assert_eq!(detail.operation, "LookupMessageSchema");
        assert_eq!(detail.capability_required, "catalog_version_incompatible");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }

    #[test]
    fn message_schema_not_found_carries_schema_detail() {
        let err = message_schema_not_found_status("app.Invoice", "billing");
        assert_eq!(err.code(), tonic::Code::NotFound);
        assert_eq!(
            err.message(),
            "message schema 'app.Invoice' not found for project 'billing'"
        );
        let detail = decode_detail(&err);
        assert_eq!(detail.kind, ErrorKind::Schema as i32);
        assert_eq!(detail.backend, "catalog");
        assert_eq!(detail.operation, "LookupMessageSchema");
        assert_eq!(detail.capability_required, "message_schema_not_found");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
    }
}

/// Build a `tonic_health` service for a single UDB listener, with each gRPC
/// service marked `Serving`/`NotServing` to reflect real readiness.
///
/// The returned `HealthServer` is added to that listener's tonic server by the
/// caller in `serve()` (the parent owns server wiring). The reporter is consumed
/// internally — all status marking happens here so the parent only has to mount
/// the returned service.
///
/// Marking rules:
/// - `DataBroker`: the `DataBrokerServer` is marked `Serving` iff the shared
///   `slo::ReadinessFacts` contract passes.
/// - `NativeControlPlane` / `WebRtcPeer`: each native gRPC service mounted on
///   that listener is marked `Serving` when its `NativeServiceStatus.mounted` is
///   true and the shared readiness facts pass, and `NotServing` otherwise.
///
/// The overall-server entry (`""`) is set to `Serving` iff at least one service
/// on the listener is serving, so a load balancer's empty-name health check
/// fails closed when every native service on the listener is degraded.
///
/// Parent (`service/mod.rs::serve`) usage — one call per listener, mount the
/// returned `health_service` on that listener's `Server`:
/// ```ignore
/// let native_health =
///     build_listener_health_service(HealthPlane::NativeControlPlane, &runtime_config, Some(&runtime)).await;
/// auth_server.add_service(native_health) /* ...other services... */;
///
/// let webrtc_health =
///     build_listener_health_service(HealthPlane::WebRtcPeer, &runtime_config, Some(&runtime)).await;
/// webrtc_peer_server.add_service(webrtc_health) /* ...other services... */;
/// ```
pub async fn build_listener_health_service(
    plane: HealthPlane,
    config: &crate::runtime::config::UdbConfig,
    runtime: Option<&crate::runtime::DataBrokerRuntime>,
) -> tonic_health::pb::health_server::HealthServer<impl tonic_health::pb::health_server::Health> {
    let (mut reporter, health_service) = tonic_health::server::health_reporter();
    let statuses =
        crate::runtime::service::native_registry::resolved_native_service_statuses(config);
    let readiness_passed = if let Some(runtime) = runtime {
        let auth_triples = crate::runtime::service::auth_readiness_triples(
            &crate::runtime::security::SecurityConfig::current(),
        )
        .await;
        crate::runtime::slo::build_readiness_facts(
            &runtime.current_init_report(),
            &statuses,
            &auth_triples,
        )
        .passed()
    } else {
        true
    };

    mark_listener_health(&mut reporter, plane, &statuses, readiness_passed).await;

    // A8 (UDB-DB-READINESS-001): keep readiness LIVE, not boot-only. Spawn a
    // per-listener task that re-probes PostgreSQL reachability and flips the gRPC
    // serving status at runtime, so a load balancer stops routing to a broker
    // that has lost its database (the boot gate covers only startup). Per-node —
    // each broker reports its OWN readiness, so no leader election. Conservative:
    // a listener already degraded at boot for a non-DB reason
    // (`readiness_passed == false`) is never marked serving; a lost database only
    // DOWNGRADES, and recovery restores exactly the boot verdict.
    if runtime.is_some() {
        let boot_ready = readiness_passed;
        // R-6: probe the pool THIS listener's services actually use. The DataBroker
        // plane serves the data plane, so it must probe the data-plane pool — the
        // previous code probed the auth-plane pool for every plane, so a lost
        // DataBroker database would not downgrade the DataBroker listener. Cloned
        // before the spawn because the task is 'static (PgPool is Arc-backed).
        let data_pool = match plane {
            HealthPlane::DataBroker => runtime.and_then(|r| r.pg_pool_clone()),
            _ => None,
        };
        tokio::spawn(async move {
            let mut consecutive_failures = 0u32;
            let mut last_marked = boot_ready;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(
                    READINESS_REFRESH_INTERVAL_SECS,
                ))
                .await;
                // Probe the plane's own pool. `None`/no-pool → deps not installed
                // on this listener; do not spuriously downgrade — hold boot status.
                let pg_ok = match &data_pool {
                    Some(pool) => crate::runtime::credential_layer::pg_pool_reachable(pool).await,
                    None => match crate::runtime::credential_layer::auth_plane_pg_reachable().await
                    {
                        Some(ok) => ok,
                        None => continue,
                    },
                };
                if pg_ok {
                    consecutive_failures = 0;
                } else {
                    consecutive_failures = consecutive_failures.saturating_add(1);
                }
                // Downgrade only after a short run of failures (do not flap on one
                // transient blip); recover immediately once the probe succeeds.
                let live_ok = pg_ok || consecutive_failures < READINESS_FAILURE_GRACE;
                // Durable data-plane audit degraded within the health window →
                // the DataBroker listener is NOT_SERVING, so load balancers stop
                // routing writes that would go unaudited. Windowed, so it
                // recovers once the sink has been durable for the whole window.
                let audit_ok = audit_health_ok(plane);
                let want_ready = boot_ready && live_ok && audit_ok;
                if want_ready != last_marked {
                    mark_listener_health(&mut reporter, plane, &statuses, want_ready).await;
                    last_marked = want_ready;
                    tracing::warn!(
                        plane = ?plane,
                        serving = want_ready,
                        postgres_ok = live_ok,
                        audit_ok,
                        "listener readiness changed from live PostgreSQL/audit probe",
                    );
                }
            }
        });
    }

    health_service
}

/// How often the live readiness-refresh task (A8) re-probes PostgreSQL.
const READINESS_REFRESH_INTERVAL_SECS: u64 = 5;

/// Audit gate for the live readiness task: only the DataBroker listener
/// carries the data-plane audit trail, so only it is taken out of rotation
/// while durable audit is degraded within the health window.
fn audit_health_ok(plane: HealthPlane) -> bool {
    audit_health_ok_with(
        plane,
        crate::runtime::core::audit::audit_currently_degraded(),
    )
}

fn audit_health_ok_with(plane: HealthPlane, audit_degraded: bool) -> bool {
    !(matches!(plane, HealthPlane::DataBroker) && audit_degraded)
}
/// Consecutive failed probes tolerated before a listener is marked NotServing —
/// so a single transient blip does not flap the serving status.
const READINESS_FAILURE_GRACE: u32 = 2;

/// Mark every gRPC service on a listener `Serving`/`NotServing` from a single
/// `readiness_passed` verdict. Shared by the boot marking and the live
/// readiness-refresh task (A8) so both apply identical rules. The overall-server
/// entry (`""`) is `Serving` iff at least one service on the listener is serving,
/// so an LB empty-name probe fails closed when the listener is fully degraded.
async fn mark_listener_health(
    reporter: &mut tonic_health::server::HealthReporter,
    plane: HealthPlane,
    statuses: &[crate::runtime::service::native_registry::NativeServiceStatus],
    readiness_passed: bool,
) {
    use crate::runtime::service::native_registry::NativeListenerKind;
    use tonic_health::ServingStatus;

    let mut any_serving = false;
    match plane {
        HealthPlane::DataBroker => {
            if readiness_passed {
                reporter
                    .set_serving::<DataBrokerServer<DataBrokerService>>()
                    .await;
                any_serving = true;
            } else {
                reporter
                    .set_not_serving::<DataBrokerServer<DataBrokerService>>()
                    .await;
            }
        }
        HealthPlane::NativeControlPlane | HealthPlane::WebRtcPeer => {
            let want_kind = match plane {
                HealthPlane::NativeControlPlane => NativeListenerKind::ControlPlane.as_str(),
                HealthPlane::WebRtcPeer => NativeListenerKind::WebRtcPeer.as_str(),
                HealthPlane::DataBroker => unreachable!(),
            };
            for status in statuses {
                if !status.enabled || status.listener_kind != want_kind {
                    continue;
                }
                let serving = if status.mounted && readiness_passed {
                    any_serving = true;
                    ServingStatus::Serving
                } else {
                    ServingStatus::NotServing
                };
                // One UDB native service can ship several proto gRPC services
                // (e.g. WebRTC = Room/Peer/Track/Turn/Signaling); mark each by
                // its full proto service name so a `Check{service}` probe for any
                // of them resolves.
                for proto_service in &status.proto_services {
                    reporter
                        .set_service_status(proto_service.as_str(), serving)
                        .await;
                }
            }
        }
    }

    // Overall-server health (`""`) fails closed when nothing on the listener is
    // serving, so an LB empty-name probe does not route to a dead listener.
    reporter
        .set_service_status(
            "",
            if any_serving {
                ServingStatus::Serving
            } else {
                ServingStatus::NotServing
            },
        )
        .await;
}

fn message_descriptor_to_proto(
    descriptor: crate::runtime::schema_registry::MessageDescriptor,
) -> MessageSchemaDescriptor {
    MessageSchemaDescriptor {
        message_type: descriptor.message_type,
        project_id: descriptor.project_id,
        catalog_version: descriptor.catalog_version,
        manifest_checksum: descriptor.manifest_checksum,
        schema: descriptor.schema,
        table: descriptor.table,
        primary_key: descriptor.primary_key,
        fields: descriptor
            .fields
            .into_iter()
            .map(|field| MessageFieldDescriptor {
                name: field.name,
                column_name: field.column_name,
                proto_type: field.proto_type,
                sql_type: field.sql_type,
                not_null: field.not_null,
                is_primary: field.is_primary,
                is_array: field.is_array,
            })
            .collect(),
    }
}

// ── B2: GetHealthReport cache contract ────────────────────────────────────────
#[cfg(test)]
mod health_cache_tests {
    use super::*;

    /// Durable-audit degradation must reach the gRPC health probe the load
    /// balancer reads — on the DataBroker listener only.
    #[test]
    fn audit_degradation_takes_only_the_databroker_listener_out_of_rotation() {
        assert!(!audit_health_ok_with(HealthPlane::DataBroker, true));
        assert!(audit_health_ok_with(HealthPlane::DataBroker, false));
        assert!(audit_health_ok_with(HealthPlane::NativeControlPlane, true));
        assert!(audit_health_ok_with(HealthPlane::WebRtcPeer, true));
    }

    /// B2 (capability-lie guard): the report cache TTL must stay tiny so a
    /// newly-failing required fact (bad signing key, missing PG/store) cannot be
    /// masked by a stale cached `passed=true` for more than a few seconds.
    #[test]
    fn health_cache_ttl_is_short_enough_to_not_mask_failures() {
        assert!(
            HEALTH_REPORT_CACHE_TTL_SECS <= 5,
            "health cache TTL must stay tiny (capability-lie guard): {HEALTH_REPORT_CACHE_TTL_SECS}s"
        );
    }

    /// B2 (cache keying): the key is `(project_scope, with_probes)`, so a
    /// probe-less request, a different probe mode, or a different project must
    /// NOT read another variant's cached report.
    #[test]
    fn health_cache_key_separates_project_scope_and_probe_mode() {
        let now = std::time::Instant::now();
        let yes = HealthReportResponse {
            passed: true,
            ..Default::default()
        };
        let no = HealthReportResponse {
            passed: false,
            ..Default::default()
        };
        let k_probe = ("b2-cache-proj".to_string(), true);
        let k_noprobe = ("b2-cache-proj".to_string(), false);
        {
            let mut cache = health_report_cache().lock().unwrap();
            cache.insert(k_probe.clone(), (now, yes));
            cache.insert(k_noprobe.clone(), (now, no));
        }
        {
            let cache = health_report_cache().lock().unwrap();
            assert!(
                cache.get(&k_probe).unwrap().1.passed,
                "with_probes=true variant"
            );
            assert!(
                !cache.get(&k_noprobe).unwrap().1.passed,
                "with_probes=false must be a distinct cache entry"
            );
            assert!(
                cache.get(&("b2-other-proj".to_string(), true)).is_none(),
                "a different project scope must not collide"
            );
        }
        // Don't pollute the process-global cache for the live handler.
        let mut cache = health_report_cache().lock().unwrap();
        cache.remove(&k_probe);
        cache.remove(&k_noprobe);
    }
}
