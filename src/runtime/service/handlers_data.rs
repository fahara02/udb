//! service.rs split — data RPC handlers (Phase G).
use super::*;
use crate::runtime::core::{logical_value_to_json, postgres_param_types};

fn handlers_data_invalid_field(
    field: impl Into<String>,
    description: impl Into<String>,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::invalid_argument_fields(
        message,
        [(field.into(), description.into())],
    )
}

fn neutral_ir_compile_failed_status(err: crate::ir::compile::CompileError) -> Status {
    handlers_data_invalid_field(
        "ir",
        "neutral IR must compile for the selected backend",
        format!("neutral IR compile failed [{}]: {err}", err.code()),
    )
}

fn raw_dispatch_disabled_status(kind: &crate::backend::BackendKind) -> Status {
    let backend = kind.as_str();
    let upper = backend.to_ascii_uppercase();
    crate::runtime::executor_utils::policy_status(
        "generic_dispatch_raw_dispatch",
        "raw_dispatch_requires_ir_envelope",
        format!(
            "raw dispatch disabled for mediated backend {backend}; supply an `ir` \
             envelope or set {}{upper}=1",
            crate::runtime::config::RAW_DISPATCH_OPT_OUT_PREFIX
        ),
    )
}

fn generic_dispatch_scope_status() -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        tonic::Code::PermissionDenied,
        "GenericDispatch",
        "dispatch_scope_required",
        "scope udb:dispatch or udb:admin is required",
    )
}

fn neutral_ir_compiler_unavailable_status(
    kind: &crate::backend::BackendKind,
    operation: &str,
) -> Status {
    crate::runtime::executor_utils::capability_status(
        kind.as_str(),
        operation,
        "neutral_ir_compiler",
        format!(
            "backend '{}' has no neutral-IR compiler in this build",
            kind.as_str()
        ),
    )
}

fn generic_dispatch_compiled_capability_status(
    backend: &str,
    operation: &str,
    capability_required: &str,
    message: impl Into<String>,
) -> Status {
    crate::runtime::executor_utils::capability_status(
        backend,
        operation,
        capability_required,
        message,
    )
}

fn generic_dispatch_internal_status(
    backend: &str,
    operation: impl Into<String>,
    message: impl Into<String>,
) -> tonic::Status {
    crate::runtime::executor_utils::internal_status(backend, operation, message)
}

fn enforce_upsert_skip_unchanged(
    manifest: &crate::generation::CatalogManifest,
    security: &SecurityContext,
    request: &UpsertRequest,
) -> Result<(), Status> {
    if !request.skip_unchanged {
        return Ok(());
    }
    crate::runtime::security::enforce_skip_unchanged_export_controls(
        manifest,
        security,
        &request.message_type,
        &crate::runtime::postgres_helpers::upsert_record_json(request)?,
    )
}

impl DataBrokerService {
    pub(crate) async fn select_inner(
        &self,
        request: Request<SelectRequest>,
    ) -> Result<Response<RecordSet>, Status> {
        let started = Instant::now();
        let mut security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc("Select", started, Err(e)),
        };
        let cross_tenant = match cross_tenant_read::requested(request.metadata()) {
            Ok(read) => read,
            Err(err) => return self.record_grpc("Select", started, Err(err)),
        };
        let request = request.into_inner();
        let decision_id = match self
            .authorize(&security, &request.message_type, "Select")
            .await
        {
            Ok(id) => id,
            Err(err) => return self.record_grpc("Select", started, Err(err)),
        };
        // The caller was authorized as itself; the read then runs as the named tenant's.
        if let Some(read) = &cross_tenant {
            if let Err(err) = cross_tenant_read::admit(
                self.runtime_snapshot().pg_pool_clone(),
                &security,
                read,
                &request.message_type,
                &decision_id,
            )
            .await
            {
                return self.record_grpc("Select", started, Err(err));
            }
            security.tenant_id = read.target.clone();
        }
        if let Err(err) = enforce_select_export_controls(
            &self.catalog.active_for(&security.project_id).manifest,
            &security,
            &request.message_type,
            &request.fields,
        ) {
            return self.record_grpc("Select", started, Err(err));
        }
        if let Err(err) = crate::runtime::security::enforce_filter_export_controls(
            &self.catalog.active_for(&security.project_id).manifest,
            &security,
            &request.message_type,
            request.filter.as_ref(),
            &sort_field_names(&request.sort),
        ) {
            return self.record_grpc("Select", started, Err(err));
        }
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        let runtime = self.runtime_snapshot();
        let metadata_context = security.request_context_with_decision(&decision_id);
        // One clone for the moved closure; the original is borrowed for admission
        // (before) and the response headers (after) — was two clones (#100).
        let exec_context = metadata_context.clone();
        let result = self
            .execute_with_channel_scoped(
                crate::runtime::channels::OperationChannel::Read,
                Some(&metadata_context),
                Some("postgres"),
                || async move { runtime.select(manifest, request, exec_context).await },
            )
            .await;

        match result {
            Ok((record_set, stale_warning)) => {
                let mut response = self
                    .with_catalog_response_headers(Response::new(record_set), &metadata_context);
                // 03.2.1.4: surface the typed stale-read warning the runtime
                // served on the soft path (Eventual/BoundedStaleness, or
                // ProjectionOk non-own-write) as a response header. Reuses the
                // same `insert_ascii_header` path as the other consistency
                // headers; absent when the fence cleared or hard-failed.
                if let Some(warning) = stale_warning
                    && let Ok(json) = serde_json::to_string(&warning)
                {
                    insert_ascii_header(response.metadata_mut(), "x-udb-stale-read-warning", &json);
                }
                self.record_grpc("Select", started, Ok(response))
            }
            Err(err) => self.record_grpc("Select", started, Err(err)),
        }
    }

    /// Additive typed columnar read (A.4). Runs the exact same authorize /
    /// export-control / channel-scoped select path as `Select`, then re-encodes
    /// the resulting (already masked) `RecordSet` as a `RecordBatchV2` and emits
    /// it as a single server-streamed batch. True per-batch streaming over
    /// `query_stream` is layered on later (A.6); the V1 `Select` path is
    /// untouched.
    pub(crate) async fn select_v2_inner(
        &self,
        request: Request<SelectRequest>,
    ) -> Result<Response<ResponseStream<crate::proto::RecordBatchV2>>, Status> {
        let started = Instant::now();
        let mut security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc("SelectV2", started, Err(e)),
        };
        let cross_tenant = match cross_tenant_read::requested(request.metadata()) {
            Ok(read) => read,
            Err(err) => return self.record_grpc("SelectV2", started, Err(err)),
        };
        let request = request.into_inner();
        let decision_id = match self
            .authorize(&security, &request.message_type, "Select")
            .await
        {
            Ok(id) => id,
            Err(err) => return self.record_grpc("SelectV2", started, Err(err)),
        };
        // The caller was authorized as itself; the read then runs as the named tenant's.
        if let Some(read) = &cross_tenant {
            if let Err(err) = cross_tenant_read::admit(
                self.runtime_snapshot().pg_pool_clone(),
                &security,
                read,
                &request.message_type,
                &decision_id,
            )
            .await
            {
                return self.record_grpc("SelectV2", started, Err(err));
            }
            security.tenant_id = read.target.clone();
        }
        if let Err(err) = enforce_select_export_controls(
            &self.catalog.active_for(&security.project_id).manifest,
            &security,
            &request.message_type,
            &request.fields,
        ) {
            return self.record_grpc("SelectV2", started, Err(err));
        }
        if let Err(err) = crate::runtime::security::enforce_filter_export_controls(
            &self.catalog.active_for(&security.project_id).manifest,
            &security,
            &request.message_type,
            request.filter.as_ref(),
            &sort_field_names(&request.sort),
        ) {
            return self.record_grpc("SelectV2", started, Err(err));
        }
        // Active catalog version stamps the batch's schema_version.
        let schema_version = self
            .catalog
            .active_for(&security.project_id)
            .metadata
            .version
            .clone();
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        let runtime = self.runtime_snapshot();
        let metadata_context = security.request_context_with_decision(&decision_id);
        let exec_context = metadata_context.clone();
        let result = self
            .execute_with_channel_scoped(
                crate::runtime::channels::OperationChannel::Read,
                Some(&metadata_context),
                Some("postgres"),
                || async move { runtime.select(manifest, request, exec_context).await },
            )
            .await;

        match result {
            // 03.2.1.4: the V2 columnar stream has no per-batch warning channel;
            // the typed stale-read warning is surfaced only on the V1 `Select`
            // handler, so discard it here (hard-fail modes already errored).
            Ok((record_set, _stale_warning)) => {
                // A record the columnar encoder cannot parse is an error, not a
                // row to leave out: a short batch beside a full count
                // reads as a complete answer.
                let batch = match crate::runtime::executor_utils::record_batch_v2_from_record_set(
                    &record_set,
                    &schema_version,
                ) {
                    Ok(batch) => batch,
                    Err(err) => return self.record_grpc("SelectV2", started, Err(err)),
                };
                let stream: ResponseStream<crate::proto::RecordBatchV2> =
                    Box::pin(tokio_stream::once(Ok(batch)));
                self.record_grpc(
                    "SelectV2",
                    started,
                    Ok(self
                        .with_catalog_response_headers(Response::new(stream), &metadata_context)),
                )
            }
            Err(err) => self.record_grpc("SelectV2", started, Err(err)),
        }
    }

    pub(crate) async fn batch_select_inner(
        &self,
        request: Request<tonic::Streaming<SelectRequest>>,
    ) -> Result<Response<ResponseStream<RecordSet>>, Status> {
        let (started, security) = authorized_call!(self, request, "BatchSelect");
        let metadata_context = security.request_context();
        let response_context = metadata_context.clone();
        // Arc::clone — share the active manifest into the stream instead of a deep
        // copy of the whole CatalogManifest per batch (#99).
        let manifest = self
            .catalog
            .active_for(&security.project_id)
            .manifest
            .clone();
        let runtime = self.runtime_snapshot().clone();
        let security_for_stream = security.clone();
        let stream = request.into_inner();
        let metrics = self.metrics.clone();
        let channels = runtime.channels().clone();
        // #112: capture the (cloneable) ABAC authz inputs so each streamed item's
        // own `message_type` is authorized inside the stream — the batch RPC's
        // `authorized_call!` only authorized `BatchSelect`, not the per-item types.
        // Casbin-only per-item authz: capture the cloneable `Arc<AuthzSnapshot>`
        // so each streamed item is decided through the SAME `casbin_authorize`
        // path as the single-item gate — deny-by-default, no legacy `evaluate_abac`,
        // no v2 flag. The stream body is async, so it `.await`s the decision.
        let abac_snapshot = self.current_authz_snapshot();
        // Per-item quota: the limiter was applied ONCE at stream establishment,
        // so an authorized batch open let a tenant push unlimited operations past
        // its per-minute quota. The handle is cloneable precisely so a `'static`
        // stream closure can charge every item, exactly as a unary call is charged.
        let rate_limiter = self.rate_limit_handle();
        let rate_limit_enabled = self.runtime_snapshot().config().service.rate_limit_enabled;
        // #155: every item is admitted, quota-charged, authorized and bounded by
        // its own deadline. Up to `batch_select_concurrency` items run at once,
        // so a screen that sends several reads waits for the slowest, not the
        // sum; `buffered` returns the results in request order. The first
        // failing item ends the stream with its error, as before.
        let concurrency = runtime.config().service.batch_select_concurrency.max(1);
        let items = futures::stream::unfold(stream, |mut stream| async move {
            match stream.message().await {
                Ok(Some(item)) => Some((Ok(item), stream)),
                Ok(None) => None,
                Err(status) => Some((Err(status), stream)),
            }
        });
        let out = futures::StreamExt::buffered(
            futures::StreamExt::map(items, move |item: Result<SelectRequest, Status>| {
                let manifest = manifest.clone();
                let security = security_for_stream.clone();
                let rate_limiter = rate_limiter.clone();
                let abac_snapshot = abac_snapshot.clone();
                let channels = channels.clone();
                let metrics = metrics.clone();
                let metadata_context = metadata_context.clone();
                let runtime = runtime.clone();
                async move {
                    let item = item?;
                    enforce_select_export_controls(
                        &manifest,
                        &security,
                        &item.message_type,
                        &item.fields,
                    )?;
                    crate::runtime::security::enforce_filter_export_controls(
                        &manifest,
                        &security,
                        &item.message_type,
                        item.filter.as_ref(),
                        &sort_field_names(&item.sort),
                    )?;
                    // Charge this item against the tenant quota BEFORE authorizing
                    // or executing it, mirroring the unary prologue.
                    if rate_limit_enabled && !security.tenant_id.is_empty() {
                        rate_limiter
                            .check(
                                &security.tenant_id,
                                "BatchSelect",
                                &security.credential_id,
                                security.rate_limit_per_minute,
                                &security.user_id,
                            )
                            .await?;
                    }
                    // #112: authorize THIS item's message_type and stamp its own
                    // decision id (the batch-level grant covered only "BatchSelect").
                    super::reject_wildcard_data_message_type(&item.message_type, "BatchSelect")?;
                    let item_decision_id = DataBrokerService::authorize_message_item(
                        &abac_snapshot,
                        &security,
                        &item.message_type,
                        "Select",
                    )
                    .await;
                    super::record_entity_operation(
                        metrics.as_ref(),
                        &manifest,
                        &item.message_type,
                        "Select",
                        item_decision_id.is_ok(),
                    );
                    let item_decision_id = item_decision_id?;
                    let item_context = security.request_context_with_decision(&item_decision_id);
                    // FIX-77: admission + inflight gauge + per-item deadline +
                    // latency + timeout mapping all live in the shared helper.
                    super::native_helpers::execute_stream_batch_item(
                        &channels,
                        &metrics,
                        &metadata_context,
                        crate::runtime::channels::OperationChannel::Read,
                        "postgres",
                        // 03.2.1.4: the batch stream yields bare `RecordSet`s
                        // (hard-fail modes already errored inside `select`).
                        async {
                            runtime
                                .select(&manifest, item, item_context)
                                .await
                                .map(|(rs, _)| rs)
                        },
                    )
                    .await
                }
            }),
            concurrency,
        );
        self.record_grpc(
            "BatchSelect",
            started,
            Ok(self.with_catalog_response_headers(
                Response::new(Box::pin(out) as ResponseStream<RecordSet>),
                &response_context,
            )),
        )
    }

    pub(crate) async fn upsert_inner(
        &self,
        request: Request<UpsertRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.upsert_inner_impl(request, false).await
    }

    pub(crate) async fn insert_inner(
        &self,
        request: Request<UpsertRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        self.upsert_inner_impl(request, true).await
    }

    async fn upsert_inner_impl(
        &self,
        request: Request<UpsertRequest>,
        insert_only: bool,
    ) -> Result<Response<MutationResponse>, Status> {
        let method = if insert_only { "Insert" } else { "Upsert" };
        let started = Instant::now();
        let security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc(method, started, Err(e)),
        };
        let request = request.into_inner();
        let decision_id = match self
            .authorize(&security, &request.message_type, "Upsert")
            .await
        {
            Ok(id) => id,
            Err(err) => return self.record_grpc(method, started, Err(err)),
        };
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        // A compare-and-swap `expected` value reads the column it names.
        if let Err(err) = crate::runtime::security::enforce_expected_export_controls(
            manifest,
            &security,
            &request.message_type,
            request.expected.as_ref(),
        ) {
            return self.record_grpc(method, started, Err(err));
        }
        if let Err(err) = enforce_upsert_skip_unchanged(manifest, &security, &request) {
            return self.record_grpc(method, started, Err(err));
        }
        let runtime = self.runtime_snapshot();
        let metadata_context = security.request_context_with_decision(&decision_id);
        // One clone for the moved closure; the original is borrowed for admission
        // and the response headers — was two clones (#100).
        let exec_context = metadata_context.clone();
        let result = self
            .execute_with_channel_scoped(
                crate::runtime::channels::OperationChannel::Write,
                Some(&metadata_context),
                Some("postgres"),
                || async move {
                    if insert_only {
                        runtime.insert(manifest, request, exec_context).await
                    } else {
                        runtime.upsert(manifest, request, exec_context).await
                    }
                },
            )
            .await;

        match result {
            Ok(res) => self.record_grpc(
                method,
                started,
                Ok(self
                    .with_mutation_response_headers(res, &metadata_context)
                    .await),
            ),
            Err(err) => self.record_grpc(method, started, Err(err)),
        }
    }

    pub(crate) async fn batch_upsert_inner(
        &self,
        request: Request<tonic::Streaming<UpsertRequest>>,
    ) -> Result<Response<ResponseStream<MutationResponse>>, Status> {
        let (started, security) = authorized_call!(self, request, "BatchUpsert");
        let metadata_context = security.request_context();
        let response_context = metadata_context.clone();
        // Arc::clone — share the active manifest into the stream instead of a deep
        // copy of the whole CatalogManifest per batch (#99).
        let manifest = self
            .catalog
            .active_for(&security.project_id)
            .manifest
            .clone();
        let runtime = self.runtime_snapshot().clone();
        let mut stream = request.into_inner();
        let metrics = self.metrics.clone();
        let channels = runtime.channels().clone();
        let security_for_stream = security.clone();
        // #112: capture ABAC authz inputs so each streamed item's own
        // `message_type` is authorized (batch grant covered only "BatchUpsert").
        // Casbin-only per-item authz (see batch_select_inner): capture the
        // cloneable snapshot and decide each item via `casbin_authorize`.
        let abac_snapshot = self.current_authz_snapshot();
        // Per-item quota: the limiter was applied ONCE at stream establishment,
        // so an authorized batch open let a tenant push unlimited operations past
        // its per-minute quota. The handle is cloneable precisely so a `'static`
        // stream closure can charge every item, exactly as a unary call is charged.
        let rate_limiter = self.rate_limit_handle();
        let rate_limit_enabled = self.runtime_snapshot().config().service.rate_limit_enabled;
        // #155: per-item fair-admission permit (dropped each iteration) + per-item
        // timeout below — intentional bounded-concurrency admission for the
        // streaming RPC, not a permit-held-across-batch serialization bug.
        let out = async_stream::try_stream! {
            while let Some(item) = stream.message().await? {
                // Charge this item against the tenant quota BEFORE authorizing or
                // executing it, mirroring the unary prologue.
                if rate_limit_enabled && !security_for_stream.tenant_id.is_empty() {
                    rate_limiter
                        .check(
                            &security_for_stream.tenant_id,
                            "BatchUpsert",
                            &security_for_stream.credential_id,
                            security_for_stream.rate_limit_per_minute,
                            &security_for_stream.user_id,
                        )
                        .await?;
                }
                // #112: authorize THIS item's message_type + stamp its decision id.
                // The wildcard / empty message type is refused per item exactly as
                // on the unary gate: it names no executable resource.
                super::reject_wildcard_data_message_type(&item.message_type, "BatchUpsert")?;
                let item_decision_id = DataBrokerService::authorize_message_item(
                    &abac_snapshot,
                    &security_for_stream,
                    &item.message_type,
                    "Upsert",
                )
                .await;
                super::record_entity_operation(
                    metrics.as_ref(),
                    &manifest,
                    &item.message_type,
                    "Upsert",
                    item_decision_id.is_ok(),
                );
                let item_decision_id = item_decision_id?;
                // A compare-and-swap `expected` value reads the column it names.
                crate::runtime::security::enforce_expected_export_controls(
                    &manifest,
                    &security_for_stream,
                    &item.message_type,
                    item.expected.as_ref(),
                )?;
                enforce_upsert_skip_unchanged(&manifest, &security_for_stream, &item)?;
                let item_context =
                    security_for_stream.request_context_with_decision(&item_decision_id);
                // FIX-77: admission + inflight gauge + per-item deadline +
                // latency + timeout mapping all live in the shared helper.
                let val = super::native_helpers::execute_stream_batch_item(
                    &channels,
                    &metrics,
                    &metadata_context,
                    crate::runtime::channels::OperationChannel::Write,
                    "postgres",
                    runtime.upsert(&manifest, item, item_context.clone()),
                )
                .await?;
                // Automatic read-after-write for the caller's next default read.
                runtime.record_own_write(
                    &item_context,
                    val.write_receipt
                        .as_ref()
                        .map(|receipt| receipt.source_lsn.as_str())
                        .unwrap_or_default(),
                );
                yield val;
            }
        };
        self.record_grpc(
            "BatchUpsert",
            started,
            Ok(Response::new(
                Box::pin(out) as ResponseStream<MutationResponse>
            ))
            .map(|response| self.with_catalog_response_headers(response, &response_context)),
        )
    }

    pub(crate) async fn delete_inner(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        let started = Instant::now();
        let security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc("Delete", started, Err(e)),
        };
        let req = request.into_inner();
        let message_type = req.message_type.clone();
        // KEYSTONE (lane 05): capture the idempotency_key before the moved closure
        // so it threads into setup_data::delete for durable keyed dedup. Empty key
        // = keyless delete (no dedup, hot path unaffected).
        let idempotency_key = req.idempotency_key.clone();
        // G-2: capture the optional compare-and-swap precondition before the moved
        // closure, mirroring idempotency_key.
        let expected = req.expected.clone();
        // #5 + gate 25: capture the optional opaque-revision precondition and the
        // lock-fencing token/name before the moved closure (all-empty = unchanged).
        let guards = crate::runtime::core::setup_data::MutationGuards {
            expected_revision: req.expected_revision.clone(),
            lock_name: req.lock_name.clone(),
            fencing_token: req.fencing_token,
            require_affected: req.require_affected,
            skip_unchanged: false,
        };
        // Authorize against the concrete target table (not "*"), so per-table
        // ABAC Allow/Deny policies actually match — matching Select/Upsert.
        let decision_id = match self.authorize(&security, &message_type, "Delete").await {
            Ok(id) => id,
            Err(err) => return self.record_grpc("Delete", started, Err(err)),
        };
        // The row filter and a compare-and-swap `expected` value read the
        // columns they name, exactly as a Select filter does.
        if let Err(err) = crate::runtime::security::enforce_write_predicate_export_controls(
            &self.catalog.active_for(&security.project_id).manifest,
            &security,
            &message_type,
            req.filter.as_ref(),
            req.expected.as_ref(),
        ) {
            return self.record_grpc("Delete", started, Err(err));
        }
        let context = security.request_context_with_decision(&decision_id);
        let response_context = context.clone();
        let filter = req
            .filter
            .as_ref()
            .map(crate::runtime::executor_utils::struct_to_json)
            .unwrap_or(serde_json::Value::Null);
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        let runtime = self.runtime_snapshot();
        let result = self
            .execute_with_channel(
                crate::runtime::channels::OperationChannel::Write,
                || async move {
                    runtime
                        .delete(
                            manifest,
                            &message_type,
                            filter,
                            context,
                            idempotency_key,
                            expected,
                            guards,
                        )
                        .await
                },
            )
            .await;

        match result {
            Ok(res) => self.record_grpc(
                "Delete",
                started,
                Ok(self
                    .with_mutation_response_headers(res, &response_context)
                    .await),
            ),
            Err(err) => self.record_grpc("Delete", started, Err(err)),
        }
    }

    /// W7: partial update — SET named columns / apply atomic increments on the
    /// matched rows. Mirrors delete_inner's authorize/context/channel shape and
    /// threads CAS + keyed idempotency into setup_data::update.
    pub(crate) async fn update_inner(
        &self,
        request: Request<UpdateRequest>,
    ) -> Result<Response<MutationResponse>, Status> {
        let started = Instant::now();
        let security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc("Update", started, Err(e)),
        };
        let req = request.into_inner();
        let message_type = req.message_type.clone();
        let idempotency_key = req.idempotency_key.clone();
        let expected = req.expected.clone();
        let return_record = req.return_record;
        // #5 + gate 25: optional opaque-revision precondition + lock-fencing.
        let guards = crate::runtime::core::setup_data::MutationGuards {
            expected_revision: req.expected_revision.clone(),
            lock_name: req.lock_name.clone(),
            fencing_token: req.fencing_token,
            require_affected: req.require_affected,
            skip_unchanged: req.skip_unchanged,
        };
        let decision_id = match self.authorize(&security, &message_type, "Update").await {
            Ok(id) => id,
            Err(err) => return self.record_grpc("Update", started, Err(err)),
        };
        // The row filter and a compare-and-swap `expected` value read the
        // columns they name, exactly as a Select filter does.
        if let Err(err) = crate::runtime::security::enforce_write_predicate_export_controls(
            &self.catalog.active_for(&security.project_id).manifest,
            &security,
            &message_type,
            req.filter.as_ref(),
            req.expected.as_ref(),
        ) {
            return self.record_grpc("Update", started, Err(err));
        }
        let context = security.request_context_with_decision(&decision_id);
        let response_context = context.clone();
        let filter = req
            .filter
            .as_ref()
            .map(crate::runtime::executor_utils::struct_to_json)
            .unwrap_or(serde_json::Value::Null);
        let changes = req
            .changes
            .as_ref()
            .map(crate::runtime::executor_utils::struct_to_json)
            .unwrap_or(serde_json::Value::Null);
        let increments: Vec<(String, f64)> = req
            .increments
            .iter()
            .map(|increment| (increment.column.clone(), increment.delta))
            .collect();
        if req.skip_unchanged
            && let Err(err) = crate::runtime::security::enforce_skip_unchanged_export_controls(
                &self.catalog.active_for(&security.project_id).manifest,
                &security,
                &message_type,
                &changes,
            )
        {
            return self.record_grpc("Update", started, Err(err));
        }
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        let runtime = self.runtime_snapshot();
        let result = self
            .execute_with_channel(
                crate::runtime::channels::OperationChannel::Write,
                || async move {
                    runtime
                        .update(
                            manifest,
                            &message_type,
                            filter,
                            changes,
                            increments,
                            context,
                            idempotency_key,
                            expected,
                            return_record,
                            guards,
                        )
                        .await
                },
            )
            .await;

        match result {
            Ok(res) => self.record_grpc(
                "Update",
                started,
                Ok(self
                    .with_mutation_response_headers(res, &response_context)
                    .await),
            ),
            Err(err) => self.record_grpc("Update", started, Err(err)),
        }
    }

    /// gate 23 — bounded bulk compare-and-swap. Mirrors `upsert_inner`'s
    /// authorize/context/channel shape so the new RPC enforces the SAME data-plane
    /// security as the sibling mutations: `authorize()` (deny-by-default Casbin
    /// gate, tenant + purpose required) runs BEFORE any write, binding the
    /// per-table decision + tenant scope, and only then is the whole bounded batch
    /// applied by the single `DataBrokerRuntime::bulk_cas` implementation in ONE
    /// write transaction on the Write channel. Attaches the catalog + write-receipt
    /// headers so a client can fence read-your-writes over the batch.
    pub(crate) async fn bulk_cas_inner(
        &self,
        request: Request<BulkCasRequest>,
    ) -> Result<Response<BulkCasResponse>, Status> {
        let started = Instant::now();
        let security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc("BulkCas", started, Err(e)),
        };
        let request = request.into_inner();
        let decision_id = match self
            .authorize(&security, &request.message_type, "BulkCas")
            .await
        {
            Ok(id) => id,
            Err(err) => return self.record_grpc("BulkCas", started, Err(err)),
        };
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        // Each item's row filter and `expected` value read the columns they
        // name, exactly as a Select filter does.
        for item in &request.items {
            if let Err(err) = crate::runtime::security::enforce_write_predicate_export_controls(
                manifest,
                &security,
                &request.message_type,
                item.filter.as_ref(),
                item.expected.as_ref(),
            ) {
                return self.record_grpc("BulkCas", started, Err(err));
            }
        }
        let runtime = self.runtime_snapshot();
        let metadata_context = security.request_context_with_decision(&decision_id);
        // One clone for the moved closure; the original stays for the response
        // headers — same borrow discipline as `upsert_inner`.
        let exec_context = metadata_context.clone();
        let result = self
            .execute_with_channel_scoped(
                crate::runtime::channels::OperationChannel::Write,
                Some(&metadata_context),
                Some("postgres"),
                || async move { runtime.bulk_cas(manifest, request, exec_context).await },
            )
            .await;

        match result {
            Ok(res) => {
                // The batch receipt lives in the response body; surface it as the
                // read-your-writes header too, matching the unary mutation path.
                let receipt_json = res.write_receipt_json.clone();
                // Automatic read-after-write: fence this caller's next default
                // read on the batch's primary position (unknown ⇒ primary).
                let source_lsn = serde_json::from_str::<crate::runtime::consistency::WriteReceipt>(
                    &receipt_json,
                )
                .map(|receipt| receipt.source_lsn)
                .unwrap_or_default();
                self.runtime_snapshot()
                    .record_own_write(&metadata_context, &source_lsn);
                let mut response =
                    self.with_catalog_response_headers(Response::new(res), &metadata_context);
                insert_write_receipt_header(response.metadata_mut(), &receipt_json);
                self.record_grpc("BulkCas", started, Ok(response))
            }
            Err(err) => self.record_grpc("BulkCas", started, Err(err)),
        }
    }

    /// Audited bulk load: one batch of whole rows, one write transaction.
    ///
    /// Gates in BatchUpsert's order: the call-level gate (readiness, catalog
    /// authority, one unit of the tenant's `BulkUpsert` rate bucket), then the
    /// per-table `Upsert` decision through the same Casbin path BatchUpsert
    /// items use, plus the shared-table write rule. The rest of the batch's
    /// size-aware rate cost is charged before any work, so an over-budget
    /// batch writes nothing.
    pub(crate) async fn bulk_upsert_inner(
        &self,
        request: Request<BulkUpsertRequest>,
    ) -> Result<Response<BulkUpsertResponse>, Status> {
        let (started, security) = authorized_call!(self, request, "BulkUpsert");
        let request = request.into_inner();
        if let Err(err) =
            super::reject_wildcard_data_message_type(&request.message_type, "BulkUpsert")
        {
            return self.record_grpc("BulkUpsert", started, Err(err));
        }
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        // Shared (global) tables: only a platform admin or a holder of the
        // global-write scope writes them; the reserved shared tenant never
        // writes. Refused before any work, like the unary write verbs.
        if let Some(message) =
            crate::broker::resolve_table_for_message(manifest, &request.message_type)
                .ok()
                .and_then(|table| {
                    crate::broker::global_table_write_error(&security.request_context(), table)
                })
        {
            return self.record_grpc(
                "BulkUpsert",
                started,
                Err(crate::runtime::executor_utils::policy_status_with_code(
                    tonic::Code::PermissionDenied,
                    "BulkUpsert",
                    "shared_table_write_denied",
                    message,
                )),
            );
        }
        let decision = DataBrokerService::authorize_message_item(
            &self.current_authz_snapshot(),
            &security,
            &request.message_type,
            "Upsert",
        )
        .await;
        super::record_entity_operation(
            self.metrics.as_ref(),
            manifest,
            &request.message_type,
            "Upsert",
            decision.is_ok(),
        );
        let decision_id = match decision {
            Ok(id) => id,
            Err(err) => return self.record_grpc("BulkUpsert", started, Err(err)),
        };
        let runtime = self.runtime_snapshot();
        let service_config = &runtime.config().service;
        if service_config.rate_limit_enabled && !security.tenant_id.is_empty() {
            // The call gate charged one unit; charge the rest of the batch.
            let cost = crate::runtime::core::setup_data::bulk_upsert::bulk_upsert_rate_cost(
                request.records_json.len(),
                service_config.bulk_upsert_rows_per_rate_unit,
            );
            if let Err(err) = self
                .rate_limit_handle()
                .check_weighted(
                    &security.tenant_id,
                    "BulkUpsert",
                    &security.credential_id,
                    security.rate_limit_per_minute,
                    &security.user_id,
                    cost.saturating_sub(1),
                )
                .await
            {
                return self.record_grpc("BulkUpsert", started, Err(err));
            }
        }
        let metadata_context = security.request_context_with_decision(&decision_id);
        let exec_context = metadata_context.clone();
        let exec_runtime = runtime.clone();
        let result = self
            .execute_with_channel_scoped(
                crate::runtime::channels::OperationChannel::Write,
                Some(&metadata_context),
                Some("postgres"),
                || async move {
                    exec_runtime
                        .bulk_upsert(manifest, request, exec_context)
                        .await
                },
            )
            .await;
        match result {
            Ok(res) => {
                // Automatic read-after-write on the batch's primary position.
                // The receipt stays in the body only: a batch with projections
                // lists one task key per row, too large for a header.
                let source_lsn = serde_json::from_str::<crate::runtime::consistency::WriteReceipt>(
                    &res.write_receipt_json,
                )
                .map(|receipt| receipt.source_lsn)
                .unwrap_or_default();
                runtime.record_own_write(&metadata_context, &source_lsn);
                let response =
                    self.with_catalog_response_headers(Response::new(res), &metadata_context);
                self.record_grpc("BulkUpsert", started, Ok(response))
            }
            Err(err) => self.record_grpc("BulkUpsert", started, Err(err)),
        }
    }

    pub(crate) async fn generic_dispatch_inner(
        &self,
        request: Request<GenericDispatchRequest>,
    ) -> Result<Response<GenericDispatchResponse>, Status> {
        let (started, security) = authorized_call!(self, request, "GenericDispatch");
        if !security
            .scopes
            .iter()
            .any(|s| s == "udb:dispatch" || s == "udb:admin" || s == "*")
        {
            return self.record_grpc(
                "GenericDispatch",
                started,
                Err(generic_dispatch_scope_status()),
            );
        }
        let req = request.into_inner();
        let metadata_context = security.request_context();
        let response_context = metadata_context.clone();
        // ── Capability enforcement ────────────────────────────────────────────
        if let Err(err) = check_generic_dispatch_operation(&req.backend, &req.operation) {
            return self.record_grpc("GenericDispatch", started, Err(err));
        }
        if req.dry_run {
            let runtime = self.runtime_snapshot();
            // The plan below advertises a pipeline including the RLS-bypass guard
            // and the raw-dispatch gate. Only the selector resolution actually ran,
            // so a spec that the real call REFUSES was reported as a clean dry run
            // — the plan described steps that had not happened. Run every check
            // that is side-effect free; only `execute` is skipped.
            if let Err(err) = guard_rls_bypass_operation(&req.operation, &req.spec_json) {
                return self.record_grpc("GenericDispatch", started, Err(err));
            }
            let resolved_backend = match runtime
                .resolve_backend_selector_for_project(&req.backend, &metadata_context.project_id)
            {
                Ok(resolved) => resolved,
                Err(err) => return self.record_grpc("GenericDispatch", started, Err(err)),
            };
            let active_catalog = self.catalog.active_for(&metadata_context.project_id);
            let compiled_dispatch = match compile_neutral_ir_dispatch(
                &resolved_backend.backend,
                resolved_backend.instance.as_deref(),
                &metadata_context,
                &active_catalog.manifest,
                &req.operation,
                &req.spec_json,
            ) {
                Ok(compiled) => compiled,
                Err(err) => return self.record_grpc("GenericDispatch", started, Err(err)),
            };
            if compiled_dispatch.is_none()
                && let Err(err) =
                    enforce_raw_dispatch_gate(&resolved_backend.backend, self.metrics.as_ref())
            {
                return self.record_grpc("GenericDispatch", started, Err(err));
            }
            return self.record_grpc(
                "GenericDispatch",
                started,
                Ok(Response::new(GenericDispatchResponse {
                    backend: req.backend.clone(),
                    operation: req.operation.clone(),
                    resource_uri: req.resource_uri.clone(),
                    result_json: serde_json::json!({
                        "dry_run": true,
                        "execution_plan": {
                            "pipeline": [
                                "extract_security_context",
                                "authorize",
                                "check_capability",
                                "resolve_backend_selector",
                                "guard_rls_bypass_operation",
                                "compile_neutral_ir_dispatch",
                                "enforce_raw_dispatch_gate",
                                "admit_generic_dispatch_channel",
                                "resolve_dispatch_executor",
                                "execute"
                            ],
                            // Every step above through `enforce_raw_dispatch_gate`
                            // was actually evaluated for this request; the rest are
                            // what a real call would do next.
                            "verified_through": "enforce_raw_dispatch_gate",
                            "ir_mediated": compiled_dispatch.is_some(),
                            "backend": resolved_backend.backend,
                            "instance": resolved_backend.instance,
                            "operation": req.operation,
                            "resource_kind": req.resource_kind,
                            "resource_name": req.resource_name,
                            "resource_uri": req.resource_uri,
                            "write_like": matches!(
                                req.operation.as_str(),
                                "ensure_resource" | "drop_resource" | "mutate" | "transaction" | "put_object" | "delete_object"
                            ),
                            "requires_scope": "udb:dispatch or udb:admin",
                            "channel": "generic_dispatch"
                        },
                        "resource_name": req.resource_name,
                        "idempotency_key": req.idempotency_key,
                    })
                    .to_string(),
                    ..Default::default()
                })),
            );
        }
        // Run through the single shared backend-dispatch core (also used by the
        // typed cache/document/graph/time-series/analytical RPCs).
        // Route write-like operations to a write instance (mirrors the dry-run
        // `write_like` above); read-only ops stay on read instances.
        let write_like = matches!(
            req.operation.as_str(),
            "ensure_resource"
                | "drop_resource"
                | "mutate"
                | "transaction"
                | "put_object"
                | "delete_object"
        );
        let result: Result<String, tonic::Status> = self
            .execute_backend_operation(
                &metadata_context,
                &req.backend,
                write_like,
                req.operation.clone(),
                req.resource_name.clone(),
                req.spec_json.clone(),
            )
            .await;
        let response = match result {
            Ok(result_json) => GenericDispatchResponse {
                backend: req.backend,
                operation: req.operation,
                result_json,
                ..Default::default()
            },
            Err(err) => return self.record_grpc("GenericDispatch", started, Err(err)),
        };
        self.record_grpc("GenericDispatch", started, Ok(Response::new(response)))
            .map(|response| self.with_catalog_response_headers(response, &response_context))
    }

    /// Single shared backend-dispatch core. Resolves the executor for `backend`
    /// in the request's project, then runs `operation` (`query`/`mutate`/
    /// `search`/`ensure_resource`/… with `resource_name`/`spec_json` as needed)
    /// through it, scoped to the GenericDispatch channel + circuit breaker, and
    /// returns the executor's raw JSON result.
    ///
    /// `generic_dispatch_inner` and the typed cache/document/graph/time-series/
    /// analytical RPC handlers all funnel through this — there is no second
    /// dispatch implementation. Callers do their own auth/scope checks and map
    /// the returned JSON into their response type.
    pub(crate) async fn execute_backend_operation(
        &self,
        context: &crate::RequestContext,
        backend: &str,
        write: bool,
        operation: String,
        resource_name: String,
        spec_json: String,
    ) -> Result<String, tonic::Status> {
        self.execute_backend_operation_keyed(
            context,
            None,
            backend,
            write,
            operation,
            resource_name,
            spec_json,
        )
        .await
    }

    /// [`Self::execute_backend_operation`] with the KEY tenant set apart from
    /// the caller. `key_tenant` replaces the caller's tenant only where keys are
    /// built (the IR compile, the raw-spec key scoping and the executor's key
    /// namespace); admission, the read fence and the channel stay charged to the
    /// caller. The typed cache RPCs pass the shared-tenant marker here for a
    /// `shared` request, after checking the caller may address the shared
    /// namespace. `None` is the ordinary caller-keyed dispatch.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_backend_operation_keyed(
        &self,
        context: &crate::RequestContext,
        key_tenant: Option<&str>,
        backend: &str,
        write: bool,
        operation: String,
        resource_name: String,
        spec_json: String,
    ) -> Result<String, tonic::Status> {
        guard_rls_bypass_operation(&operation, &spec_json)?;
        let key_context_owned;
        let key_context: &crate::RequestContext = match key_tenant {
            Some(tenant) => {
                let mut keyed = context.clone();
                keyed.tenant_id = tenant.to_string();
                key_context_owned = keyed;
                &key_context_owned
            }
            None => context,
        };
        let runtime = self.runtime_snapshot();
        let resolved_backend =
            runtime.resolve_backend_selector_for_project(backend, &context.project_id)?;
        let active_catalog = self.catalog.active_for(&context.project_id);
        let compiled_dispatch = compile_neutral_ir_dispatch(
            &resolved_backend.backend,
            resolved_backend.instance.as_deref(),
            key_context,
            &active_catalog.manifest,
            &operation,
            &spec_json,
        )?;
        // item 2.1 — IR mediated-by-default. When the request carried no `ir`
        // envelope, `compiled_dispatch` is None and the raw `spec_json` would flow
        // straight to the executor with no tenant/predicate injection. For backends
        // that HAVE a neutral-IR compiler this raw fall-through is now the gated
        // exception: blocked (fail-closed) in production, counted in dev.
        let traversal_spec = if compiled_dispatch.is_none() {
            scoped_graph_traversal_spec(
                &resolved_backend.backend,
                &operation,
                key_context,
                &spec_json,
            )?
        } else {
            None
        };
        let spec_json = if let Some(traversal_spec) = traversal_spec {
            // A typed graph traversal is broker-built Cypher scoped to the
            // verified tenant/project on every node and relationship, so it
            // is mediated and skips the raw-dispatch gate.
            traversal_spec
        } else if compiled_dispatch.is_none() {
            enforce_raw_dispatch_gate(&resolved_backend.backend, self.metrics.as_ref())?;
            // Raw specs never carry the broker-internal `compiler_mediated`
            // marker, and raw KV/object keys are forced under the caller's
            // tenant namespace (the same scheme as the IR / typed paths).
            harden_raw_dispatch_spec(
                &resolved_backend.backend,
                &operation,
                key_context,
                spec_json,
            )?
        } else {
            spec_json
        };
        let operation = compiled_dispatch
            .as_ref()
            .map(|compiled| compiled.operation.clone())
            .unwrap_or(operation);
        let resource_name = compiled_dispatch
            .as_ref()
            .and_then(|compiled| compiled.resource_name.clone())
            .unwrap_or(resource_name);
        let spec_json = compiled_dispatch
            .as_ref()
            .map(|compiled| compiled.spec_json.clone())
            .unwrap_or(spec_json);
        let write = if compiled_dispatch.is_some() {
            matches!(
                operation.as_str(),
                "ensure_resource"
                    | "drop_resource"
                    | "mutate"
                    | "transaction"
                    | "put_object"
                    | "delete_object"
            )
        } else {
            write
        };
        let target = runtime.backend_executor_for_project(
            &resolved_backend.backend,
            resolved_backend.instance.as_deref(),
            &context.project_id,
        )?;
        let breaker_backend = target.backend.clone();
        let breaker_instance = target.instance.clone();
        let mut admission_context = context.clone();
        admission_context.target_backend = target.backend.clone();
        admission_context.target_instance = target.instance.clone().unwrap_or_default();
        // 03.3.5.1: honour the read fence on the generic non-PG read chokepoint.
        // Gate on `!write` so mutations (mutate/put_object/ensure_resource/...)
        // never pay the wait, and restrict to the read operations. Empty fences
        // short-circuit (keyless reads stay free); a hard-fail mode errors; a
        // soft stale warning is discarded (raw-JSON dispatch has no warning
        // channel).
        if !write
            && matches!(
                operation.as_str(),
                "query" | "search" | "get_object" | "list_resources"
            )
        {
            let _ = runtime
                .enforce_read_fence(
                    &admission_context,
                    &target.backend,
                    target.instance.as_deref().unwrap_or("selected"),
                )
                .await?;
        }
        // The executor derives its key namespace from the context it is built
        // with, so it gets the key tenant; everything else stays the caller's.
        let mut executor_context = admission_context.clone();
        executor_context.tenant_id = key_context.tenant_id.clone();
        let executor = runtime.resolve_dispatch_executor(
            &target.backend,
            target.instance.as_deref(),
            write,
            tonic::Code::FailedPrecondition,
            Some(&executor_context),
        )?;
        let dispatch_backend = breaker_backend.clone();
        let result = self
            .execute_with_channel_scoped(
                crate::runtime::channels::OperationChannel::GenericDispatch,
                Some(&admission_context),
                Some(&breaker_backend),
                || async move {
                    use crate::runtime::executors::{
                        BackendExecutor, BackendHealth, MutationExecutor, ObjectExecutor,
                        QueryExecutor, ResourceAdminExecutor, SearchExecutor,
                    };
                    use futures::FutureExt as _;
                    // A single backend executor RPC must NEVER abort
                    // the whole broker. Run the dispatch inside catch_unwind so a Rust
                    // panic in any executor (e.g. the ClickHouse insert/HTTP path under
                    // concurrent load) fails ONLY this request as `Internal` — the
                    // process and both listeners stay up. The panic hook (C1) still
                    // logs+flushes the panic location before catch_unwind converts it.
                    let panic_backend = dispatch_backend.clone();
                    let panic_operation = operation.clone();
                    let dispatch = async move {
                    match operation.as_str() {
                        "ping" => executor
                            .ping()
                            .await
                            .map(|_| r#"{"status":"ok"}"#.to_string())
                            .map_err(|err| {
                                crate::runtime::executor_utils::backend_transport_status(
                                    &dispatch_backend,
                                    "ping",
                                    err,
                                )
                            }),
                        "probe" => match executor.probe().await {
                            Ok(probe) => serde_json::to_string(&probe)
                                .map_err(|e| {
                                    generic_dispatch_internal_status(
                                        &dispatch_backend,
                                        "probe",
                                        e.to_string(),
                                    )
                                }),
                            Err(status) => Err(status),
                        },
                        "ensure_resource" => executor
                            .ensure_resource(&resource_name, &spec_json)
                            .await
                            .map(|_| r#"{"status":"ok"}"#.to_string()),
                        "drop_resource" => executor
                            .drop_resource(&resource_name)
                            .await
                            .map(|_| r#"{"status":"ok"}"#.to_string()),
                        "list_resources" => match executor.list_resources().await {
                            Ok(list) => serde_json::to_string(&list)
                                .map_err(|e| {
                                    generic_dispatch_internal_status(
                                        &dispatch_backend,
                                        "list_resources",
                                        e.to_string(),
                                    )
                                }),
                            Err(status) => Err(status),
                        },
                        "query" => executor.query(&spec_json).await,
                        "mutate" => executor.mutate(&spec_json).await,
                        "transaction" => executor.transaction(&spec_json).await,
                        "search" => executor.search(&spec_json).await,
                        "get_object" => executor.get_object(&spec_json).await.map(|bytes| {
                            use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
                            serde_json::json!({
                                "data_base64": B64.encode(&bytes),
                                "bytes": bytes.len()
                            })
                            .to_string()
                        }),
                        "put_object" => {
                            let spec_value: serde_json::Value =
                                serde_json::from_str(&spec_json).map_err(|err| {
                                    handlers_data_invalid_field(
                                        "spec_json",
                                        "put_object spec_json must be valid JSON",
                                        format!("put_object spec_json must be valid JSON: {err}"),
                                    )
                                })?;
                            let bytes =
                                crate::runtime::executor_utils::object_bytes_from_json(&spec_value)?;
                            executor.put_object(&spec_json, bytes).await
                        }
                        "delete_object" => executor
                            .delete_object(&spec_json)
                            .await
                            .map(|_| r#"{"status":"ok"}"#.to_string()),
                        other => Err(handlers_data_invalid_field(
                            "operation",
                            "must be one of ping, probe, ensure_resource, drop_resource, list_resources, query, mutate, transaction, search, get_object, put_object, or delete_object",
                            format!(
                                "unknown operation '{other}'; allowed: ping, probe, ensure_resource, drop_resource, list_resources, query, mutate, transaction, search, get_object, put_object, delete_object"
                            ),
                        )),
                    }
                    };
                    std::panic::AssertUnwindSafe(dispatch)
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|_| {
                            Err(generic_dispatch_internal_status(
                                &panic_backend,
                                panic_operation,
                                "backend operation panicked; request failed (broker stayed up)",
                            ))
                        })
                },
            )
            .await;
        runtime.record_backend_result(
            &breaker_backend,
            breaker_instance.as_deref(),
            result.is_ok(),
        );
        result
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CompiledDispatchRequest {
    pub(crate) operation: String,
    pub(crate) spec_json: String,
    pub(crate) resource_name: Option<String>,
}

// The per-backend raw-dispatch opt-out env resolution lives in
// `crate::runtime::config::raw_dispatch_opt_out` (the startup/config boundary) so
// this hot-path handler file carries NO env reads — the `connection_manager`
// hot-path + env-confinement guards forbid `std::env` access in `handlers_*.rs`.

/// item 2.1 — gate the raw (un-mediated) generic-dispatch fall-through.
///
/// `backend` is the resolved canonical backend token. Behaviour:
/// * Non-mediated backends (KV / object stores with no neutral-IR compiler):
///   unchanged — raw dispatch is the only path, so it is always allowed.
/// * Mediated backends in **production** (`SecurityConfig::is_production()`):
///   raw dispatch is BLOCKED with `failed_precondition` unless the operator set
///   `UDB_DISPATCH_ALLOW_RAW_<BACKEND>` truthy.
/// * Mediated backends in **dev** (non-production): allowed, but increments
///   `udb_raw_dispatch_total{backend}` so drift off the mediated path is visible.
fn enforce_raw_dispatch_gate(
    backend: &str,
    metrics: &dyn crate::metrics::MetricsRecorder,
) -> Result<(), Status> {
    let Some(kind) = crate::backend::BackendKind::from_token(backend) else {
        // No recognised kind ⇒ no compiler ⇒ nothing to mediate around.
        return Ok(());
    };
    raw_dispatch_decision(
        &kind,
        crate::runtime::security::SecurityConfig::current().is_production(),
        crate::runtime::config::raw_dispatch_opt_out(backend),
        metrics,
    )
}

/// Pure decision core for the raw-dispatch gate, separated from the global env /
/// `SecurityConfig` reads so the policy is unit-testable without touching process
/// state. See [`enforce_raw_dispatch_gate`] for the resolved-from-globals wrapper.
fn raw_dispatch_decision(
    kind: &crate::backend::BackendKind,
    is_production: bool,
    opt_out: bool,
    metrics: &dyn crate::metrics::MetricsRecorder,
) -> Result<(), Status> {
    // Only gate backends that are compiler-mediated on the DATA-PLANE path
    // (`compiler_mediated_runtime_path_wired` = the single source from 2.3, which
    // already excludes KV/object stores like redis/memcached/s3 where raw IS the
    // legitimate path). Using the bare `is_mediated_backend` here would wrongly
    // gate KV backends that merely have a compiler arm.
    if !crate::backend::plugin::compiler_mediated_runtime_path_wired(kind) {
        return Ok(());
    }
    if opt_out {
        return Ok(());
    }
    if is_production {
        return Err(raw_dispatch_disabled_status(kind));
    }
    // Dev mode: permit the raw path but never silently — a raw spec carries
    // no broker-injected tenant/project scope, so record the drift AND warn.
    metrics.inc_raw_dispatch_total(kind.as_str());
    tracing::warn!(
        backend = %kind.as_str(),
        "raw (un-mediated) dispatch executed without broker tenant scoping; \
         blocked in production unless the per-backend opt-out is set — send an \
         `ir` envelope (or a typed store RPC on a manifest entity) instead"
    );
    Ok(())
}

/// Hardening applied to every RAW (un-compiled) dispatch spec before it
/// reaches an executor:
///
/// * `compiler_mediated` is stripped. It is a broker-internal marker that only
///   the IR compilation path sets; executors use it to admit compiler-shaped
///   DDL/mutations (e.g. Cassandra CREATE/DROP, ClickHouse compiled
///   mutations), so a caller must never be able to assert it.
/// * Redis / Memcached keys (`key`, `keys`, `pattern`) are forced under the
///   caller's `udb:{project}:{tenant}:` namespace — the same namespace the
///   KV IR compilers write under.
/// * S3 / MinIO object keys (`key`, `object_key`) are forced under
///   `__udb_t/{tenant}/` — the same scheme as the typed object RPCs.
///
/// * Cassandra `{table, rows}` writes get the verified tenant/project as a
///   broker-owned `scope`, stamped into the table's tenant/project columns
///   by the executor.
///
/// KV/object/row scoping fails closed (`tenant_scope_required`) for an
/// authenticated non-admin caller whose verified tenant is empty, instead of
/// falling back to a shared namespace.
fn harden_raw_dispatch_spec(
    backend: &str,
    operation: &str,
    context: &crate::RequestContext,
    spec_json: String,
) -> Result<String, Status> {
    let enforce_tenant = confined_to_tenant(context);
    harden_raw_dispatch_spec_with(backend, operation, context, enforce_tenant, spec_json)
}

/// Whether a dispatch must stay inside one tenant. Judged from the verified request
/// context: the data listener installs no claim context, so a guard that asks
/// `method_security` for one never holds here.
fn confined_to_tenant(context: &crate::RequestContext) -> bool {
    !crate::runtime::service::method_security::has_cross_tenant_platform_authority(
        &context.tenant_id,
        &context.project_id,
        &context.scopes,
        &[],
    )
}

/// Pure core of [`harden_raw_dispatch_spec`] (who is confined is decided outside,
/// so the policy is unit-testable).
fn harden_raw_dispatch_spec_with(
    backend: &str,
    operation: &str,
    context: &crate::RequestContext,
    enforce_tenant: bool,
    spec_json: String,
) -> Result<String, Status> {
    use crate::backend::BackendKind;
    let kind = BackendKind::from_token(backend);
    let kv = matches!(kind, Some(BackendKind::Redis | BackendKind::Memcached));
    // Azure Blob and GCS take the verb from the spec, so every operation of
    // theirs addresses an object.
    let object = (matches!(kind, Some(BackendKind::S3 | BackendKind::Minio))
        && matches!(operation, "get_object" | "put_object" | "delete_object"))
        || matches!(kind, Some(BackendKind::AzureBlob | BackendKind::Gcs));
    // Always decode before deciding: a substring check on the raw text misses
    // JSON-escaped spellings of the marker (e.g. `compiler\u005fmediated`),
    // which serde decodes to the real key on the executor side.
    let mut spec: serde_json::Value = serde_json::from_str(&spec_json).map_err(|err| {
        handlers_data_invalid_field(
            "spec_json",
            "must be valid dispatch JSON",
            format!("invalid spec_json: {err}"),
        )
    })?;
    let serde_json::Value::Object(map) = &mut spec else {
        // Not an object: there is nothing to scope or strip; the executor
        // rejects the shape itself.
        return Ok(spec_json);
    };
    // Executors read the marker from the top-level object only (Cassandra
    // `is_compiler_mediated_dispatch`, ClickHouse `mutate`).
    let stripped = map.remove("compiler_mediated").is_some();
    // Cassandra `{table, rows}` writes (the typed TimeSeriesWrite shape for a
    // non-manifest table) carry no IR, so the broker stamps the verified
    // scope onto the spec; the executor writes it into the table's
    // tenant/project columns. Any caller-supplied `scope` is replaced.
    let cassandra_rows = matches!(kind, Some(BackendKind::Cassandra))
        && operation == "mutate"
        && map.contains_key("rows")
        && !map.contains_key("sql");
    if cassandra_rows {
        if enforce_tenant && context.tenant_id.trim().is_empty() {
            return Err(crate::runtime::executor_utils::policy_status(
                "generic_dispatch_raw_dispatch",
                "tenant_scope_required",
                "raw cassandra row write requires a verified tenant: an empty tenant would \
                 write rows no tenant owns",
            ));
        }
        map.insert(
            "scope".to_string(),
            serde_json::json!({
                "tenant_id": context.tenant_id.trim(),
                "project_id": context.project_id.trim(),
                "require_tenant": enforce_tenant,
            }),
        );
        return Ok(spec.to_string());
    }
    // Neo4j scoped node/edge mutations key on the `scope` they carry; a raw
    // caller must never choose it (that would write into, or delete from,
    // another tenant's graph). The broker replaces it with the verified scope.
    let neo4j_scoped = matches!(kind, Some(BackendKind::Neo4j))
        && operation == "mutate"
        && map
            .get("operation")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|op| {
                matches!(
                    op,
                    "create_node" | "upsert_node" | "delete_node" | "upsert_edge" | "delete_edge"
                )
            });
    if neo4j_scoped {
        if enforce_tenant && context.tenant_id.trim().is_empty() {
            return Err(crate::runtime::executor_utils::policy_status(
                "generic_dispatch_raw_dispatch",
                "tenant_scope_required",
                "raw neo4j node/edge mutation requires a verified tenant: an empty tenant \
                 would address unscoped graph records",
            ));
        }
        let mut scope = serde_json::Map::new();
        for (field, value) in [
            ("_tenant_id", context.tenant_id.trim()),
            ("_project_id", context.project_id.trim()),
        ] {
            if !value.is_empty() {
                scope.insert(field.to_string(), serde_json::json!(value));
            }
        }
        map.insert("scope".to_string(), serde_json::Value::Object(scope));
        return Ok(spec.to_string());
    }
    if !kv && !object {
        // Nothing else to rewrite: an untouched spec passes through
        // byte-for-byte.
        return Ok(if stripped {
            spec.to_string()
        } else {
            spec_json
        });
    }
    if enforce_tenant && context.tenant_id.trim().is_empty() {
        return Err(crate::runtime::executor_utils::policy_status(
            "generic_dispatch_raw_dispatch",
            "tenant_scope_required",
            format!(
                "raw {backend} dispatch requires a verified tenant: keys are tenant-namespaced \
                     and an empty tenant would address a shared namespace"
            ),
        ));
    }
    if kv {
        let namespace = raw_kv_namespace(&context.project_id, &context.tenant_id);
        for field in ["key", "pattern"] {
            if let Some(serde_json::Value::String(raw)) = map.get_mut(field) {
                let scoped = scope_raw_kv_key(&namespace, raw);
                *raw = scoped;
            }
        }
        if let Some(serde_json::Value::Array(keys)) = map.get_mut("keys") {
            for key in keys.iter_mut() {
                if let serde_json::Value::String(raw) = key {
                    let scoped = scope_raw_kv_key(&namespace, raw);
                    *raw = scoped;
                }
            }
        }
    } else {
        let names_an_object = ["key", "object_key", "blob", "object"].iter().any(|field| {
            map.get(*field)
                .and_then(serde_json::Value::as_str)
                .is_some_and(|key| !key.trim().is_empty())
        });
        if !context.tenant_id.trim().is_empty()
            && !names_an_object
            && matches!(kind, Some(BackendKind::AzureBlob | BackendKind::Gcs))
        {
            // Without a key the request addresses the whole container.
            return Err(handlers_data_invalid_field(
                "spec_json",
                "must name an object",
                format!("raw {backend} dispatch must name an object key"),
            ));
        }
        // `blob` (Azure) and `object` (GCS) are the names their executors read.
        for field in ["key", "object_key", "blob", "object"] {
            if let Some(serde_json::Value::String(raw)) = map.get_mut(field) {
                let scoped = crate::runtime::executor_utils::tenant_scoped_object_key(context, raw);
                *raw = scoped;
            }
        }
    }
    Ok(spec.to_string())
}

/// The typed, tenant-scoped graph traversal (`GraphQuery.traversal`): a Neo4j
/// `query` spec carrying a `traversal` object. The spec is rebuilt from the
/// traversal alone plus the broker-stamped scope (the verified tenant and the
/// caller's project), so a caller can neither choose the scope nor smuggle a
/// free-text `cypher` past the raw-dispatch gate alongside it. `Ok(None)` means
/// the spec is not a traversal. A traversal always requires a verified tenant.
fn scoped_graph_traversal_spec(
    backend: &str,
    operation: &str,
    context: &crate::RequestContext,
    spec_json: &str,
) -> Result<Option<String>, Status> {
    if !matches!(
        crate::backend::BackendKind::from_token(backend),
        Some(crate::backend::BackendKind::Neo4j)
    ) || operation != "query"
    {
        return Ok(None);
    }
    let Ok(serde_json::Value::Object(spec)) = serde_json::from_str::<serde_json::Value>(spec_json)
    else {
        return Ok(None);
    };
    let Some(traversal) = spec.get("traversal") else {
        return Ok(None);
    };
    if spec.contains_key("cypher") || spec.contains_key("label") {
        return Err(handlers_data_invalid_field(
            "spec_json",
            "a graph traversal must not also carry cypher or label",
            "graph traversal spec must not also carry a free-text cypher or label query",
        ));
    }
    let tenant_id = context.tenant_id.trim();
    if tenant_id.is_empty() {
        return Err(crate::runtime::executor_utils::policy_status(
            "graph_traversal",
            "tenant_scope_required",
            "graph traversal requires a verified tenant: every node and relationship it reaches is filtered by tenant",
        ));
    }
    let project_id = crate::runtime::projection::task_project_id(&context.project_id);
    Ok(Some(
        serde_json::json!({
            "traversal": traversal,
            "scope": {
                "_tenant_id": tenant_id,
                "_project_id": project_id,
                "unset_project_is_default":
                    project_id == crate::runtime::catalog::DEFAULT_PROJECT_ID,
            },
        })
        .to_string(),
    ))
}

/// `udb:{project}:{tenant}:` — the key namespace the Redis / Memcached IR
/// compilers emit (empty ids fall back to `default`, as the compilers do).
fn raw_kv_namespace(project_id: &str, tenant_id: &str) -> String {
    let or_default = |value: &str| {
        if value.trim().is_empty() {
            "default".to_string()
        } else {
            value.to_string()
        }
    };
    format!("udb:{}:{}:", or_default(project_id), or_default(tenant_id))
}

/// Force a raw KV key (or SCAN pattern) under `namespace`. A key already in
/// the namespace is unchanged (idempotent); any other key — including one
/// naming another tenant's namespace — is nested beneath ours, so it can only
/// ever address the caller's own keys.
fn scope_raw_kv_key(namespace: &str, key: &str) -> String {
    if key.starts_with(namespace) {
        key.to_string()
    } else {
        format!("{namespace}{key}")
    }
}

fn compile_neutral_ir_dispatch(
    backend: &str,
    instance: Option<&str>,
    context: &crate::RequestContext,
    manifest: &CatalogManifest,
    requested_operation: &str,
    spec_json: &str,
) -> Result<Option<CompiledDispatchRequest>, Status> {
    let spec: serde_json::Value = serde_json::from_str(spec_json).map_err(|err| {
        handlers_data_invalid_field(
            "spec_json",
            "must be valid dispatch JSON",
            format!("invalid spec_json: {err}"),
        )
    })?;
    let Some(ir) = spec
        .get("ir")
        .or_else(|| spec.get("neutral_ir"))
        .or_else(|| spec.get("logical_operation"))
    else {
        return Ok(None);
    };
    let Some(kind) = crate::backend::BackendKind::from_token(backend) else {
        return Err(handlers_data_invalid_field(
            "backend",
            "must identify a backend with a neutral-IR compiler",
            format!("backend '{backend}' has no neutral-IR compiler"),
        ));
    };
    let ir_op = ir
        .get("op")
        .or_else(|| ir.get("operation"))
        .or_else(|| spec.get("ir_op"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            handlers_data_invalid_field(
                "ir.op",
                "neutral IR dispatch requires an operation",
                "neutral IR dispatch requires `ir.op`",
            )
        })?;
    let payload = ir_payload(ir)?;
    let mut ctx = crate::ir::compile::CompileContext::new(manifest)
        .with_tenant(&context.tenant_id)
        .with_project(&context.project_id)
        // A caller with an empty tenant gets `tenant_scope_required` instead of a
        // silent full-table read, unless it is a platform admin.
        .enforcing_tenant_scope(confined_to_tenant(context));
    if let Some(instance) = instance.filter(|value| !value.trim().is_empty()) {
        ctx = ctx.with_instance(instance);
    }
    let (rendering, family) = compile_ir_payload(&kind, ir_op, payload, &ctx)?;
    let compiled = compiled_rendering_to_dispatch(&rendering, family)?;
    if !requested_operation.trim().is_empty() && requested_operation != compiled.operation {
        tracing::debug!(
            backend = %backend,
            requested_operation = %requested_operation,
            compiled_operation = %compiled.operation,
            ir_op = %ir_op,
            "neutral IR dispatch operation rewritten after compilation"
        );
    }
    Ok(Some(compiled))
}

fn ir_payload(ir: &serde_json::Value) -> Result<serde_json::Value, Status> {
    if let Some(payload) = ir.get("request").or_else(|| ir.get("body")) {
        return Ok(payload.clone());
    }
    let serde_json::Value::Object(map) = ir else {
        return Err(handlers_data_invalid_field(
            "ir",
            "neutral IR dispatch body must be an object",
            "neutral IR dispatch `ir` must be an object",
        ));
    };
    let mut payload = map.clone();
    payload.remove("op");
    payload.remove("operation");
    Ok(serde_json::Value::Object(payload))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogicalOpFamily {
    Read,
    Write,
    Update,
    Delete,
    Search,
    ResourceOp,
    Aggregate,
}

fn compile_ir_payload(
    kind: &crate::backend::BackendKind,
    ir_op: &str,
    payload: serde_json::Value,
    ctx: &crate::ir::compile::CompileContext<'_>,
) -> Result<(crate::ir::compile::CompiledRendering, LogicalOpFamily), Status> {
    use crate::ir::compile::{CompileOperation, compile_for_backend};
    let compile = |op: CompileOperation<'_>| {
        compile_for_backend(kind, op, ctx)
            .ok_or_else(|| neutral_ir_compiler_unavailable_status(kind, "neutral_ir_dispatch"))?
            .map_err(neutral_ir_compile_failed_status)
    };
    match ir_op.trim().to_ascii_lowercase().as_str() {
        "read" | "query" => {
            let op: crate::ir::LogicalRead = serde_json::from_value(payload).map_err(|err| {
                handlers_data_invalid_field(
                    "ir",
                    "must be a valid LogicalRead payload",
                    format!("invalid LogicalRead: {err}"),
                )
            })?;
            Ok((compile(CompileOperation::Read(&op))?, LogicalOpFamily::Read))
        }
        "write" | "upsert" | "mutate" => {
            let op: crate::ir::LogicalWrite = serde_json::from_value(payload).map_err(|err| {
                handlers_data_invalid_field(
                    "ir",
                    "must be a valid LogicalWrite payload",
                    format!("invalid LogicalWrite: {err}"),
                )
            })?;
            Ok((
                compile(CompileOperation::Write(&op))?,
                LogicalOpFamily::Write,
            ))
        }
        "update" => {
            let op: crate::ir::LogicalUpdate = serde_json::from_value(payload).map_err(|err| {
                handlers_data_invalid_field(
                    "ir",
                    "must be a valid LogicalUpdate payload",
                    format!("invalid LogicalUpdate: {err}"),
                )
            })?;
            Ok((
                compile(CompileOperation::Update(&op))?,
                LogicalOpFamily::Update,
            ))
        }
        "delete" => {
            let op: crate::ir::LogicalDelete = serde_json::from_value(payload).map_err(|err| {
                handlers_data_invalid_field(
                    "ir",
                    "must be a valid LogicalDelete payload",
                    format!("invalid LogicalDelete: {err}"),
                )
            })?;
            Ok((
                compile(CompileOperation::Delete(&op))?,
                LogicalOpFamily::Delete,
            ))
        }
        "search" => {
            let op: crate::ir::LogicalSearch = serde_json::from_value(payload).map_err(|err| {
                handlers_data_invalid_field(
                    "ir",
                    "must be a valid LogicalSearch payload",
                    format!("invalid LogicalSearch: {err}"),
                )
            })?;
            Ok((
                compile(CompileOperation::Search(&op))?,
                LogicalOpFamily::Search,
            ))
        }
        "resource_op" | "resource" => {
            let op: crate::ir::LogicalResourceOp =
                serde_json::from_value(payload).map_err(|err| {
                    handlers_data_invalid_field(
                        "ir",
                        "must be a valid LogicalResourceOp payload",
                        format!("invalid LogicalResourceOp: {err}"),
                    )
                })?;
            // INJ2: allowlist every identifier BEFORE compile — the catalog LIST
            // and DDL paths inline resource_name/schema/table/column/type verbatim,
            // so a quote/semicolon here is a confirmed SQL injection. Central guard
            // closes it for all backends at once.
            op.validate_identifiers().map_err(|msg| {
                handlers_data_invalid_field(
                    "ir",
                    "resource-op identifiers must be plain, unquoted tokens",
                    msg,
                )
            })?;
            Ok((
                compile(CompileOperation::ResourceOp(&op))?,
                LogicalOpFamily::ResourceOp,
            ))
        }
        "aggregate" => {
            let op: crate::ir::LogicalAggregate =
                serde_json::from_value(payload).map_err(|err| {
                    handlers_data_invalid_field(
                        "ir",
                        "must be a valid LogicalAggregate payload",
                        format!("invalid LogicalAggregate: {err}"),
                    )
                })?;
            Ok((
                compile(CompileOperation::Aggregate(&op))?,
                LogicalOpFamily::Aggregate,
            ))
        }
        other => Err(handlers_data_invalid_field(
            "ir.op",
            "must be a supported neutral IR operation",
            format!("unsupported neutral IR op '{other}'"),
        )),
    }
}

pub(crate) fn compile_logical_read_dispatch(
    kind: &crate::backend::BackendKind,
    op: &crate::ir::LogicalRead,
    ctx: &crate::ir::compile::CompileContext<'_>,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::ir::compile::{CompileOperation, compile_for_backend};
    let rendering = compile_for_backend(kind, CompileOperation::Read(op), ctx)
        .ok_or_else(|| neutral_ir_compiler_unavailable_status(kind, "compile_logical_read"))?
        .map_err(neutral_ir_compile_failed_status)?;
    compiled_rendering_to_dispatch(&rendering, LogicalOpFamily::Read)
}

pub(crate) fn compile_logical_write_dispatch(
    kind: &crate::backend::BackendKind,
    op: &crate::ir::LogicalWrite,
    ctx: &crate::ir::compile::CompileContext<'_>,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::ir::compile::{CompileOperation, compile_for_backend};
    let rendering = compile_for_backend(kind, CompileOperation::Write(op), ctx)
        .ok_or_else(|| neutral_ir_compiler_unavailable_status(kind, "compile_logical_write"))?
        .map_err(neutral_ir_compile_failed_status)?;
    compiled_rendering_to_dispatch(&rendering, LogicalOpFamily::Write)
}

#[allow(dead_code)]
pub(crate) fn compile_logical_update_dispatch(
    kind: &crate::backend::BackendKind,
    op: &crate::ir::LogicalUpdate,
    ctx: &crate::ir::compile::CompileContext<'_>,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::ir::compile::{CompileOperation, compile_for_backend};
    let rendering = compile_for_backend(kind, CompileOperation::Update(op), ctx)
        .ok_or_else(|| neutral_ir_compiler_unavailable_status(kind, "compile_logical_update"))?
        .map_err(neutral_ir_compile_failed_status)?;
    compiled_rendering_to_dispatch(&rendering, LogicalOpFamily::Update)
}

pub(crate) fn compile_logical_aggregate_dispatch(
    kind: &crate::backend::BackendKind,
    op: &crate::ir::LogicalAggregate,
    ctx: &crate::ir::compile::CompileContext<'_>,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::ir::compile::{CompileOperation, compile_for_backend};
    let rendering = compile_for_backend(kind, CompileOperation::Aggregate(op), ctx)
        .ok_or_else(|| neutral_ir_compiler_unavailable_status(kind, "compile_logical_aggregate"))?
        .map_err(neutral_ir_compile_failed_status)?;
    compiled_rendering_to_dispatch(&rendering, LogicalOpFamily::Aggregate)
}

#[allow(dead_code)]
pub(crate) fn compile_logical_delete_dispatch(
    kind: &crate::backend::BackendKind,
    op: &crate::ir::LogicalDelete,
    ctx: &crate::ir::compile::CompileContext<'_>,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::ir::compile::{CompileOperation, compile_for_backend};
    let rendering = compile_for_backend(kind, CompileOperation::Delete(op), ctx)
        .ok_or_else(|| neutral_ir_compiler_unavailable_status(kind, "compile_logical_delete"))?
        .map_err(neutral_ir_compile_failed_status)?;
    compiled_rendering_to_dispatch(&rendering, LogicalOpFamily::Delete)
}

fn compiled_rendering_to_dispatch(
    rendering: &crate::ir::compile::CompiledRendering,
    family: LogicalOpFamily,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::backend::BackendKind;
    use crate::ir::compile::{CompiledRendering, KeyValueOp, ObjectOp};
    match rendering {
        CompiledRendering::Sql {
            backend,
            statement,
            params,
        } => {
            let sql = if matches!(backend, BackendKind::Clickhouse) {
                inline_sql_params(statement, params)?
            } else {
                statement.clone()
            };
            let params_json = if matches!(backend, BackendKind::Clickhouse) {
                Vec::new()
            } else {
                params.iter().map(logical_value_to_json).collect::<Vec<_>>()
            };
            let param_types = if matches!(backend, BackendKind::Postgres) {
                postgres_param_types(statement, params)
            } else {
                Vec::new()
            };
            let operation = if matches!(
                family,
                LogicalOpFamily::Read | LogicalOpFamily::Search | LogicalOpFamily::Aggregate
            ) {
                "query"
            } else {
                "mutate"
            };
            let mut spec = serde_json::json!({
                "sql": sql,
                "params": params_json,
                "compiler_mediated": true,
            });
            if !param_types.is_empty() {
                spec["param_types"] = serde_json::json!(param_types);
            }
            Ok(CompiledDispatchRequest {
                operation: operation.to_string(),
                spec_json: spec.to_string(),
                resource_name: None,
            })
        }
        CompiledRendering::Json {
            backend,
            method,
            path,
            body,
        } => json_rendering_to_dispatch(backend, method, path, body, family),
        CompiledRendering::KeyValue {
            op,
            key_template,
            value,
            ttl_seconds,
            ..
        } => {
            let (operation, request_op) = match op {
                KeyValueOp::Get => ("query", "get"),
                KeyValueOp::Exists => ("query", "exists"),
                KeyValueOp::Scan => ("query", "scan"),
                KeyValueOp::Set => ("mutate", "set"),
                KeyValueOp::Delete => ("mutate", "delete"),
            };
            let mut spec = serde_json::json!({
                "operation": request_op,
                "key": key_template,
                "compiler_mediated": true,
            });
            if let Some(value) = value {
                spec["value"] = serde_json::Value::String(
                    String::from_utf8(value.clone()).unwrap_or_else(|_| {
                        use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
                        format!("base64:{}", B64.encode(value))
                    }),
                );
            }
            if let Some(ttl) = ttl_seconds {
                spec["ttl"] = serde_json::json!(ttl);
            }
            Ok(CompiledDispatchRequest {
                operation: operation.to_string(),
                spec_json: spec.to_string(),
                resource_name: None,
            })
        }
        CompiledRendering::Object {
            op,
            bucket,
            key,
            content_type,
            ..
        } => {
            let operation = match op {
                ObjectOp::GetObject | ObjectOp::HeadObject => "get_object",
                ObjectOp::PutObject => "put_object",
                ObjectOp::DeleteObject => "delete_object",
                ObjectOp::ListObjects | ObjectOp::GeneratePresigned => {
                    return Err(generic_dispatch_compiled_capability_status(
                        "object",
                        "compiled_object_rendering",
                        "generic_dispatch_object_resource_op",
                        format!("compiled object op '{op:?}' is not exposed by GenericDispatch"),
                    ));
                }
            };
            let mut spec = serde_json::json!({
                "bucket": bucket,
                "key": key,
                "object_key": key,
                "compiler_mediated": true,
            });
            if let Some(content_type) = content_type {
                spec["content_type"] = serde_json::json!(content_type);
            }
            Ok(CompiledDispatchRequest {
                operation: operation.to_string(),
                spec_json: spec.to_string(),
                resource_name: None,
            })
        }
    }
}

fn json_rendering_to_dispatch(
    backend: &crate::backend::BackendKind,
    method: &crate::ir::compile::HttpMethod,
    path: &str,
    body: &serde_json::Value,
    family: LogicalOpFamily,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::backend::BackendKind;
    if matches!(backend, BackendKind::Qdrant) && matches!(family, LogicalOpFamily::ResourceOp) {
        return qdrant_resource_rendering_to_dispatch(method, path, body);
    }
    if matches!(backend, BackendKind::Mongodb) {
        return mongodb_rendering_to_dispatch(path, body, family);
    }
    if matches!(backend, BackendKind::Neo4j) {
        return neo4j_rendering_to_dispatch(body, family);
    }
    let operation = match family {
        LogicalOpFamily::Write | LogicalOpFamily::Update | LogicalOpFamily::Delete => "mutate",
        LogicalOpFamily::Search => "search",
        LogicalOpFamily::ResourceOp => "mutate",
        LogicalOpFamily::Read | LogicalOpFamily::Aggregate => "query",
    };
    let spec = match backend {
        BackendKind::Qdrant => qdrant_rendering_body(path, body, family)?,
        BackendKind::Elasticsearch | BackendKind::Pinecone | BackendKind::Weaviate => {
            serde_json::json!({
                "method": http_method_token(method),
                "path": path,
                "body": body,
                "compiler_mediated": true,
            })
        }
        _ => serde_json::json!({
            "method": http_method_token(method),
            "path": path,
            "body": body,
            "compiler_mediated": true,
        }),
    };
    Ok(CompiledDispatchRequest {
        operation: operation.to_string(),
        spec_json: spec.to_string(),
        resource_name: None,
    })
}

fn neo4j_rendering_to_dispatch(
    body: &serde_json::Value,
    family: LogicalOpFamily,
) -> Result<CompiledDispatchRequest, Status> {
    let statement = body
        .get("statements")
        .and_then(serde_json::Value::as_array)
        .and_then(|statements| statements.first())
        .ok_or_else(|| {
            handlers_data_invalid_field(
                "statements",
                "compiled Neo4j rendering must contain at least one statement",
                "compiled Neo4j rendering missing statement",
            )
        })?;
    let cypher = statement
        .get("statement")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            handlers_data_invalid_field(
                "statements.statement",
                "compiled Neo4j statement text is required",
                "compiled Neo4j statement missing text",
            )
        })?;
    let parameters = statement
        .get("parameters")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let operation = match family {
        LogicalOpFamily::Read | LogicalOpFamily::Aggregate | LogicalOpFamily::Search => "query",
        LogicalOpFamily::Write
        | LogicalOpFamily::Update
        | LogicalOpFamily::Delete
        | LogicalOpFamily::ResourceOp => "mutate",
    };
    let spec = if operation == "query" {
        serde_json::json!({
            "cypher": cypher,
            "parameters": parameters,
            "compiler_mediated": true,
        })
    } else {
        serde_json::json!({
            "operation": "cypher",
            "cypher": cypher,
            "parameters": parameters,
            "compiler_mediated": true,
        })
    };
    Ok(CompiledDispatchRequest {
        operation: operation.to_string(),
        spec_json: spec.to_string(),
        resource_name: None,
    })
}

fn mongodb_rendering_to_dispatch(
    path: &str,
    body: &serde_json::Value,
    family: LogicalOpFamily,
) -> Result<CompiledDispatchRequest, Status> {
    let (operation, spec, resource_name) = match family {
        LogicalOpFamily::Read => ("query", mongodb_rendering_body(path, body, family)?, None),
        LogicalOpFamily::Aggregate | LogicalOpFamily::Search => {
            ("query", mongodb_rendering_body(path, body, family)?, None)
        }
        LogicalOpFamily::Write | LogicalOpFamily::Update | LogicalOpFamily::Delete => {
            ("mutate", mongodb_rendering_body(path, body, family)?, None)
        }
        LogicalOpFamily::ResourceOp => mongodb_resource_rendering_to_dispatch_parts(path, body)?,
    };
    Ok(CompiledDispatchRequest {
        operation: operation.to_string(),
        spec_json: spec.to_string(),
        resource_name,
    })
}

fn qdrant_resource_rendering_to_dispatch(
    method: &crate::ir::compile::HttpMethod,
    path: &str,
    body: &serde_json::Value,
) -> Result<CompiledDispatchRequest, Status> {
    use crate::ir::compile::HttpMethod;
    let collection = qdrant_collection_from_path(path);
    let operation = match method {
        HttpMethod::Put => "ensure_resource",
        HttpMethod::Delete => "drop_resource",
        HttpMethod::Get => "list_resources",
        _ => {
            return Err(generic_dispatch_compiled_capability_status(
                "qdrant",
                "compiled_resource_rendering",
                "qdrant_resource_http_method",
                format!(
                    "compiled Qdrant resource op uses unsupported HTTP method {}",
                    http_method_token(method)
                ),
            ));
        }
    };
    if !matches!(method, HttpMethod::Get) && collection.as_deref().unwrap_or("").is_empty() {
        return Err(handlers_data_invalid_field(
            "collection",
            "compiled Qdrant resource path must include a collection name",
            "compiled Qdrant resource op missing collection name in path",
        ));
    }
    Ok(CompiledDispatchRequest {
        operation: operation.to_string(),
        spec_json: body.to_string(),
        resource_name: collection,
    })
}

fn mongodb_resource_rendering_to_dispatch_parts(
    path: &str,
    body: &serde_json::Value,
) -> Result<(&'static str, serde_json::Value, Option<String>), Status> {
    let collection = body
        .get("collection")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty());
    if path.ends_with("createCollection") {
        let collection = collection.ok_or_else(|| {
            handlers_data_invalid_field(
                "collection",
                "compiled MongoDB createCollection requires collection",
                "compiled MongoDB createCollection missing collection",
            )
        })?;
        return Ok((
            "ensure_resource",
            body.get("options")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({})),
            Some(collection.to_string()),
        ));
    }
    if path.ends_with("dropCollection") {
        let collection = collection.ok_or_else(|| {
            handlers_data_invalid_field(
                "collection",
                "compiled MongoDB dropCollection requires collection",
                "compiled MongoDB dropCollection missing collection",
            )
        })?;
        return Ok((
            "drop_resource",
            serde_json::json!({}),
            Some(collection.to_string()),
        ));
    }
    if path.ends_with("listCollections") {
        return Ok(("list_resources", serde_json::json!({}), None));
    }
    if path.ends_with("createIndex") {
        let collection = collection.ok_or_else(|| {
            handlers_data_invalid_field(
                "collection",
                "compiled MongoDB createIndex requires collection",
                "compiled MongoDB createIndex missing collection",
            )
        })?;
        let mut index = serde_json::Map::new();
        if let Some(keys) = body.get("keys").or_else(|| body.get("key")) {
            index.insert("key".to_string(), keys.clone());
        }
        if let Some(name) = body.get("name") {
            index.insert("name".to_string(), name.clone());
        }
        if let Some(unique) = body.get("unique") {
            index.insert("unique".to_string(), unique.clone());
        }
        if let Some(expire) = body
            .get("expire_after_seconds")
            .or_else(|| body.get("expireAfterSeconds"))
        {
            index.insert("expire_after_seconds".to_string(), expire.clone());
        }
        return Ok((
            "mutate",
            serde_json::json!({
                "collection": collection,
                "operation": "create_indexes",
                "indexes": [serde_json::Value::Object(index)],
                "compiler_mediated": true,
            }),
            None,
        ));
    }
    if path.ends_with("listIndexes") {
        let collection = collection.ok_or_else(|| {
            handlers_data_invalid_field(
                "collection",
                "compiled MongoDB listIndexes requires collection",
                "compiled MongoDB listIndexes missing collection",
            )
        })?;
        return Ok((
            "query",
            serde_json::json!({
                "collection": collection,
                "operation": "list_indexes",
                "compiler_mediated": true,
            }),
            None,
        ));
    }
    if path.ends_with("dropIndex") {
        let collection = collection.ok_or_else(|| {
            handlers_data_invalid_field(
                "collection",
                "compiled MongoDB dropIndex requires collection",
                "compiled MongoDB dropIndex missing collection",
            )
        })?;
        let name = body
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                handlers_data_invalid_field(
                    "name",
                    "compiled MongoDB dropIndex requires name",
                    "compiled MongoDB dropIndex missing name",
                )
            })?;
        return Ok((
            "mutate",
            serde_json::json!({
                "collection": collection,
                "operation": "drop_index",
                "name": name,
                "compiler_mediated": true,
            }),
            None,
        ));
    }
    Err(generic_dispatch_compiled_capability_status(
        "mongodb",
        "compiled_resource_rendering",
        "mongodb_resource_path",
        format!("compiled MongoDB resource op uses unsupported path '{path}'"),
    ))
}

fn mongodb_rendering_body(
    path: &str,
    body: &serde_json::Value,
    family: LogicalOpFamily,
) -> Result<serde_json::Value, Status> {
    let mut spec = body.clone();
    let serde_json::Value::Object(map) = &mut spec else {
        return Err(handlers_data_invalid_field(
            "body",
            "MongoDB compiled rendering body must be an object",
            "MongoDB compiled rendering body must be an object",
        ));
    };
    match family {
        LogicalOpFamily::Read => {}
        LogicalOpFamily::Aggregate => {
            map.insert("operation".into(), serde_json::json!("aggregate"));
        }
        LogicalOpFamily::Search if path.ends_with("aggregate") => {
            map.insert("operation".into(), serde_json::json!("aggregate"));
        }
        LogicalOpFamily::Search => {}
        LogicalOpFamily::Write | LogicalOpFamily::Update => {
            if path.ends_with("insertMany") || map.contains_key("documents") {
                map.insert("operation".into(), serde_json::json!("insert_many"));
            } else if path.ends_with("insertOne") || map.contains_key("document") {
                map.insert("operation".into(), serde_json::json!("insert"));
            } else if let Some(replacement) = map.remove("replacement") {
                map.insert("operation".into(), serde_json::json!("upsert"));
                map.insert("document".into(), replacement);
            } else {
                map.insert("operation".into(), serde_json::json!("upsert"));
            }
        }
        LogicalOpFamily::Delete => {
            map.insert("operation".into(), serde_json::json!("delete_many"));
        }
        LogicalOpFamily::ResourceOp => {}
    }
    map.insert("compiler_mediated".into(), serde_json::json!(true));
    Ok(spec)
}

fn qdrant_rendering_body(
    path: &str,
    body: &serde_json::Value,
    family: LogicalOpFamily,
) -> Result<serde_json::Value, Status> {
    let mut spec = body.clone();
    let serde_json::Value::Object(map) = &mut spec else {
        return Err(handlers_data_invalid_field(
            "body",
            "Qdrant compiled rendering body must be an object",
            "Qdrant compiled rendering body must be an object",
        ));
    };
    if let Some(collection) = qdrant_collection_from_path(path) {
        map.insert("collection".into(), serde_json::json!(collection));
    }
    match family {
        LogicalOpFamily::Write | LogicalOpFamily::Update => {
            map.insert("operation".into(), serde_json::json!("upsert"));
        }
        LogicalOpFamily::Delete => {
            map.insert("operation".into(), serde_json::json!("delete"));
        }
        _ => {}
    }
    map.insert("compiler_mediated".into(), serde_json::json!(true));
    Ok(spec)
}

fn qdrant_collection_from_path(path: &str) -> Option<String> {
    let mut parts = path.split('/').filter(|part| !part.is_empty());
    while let Some(part) = parts.next() {
        if part == "collections" {
            return parts.next().map(str::to_string);
        }
    }
    None
}

fn http_method_token(method: &crate::ir::compile::HttpMethod) -> &'static str {
    match method {
        crate::ir::compile::HttpMethod::Get => "GET",
        crate::ir::compile::HttpMethod::Post => "POST",
        crate::ir::compile::HttpMethod::Put => "PUT",
        crate::ir::compile::HttpMethod::Patch => "PATCH",
        crate::ir::compile::HttpMethod::Delete => "DELETE",
    }
}

fn inline_sql_params(
    statement: &str,
    params: &[crate::ir::value::LogicalValue],
) -> Result<String, Status> {
    let mut out = String::with_capacity(statement.len() + params.len() * 8);
    let mut params = params.iter();
    for ch in statement.chars() {
        if ch == '?' {
            let value = params.next().ok_or_else(|| {
                handlers_data_invalid_field(
                    "params",
                    "compiled SQL placeholders must match params length",
                    "compiled SQL has more placeholders than params",
                )
            })?;
            out.push_str(&clickhouse_literal(value));
        } else {
            out.push(ch);
        }
    }
    if params.next().is_some() {
        return Err(handlers_data_invalid_field(
            "params",
            "compiled SQL params length must match placeholders",
            "compiled SQL has more params than placeholders",
        ));
    }
    Ok(out)
}

fn clickhouse_literal(value: &crate::ir::value::LogicalValue) -> String {
    use crate::ir::value::LogicalValue;
    match value {
        LogicalValue::Null => "NULL".to_string(),
        LogicalValue::Bool(value) => {
            if *value {
                "1".to_string()
            } else {
                "0".to_string()
            }
        }
        LogicalValue::Int(value) => value.to_string(),
        LogicalValue::Float(value) => value.to_string(),
        // WC-N1: ClickHouse processes backslash escapes in string literals, so
        // escape `\` before doubling `'` (else a `\`-terminated value breaks out).
        LogicalValue::String(value) => {
            format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
        }
        LogicalValue::Bytes(value) => {
            use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
            format!("'{}'", B64.encode(value))
        }
        LogicalValue::Timestamp(value) => format!("'{}'", value.to_rfc3339()),
        LogicalValue::Json(value) => format!(
            "'{}'",
            value.to_string().replace('\\', "\\\\").replace('\'', "''")
        ),
        LogicalValue::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(clickhouse_literal)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// The columns a read sorts on, for the PII filter check.
fn sort_field_names(sort: &[crate::proto::Sort]) -> Vec<String> {
    sort.iter().map(|sort| sort.field.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::{ManifestColumn, ManifestTable};
    use crate::proto::{ErrorDetail, ErrorKind};
    use crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY;

    fn fixture_manifest() -> CatalogManifest {
        CatalogManifest {
            tables: vec![ManifestTable {
                message_name: "acme.billing.v1.Customer".to_string(),
                schema: "public".to_string(),
                table: "customers".to_string(),
                primary_key: vec!["id".to_string()],
                columns: vec![
                    ManifestColumn {
                        field_name: "id".into(),
                        column_name: "id".into(),
                        proto_type: "string".into(),
                        sql_type: "uuid".into(),
                        is_primary: true,
                        not_null: true,
                        ..Default::default()
                    },
                    ManifestColumn {
                        field_name: "email".into(),
                        column_name: "email".into(),
                        proto_type: "string".into(),
                        sql_type: "text".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn decode_detail(status: &tonic::Status) -> ErrorDetail {
        let raw = status
            .metadata()
            .get_bin(ERROR_DETAIL_METADATA_KEY)
            .expect("typed error detail trailer");
        crate::runtime::executor_utils::decode_error_detail_from_raw(&raw)
    }

    fn assert_single_field_violation(status: &tonic::Status, field: &str, description: &str) {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Validation as i32);
        assert!(!detail.retryable);
        assert_eq!(detail.field_violations.len(), 1);
        assert_eq!(detail.field_violations[0].field, field);
        assert_eq!(detail.field_violations[0].description, description);
    }

    fn assert_capability_detail(
        status: &tonic::Status,
        backend: &str,
        operation: &str,
        capability_required: &str,
    ) {
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Capability as i32);
        assert_eq!(detail.backend, backend);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.capability_required, capability_required);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    fn assert_policy_detail(status: &tonic::Status, operation: &str, policy_decision_id: &str) {
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, operation);
        assert_eq!(detail.policy_decision_id, policy_decision_id);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    fn assert_internal_detail(status: &tonic::Status, backend: &str, operation: &str) {
        assert_eq!(status.code(), tonic::Code::Internal);
        let detail = decode_detail(status);
        assert_eq!(detail.kind, ErrorKind::Internal as i32);
        assert_eq!(detail.backend, backend);
        assert_eq!(detail.operation, operation);
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn generic_dispatch_internal_status_carries_typed_detail() {
        let err = generic_dispatch_internal_status(
            "clickhouse",
            "mutate",
            "backend operation panicked; request failed (broker stayed up)",
        );
        assert_eq!(
            err.message(),
            "backend operation panicked; request failed (broker stayed up)"
        );
        assert_internal_detail(&err, "clickhouse", "mutate");
    }

    #[test]
    fn generic_dispatch_scope_denial_carries_policy_detail() {
        let err = generic_dispatch_scope_status();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(err.message(), "scope udb:dispatch or udb:admin is required");
        let detail = decode_detail(&err);
        assert_eq!(detail.kind, ErrorKind::Policy as i32);
        assert_eq!(detail.operation, "GenericDispatch");
        assert_eq!(detail.policy_decision_id, "dispatch_scope_required");
        assert!(!detail.retryable);
        assert_eq!(detail.retry_after_ms, 0);
        assert!(detail.field_violations.is_empty());
    }

    #[test]
    fn neutral_ir_validation_carries_field_violations() {
        let manifest = fixture_manifest();
        let context = crate::RequestContext::default();

        let err = compile_neutral_ir_dispatch("postgres", None, &context, &manifest, "query", "{")
            .expect_err("invalid spec_json must fail");
        assert_single_field_violation(&err, "spec_json", "must be valid dispatch JSON");

        let spec = serde_json::json!({"ir": {"op": "read"}});
        let err = compile_neutral_ir_dispatch(
            "bogus",
            None,
            &context,
            &manifest,
            "query",
            &spec.to_string(),
        )
        .expect_err("unknown compiler backend must fail");
        assert_single_field_violation(
            &err,
            "backend",
            "must identify a backend with a neutral-IR compiler",
        );

        let spec = serde_json::json!({"ir": {"message_type": "acme.billing.v1.Customer"}});
        let err = compile_neutral_ir_dispatch(
            "postgres",
            None,
            &context,
            &manifest,
            "query",
            &spec.to_string(),
        )
        .expect_err("missing ir.op must fail");
        assert_single_field_violation(&err, "ir.op", "neutral IR dispatch requires an operation");

        let err = ir_payload(&serde_json::json!("bad")).expect_err("scalar ir body must fail");
        assert_single_field_violation(&err, "ir", "neutral IR dispatch body must be an object");

        let err = compile_ir_payload(
            &crate::backend::BackendKind::Postgres,
            "unknown",
            serde_json::json!({}),
            &crate::ir::compile::CompileContext::new(&manifest),
        )
        .expect_err("unsupported ir op must fail");
        assert_single_field_violation(&err, "ir.op", "must be a supported neutral IR operation");
    }

    #[test]
    fn compiled_rendering_validation_carries_field_violations() {
        use crate::ir::compile::HttpMethod;
        use crate::ir::value::LogicalValue;

        let err = neo4j_rendering_to_dispatch(&serde_json::json!({}), LogicalOpFamily::Search)
            .expect_err("missing Neo4j statement must fail");
        assert_single_field_violation(
            &err,
            "statements",
            "compiled Neo4j rendering must contain at least one statement",
        );

        let err = qdrant_resource_rendering_to_dispatch(
            &HttpMethod::Put,
            "/collections",
            &serde_json::json!({}),
        )
        .expect_err("missing Qdrant collection must fail");
        assert_single_field_violation(
            &err,
            "collection",
            "compiled Qdrant resource path must include a collection name",
        );

        let err = mongodb_resource_rendering_to_dispatch_parts(
            "/action/createCollection",
            &serde_json::json!({}),
        )
        .expect_err("missing MongoDB collection must fail");
        assert_single_field_violation(
            &err,
            "collection",
            "compiled MongoDB createCollection requires collection",
        );

        let err = mongodb_rendering_body("", &serde_json::json!("bad"), LogicalOpFamily::Read)
            .expect_err("MongoDB body must be object");
        assert_single_field_violation(
            &err,
            "body",
            "MongoDB compiled rendering body must be an object",
        );

        let err = qdrant_rendering_body("", &serde_json::json!("bad"), LogicalOpFamily::Read)
            .expect_err("Qdrant body must be object");
        assert_single_field_violation(
            &err,
            "body",
            "Qdrant compiled rendering body must be an object",
        );

        let err = inline_sql_params("SELECT ? ?", &[LogicalValue::Int(1)])
            .expect_err("missing inline param must fail");
        assert_single_field_violation(
            &err,
            "params",
            "compiled SQL placeholders must match params length",
        );

        let err = inline_sql_params("SELECT ?", &[LogicalValue::Int(1), LogicalValue::Int(2)])
            .expect_err("extra inline param must fail");
        assert_single_field_violation(
            &err,
            "params",
            "compiled SQL params length must match placeholders",
        );
    }

    #[test]
    fn compiled_rendering_capability_denials_carry_error_detail() {
        use crate::ir::compile::HttpMethod;

        let err = qdrant_resource_rendering_to_dispatch(
            &HttpMethod::Post,
            "/collections/customers_vec",
            &serde_json::json!({}),
        )
        .expect_err("unsupported Qdrant resource method must fail");
        assert_eq!(
            err.message(),
            "compiled Qdrant resource op uses unsupported HTTP method POST"
        );
        assert_capability_detail(
            &err,
            "qdrant",
            "compiled_resource_rendering",
            "qdrant_resource_http_method",
        );

        let err = mongodb_resource_rendering_to_dispatch_parts(
            "/action/renameCollection",
            &serde_json::json!({}),
        )
        .expect_err("unsupported MongoDB resource path must fail");
        assert_eq!(
            err.message(),
            "compiled MongoDB resource op uses unsupported path '/action/renameCollection'"
        );
        assert_capability_detail(
            &err,
            "mongodb",
            "compiled_resource_rendering",
            "mongodb_resource_path",
        );
    }

    #[test]
    fn neutral_ir_dispatch_compiles_to_executor_ready_postgres_query() {
        let manifest = fixture_manifest();
        let context = crate::RequestContext {
            tenant_id: "tenant-a".into(),
            project_id: "billing".into(),
            ..Default::default()
        };
        let spec = serde_json::json!({
            "ir": {
                "op": "read",
                "message_type": "acme.billing.v1.Customer",
                "filter": {
                    "Comparison": {
                        "field": "email",
                        "op": "eq",
                        "value": { "String": "a@b.com" }
                    }
                },
                "pagination": { "limit": 5 }
            }
        });

        let compiled = compile_neutral_ir_dispatch(
            "postgres",
            None,
            &context,
            &manifest,
            "query",
            &spec.to_string(),
        )
        .expect("compile dispatch")
        .expect("compiled request");
        assert_eq!(compiled.operation, "query");

        let dispatch: serde_json::Value =
            serde_json::from_str(&compiled.spec_json).expect("dispatch json");
        assert_eq!(dispatch["compiler_mediated"], true);
        assert!(
            dispatch["sql"]
                .as_str()
                .unwrap()
                .contains("FROM \"public\".\"customers\"")
        );
        assert_eq!(dispatch["params"], serde_json::json!(["a@b.com"]));
    }

    #[test]
    fn qdrant_compiled_resource_op_routes_to_resource_admin_executor() {
        use crate::ir::compile::HttpMethod;

        let ensure = qdrant_resource_rendering_to_dispatch(
            &HttpMethod::Put,
            "/collections/customers_vec",
            &serde_json::json!({"vectors": {"size": 3, "distance": "Cosine"}}),
        )
        .expect("qdrant ensure resource dispatch");
        assert_eq!(ensure.operation, "ensure_resource");
        assert_eq!(ensure.resource_name.as_deref(), Some("customers_vec"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&ensure.spec_json).expect("ensure spec json")
                ["vectors"]["size"],
            3
        );

        let drop = qdrant_resource_rendering_to_dispatch(
            &HttpMethod::Delete,
            "/collections/customers_vec",
            &serde_json::json!({}),
        )
        .expect("qdrant drop resource dispatch");
        assert_eq!(drop.operation, "drop_resource");
        assert_eq!(drop.resource_name.as_deref(), Some("customers_vec"));

        let list = qdrant_resource_rendering_to_dispatch(
            &HttpMethod::Get,
            "/collections",
            &serde_json::json!({}),
        )
        .expect("qdrant list resource dispatch");
        assert_eq!(list.operation, "list_resources");
        assert_eq!(list.resource_name, None);
    }

    #[test]
    fn mongodb_compiled_text_search_routes_to_query_find() {
        let compiled = mongodb_rendering_to_dispatch(
            "/action/find",
            &serde_json::json!({
                "collection": "customers",
                "filter": {
                    "$text": { "$search": "Alice" },
                    "tenant_id": "tenant-a"
                },
                "projection": {
                    "id": 1,
                    "name": 1,
                    "_score": { "$meta": "textScore" }
                },
                "limit": 10
            }),
            LogicalOpFamily::Search,
        )
        .expect("MongoDB text search dispatch");
        assert_eq!(compiled.operation, "query");
        assert_eq!(compiled.resource_name, None);
        let spec: serde_json::Value =
            serde_json::from_str(&compiled.spec_json).expect("MongoDB search spec");
        assert_eq!(spec["compiler_mediated"], true);
        assert!(spec.get("operation").is_none());
        assert_eq!(spec["filter"]["tenant_id"], "tenant-a");
    }

    #[test]
    fn mongodb_compiled_index_ensure_routes_to_create_indexes_mutation() {
        let compiled = mongodb_rendering_to_dispatch(
            "/action/createIndex",
            &serde_json::json!({
                "collection": "customers",
                "name": "idx_customers_name_text",
                "keys": { "name": "text", "email": "text" }
            }),
            LogicalOpFamily::ResourceOp,
        )
        .expect("MongoDB index ensure dispatch");
        assert_eq!(compiled.operation, "mutate");
        let spec: serde_json::Value =
            serde_json::from_str(&compiled.spec_json).expect("MongoDB index spec");
        assert_eq!(spec["compiler_mediated"], true);
        assert_eq!(spec["operation"], "create_indexes");
        assert_eq!(spec["collection"], "customers");
        assert_eq!(spec["indexes"][0]["name"], "idx_customers_name_text");
        assert_eq!(spec["indexes"][0]["key"]["name"], "text");
    }

    #[test]
    fn neo4j_compiled_search_routes_to_query_cypher() {
        let compiled = neo4j_rendering_to_dispatch(
            &serde_json::json!({
                "statements": [{
                    "statement": "CALL db.index.fulltext.queryNodes('Customer_fulltext', $p0) YIELD node, score WITH node AS n, score AS _score WHERE n.`_tenant_id` = $p1 RETURN n, _score",
                    "parameters": { "p0": "Alice", "p1": "tenant-a" }
                }]
            }),
            LogicalOpFamily::Search,
        )
        .expect("Neo4j search dispatch");
        assert_eq!(compiled.operation, "query");
        let spec: serde_json::Value =
            serde_json::from_str(&compiled.spec_json).expect("Neo4j query spec");
        assert_eq!(spec["compiler_mediated"], true);
        assert_eq!(spec["parameters"]["p1"], "tenant-a");
        assert!(spec.get("operation").is_none());
    }

    #[test]
    fn neo4j_compiled_resource_op_routes_to_cypher_mutation() {
        let compiled = neo4j_rendering_to_dispatch(
            &serde_json::json!({
                "statements": [{
                    "statement": "CREATE FULLTEXT INDEX `Customer_fulltext` IF NOT EXISTS FOR (n:`Customer`) ON EACH [n.`name`, n.`email`]",
                    "parameters": {}
                }]
            }),
            LogicalOpFamily::ResourceOp,
        )
        .expect("Neo4j resource dispatch");
        assert_eq!(compiled.operation, "mutate");
        let spec: serde_json::Value =
            serde_json::from_str(&compiled.spec_json).expect("Neo4j mutation spec");
        assert_eq!(spec["compiler_mediated"], true);
        assert_eq!(spec["operation"], "cypher");
        assert!(
            spec["cypher"]
                .as_str()
                .expect("cypher text")
                .contains("CREATE FULLTEXT INDEX")
        );
    }

    #[test]
    fn raw_dispatch_gate_blocks_mediated_backend_in_production() {
        use crate::backend::BackendKind;
        use crate::metrics::{NoopMetrics, PrometheusMetrics};

        let pg = BackendKind::Postgres; // mediated (always compiled in)
        let noop = NoopMetrics;

        // Production + no opt-out ⇒ fail-closed with failed_precondition.
        let blocked = raw_dispatch_decision(&pg, true, false, &noop)
            .expect_err("production raw dispatch must be blocked");
        assert_eq!(blocked.code(), tonic::Code::FailedPrecondition);
        assert!(
            blocked
                .message()
                .contains("UDB_DISPATCH_ALLOW_RAW_POSTGRES"),
            "error must name the per-backend opt-out env: {}",
            blocked.message()
        );
        assert_policy_detail(
            &blocked,
            "generic_dispatch_raw_dispatch",
            "raw_dispatch_requires_ir_envelope",
        );

        // Production + opt-out env truthy ⇒ allowed.
        raw_dispatch_decision(&pg, true, true, &noop)
            .expect("opt-out must permit raw dispatch even in production");

        // Dev mode ⇒ allowed AND the drift counter is incremented.
        let prom = PrometheusMetrics::new().expect("build PrometheusMetrics");
        raw_dispatch_decision(&pg, false, false, &prom)
            .expect("dev-mode raw dispatch must be allowed");
        let text = prom.gather_text("");
        assert!(
            text.contains("udb_raw_dispatch_total{backend=\"postgres\"} 1"),
            "dev-mode raw dispatch must increment the drift counter:\n{text}"
        );

        // KV backend (Redis) is unaffected even in production — raw dispatch is its
        // legitimate path. Redis has a compiler arm (`is_mediated_backend` is true),
        // but it is NOT compiler-mediated on the data-plane path, so the gate must
        // skip it. This is exactly why the gate keys on
        // `compiler_mediated_runtime_path_wired`, not the bare `is_mediated_backend`.
        let redis = BackendKind::Redis;
        assert!(!crate::backend::plugin::compiler_mediated_runtime_path_wired(&redis));
        raw_dispatch_decision(&redis, true, false, &noop)
            .expect("non-data-plane-mediated backend must never be gated");
    }

    fn raw_ctx(tenant: &str, project: &str) -> crate::RequestContext {
        crate::RequestContext {
            tenant_id: tenant.into(),
            project_id: project.into(),
            ..Default::default()
        }
    }

    #[test]
    fn graph_traversal_spec_is_rescoped_from_the_verified_context() {
        let spec = serde_json::json!({
            "traversal": {"start_label": "Doc", "start_id": "d1"},
            "scope": {"_tenant_id": "forged", "_project_id": "other"},
            "parameters": {"x": 1},
        })
        .to_string();
        let out = scoped_graph_traversal_spec("neo4j", "query", &raw_ctx("t1", "p1"), &spec)
            .unwrap()
            .expect("a neo4j traversal is routed around the raw gate");
        let out: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(out["scope"]["_tenant_id"], "t1", "caller scope is replaced");
        assert_eq!(out["scope"]["_project_id"], "p1");
        assert_eq!(out["scope"]["unset_project_is_default"], false);
        assert_eq!(out["traversal"]["start_id"], "d1");
        assert!(
            out.get("parameters").is_none(),
            "only the traversal survives"
        );

        // An empty project is the default project, which also owns records
        // written without a `_project_id`.
        let out = scoped_graph_traversal_spec("neo4j", "query", &raw_ctx("t1", ""), &spec)
            .unwrap()
            .unwrap();
        let out: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            out["scope"]["_project_id"],
            crate::runtime::catalog::DEFAULT_PROJECT_ID
        );
        assert_eq!(out["scope"]["unset_project_is_default"], true);
    }

    #[test]
    fn graph_traversal_spec_fails_closed_and_never_carries_raw_cypher() {
        let traversal = serde_json::json!({"start_label": "Doc", "start_id": "d1"});
        // No verified tenant: refused.
        let spec = serde_json::json!({ "traversal": traversal }).to_string();
        let err = scoped_graph_traversal_spec("neo4j", "query", &raw_ctx("", "p1"), &spec)
            .expect_err("a tenant-less traversal is refused");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        // A free-text cypher alongside a traversal cannot bypass the gate.
        let smuggled = serde_json::json!({
            "traversal": traversal,
            "cypher": "MATCH (n) RETURN n",
        })
        .to_string();
        let err = scoped_graph_traversal_spec("neo4j", "query", &raw_ctx("t1", "p1"), &smuggled)
            .expect_err("cypher + traversal is refused");
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
        // Not a traversal / not neo4j / not a query: untouched (normal path).
        let plain = serde_json::json!({"cypher": "MATCH (n) RETURN n"}).to_string();
        for (backend, operation, body) in [
            ("neo4j", "query", plain.as_str()),
            ("mongodb", "query", spec.as_str()),
            ("neo4j", "mutate", spec.as_str()),
        ] {
            assert!(
                scoped_graph_traversal_spec(backend, operation, &raw_ctx("t1", "p1"), body)
                    .unwrap()
                    .is_none(),
                "{backend}/{operation} must not be treated as a traversal"
            );
        }
    }

    #[test]
    fn raw_dispatch_strips_caller_compiler_mediated_marker() {
        let ctx = raw_ctx("t1", "p1");
        for backend in ["cassandra", "clickhouse", "neo4j", "mongodb"] {
            let spec = serde_json::json!({
                "sql": "CREATE TABLE IF NOT EXISTS \"ks\".\"t\" (id text PRIMARY KEY)",
                "compiler_mediated": true,
            });
            let out =
                harden_raw_dispatch_spec_with(backend, "mutate", &ctx, false, spec.to_string())
                    .unwrap();
            let out: serde_json::Value = serde_json::from_str(&out).unwrap();
            assert!(
                out.get("compiler_mediated").is_none(),
                "{backend}: caller-asserted compiler_mediated must be stripped: {out}"
            );
            assert_eq!(out["sql"], spec["sql"]);
        }
        // The JSON-escaped spelling decodes to the same key and must be
        // stripped too (a raw substring check would miss it).
        for backend in ["cassandra", "clickhouse"] {
            let escaped = r#"{"sql":"CREATE TABLE IF NOT EXISTS \"ks\".\"t\" (id text PRIMARY KEY)","compiler\u005fmediated":true}"#;
            assert!(!escaped.contains("compiler_mediated"));
            let out = harden_raw_dispatch_spec_with(backend, "mutate", &ctx, false, escaped.into())
                .unwrap();
            let out: serde_json::Value = serde_json::from_str(&out).unwrap();
            assert!(
                out.get("compiler_mediated").is_none(),
                "{backend}: escaped compiler_mediated must be stripped: {out}"
            );
            assert!(out["sql"].as_str().unwrap().starts_with("CREATE TABLE"));
        }
        // A spec that never mentions the marker passes through byte-for-byte.
        let untouched = r#"{"cypher":"MATCH (n) RETURN n"}"#;
        assert_eq!(
            harden_raw_dispatch_spec_with("neo4j", "query", &ctx, true, untouched.into()).unwrap(),
            untouched
        );
    }

    #[test]
    fn azure_and_gcs_objects_are_forced_under_the_tenant_prefix() {
        let ctx = raw_ctx("t1", "p1");
        for backend in ["azureblob", "gcs"] {
            for field in ["key", "blob", "object"] {
                let spec = serde_json::json!({ "op": "get", "container": "c", field: "a.pdf" });
                let hardened = harden_raw_dispatch_spec_with(
                    backend,
                    "get_object",
                    &ctx,
                    true,
                    spec.to_string(),
                )
                .unwrap();
                let hardened: serde_json::Value = serde_json::from_str(&hardened).unwrap();
                assert_eq!(hardened[field], "__udb_t/t1/a.pdf", "{backend} {field}");
            }
            let whole = serde_json::json!({ "op": "get", "container": "c" }).to_string();
            harden_raw_dispatch_spec_with(backend, "get_object", &ctx, false, whole)
                .expect_err("a request without an object key addresses the whole container");
        }
    }

    #[test]
    fn raw_kv_and_object_keys_are_forced_under_the_tenant_namespace() {
        let ctx = raw_ctx("t1", "p1");
        let redis = harden_raw_dispatch_spec_with(
            "redis",
            "query",
            &ctx,
            true,
            serde_json::json!({"operation": "scan", "pattern": "udb:p2:t2:*", "keys": ["a", "udb:p1:t1:b"], "key": "k"})
                .to_string(),
        )
        .unwrap();
        let redis: serde_json::Value = serde_json::from_str(&redis).unwrap();
        assert_eq!(redis["key"], "udb:p1:t1:k");
        // A cross-tenant pattern is nested under ours, never honoured.
        assert_eq!(redis["pattern"], "udb:p1:t1:udb:p2:t2:*");
        assert_eq!(
            redis["keys"],
            serde_json::json!(["udb:p1:t1:a", "udb:p1:t1:b"])
        );

        let memcached = harden_raw_dispatch_spec_with(
            "memcached",
            "mutate",
            &ctx,
            true,
            serde_json::json!({"op": "set", "key": "session", "value": "v"}).to_string(),
        )
        .unwrap();
        let memcached: serde_json::Value = serde_json::from_str(&memcached).unwrap();
        assert_eq!(memcached["key"], "udb:p1:t1:session");

        let s3 = harden_raw_dispatch_spec_with(
            "s3",
            "get_object",
            &ctx,
            true,
            serde_json::json!({"bucket": "b", "key": "docs/a.pdf", "object_key": "docs/a.pdf"})
                .to_string(),
        )
        .unwrap();
        let s3: serde_json::Value = serde_json::from_str(&s3).unwrap();
        assert_eq!(s3["key"], "__udb_t/t1/docs/a.pdf");
        assert_eq!(s3["object_key"], "__udb_t/t1/docs/a.pdf");
        assert_eq!(s3["bucket"], "b");
    }

    #[test]
    fn raw_cassandra_row_write_carries_the_verified_scope() {
        let spec = serde_json::json!({
            "table": "metrics.cpu",
            "rows": [{"host": "a"}],
            "scope": {"tenant_id": "forged", "project_id": "forged"},
        });
        let out = harden_raw_dispatch_spec_with(
            "cassandra",
            "mutate",
            &raw_ctx("t1", "p1"),
            true,
            spec.to_string(),
        )
        .unwrap();
        let out: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            out["scope"],
            serde_json::json!({"tenant_id": "t1", "project_id": "p1", "require_tenant": true})
        );
        assert_eq!(out["rows"], spec["rows"]);
        let err = harden_raw_dispatch_spec_with(
            "cassandra",
            "mutate",
            &raw_ctx("", "p1"),
            true,
            spec.to_string(),
        )
        .expect_err("empty tenant must not write unowned rows");
        assert_policy_detail(
            &err,
            "generic_dispatch_raw_dispatch",
            "tenant_scope_required",
        );
    }

    #[test]
    fn raw_neo4j_scoped_mutation_carries_the_verified_scope() {
        let spec = serde_json::json!({
            "operation": "create_node",
            "label": "Patient",
            "id": "p1",
            "scope": {"_tenant_id": "victim"},
        });
        let out = harden_raw_dispatch_spec_with(
            "neo4j",
            "mutate",
            &raw_ctx("t1", "p1"),
            true,
            spec.to_string(),
        )
        .unwrap();
        let out: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            out["scope"],
            serde_json::json!({"_tenant_id": "t1", "_project_id": "p1"})
        );
        // Free-text cypher is left as-is (no scope to replace).
        let cypher = serde_json::json!({"operation": "cypher", "cypher": "RETURN 1"});
        let out = harden_raw_dispatch_spec_with(
            "neo4j",
            "mutate",
            &raw_ctx("t1", "p1"),
            true,
            cypher.to_string(),
        )
        .unwrap();
        assert_eq!(out, cypher.to_string());
        let err = harden_raw_dispatch_spec_with(
            "neo4j",
            "mutate",
            &raw_ctx("", "p1"),
            true,
            spec.to_string(),
        )
        .expect_err("empty tenant must not address unscoped graph records");
        assert_policy_detail(
            &err,
            "generic_dispatch_raw_dispatch",
            "tenant_scope_required",
        );
    }

    #[test]
    fn raw_kv_dispatch_fails_closed_without_a_tenant_under_enforcement() {
        let err = harden_raw_dispatch_spec_with(
            "redis",
            "query",
            &raw_ctx("", "p1"),
            true,
            serde_json::json!({"operation": "get", "key": "k"}).to_string(),
        )
        .expect_err("empty tenant must not address the shared default namespace");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert_policy_detail(
            &err,
            "generic_dispatch_raw_dispatch",
            "tenant_scope_required",
        );
        // Without enforcement (internal / single-tenant) the default namespace
        // is used, matching the KV IR compilers.
        let out = harden_raw_dispatch_spec_with(
            "redis",
            "query",
            &raw_ctx("", ""),
            false,
            serde_json::json!({"operation": "get", "key": "k"}).to_string(),
        )
        .unwrap();
        assert!(out.contains("udb:default:default:k"), "{out}");
    }

    #[test]
    fn postgres_param_types_use_placeholder_casts_for_nulls() {
        use crate::ir::value::LogicalValue;

        let statement = r#"INSERT INTO "udb_authn"."users" ("id", "email_verified_at", "tenant_id")
               VALUES ($1::UUID, $2::TIMESTAMPTZ, $3)"#;
        let params = vec![
            LogicalValue::Null,
            LogicalValue::Null,
            LogicalValue::String("tenant-a".into()),
        ];

        assert_eq!(
            postgres_param_types(statement, &params),
            vec!["uuid", "timestamptz", ""]
        );
    }
}
