//! service.rs split — tx RPC handlers (Phase G).
use super::*;
use tonic::Code;

fn tx_refusal_frame(status: &Status) -> TxStatus {
    use prost::Message as _;
    let error_detail = status
        .metadata()
        .get_bin(crate::runtime::executor_utils::ERROR_DETAIL_METADATA_KEY)
        .and_then(|raw| raw.to_bytes().ok())
        .and_then(|bytes| crate::proto::ErrorDetail::decode(bytes).ok());
    TxStatus {
        state: crate::proto::tx_status::State::TxStateError as i32,
        message: status.message().to_string(),
        code: status.code() as i32,
        error_detail,
        ..Default::default()
    }
}

fn tx_status_response_stream(statuses: Vec<Result<TxStatus, Status>>) -> ResponseStream<TxStatus> {
    Box::pin(async_stream::stream! {
        let mut tx_id = String::new();
        for item in statuses {
            match item {
                Ok(status) => {
                    tx_id.clone_from(&status.tx_id);
                    yield Ok(status);
                }
                Err(status) => {
                    let mut frame = tx_refusal_frame(&status);
                    frame.tx_id = tx_id;
                    yield Ok(frame);
                    // Let tonic flush the error frame before the terminal
                    // refusal, which retains its original code and metadata.
                    tokio::task::yield_now().await;
                    yield Err(status);
                    break;
                }
            }
        }
    })
}

type CdcEngineResponseStream = Pin<
    Box<
        dyn tokio_stream::Stream<Item = Result<crate::runtime::cdc::CdcEnvelope, Status>>
            + Send
            + 'static,
    >,
>;

const CDC_MAX_HANDLER_ATTEMPTS: u32 = 1000;
const CDC_FAILURE_REASON_MAX_BYTES: usize = 2048;

struct CdcConsumerFailure {
    attempts: u32,
    reason: String,
}

impl CdcConsumerFailure {
    fn validate(&self) -> Result<(), Status> {
        if !(1..=CDC_MAX_HANDLER_ATTEMPTS).contains(&self.attempts) {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "attempts must be between 1 and 1000",
                [("attempts", "out of range")],
            ));
        }
        if self.reason.len() > CDC_FAILURE_REASON_MAX_BYTES {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                "failure_reason exceeds 2048 UTF-8 bytes",
                [("failure_reason", "too long")],
            ));
        }
        Ok(())
    }
}

/// Maximum interval during which an already-open CDC stream may continue using
/// a credential/policy decision before the canonical authorities are consulted
/// again.
const CDC_AUTHORIZATION_RECHECK_INTERVAL: Duration = Duration::from_secs(5);

fn cdc_consumer_owner(
    principal: Option<&crate::runtime::credential_layer::VerifiedPrincipal>,
) -> Result<String, Status> {
    let principal = principal
        .filter(|principal| !principal.subject.trim().is_empty())
        .ok_or_else(|| {
            crate::runtime::executor_utils::unauthenticated_status(
                "cdc_consumer_verified_identity_required",
                "named CDC consumers require a verified bearer, API key or registered certificate",
            )
        })?;
    if !principal.service_identity.is_empty() {
        Ok(format!("service:{}", principal.service_identity))
    } else if matches!(principal.credential_type, 3 | 4 | 5) {
        // A key without an explicit service identity already uses its verified
        // stored owner. Never turn the audit sentinel into an ownership key.
        Ok(format!("service:{}", principal.subject))
    } else {
        Ok(format!("user:{}", principal.subject))
    }
}

fn cdc_consumer_owner_refusal() -> Status {
    crate::runtime::executor_utils::policy_status_with_code(
        Code::PermissionDenied,
        "cdc",
        "cdc_consumer_owner_mismatch",
        "consumer name belongs to another verified principal or needs explicit legacy-owner migration",
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CdcStreamDeadlineReason {
    CredentialExpired,
    ReauthenticationRequired,
}

fn unix_now_i64() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

/// How long an open CDC stream may live. It is not a request, so the CDC channel
/// timeout does not cut it: it ends when its credential expires, and every
/// [`CDC_AUTHORIZATION_RECHECK_INTERVAL`] the credential, tenant and policy are
/// checked again, so a revoked one ends within that interval. `max_age_secs`
/// (`UDB_CDC_STREAM_MAX_SECS`, 0 = none) adds an operator's own ceiling.
fn cdc_stream_budget(
    max_age_secs: u64,
    credential_expires_at_unix: i64,
    now_unix: i64,
) -> Result<(Duration, CdcStreamDeadlineReason), Status> {
    let max_age = if max_age_secs == 0 {
        CDC_STREAM_UNBOUNDED_SECS
    } else {
        max_age_secs.min(CDC_STREAM_UNBOUNDED_SECS)
    };
    if credential_expires_at_unix <= 0 {
        return Ok((
            Duration::from_secs(max_age),
            CdcStreamDeadlineReason::ReauthenticationRequired,
        ));
    }
    let remaining = credential_expires_at_unix.saturating_sub(now_unix);
    if remaining <= 0 {
        return Err(crate::runtime::executor_utils::unauthenticated_status(
            "cdc_credential_expired",
            "CDC subscription credential has expired; authenticate again",
        ));
    }
    let remaining = u64::try_from(remaining).unwrap_or(u64::MAX);
    if remaining <= max_age {
        Ok((
            Duration::from_secs(remaining),
            CdcStreamDeadlineReason::CredentialExpired,
        ))
    } else {
        Ok((
            Duration::from_secs(max_age),
            CdcStreamDeadlineReason::ReauthenticationRequired,
        ))
    }
}

/// The timer value for "no ceiling": one year.
const CDC_STREAM_UNBOUNDED_SECS: u64 = 365 * 24 * 60 * 60;

struct CdcStreamLifetimeGuard {
    _permit: Option<crate::runtime::channels::ChannelPermit>,
    metrics: Arc<dyn MetricsRecorder>,
    _metrics: crate::runtime::metrics::ChannelExecutionMetrics,
}

impl CdcStreamLifetimeGuard {
    fn new(
        permit: Option<crate::runtime::channels::ChannelPermit>,
        metrics: Arc<dyn MetricsRecorder>,
    ) -> Self {
        Self {
            _permit: permit,
            metrics: metrics.clone(),
            _metrics: crate::runtime::metrics::ChannelExecutionMetrics::new(metrics, "cdc"),
        }
    }
}

fn cdc_stream_deadline_status(reason: CdcStreamDeadlineReason) -> Status {
    match reason {
        CdcStreamDeadlineReason::CredentialExpired => {
            crate::runtime::executor_utils::unauthenticated_status(
                "cdc_credential_expired",
                "CDC subscription credential expired; authenticate and reconnect",
            )
        }
        CdcStreamDeadlineReason::ReauthenticationRequired => {
            crate::runtime::executor_utils::unauthenticated_status(
                "cdc_reauthentication_required",
                "CDC subscription reached its maximum authorization age; authenticate and reconnect",
            )
        }
    }
}

fn guard_cdc_response_stream(
    stream: CdcEngineResponseStream,
    guard: CdcStreamLifetimeGuard,
    deadline: tokio::time::Instant,
    deadline_reason: CdcStreamDeadlineReason,
    credential_revalidator: Option<crate::runtime::credential_layer::CredentialRevalidator>,
    mut security: SecurityContext,
    authz_snapshot: Arc<arc_swap::ArcSwap<AuthzSnapshot>>,
    topic_pattern: String,
) -> CdcEngineResponseStream {
    let timeout_metrics = guard.metrics.clone();
    Box::pin(async_stream::stream! {
        let _guard = guard;
        let timeout = tokio::time::sleep_until(deadline);
        tokio::pin!(timeout);
        let mut authorization_recheck = tokio::time::interval_at(
            tokio::time::Instant::now() + CDC_AUTHORIZATION_RECHECK_INTERVAL,
            CDC_AUTHORIZATION_RECHECK_INTERVAL,
        );
        authorization_recheck.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stream = stream;
        loop {
            tokio::select! {
                biased;
                _ = &mut timeout => {
                    timeout_metrics.inc_channel_timeout("cdc");
                    yield Err(cdc_stream_deadline_status(deadline_reason));
                    break;
                }
                _ = authorization_recheck.tick() => {
                    if let Some(revalidator) = credential_revalidator.as_ref() {
                        match revalidator.revalidate_security_context(&security).await {
                            Ok(refreshed) => security = refreshed,
                            Err(status) => {
                                yield Err(status);
                                break;
                            }
                        }
                    }
                    if let Err(status) =
                        crate::runtime::cdc::CdcEngine::ensure_stream_read_scope(&security.scopes)
                    {
                        yield Err(status);
                        break;
                    }
                    if let Err(status) =
                        super::tenant_service::tenant_status_gate(&security.tenant_id)
                    {
                        yield Err(status);
                        break;
                    }
                    let snapshot = authz_snapshot.load_full();
                    if let Err(status) = DataBrokerService::authorize_message_item(
                        snapshot.as_ref(),
                        &security,
                        &topic_pattern,
                        "PublishCDC",
                    )
                    .await
                    {
                        yield Err(status);
                        break;
                    }
                }
                item = stream.next() => match item {
                    Some(item) => yield item,
                    None => break,
                }
            }
        }
    })
}

/// A durable consumer name: 1-120 characters of `[A-Za-z0-9_.:-]`.
fn validate_cdc_consumer_name(name: &str) -> Result<(), Status> {
    let name = name.trim();
    let valid = !name.is_empty()
        && name.len() <= 120
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(crate::runtime::executor_utils::invalid_argument_fields(
            "consumer_name must be 1-120 characters of letters, digits, '_', '.', ':' or '-'",
            [(
                "consumer_name",
                "must be 1-120 characters of [A-Za-z0-9_.:-]",
            )],
        ))
    }
}

/// The data-policy object + action a transactional mutation is authorized
/// against: exactly the tokens the equivalent unary RPC uses (`Upsert` /
/// `Update` / `Delete` on the message type, `VectorUpsert` on the collection,
/// `PutObject` on the bucket, `EnqueueOutboxEvent` on the topic). The operation
/// is matched the way the transaction executor matches it, so nothing can be
/// applied under a different token than it was authorized under; an operation
/// the executor does not support is refused here (fail closed).
fn tx_mutation_authz_target(mutation: &Mutation) -> Result<(&str, &'static str), Status> {
    let operation = mutation.operation.to_ascii_lowercase();
    let target = match operation.as_str() {
        "upsert" | "insert" => (mutation.message_type.as_str(), "Upsert"),
        "update" => (mutation.message_type.as_str(), "Update"),
        "delete" => (mutation.message_type.as_str(), "Delete"),
        "vector_upsert" => (mutation.collection.as_str(), "VectorUpsert"),
        "put_object" => (mutation.bucket.as_str(), "PutObject"),
        "enqueue_outbox_event" => (
            if mutation.collection.trim().is_empty() {
                mutation.message_type.as_str()
            } else {
                mutation.collection.as_str()
            },
            "EnqueueOutboxEvent",
        ),
        other => {
            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                format!("BeginTx: unsupported transaction operation '{other}'"),
                [(
                    "operation",
                    "must be one of upsert, update, delete, vector_upsert, put_object, enqueue_outbox_event",
                )],
            ));
        }
    };
    Ok(target)
}

/// Authorize every mutation of a transaction (skipping pure commit markers,
/// which the executor never applies) before ANY is applied. Uses the per-item
/// decision core the batch RPCs use, so one transaction costs one rate-limit
/// token (the `BeginTx` gate) rather than one per mutation.
async fn authorize_tx_mutations(
    snapshot: &AuthzSnapshot,
    security: &SecurityContext,
    mutations: &[Mutation],
) -> Result<(), Status> {
    // Skip only a BARE commit marker (no operation). A write that also carries
    // `commit: true` is applied by the runtime, so it must be authorized too.
    for mutation in mutations
        .iter()
        .filter(|mutation| !(mutation.commit && mutation.operation.trim().is_empty()))
    {
        if mutation.rollback && mutation.operation.trim().is_empty() {
            // A bare rollback marker writes nothing.
            continue;
        }
        let (object, action) = tx_mutation_authz_target(mutation)?;
        super::reject_wildcard_data_message_type(object, action)?;
        DataBrokerService::authorize_message_item(snapshot, security, object, action).await?;
    }
    Ok(())
}

/// Count every row mutation of an authorized transaction against its entity.
fn record_tx_entity_operations(
    metrics: &dyn MetricsRecorder,
    manifest: &crate::generation::CatalogManifest,
    mutations: &[Mutation],
) {
    for mutation in mutations {
        if let Ok((object, action @ ("Upsert" | "Update" | "Delete"))) =
            tx_mutation_authz_target(mutation)
        {
            super::record_entity_operation(metrics, manifest, object, action, true);
        }
    }
}

/// A transactional update/delete selects rows by `filter`, and an upsert,
/// update or delete may assert `expected` values (compare-and-swap). Both read
/// the columns they name, so a PII or encrypted column there needs the same
/// scope as filtering a Select on it. Checked for every mutation before any is
/// applied.
fn enforce_tx_mutation_export_controls(
    manifest: &crate::generation::CatalogManifest,
    security: &SecurityContext,
    mutations: &[Mutation],
) -> Result<(), Status> {
    for mutation in mutations {
        let operation = mutation.operation.trim().to_ascii_lowercase();
        let filter = match operation.as_str() {
            "update" | "delete" => mutation.filter.as_ref(),
            "upsert" | "insert" => None,
            // Other operations carry no relational predicate.
            _ => continue,
        };
        crate::runtime::security::enforce_write_predicate_export_controls(
            manifest,
            security,
            &mutation.message_type,
            filter,
            mutation.expected.as_ref(),
        )?;
    }
    Ok(())
}

async fn drain_and_authorize_tx_mutations(
    mut stream: tonic::Streaming<Mutation>,
    manifest: &crate::generation::CatalogManifest,
    snapshot: &AuthzSnapshot,
    security: &SecurityContext,
) -> Result<Vec<Mutation>, Status> {
    let mut mutations = Vec::new();
    while let Some(item) = stream.next().await {
        mutations.push(item?);
    }
    authorize_tx_mutations(snapshot, security, &mutations).await?;
    enforce_tx_mutation_export_controls(manifest, security, &mutations)?;
    Ok(mutations)
}

impl DataBrokerService {
    pub(crate) async fn begin_tx_inner(
        &self,
        request: Request<tonic::Streaming<Mutation>>,
    ) -> Result<Response<ResponseStream<TxStatus>>, Status> {
        let (started, security) = authorized_call!(self, request, "BeginTx");
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        let runtime = self.runtime_snapshot();
        let metadata_context = security.request_context();
        let response_context = metadata_context.clone();
        // `BeginTx` itself is only the control gate; every streamed mutation is
        // then authorized against the data policy for the resource it writes,
        // with the SAME action tokens the unary verbs use, BEFORE anything is
        // applied. One denied mutation refuses the whole transaction.
        let authz_snapshot = self.current_authz_snapshot();
        let authz_security = security.clone();
        let own_write_runtime = runtime.clone();
        let metrics = self.metrics.clone();
        let result = self
            .execute_with_channel(
                crate::runtime::channels::OperationChannel::Transaction,
                || async move {
                    let mutations = drain_and_authorize_tx_mutations(
                        request.into_inner(),
                        manifest,
                        authz_snapshot.as_ref(),
                        &authz_security,
                    )
                    .await?;
                    record_tx_entity_operations(metrics.as_ref(), manifest, &mutations);
                    Ok(runtime
                        .begin_tx_buffered(manifest, mutations, metadata_context)
                        .await)
                },
            )
            .await;

        if result.is_ok() {
            // A transaction carries no write receipt: the caller's next default
            // read on this node goes to the primary (position unknown).
            own_write_runtime.record_own_write(&response_context, "");
        }
        match result {
            Ok(statuses) => self.record_grpc(
                "BeginTx",
                started,
                Ok(self.with_catalog_response_headers(
                    Response::new(tx_status_response_stream(statuses)),
                    &response_context,
                )),
            ),
            Err(err) => self.record_grpc("BeginTx", started, Err(err)),
        }
    }

    #[tracing::instrument(skip_all, name = "cdc.publish")]
    pub(crate) async fn publish_cdc_inner(
        &self,
        request: Request<CdcSubscriptionRequest>,
    ) -> Result<Response<ResponseStream<CdcEnvelope>>, Status> {
        let started = Instant::now();
        let credential_revalidator = request
            .extensions()
            .get::<crate::runtime::credential_layer::PreresolvedCredentials>()
            .and_then(|credentials| credentials.revalidator.clone());
        let (security, verified_principal) =
            match crate::runtime::security::security_and_verified_principal_from_request(&request) {
                Ok(s) => s,
                Err(e) => return self.record_grpc("PublishCDC", started, Err(e)),
            };
        if let Err(status) = super::tenant_service::tenant_status_gate(&security.tenant_id) {
            return self.record_grpc("PublishCDC", started, Err(status));
        }
        if security.credential_type != 0 && credential_revalidator.is_none() {
            return self.record_grpc(
                "PublishCDC",
                started,
                Err(crate::runtime::executor_utils::unauthenticated_status(
                    "cdc_credential_revalidator_missing",
                    "PublishCDC requires the served credential-resolution layer so authorization can be revalidated during the stream",
                )),
            );
        }
        let request = request.into_inner();
        let named = !request.consumer_name.trim().is_empty();
        let topic_pattern = if request.topic_pattern.trim().is_empty() {
            "*".to_string()
        } else if named {
            request.topic_pattern.trim().to_string()
        } else {
            request.topic_pattern.clone()
        };
        // The topic pattern is a PATTERN: "*"/empty means "every topic" and is
        // evaluated BY the data policy (only a `*`-object grant allows it) —
        // the same object the in-stream recheck below re-authorizes.
        if let Err(err) = self
            .authorize_pattern(&security, &topic_pattern, "PublishCDC")
            .await
        {
            return self.record_grpc("PublishCDC", started, Err(err));
        }
        let Some(cdc_engine) = &self.cdc_engine else {
            return self.record_grpc(
                "PublishCDC",
                started,
                Err(crate::runtime::executor_utils::capability_status(
                    "cdc",
                    "PublishCDC",
                    "cdc_tailer",
                    "CDC tailer is not configured; set UDB_KAFKA_BROKERS or use udb dev up --embedded to enable PublishCDC",
                )),
            );
        };
        let since_event_id = if request.since_event_id.trim().is_empty() {
            None
        } else {
            Some(request.since_event_id)
        };
        let stream_options = crate::runtime::cdc::CdcStreamOptions {
            progress_markers: request.progress_markers,
        };
        let start_earliest = request.start == crate::proto::CdcConsumerStart::Earliest as i32;
        // Claim every named subscription, including an explicit resume UUID,
        // before delivery. Anonymous subscriptions retain their existing anchor.
        let watermark = if named {
            let claim = async {
                validate_cdc_consumer_name(&request.consumer_name)?;
                cdc_engine.validate_consumer_subscription(
                    &security.scopes,
                    &topic_pattern,
                    &security.tenant_id,
                    &security.project_id,
                )?;
                let owner = cdc_consumer_owner(verified_principal.as_ref())?;
                self.load_cdc_consumer_cursor(
                    &security.request_context(),
                    request.consumer_name.trim(),
                    &topic_pattern,
                    &owner,
                    start_earliest,
                )
                .await
            }
            .await;
            match claim {
                Ok(cursor) if since_event_id.is_none() => Some(cursor),
                Ok(_) => None,
                Err(err) => return self.record_grpc("PublishCDC", started, Err(err)),
            }
        } else {
            None
        };
        let cdc_ctx = security.request_context();
        let runtime = self.runtime_snapshot();
        let channels = runtime.channels().clone();
        let op = crate::runtime::channels::OperationChannel::Cdc;
        let (stream_budget, deadline_reason) = match cdc_stream_budget(
            runtime.config().channels.cdc_stream_max_secs,
            security.expires_at_unix,
            unix_now_i64(),
        ) {
            Ok(value) => value,
            Err(err) => return self.record_grpc("PublishCDC", started, Err(err)),
        };
        // Admission belongs to the whole lazy response stream. `admit_on` uses
        // the same tenant/project semaphore hierarchy and metrics as native
        // services, and the guard below retains the permit until completion,
        // error, server deadline, or client cancellation.
        let permit = match super::native_helpers::admit_on(
            Some(&channels),
            &self.metrics,
            "cdc",
            op,
            &cdc_ctx.tenant_id,
            Some(&cdc_ctx.project_id),
        )
        .await
        {
            Ok(permit) => permit,
            Err(err) => return self.record_grpc("PublishCDC", started, Err(err)),
        };
        let guard = CdcStreamLifetimeGuard::new(permit, self.metrics.clone());
        let deadline = tokio::time::Instant::now() + stream_budget;
        let authz_snapshot = self.authz_snapshot();
        let recheck_topic_pattern = topic_pattern.clone();
        // Opening the stream is a request and keeps the CDC channel timeout.
        let setup_deadline = deadline.min(
            tokio::time::Instant::now()
                + Duration::from_secs(channels.deadline_secs(op, None).max(1)),
        );
        let result = tokio::time::timeout_at(
            setup_deadline,
            cdc_engine.stream_cdc_with_cursor(
                security.scopes.clone(),
                topic_pattern,
                since_event_id,
                Some(security.tenant_id.clone()),
                Some(security.project_id.clone()),
                watermark,
                stream_options,
            ),
        )
        .await;

        match result {
            Ok(Ok(stream)) => {
                let guarded_stream = guard_cdc_response_stream(
                    stream,
                    guard,
                    deadline,
                    deadline_reason,
                    credential_revalidator,
                    security,
                    authz_snapshot,
                    recheck_topic_pattern,
                );
                let mapped_stream = guarded_stream.map(|item| item.map(proto_cdc_envelope));
                self.record_grpc(
                    "PublishCDC",
                    started,
                    Ok(Response::new(
                        Box::pin(mapped_stream) as ResponseStream<CdcEnvelope>
                    )),
                )
            }
            Ok(Err(err)) => self.record_grpc("PublishCDC", started, Err(err)),
            Err(_) => {
                self.metrics.inc_channel_timeout("cdc");
                self.record_grpc(
                    "PublishCDC",
                    started,
                    Err(crate::runtime::executor_utils::deadline_exceeded_status(
                        "cdc",
                        "cdc stream setup",
                        crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                        "CDC stream setup exceeded the configured authorization lifetime",
                    )),
                )
            }
        }
    }

    pub(crate) async fn create_materialized_view_inner(
        &self,
        request: Request<ViewDefinition>,
    ) -> Result<Response<MutationResponse>, Status> {
        let started = Instant::now();
        let security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc("CreateMaterializedView", started, Err(e)),
        };
        let request = request.into_inner();
        if let Err(err) = self
            .authorize(&security, &request.name, "CreateMaterializedView")
            .await
        {
            return self.record_grpc("CreateMaterializedView", started, Err(err));
        }
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        let runtime = self.runtime_snapshot();
        let metadata_context = security.request_context();
        let response_context = metadata_context.clone();
        let result = self
            .execute_with_channel(
                crate::runtime::channels::OperationChannel::Admin,
                || async move {
                    runtime
                        .create_materialized_view(manifest, request, metadata_context)
                        .await
                },
            )
            .await;

        match result {
            Ok(res) => self.record_grpc(
                "CreateMaterializedView",
                started,
                Ok(self.with_catalog_response_headers(Response::new(res), &response_context)),
            ),
            Err(err) => self.record_grpc("CreateMaterializedView", started, Err(err)),
        }
    }

    /// Settle only a retained event authorized for this verified consumer.
    pub(crate) async fn ack_cdc_events_inner(
        &self,
        request: Request<crate::proto::AckCdcEventsRequest>,
    ) -> Result<Response<crate::proto::AckCdcEventsResponse>, Status> {
        self.settle_cdc_event_inner(request, None).await
    }

    pub(crate) async fn nack_cdc_events_inner(
        &self,
        request: Request<crate::proto::NackCdcEventsRequest>,
    ) -> Result<Response<crate::proto::AckCdcEventsResponse>, Status> {
        let (metadata, extensions, request) = request.into_parts();
        let failure = CdcConsumerFailure {
            attempts: request.attempts,
            reason: request.failure_reason,
        };
        self.settle_cdc_event_inner(
            Request::from_parts(
                metadata,
                extensions,
                crate::proto::AckCdcEventsRequest {
                    context: request.context,
                    consumer_name: request.consumer_name,
                    topic_pattern: request.topic_pattern,
                    event_id: request.event_id,
                },
            ),
            Some(failure),
        )
        .await
    }

    /// Ordinary acknowledgments and poison settlement share identity, topic,
    /// journal and monotonic cursor enforcement. A poison settlement adds a
    /// durable DLQ record in the SAME transaction, before returning success.
    async fn settle_cdc_event_inner(
        &self,
        request: Request<crate::proto::AckCdcEventsRequest>,
        failure: Option<CdcConsumerFailure>,
    ) -> Result<Response<crate::proto::AckCdcEventsResponse>, Status> {
        let started = Instant::now();
        let method = if failure.is_some() {
            "NackCdcEvents"
        } else {
            "AckCdcEvents"
        };
        let result = async {
            let (security, principal) = crate::runtime::security::security_and_verified_principal_from_request(&request)?;
            super::tenant_service::tenant_status_gate(&security.tenant_id)?;
            let owner = cdc_consumer_owner(principal.as_ref())?;
            let request = request.into_inner();
            validate_cdc_consumer_name(&request.consumer_name)?;
            if let Some(failure) = &failure {
                failure.validate()?;
            }
            let topic_pattern = match request.topic_pattern.trim() {
                "" => "*".to_string(),
                value => value.to_string(),
            };
            self.authorize_pattern(&security, &topic_pattern, "PublishCDC").await?;
            let engine = self.cdc_engine.as_ref().ok_or_else(|| {
                crate::runtime::executor_utils::capability_status(
                    "cdc", method, "cdc_tailer",
                    "CDC tailer is not configured for consumer event authorization",
                )
            })?;
            engine.validate_consumer_subscription(
                &security.scopes, &topic_pattern, &security.tenant_id, &security.project_id,
            )?;
            let event_id = uuid::Uuid::parse_str(request.event_id.trim()).map_err(|_| {
                crate::runtime::executor_utils::invalid_argument_fields(
                    "event_id must be the UUID of a retained authorized event",
                    [("event_id", "must be a UUID")],
                )
            })?;
            let ctx = security.request_context();
            let consumer = request.consumer_name.trim().to_string();
            let runtime = self.runtime_snapshot();
            let pool = runtime.pg_pool()?.clone();
            let config = crate::runtime::system::SystemCatalogConfig::current();
            let journal = config.cdc_journal_relation();
            let relation = config.cdc_consumer_cursors_relation();
            let journal_read_failed = |err: sqlx::Error| {
                crate::runtime::executor_utils::sqlx_error_to_status("CDC journal read failed", &err)
            };
            let not_retained = || crate::runtime::executor_utils::schema_status(
                Code::NotFound, "cdc", method, "cdc_ack_event_not_found",
                "acknowledged CDC event is unknown or no longer retained",
            );
            // A progress marker's token acknowledges "read through position P":
            // the stream already applied this consumer's topic and scope filter
            // to every row up to P, so no single row is authorized here and no
            // foreign row's id is ever stored as the cursor.
            let (published_at, journal_position, settled_event) =
                match crate::runtime::cdc::journal::decode_progress_token(&event_id) {
                    Some(position) => {
                        if failure.is_some() {
                            return Err(crate::runtime::executor_utils::invalid_argument_fields(
                                "a progress marker is not an event and cannot be dead-lettered",
                                [("event_id", "must be a retained event, not a progress token")],
                            ));
                        }
                        let head = crate::runtime::cdc::journal::head(&pool, &config)
                            .await
                            .map_err(journal_read_failed)?;
                        if position > head {
                            return Err(not_retained());
                        }
                        let near: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(&format!(
                            "SELECT published_at FROM {journal} WHERE journal_position <= $1 ORDER BY journal_position DESC LIMIT 1"
                        )).bind(position).fetch_optional(&pool).await.map_err(journal_read_failed)?;
                        let published_at = match near {
                            Some(published_at) => published_at,
                            None => sqlx::query_scalar(&format!(
                                "SELECT last_published_at FROM {relation} WHERE tenant_id = $1 AND project_id = $2 AND consumer_name = $3 AND topic_pattern = $4"
                            ))
                            .bind(&ctx.tenant_id).bind(&ctx.project_id).bind(&consumer).bind(&topic_pattern)
                            .fetch_optional(&pool).await.map_err(journal_read_failed)?
                            .unwrap_or(chrono::DateTime::<chrono::Utc>::UNIX_EPOCH),
                        };
                        (published_at, position, None)
                    }
                    None => {
                        let event: Option<(String, serde_json::Value, chrono::DateTime<chrono::Utc>, i64)> = sqlx::query_as(&format!(
                            "SELECT topic, payload, published_at, journal_position FROM {journal} WHERE event_id = $1"
                        )).bind(event_id).fetch_optional(&pool).await.map_err(journal_read_failed)?;
                        let Some((topic, payload, published_at, journal_position)) = event else {
                            return Err(not_retained());
                        };
                        engine.validate_consumer_event(
                            &security.scopes, &topic_pattern, &topic, &payload, &security.tenant_id, &security.project_id,
                        )?;
                        (published_at, journal_position, Some((topic, payload)))
                    }
                };
            let sql = format!(
                "INSERT INTO {relation} AS current_cursor (tenant_id, project_id, consumer_name, topic_pattern, last_event_id, owner_identity, last_published_at, last_journal_position, acked_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW()) \
                 ON CONFLICT (tenant_id, project_id, consumer_name, topic_pattern) DO UPDATE SET \
                   last_event_id = CASE WHEN current_cursor.last_journal_position <= EXCLUDED.last_journal_position THEN EXCLUDED.last_event_id ELSE current_cursor.last_event_id END, \
                   last_published_at = CASE WHEN current_cursor.last_journal_position <= EXCLUDED.last_journal_position THEN EXCLUDED.last_published_at ELSE current_cursor.last_published_at END, \
                   last_journal_position = GREATEST(current_cursor.last_journal_position, EXCLUDED.last_journal_position), acked_at = NOW() \
                 WHERE current_cursor.owner_identity = EXCLUDED.owner_identity \
                 RETURNING EXTRACT(EPOCH FROM acked_at)::BIGINT"
            );
            let mut tx = pool.begin().await.map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("CDC settlement transaction failed", &err)
            })?;
            let settled = async {
                let acked_at: Option<i64> = sqlx::query_scalar(&sql)
                    .bind(&ctx.tenant_id).bind(&ctx.project_id).bind(&consumer)
                    .bind(&topic_pattern).bind(event_id).bind(&owner).bind(published_at).bind(journal_position)
                    .fetch_optional(&mut *tx).await
                    .map_err(|err| crate::runtime::executor_utils::sqlx_error_to_status("CDC consumer cursor write failed", &err))?;
                let Some(acked_at_unix) = acked_at else { return Err(cdc_consumer_owner_refusal()); };
                if let (Some(failure), Some((topic, payload))) = (&failure, &settled_event) {
                    use sha2::{Digest, Sha256};
                    // An event can fail for several independent named consumers.
                    // The existing DLQ's unique(event_id) is kept; record each
                    // failure under an unambiguous, bounded identity key.
                    let mut hasher = Sha256::new();
                    for part in [&owner, &consumer, &topic_pattern] {
                        hasher.update((part.len() as u64).to_be_bytes());
                        hasher.update(part.as_bytes());
                    }
                    let failure_key = format!("{:x}", hasher.finalize());
                    let now = chrono::Utc::now();
                    let mut dlq_payload = serde_json::json!({
                        "failed_event": payload,
                        "failure_metadata": {
                            "service": "udb-cdc-consumer", "error_type": "CONSUMER_HANDLER_FAILED",
                            "error_message": failure.reason, "failed_at": now, "retry_count": 0,
                        },
                        "consumer_failures": {},
                    });
                    dlq_payload["consumer_failures"][&failure_key] = serde_json::json!({
                        "owner_identity": owner, "consumer_name": consumer,
                        "topic_pattern": topic_pattern, "attempts": failure.attempts,
                        "failure_reason": failure.reason, "failed_at": now,
                    });
                    let dlq = config.dlq_relation();
                    let dlq_id: Option<uuid::Uuid> = sqlx::query_scalar(&format!(
                        "INSERT INTO {dlq} AS current_dlq (event_id, topic, tenant_id, project_id, payload, error_type, error_message, status, next_retry_at) \
                         VALUES ($1, $2, $3, $4, $5, 'CONSUMER_HANDLER_FAILED', $6, 'QUARANTINED', NULL) \
                         ON CONFLICT (event_id) DO UPDATE SET \
                           payload = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.payload ELSE (CASE WHEN current_dlq.payload ? 'failed_event' THEN current_dlq.payload ELSE jsonb_build_object('failed_event', current_dlq.payload, 'failure_metadata', EXCLUDED.payload->'failure_metadata') END) || jsonb_build_object('consumer_failures', COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) || (EXCLUDED.payload->'consumer_failures')) END, \
                           status = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.status ELSE 'QUARANTINED' END, \
                           next_retry_at = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.next_retry_at ELSE NULL END, \
                           updated_at = CASE WHEN COALESCE(current_dlq.payload->'consumer_failures', '{{}}'::jsonb) ? $7 THEN current_dlq.updated_at ELSE NOW() END \
                         WHERE current_dlq.tenant_id = EXCLUDED.tenant_id AND current_dlq.project_id = EXCLUDED.project_id AND current_dlq.topic = EXCLUDED.topic \
                         RETURNING dlq_id"
                    ))
                    .bind(event_id).bind(topic.as_str()).bind(&ctx.tenant_id).bind(&ctx.project_id)
                    .bind(dlq_payload).bind(&failure.reason).bind(&failure_key)
                    .fetch_optional(&mut *tx).await
                    .map_err(|err| crate::runtime::executor_utils::sqlx_error_to_status("CDC consumer dead-letter write failed", &err))?;
                    if dlq_id.is_none() {
                        return Err(crate::runtime::executor_utils::policy_status_with_code(
                            Code::PermissionDenied, method, "cdc_ack_event_scope_mismatch",
                            "existing dead-letter event belongs to another scope",
                        ));
                    }
                }
                Ok(acked_at_unix)
            }.await;
            let acked_at_unix = match settled {
                Ok(acked) => {
                    tx.commit().await.map_err(|err| crate::runtime::executor_utils::sqlx_error_to_status("CDC settlement commit failed", &err))?;
                    acked
                }
                Err(err) => {
                    let _ = tx.rollback().await;
                    return Err(err);
                }
            };
            if let Some(failure) = &failure {
                if let Err(err) = runtime.write_audit_log(
                    &security.service_identity, method, &event_id.to_string(),
                    &serde_json::json!({"consumer_name": consumer, "topic_pattern": topic_pattern, "owner_identity": owner, "event_id": event_id, "attempts": failure.attempts}),
                    "ok", &security.tenant_id, "", &security.correlation_id,
                ).await {
                    tracing::warn!(error = %err, operation = method, "consumer settlement audit log write failed");
                }
            }
            Ok(Response::new(crate::proto::AckCdcEventsResponse {
                consumer_name: consumer, topic_pattern, event_id: event_id.to_string(), acked_at_unix,
            }))
        }.await;
        self.record_grpc(method, started, result)
    }

    /// Claim a name once and retain its ordered watermark independently of
    /// journal retention. Legacy unowned rows require explicit operator mapping.
    /// A new name starts at the committed journal head unless the claim asks
    /// for the earliest retained event; an existing name keeps its cursor.
    async fn load_cdc_consumer_cursor(
        &self,
        ctx: &crate::broker::RequestContext,
        consumer: &str,
        topic_pattern: &str,
        owner: &str,
        start_earliest: bool,
    ) -> Result<i64, Status> {
        let runtime = self.runtime_snapshot();
        let pool = runtime.pg_pool()?.clone();
        let config = crate::runtime::system::SystemCatalogConfig::current();
        let relation = config.cdc_consumer_cursors_relation();
        let heads = crate::runtime::cdc::journal::head_relation(&config);
        sqlx::query(&format!(
            "INSERT INTO {relation} (tenant_id, project_id, consumer_name, topic_pattern, last_event_id, owner_identity, last_published_at, last_journal_position) \
             VALUES ($1, $2, $3, $4, $5, $6, \
               CASE WHEN $7::BOOLEAN THEN 'epoch'::TIMESTAMPTZ ELSE NOW() END, \
               CASE WHEN $7::BOOLEAN THEN 0 ELSE COALESCE((SELECT last_position FROM {heads} WHERE journal_schema = $8 AND journal_table = $9), 0) END) \
             ON CONFLICT (tenant_id, project_id, consumer_name, topic_pattern) DO NOTHING"
        )).bind(&ctx.tenant_id).bind(&ctx.project_id).bind(consumer).bind(topic_pattern)
            .bind(uuid::Uuid::nil()).bind(owner).bind(start_earliest)
            .bind(&config.cdc.system_schema).bind(&config.cdc_journal_table)
            .execute(&pool).await.map_err(|err| {
                crate::runtime::executor_utils::sqlx_error_to_status("CDC consumer claim failed", &err)
            })?;
        let (journal_position, stored_owner): (i64, String) = sqlx::query_as(&format!(
            "SELECT last_journal_position, owner_identity FROM {relation} \
             WHERE tenant_id = $1 AND project_id = $2 AND consumer_name = $3 AND topic_pattern = $4"
        ))
        .bind(&ctx.tenant_id)
        .bind(&ctx.project_id)
        .bind(consumer)
        .bind(topic_pattern)
        .fetch_one(&pool)
        .await
        .map_err(|err| {
            crate::runtime::executor_utils::sqlx_error_to_status(
                "CDC consumer cursor read failed",
                &err,
            )
        })?;
        if stored_owner != owner {
            return Err(cdc_consumer_owner_refusal());
        }
        Ok(journal_position)
    }

    pub(crate) async fn enqueue_outbox_event_inner(
        &self,
        request: Request<EnqueueOutboxEventRequest>,
    ) -> Result<Response<EnqueueOutboxEventResponse>, Status> {
        let started = Instant::now();
        let security = match security_from_request(&request) {
            Ok(s) => s,
            Err(e) => return self.record_grpc("EnqueueOutboxEvent", started, Err(e)),
        };
        let request = request.into_inner();
        if let Err(err) = self
            .authorize(&security, &request.topic, "EnqueueOutboxEvent")
            .await
        {
            return self.record_grpc("EnqueueOutboxEvent", started, Err(err));
        }
        let mut payload = request
            .payload
            .as_ref()
            .map(crate::runtime::executor_utils::struct_to_json)
            .unwrap_or(serde_json::Value::Null);
        let cdc_config = self.runtime_snapshot().config().cdc.clone();
        let schema_uri = if request.schema_uri.is_empty() {
            None
        } else {
            Some(request.schema_uri.as_str())
        };
        let idempotency_key = if request.idempotency_key.is_empty() {
            None
        } else {
            Some(request.idempotency_key.as_str())
        };
        let runtime = self.runtime_snapshot();
        let metadata_context = security.request_context();
        // The envelope's tenant/project come from the caller-supplied PAYLOAD, and
        // `prepare_outbox_envelope` only checks that tenant_id is non-empty - it
        // takes no request context, so it cannot tell the payload's tenant from the
        // caller's. A principal allowed to publish on a topic could therefore emit
        // a CDC envelope attributed to ANY tenant, and every downstream consumer
        // that trusts the envelope would believe it.
        //
        // Bind them to the verified claim here, where the context IS available. A
        // genuine cross-tenant admin may still publish on another tenant's behalf;
        // everyone else is held to their own scope. An absent payload tenant is
        // left alone for `prepare_outbox_envelope` to reject with its own message.
        if let Some(obj) = payload.as_object() {
            let payload_tenant = obj
                .get("tenant_id")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            let payload_project = obj
                .get("project_id")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            if crate::runtime::service::method_security::claim_context_present() {
                let ctx = crate::runtime::service::method_security::current_claim_context();
                if let Err(err) =
                    crate::runtime::service::method_security::enforce_body_tenant_matches_claim(
                        &ctx,
                        payload_tenant,
                        payload_project,
                    )
                {
                    return self.record_grpc("EnqueueOutboxEvent", started, Err(err));
                }
            }
        }
        let response_context = metadata_context.clone();
        let topic = request.topic.clone();
        let partition_key = request.partition_key.clone();
        let valid_topics = cdc_config.valid_topics.clone();
        let manifest = &self.catalog.active_for(&security.project_id).manifest;
        payload = crate::runtime::cdc::apply_manifest_cdc_redaction(
            manifest,
            "",
            &topic,
            schema_uri,
            payload,
            cdc_config.redaction_mode,
            cdc_config.redaction_version,
        );

        // urgent_fix #2: scope the CDC channel permit to the caller's tenant/project
        // (per-tenant rate limiting) instead of the shared `anonymous` bucket.
        let result = self
            .execute_with_channel_scoped(
                crate::runtime::channels::OperationChannel::Cdc,
                Some(&response_context),
                None,
                || async move {
                    runtime
                        .enqueue_outbox_event(
                            &topic,
                            &partition_key,
                            payload,
                            schema_uri,
                            idempotency_key,
                            &valid_topics,
                            &metadata_context,
                        )
                        .await
                },
            )
            .await;

        match result {
            Ok(result) => self.record_grpc(
                "EnqueueOutboxEvent",
                started,
                Ok(self.with_catalog_response_headers(
                    Response::new(EnqueueOutboxEventResponse {
                        event_id: result.event_id,
                        enqueued: result.enqueued,
                        was_duplicate: result.was_duplicate,
                    }),
                    &response_context,
                )),
            ),
            Err(err) => self.record_grpc("EnqueueOutboxEvent", started, Err(err)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumer_failure_rejects_unbounded_attempts_and_diagnostics() {
        for attempts in [0, CDC_MAX_HANDLER_ATTEMPTS + 1] {
            assert_eq!(
                CdcConsumerFailure {
                    attempts,
                    reason: String::new()
                }
                .validate()
                .unwrap_err()
                .code(),
                Code::InvalidArgument,
            );
        }
        assert!(
            CdcConsumerFailure {
                attempts: CDC_MAX_HANDLER_ATTEMPTS,
                reason: "ক".repeat(682)
            }
            .validate()
            .is_ok()
        );
        assert_eq!(
            CdcConsumerFailure {
                attempts: 1,
                reason: "ক".repeat(683)
            }
            .validate()
            .unwrap_err()
            .code(),
            Code::InvalidArgument
        );
    }

    #[test]
    fn transaction_error_frame_keeps_the_original_code_and_reason() {
        use prost::Message as _;
        let detail = crate::proto::ErrorDetail {
            reason: "UDB_CAS_CONFLICT".into(),
            ..Default::default()
        };
        let mut status = crate::runtime::executor_utils::failed_precondition_fields(
            "opaque operator text",
            [("version", "mismatch")],
        );
        status.metadata_mut().insert_bin(
            "udb-error-detail-bin",
            tonic::metadata::MetadataValue::from_bytes(&detail.encode_to_vec()),
        );
        let frame = tx_refusal_frame(&status);
        assert_eq!(frame.code, tonic::Code::FailedPrecondition as i32);
        assert_eq!(frame.error_detail.unwrap().reason, "UDB_CAS_CONFLICT");
    }

    #[test]
    fn cdc_stream_lives_until_its_credential_expires() {
        let (budget, reason) =
            cdc_stream_budget(0, 4_600, 1_000).expect("live credential has a stream budget");
        assert_eq!(budget, Duration::from_secs(3_600));
        assert_eq!(reason, CdcStreamDeadlineReason::CredentialExpired);
        // An operator's ceiling still applies when it is the shorter one.
        let (budget, reason) = cdc_stream_budget(900, 4_600, 1_000).expect("bounded");
        assert_eq!(budget, Duration::from_secs(900));
        assert_eq!(reason, CdcStreamDeadlineReason::ReauthenticationRequired);
    }

    #[test]
    fn cdc_stream_without_a_credential_expiry_has_no_short_cut() {
        let (budget, _) = cdc_stream_budget(0, 0, 1_000).expect("non-expiring credential");
        assert_eq!(budget, Duration::from_secs(CDC_STREAM_UNBOUNDED_SECS));
        let (budget, reason) = cdc_stream_budget(30, 0, 1_000).expect("operator ceiling");
        assert_eq!(budget, Duration::from_secs(30));
        assert_eq!(reason, CdcStreamDeadlineReason::ReauthenticationRequired);
    }

    fn tx_security() -> SecurityContext {
        SecurityContext {
            tenant_id: "acme".to_string(),
            purpose: "billing".to_string(),
            service_identity: "svc:billing".to_string(),
            scopes: vec!["udb:write".to_string()],
            ..SecurityContext::default()
        }
    }

    fn tx_snapshot() -> AuthzSnapshot {
        AuthzSnapshot {
            version: "v1".to_string(),
            policies: vec![crate::runtime::authz::AuthzPolicy {
                id: "invoice-upsert".to_string(),
                effect: crate::runtime::authz::Effect::Allow,
                subject: "svc:billing".to_string(),
                tenant: "acme".to_string(),
                action: "Upsert".to_string(),
                resource: "acme.billing.v1.Invoice".to_string(),
                ..Default::default()
            }],
            ..AuthzSnapshot::default()
        }
    }

    fn mutation(operation: &str, message_type: &str) -> Mutation {
        Mutation {
            operation: operation.to_string(),
            message_type: message_type.to_string(),
            ..Mutation::default()
        }
    }

    #[test]
    fn tx_filters_and_expected_values_on_pii_columns_need_the_pii_scope() {
        use crate::generation::{ManifestColumn, ManifestColumnSecurity, ManifestTable};
        let manifest = crate::generation::CatalogManifest {
            tables: vec![ManifestTable {
                message_name: "Customer".to_string(),
                schema: "billing".to_string(),
                table: "customers".to_string(),
                columns: vec![
                    ManifestColumn {
                        field_name: "id".to_string(),
                        column_name: "id".to_string(),
                        ..ManifestColumn::default()
                    },
                    ManifestColumn {
                        field_name: "email".to_string(),
                        column_name: "email".to_string(),
                        security: ManifestColumnSecurity {
                            is_pii: true,
                            ..ManifestColumnSecurity::default()
                        },
                        ..ManifestColumn::default()
                    },
                ],
                ..ManifestTable::default()
            }],
            ..crate::generation::CatalogManifest::default()
        };
        let on = |key: &str| prost_types::Struct {
            fields: [(
                key.to_string(),
                prost_types::Value {
                    kind: Some(prost_types::value::Kind::StringValue("x".to_string())),
                },
            )]
            .into_iter()
            .collect(),
        };
        let security = tx_security();
        let by_id = Mutation {
            filter: Some(on("id")),
            ..mutation("update", "Customer")
        };
        enforce_tx_mutation_export_controls(&manifest, &security, &[by_id])
            .expect("a filter on a column that is not PII");
        let by_email = Mutation {
            filter: Some(on("email")),
            ..mutation("delete", "Customer")
        };
        let cas_on_email = Mutation {
            expected: Some(on("email")),
            ..mutation("upsert", "Customer")
        };
        for probe in [by_email, cas_on_email] {
            let err = enforce_tx_mutation_export_controls(&manifest, &security, &[probe.clone()])
                .expect_err("a PII column in a write predicate needs the scope");
            assert_eq!(err.code(), tonic::Code::PermissionDenied);
            let scoped = SecurityContext {
                scopes: vec!["udb:write".to_string(), "udb:pii:read".to_string()],
                ..tx_security()
            };
            enforce_tx_mutation_export_controls(&manifest, &scoped, &[probe])
                .expect("udb:pii:read may name a PII column");
        }
    }

    #[test]
    fn tx_mutation_authz_target_uses_unary_action_tokens() {
        let m = mutation("UPSERT", "acme.billing.v1.Invoice");
        assert_eq!(
            tx_mutation_authz_target(&mutation("INSERT", "acme.billing.v1.Invoice")).unwrap(),
            ("acme.billing.v1.Invoice", "Upsert")
        );
        assert_eq!(
            tx_mutation_authz_target(&m).unwrap(),
            ("acme.billing.v1.Invoice", "Upsert")
        );
        assert_eq!(
            tx_mutation_authz_target(&mutation("update", "T"))
                .unwrap()
                .1,
            "Update"
        );
        assert_eq!(
            tx_mutation_authz_target(&mutation("delete", "T"))
                .unwrap()
                .1,
            "Delete"
        );
        let put = Mutation {
            operation: "put_object".to_string(),
            bucket: "invoices".to_string(),
            ..Mutation::default()
        };
        assert_eq!(
            tx_mutation_authz_target(&put).unwrap(),
            ("invoices", "PutObject")
        );
        let err = tx_mutation_authz_target(&mutation("drop_table", "T"))
            .expect_err("unsupported operations fail closed");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn begin_tx_authorizes_every_mutation_before_apply() {
        let snapshot = tx_snapshot();
        let security = tx_security();
        // Allowed: the policy grants Upsert on Invoice.
        authorize_tx_mutations(
            &snapshot,
            &security,
            &[
                mutation("upsert", "acme.billing.v1.Invoice"),
                Mutation {
                    commit: true,
                    ..Mutation::default()
                },
            ],
        )
        .await
        .expect("a granted mutation set is allowed");

        // One ungranted mutation (Delete is not granted) refuses the whole tx.
        let err = authorize_tx_mutations(
            &snapshot,
            &security,
            &[
                mutation("upsert", "acme.billing.v1.Invoice"),
                mutation("delete", "acme.billing.v1.Invoice"),
            ],
        )
        .await
        .expect_err("an ungranted mutation must refuse the transaction");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        // A different table is not covered by the Invoice grant.
        let err = authorize_tx_mutations(
            &snapshot,
            &security,
            &[mutation("upsert", "acme.hr.v1.Salary")],
        )
        .await
        .expect_err("a table outside the grant must be denied");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        // A write that ALSO carries `commit: true` is applied, so it is
        // authorized — the commit flag is not a way past the per-table check.
        let err = authorize_tx_mutations(
            &snapshot,
            &security,
            &[Mutation {
                commit: true,
                ..mutation("delete", "acme.billing.v1.Invoice")
            }],
        )
        .await
        .expect_err("a committing write must still be authorized");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        // A caller-supplied wildcard message type never bypasses the policy.
        for wildcard in ["*", ""] {
            let err = authorize_tx_mutations(&snapshot, &security, &[mutation("upsert", wildcard)])
                .await
                .expect_err("a wildcard/empty tx message type must be refused");
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn cdc_stream_budget_rejects_already_expired_credentials() {
        let status = cdc_stream_budget(30, 1_000, 1_000)
            .expect_err("expired credential must not open a stream");
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }
}
