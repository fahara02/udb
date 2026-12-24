//! Consumer-group RPC handlers: `ClaimCdcEvents` and `SettleCdcEvents`.
//!
//! Both make the checks a named `PublishCDC` subscription makes: a verified
//! principal, an active tenant, the `PublishCDC` data policy on the topic
//! pattern, the read scope, the current topic policy, and the owner of the name.
use super::handlers_tx::{CDC_FAILURE_REASON_MAX_BYTES, cdc_consumer_owner, validate_cdc_name};
use super::*;
use crate::runtime::cdc::consumer_group::{ClaimOptions, DeadLettered, GroupKey, Settlement};
use crate::runtime::executor_utils::invalid_argument_fields;

const DEFAULT_MAX_EVENTS: u32 = 100;
const MAX_EVENTS: u32 = 1_000;
const DEFAULT_LEASE_SECONDS: u32 = 30;
const MAX_LEASE_SECONDS: u32 = 3_600;
const DEFAULT_DELIVERY_ATTEMPTS: u32 = 5;
const MAX_DELIVERY_ATTEMPTS: u32 = 1_000;
/// The interval an open CDC stream is re-authorized at: a waiting member is
/// authorized again by its next call, so a revoked one ends as soon.
const MAX_WAIT_MS: u32 = 5_000;

/// `0` takes the default; anything outside the range is refused, not clamped.
fn bounded(
    field: &'static str,
    value: u32,
    default: u32,
    range: std::ops::RangeInclusive<u32>,
) -> Result<u32, Status> {
    if value == 0 {
        return Ok(default);
    }
    if range.contains(&value) {
        return Ok(value);
    }
    Err(invalid_argument_fields(
        format!(
            "{field} must be between {} and {}",
            range.start(),
            range.end()
        ),
        [(field, "out of range")],
    ))
}

fn claim_options(request: &crate::proto::ClaimCdcEventsRequest) -> Result<ClaimOptions, Status> {
    validate_cdc_name("member_name", &request.member_name)?;
    let attempts = bounded(
        "max_delivery_attempts",
        request.max_delivery_attempts,
        DEFAULT_DELIVERY_ATTEMPTS,
        2..=MAX_DELIVERY_ATTEMPTS,
    )?;
    Ok(ClaimOptions {
        member: request.member_name.trim().to_string(),
        max_events: bounded(
            "max_events",
            request.max_events,
            DEFAULT_MAX_EVENTS,
            1..=MAX_EVENTS,
        )? as usize,
        lease_seconds: bounded(
            "lease_seconds",
            request.lease_seconds,
            DEFAULT_LEASE_SECONDS,
            1..=MAX_LEASE_SECONDS,
        )?,
        max_attempts: attempts as i32,
        wait: Duration::from_millis(u64::from(bounded(
            "wait_ms",
            request.wait_ms,
            0,
            1..=MAX_WAIT_MS,
        )?)),
    })
}

fn settlement(request: &crate::proto::SettleCdcEventsRequest) -> Result<Settlement, Status> {
    let lease_id = uuid::Uuid::parse_str(request.lease_id.trim()).map_err(|_| {
        invalid_argument_fields(
            "lease_id must be the UUID a claim returned",
            [("lease_id", "must be a UUID")],
        )
    })?;
    for (field, count) in [
        ("acked_positions", request.acked_positions.len()),
        ("failures", request.failures.len()),
    ] {
        if count > MAX_EVENTS as usize {
            return Err(invalid_argument_fields(
                format!("{field} holds at most {MAX_EVENTS} events"),
                [(field, "too many")],
            ));
        }
    }
    let mut failed = std::collections::BTreeMap::new();
    for failure in &request.failures {
        if failure.reason.len() > CDC_FAILURE_REASON_MAX_BYTES {
            return Err(invalid_argument_fields(
                "reason exceeds 2048 UTF-8 bytes",
                [("failures.reason", "too long")],
            ));
        }
        if failed
            .insert(failure.journal_position, failure.reason.clone())
            .is_some()
        {
            return Err(invalid_argument_fields(
                "an event can fail only once in one call",
                [("failures.journal_position", "duplicate")],
            ));
        }
    }
    if request
        .acked_positions
        .iter()
        .any(|position| failed.contains_key(position))
    {
        return Err(invalid_argument_fields(
            "an event cannot be both acknowledged and failed",
            [("acked_positions", "also listed in failures")],
        ));
    }
    Ok(Settlement {
        lease_id,
        acked: request.acked_positions.clone(),
        failed: failed.into_iter().collect(),
        renew_seconds: match request.renew_lease_seconds {
            0 => None,
            seconds => Some(bounded(
                "renew_lease_seconds",
                seconds,
                0,
                1..=MAX_LEASE_SECONDS,
            )?),
        },
        release: request.release,
    })
}

/// A caller authorized to act for one consumer group.
struct GroupCaller {
    security: SecurityContext,
    engine: Arc<CdcEngine>,
    key: GroupKey,
}

impl DataBrokerService {
    async fn authorize_cdc_group<T>(
        &self,
        method: &'static str,
        request: &Request<T>,
        group_name: &str,
        topic_pattern: &str,
    ) -> Result<GroupCaller, Status> {
        let (security, principal) =
            crate::runtime::security::security_and_verified_principal_from_request(request)?;
        super::tenant_service::tenant_status_gate(&security.tenant_id)?;
        let owner = cdc_consumer_owner(principal.as_ref())?;
        validate_cdc_name("group_name", group_name)?;
        let topic_pattern = match topic_pattern.trim() {
            "" => "*".to_string(),
            value => value.to_string(),
        };
        self.authorize_pattern(&security, &topic_pattern, "PublishCDC")
            .await?;
        let engine = self.cdc_engine.clone().ok_or_else(|| {
            crate::runtime::executor_utils::capability_status(
                "cdc",
                method,
                "cdc_tailer",
                "CDC tailer is not configured; consumer groups need the change journal it writes",
            )
        })?;
        let context = security.request_context();
        Ok(GroupCaller {
            key: GroupKey {
                tenant_id: context.tenant_id.clone(),
                project_id: context.project_id.clone(),
                group: group_name.trim().to_string(),
                topic_pattern,
                owner,
            },
            security,
            engine,
        })
    }

    async fn audit_group_dead_letters(
        &self,
        method: &'static str,
        caller: &GroupCaller,
        dead_lettered: &[DeadLettered],
    ) {
        let runtime = self.runtime_snapshot();
        for event in dead_lettered {
            if let Err(err) = runtime
                .write_audit_log(
                    &caller.security.service_identity,
                    method,
                    &event.event_id.to_string(),
                    &serde_json::json!({
                        "consumer_name": caller.key.stored_name(),
                        "topic_pattern": caller.key.topic_pattern,
                        "owner_identity": caller.key.owner,
                        "event_id": event.event_id,
                        "attempts": event.attempts,
                    }),
                    "ok",
                    &caller.security.tenant_id,
                    "",
                    &caller.security.correlation_id,
                )
                .await
            {
                tracing::warn!(error = %err, operation = method, "consumer group dead-letter audit log write failed");
            }
        }
    }

    #[tracing::instrument(skip_all, name = "cdc.claim")]
    pub(crate) async fn claim_cdc_events_inner(
        &self,
        request: Request<crate::proto::ClaimCdcEventsRequest>,
    ) -> Result<Response<crate::proto::ClaimCdcEventsResponse>, Status> {
        const METHOD: &str = "ClaimCdcEvents";
        let started = Instant::now();
        let result = async {
            let body = request.get_ref();
            let caller = self
                .authorize_cdc_group(METHOD, &request, &body.group_name, &body.topic_pattern)
                .await?;
            let options = claim_options(body)?;
            let start_earliest = body.start == crate::proto::CdcConsumerStart::Earliest as i32;
            let channels = self.runtime_snapshot().channels().clone();
            // Held for the whole call, waiting included, as a stream holds its own.
            let _permit = super::native_helpers::admit_on(
                Some(&channels),
                &self.metrics,
                "cdc",
                crate::runtime::channels::OperationChannel::Cdc,
                &caller.key.tenant_id,
                Some(&caller.key.project_id),
            )
            .await?;
            let claim = caller
                .engine
                .claim_group_events(
                    &caller.key,
                    &caller.security.scopes,
                    start_earliest,
                    &options,
                )
                .await?;
            self.audit_group_dead_letters(METHOD, &caller, &claim.dead_lettered)
                .await;
            Ok(Response::new(crate::proto::ClaimCdcEventsResponse {
                lease_id: claim
                    .lease_id
                    .map(|lease| lease.to_string())
                    .unwrap_or_default(),
                events: claim
                    .events
                    .into_iter()
                    .map(|event| crate::proto::ClaimedCdcEvent {
                        event: Some(proto_cdc_envelope(event.envelope)),
                        slot: event.slot,
                        delivery_attempt: event.attempt.max(1) as u32,
                    })
                    .collect(),
                lease_seconds: options.lease_seconds,
                dead_lettered_events: claim.dead_lettered.len() as u32,
                pruned_events: claim.pruned as u32,
            }))
        }
        .await;
        self.record_grpc(METHOD, started, result)
    }

    #[tracing::instrument(skip_all, name = "cdc.settle")]
    pub(crate) async fn settle_cdc_events_inner(
        &self,
        request: Request<crate::proto::SettleCdcEventsRequest>,
    ) -> Result<Response<crate::proto::SettleCdcEventsResponse>, Status> {
        const METHOD: &str = "SettleCdcEvents";
        let started = Instant::now();
        let result = async {
            let body = request.get_ref();
            let caller = self
                .authorize_cdc_group(METHOD, &request, &body.group_name, &body.topic_pattern)
                .await?;
            let settlement = settlement(body)?;
            let settled = caller
                .engine
                .settle_group_events(&caller.key, &caller.security.scopes, &settlement)
                .await?;
            self.audit_group_dead_letters(METHOD, &caller, &settled.dead_lettered)
                .await;
            Ok(Response::new(crate::proto::SettleCdcEventsResponse {
                rejected_positions: settled.rejected,
                dead_lettered_events: settled.dead_lettered.len() as u32,
                lease_held: settled.lease_held,
                pruned_events: settled.pruned as u32,
            }))
        }
        .await;
        self.record_grpc(METHOD, started, result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim() -> crate::proto::ClaimCdcEventsRequest {
        crate::proto::ClaimCdcEventsRequest {
            member_name: "worker-1".into(),
            ..Default::default()
        }
    }

    fn settle() -> crate::proto::SettleCdcEventsRequest {
        crate::proto::SettleCdcEventsRequest {
            lease_id: uuid::Uuid::nil().to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn unset_claim_options_take_the_documented_defaults() {
        let options = claim_options(&claim()).expect("defaults");
        assert_eq!(options.max_events, 100);
        assert_eq!(options.lease_seconds, 30);
        assert_eq!(options.max_attempts, 5);
        assert!(options.wait.is_zero());
    }

    #[test]
    fn out_of_range_claim_options_are_refused() {
        for change in [
            |r: &mut crate::proto::ClaimCdcEventsRequest| r.max_events = 1_001,
            |r: &mut crate::proto::ClaimCdcEventsRequest| r.lease_seconds = 3_601,
            |r: &mut crate::proto::ClaimCdcEventsRequest| r.max_delivery_attempts = 1,
            |r: &mut crate::proto::ClaimCdcEventsRequest| r.wait_ms = 5_001,
            |r: &mut crate::proto::ClaimCdcEventsRequest| r.member_name = "a/b".into(),
        ] {
            let mut request = claim();
            change(&mut request);
            let refused = claim_options(&request).expect_err("out of range");
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn a_settlement_names_each_event_once() {
        let failure = |position| crate::proto::CdcEventFailure {
            journal_position: position,
            reason: "bad".into(),
        };
        let mut both = settle();
        both.acked_positions = vec![7];
        both.failures = vec![failure(7)];
        let mut twice = settle();
        twice.failures = vec![failure(7), failure(7)];
        let mut long = settle();
        long.failures = vec![crate::proto::CdcEventFailure {
            journal_position: 7,
            reason: "x".repeat(2049),
        }];
        let mut lease = settle();
        lease.lease_id = "nope".into();
        for request in [both, twice, long, lease] {
            let refused = settlement(&request).expect_err("refused");
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        }
        let mut good = settle();
        good.acked_positions = vec![6];
        good.failures = vec![failure(7)];
        let settlement = settlement(&good).expect("valid");
        assert_eq!(settlement.failed, [(7, "bad".to_string())]);
        assert_eq!(settlement.renew_seconds, None);
    }
}
