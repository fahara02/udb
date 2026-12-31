//! Native `NotificationService` — proto-driven Postgres CRUD over the UDB-owned
//! `udb_notification.{notification_logs,notification_templates,notification_preferences}`
//! tables. Like `auth_service`/`tenant_service`: no in-memory store, identifiers
//! resolved from the embedded proto manifest via [`NativeModel`].
//!
//! This is the control-plane surface (persist + query notification state,
//! templates, and preferences, and aggregate delivery stats). Actual outbound
//! delivery (SES/Twilio/FCM/webhook) is performed by separate delivery adapters;
//! `SendNotification` records the intent as a `NotificationLog` row.
//!
//! Module layout (no god file): [`config`] the entity message ids + delivery
//! knobs + stable error reasons + test gate + topic derivations, [`errors`] the
//! typed statuses + `error-reason` attachment + field validator, [`model`] the
//! enum<->db converters + models + projections + JSON/`PgRow` decoders + the
//! `{{placeholder}}` renderer, [`store`] the neutral-IR query/record builders +
//! opt-out lookup + shared delivery-attempt upsert, [`events`] the strict
//! transactional outbox operations, [`delivery`] the leader-elected delivery worker + generic provider
//! adapter (http-client-gated), [`handlers`] the twelve RPCs — `mod.rs` keeps only
//! the struct, the builders/require-guards, and one-line trait delegators.
//!
//! NOTE: `build_notification_service` + the constructor/wiring helpers are
//! reachable from `serve()`. When `http-client` is enabled, `serve()` also spawns
//! [`delivery::run_notification_delivery_worker_once`] under
//! `NativeWorkerHost::spawn_while_leader(singleton::WORKER_NOTIFICATION_DELIVERY)`.

use std::sync::Arc;

use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::metrics::{MetricsRecorder, NoopMetrics};
use crate::proto::udb::core::notification::services::v1 as notif_pb;
use crate::proto::udb::core::notification::services::v1::notification_service_server::NotificationService;
use crate::runtime::DataBrokerRuntime;
use crate::runtime::catalog::{CatalogManager, DEFAULT_PROJECT_ID};
use crate::runtime::channels::ChannelManager;

pub use crate::proto::udb::core::notification::services::v1::notification_service_server::NotificationServiceServer;

use super::DataBrokerService;

mod config;
mod delivery;
mod errors;
mod events;
mod handlers;
mod model;
#[cfg(test)]
mod project_store_live;
pub(crate) mod store;
#[cfg(test)]
mod tests;

// Re-exported at the module root for the leader notification-delivery worker
// (`serve()`). The batch size is the env-backed `notification_delivery_batch()`
// (default `NOTIFICATION_DELIVERY_BATCH`), wired at the worker spawn.
pub(crate) use config::{notification_delivery_batch, notification_delivery_interval};
pub(crate) use delivery::delivery_provider_problems;
#[cfg(feature = "http-client")]
pub(crate) use delivery::{
    notification_delivery_providers, provider_http_client, run_notification_delivery_worker_once,
};
// Test-only surface for the live notification HTTP delivery seam test: the
// loopback switch plus the single-pass sender and its value types.
#[cfg(all(feature = "http-client", test))]
pub(crate) use config::max_delivery_attempts;
#[cfg(all(feature = "http-client", test))]
pub(crate) use delivery::{
    ALLOW_LOOPBACK_HTTP_DELIVERY_FOR_TEST, NotificationDeliveryIntent,
    NotificationDeliveryProvider, ProviderAuth, ProviderBodyFormat, ProviderMethod,
    ProviderSuccess, run_notification_delivery_once, run_notification_delivery_worker_pass,
};

use errors::notification_capability_status;

pub struct NotificationServiceImpl {
    /// Runtime handle for P4 native-entity data-plane operations. Straightforward
    /// notification CRUD persists as typed proto entities through the native
    /// catalog, neutral IR compiler, and selected backend executor.
    pub(crate) runtime: Option<Arc<DataBrokerRuntime>>,
    /// The broker's swappable runtime. `runtime` above is the one this service
    /// was built with; a config reload replaces the runtime in here, so the
    /// delivery providers are read through it and change without a restart.
    pub(crate) live_runtime: Option<Arc<arc_swap::ArcSwap<DataBrokerRuntime>>>,
    /// Live project registry used to reject unknown-project fallback before a
    /// direct/raw notification operation can select a physical authority.
    pub(crate) catalog: Option<Arc<CatalogManager>>,
    /// Schema-qualified outbox table (`udb_system.outbox_events`) the CDC engine
    /// tails → Apache Kafka → the Spark streaming consumer. `None` = no emit.
    pub(crate) outbox_relation: Option<String>,
    /// Per-tenant fair-admission manager (the SAME one the data plane uses via
    /// `execute_with_channel_scoped`). Mutating/listing RPCs acquire a per-tenant
    /// budget through this so one tenant can't starve the shared control plane.
    /// `None` only in bare unit-test construction (no runtime wired) —
    /// `build_notification_service` always wires it in production.
    pub(crate) channels: Option<ChannelManager>,
    pub(crate) metrics: Arc<dyn MetricsRecorder>,
}

impl NotificationServiceImpl {
    pub fn new() -> Self {
        Self {
            runtime: None,
            live_runtime: None,
            catalog: None,
            outbox_relation: None,
            channels: None,
            metrics: Arc::new(NoopMetrics),
        }
    }

    /// Wire the runtime used for typed native-entity notification persistence.
    pub(crate) fn with_runtime(mut self, runtime: Option<Arc<DataBrokerRuntime>>) -> Self {
        self.runtime = runtime;
        self
    }

    /// Wire the broker's swappable runtime (see [`Self::live_runtime`]).
    pub(crate) fn with_live_runtime(
        mut self,
        live_runtime: Option<Arc<arc_swap::ArcSwap<DataBrokerRuntime>>>,
    ) -> Self {
        self.live_runtime = live_runtime;
        self
    }

    /// The delivery providers of the configuration in force right now.
    #[cfg(feature = "http-client")]
    fn delivery_providers(&self) -> Vec<delivery::NotificationDeliveryProvider> {
        if let Some(live) = &self.live_runtime {
            return notification_delivery_providers(live.load().config());
        }
        self.runtime
            .as_deref()
            .map(|runtime| notification_delivery_providers(runtime.config()))
            .unwrap_or_default()
    }

    /// Whether a provider is configured for `channel` and this service can use
    /// it. Without one a queued notification on that channel is never sent (it
    /// fails after the no-provider grace window), so a caller whose code must
    /// actually arrive checks this first.
    pub(crate) fn can_deliver(&self, channel: i32) -> bool {
        #[cfg(feature = "http-client")]
        {
            self.runtime.is_some()
                && self
                    .delivery_providers()
                    .iter()
                    .any(|provider| provider.channel == channel)
        }
        // No HTTP client means no delivery: nothing is ever sent.
        #[cfg(not(feature = "http-client"))]
        {
            let _ = channel;
            false
        }
    }

    pub(crate) fn with_catalog(mut self, catalog: Option<Arc<CatalogManager>>) -> Self {
        self.catalog = catalog;
        self
    }

    /// Typed notification entity operations fail closed when no runtime is wired.
    pub(crate) fn require_runtime(&self) -> Result<&DataBrokerRuntime, Status> {
        self.runtime.as_deref().ok_or_else(|| {
            notification_capability_status(
                "native_entity_dispatch",
                "runtime_native_entity_dispatch",
                "notification service requires runtime native entity dispatch",
            )
        })
    }

    pub(crate) fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Wire the shared per-tenant fair-admission manager (same one the data plane
    /// uses) so control-plane RPCs are bounded per tenant. No-op (`None`) leaves
    /// admission disabled for bare unit-test construction.
    pub(crate) fn with_channels(mut self, channels: Option<ChannelManager>) -> Self {
        self.channels = channels;
        self
    }

    /// Wire the transactional outbox so `SendNotification` publishes a domain
    /// event to Kafka (via the CDC relay). `relation` is the schema-qualified
    /// table, e.g. `"udb_system"."outbox_events"` (`CdcConfig::outbox_relation`).
    pub(crate) fn with_outbox(mut self, relation: Option<String>) -> Self {
        self.outbox_relation = relation;
        self
    }

    /// Send one of the broker's own notifications through the tenant's active
    /// template for `event_type` in the recipient's `locale` (exact, then
    /// language, then `en`; empty = `en`), using the shipped English/Bangla
    /// auth template when no stored one applies. `Ok(false)` if neither a
    /// stored nor shipped template applies. The rendered body of an `authn.*`
    /// event is redacted on every read and scrubbed once delivered.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn send_system_localized(
        &self,
        tenant_id: &str,
        project_id: &str,
        event_type: &str,
        channel: i32,
        recipient_id: &str,
        recipient_address: &str,
        locale: &str,
        variables: std::collections::HashMap<String, String>,
    ) -> Result<bool, Status> {
        let context = crate::RequestContext {
            tenant_id: tenant_id.to_string(),
            project_id: project_id.to_string(),
            ..crate::RequestContext::default()
        };
        let request = notif_pb::SendNotificationRequest {
            tenant_id: tenant_id.to_string(),
            project_id: project_id.to_string(),
            event_type: event_type.to_string(),
            channels: vec![channel],
            recipient_id: recipient_id.to_string(),
            recipient_address: recipient_address.to_string(),
            variables,
            // A stored locale the template validator refuses (over 10 chars)
            // falls back to English rather than failing the auth code.
            locale: model::template_locale_or_default(locale)
                .unwrap_or_else(|_| model::DEFAULT_TEMPLATE_LOCALE.to_string()),
            ..Default::default()
        };
        let builtin = model::builtin_authn_templates(event_type, channel);
        match handlers::send_notification_in_context(self, context, request, &builtin).await {
            Ok(_) => Ok(true),
            Err(status) if is_template_not_found(&status) => Ok(false),
            Err(status) => Err(status),
        }
    }

    /// Like [`Self::send_system_localized`], but the provider is called before
    /// this returns: `Ok(true)` means the provider accepted the message,
    /// `Ok(false)` that no template applies. For a message a person is waiting
    /// for (a second-factor code), where "queued" is not an answer. A failed
    /// send is final: it is recorded as FAILED and never retried in the
    /// background, because the caller discards the code. The recorded body is
    /// already redacted.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn send_system_now(
        &self,
        tenant_id: &str,
        project_id: &str,
        event_type: &str,
        channel: i32,
        recipient_id: &str,
        recipient_address: &str,
        locale: &str,
        variables: std::collections::HashMap<String, String>,
    ) -> Result<bool, Status> {
        #[cfg(not(feature = "http-client"))]
        {
            let _ = (
                tenant_id,
                project_id,
                event_type,
                channel,
                recipient_id,
                recipient_address,
                locale,
                variables,
            );
            Err(notification_capability_status(
                "send_system_now",
                "http_client",
                "this build cannot call a delivery provider (http-client feature)",
            ))
        }
        #[cfg(feature = "http-client")]
        {
            use crate::proto::udb::core::notification::entity::v1::NotificationStatus;
            let runtime = self.require_runtime()?;
            let Some(provider) = self
                .delivery_providers()
                .into_iter()
                .find(|provider| provider.channel == channel)
            else {
                return Err(notification_capability_status(
                    "send_system_now",
                    "delivery_provider",
                    "no delivery provider is configured for the channel",
                ));
            };
            let context = crate::RequestContext {
                tenant_id: tenant_id.to_string(),
                project_id: project_id.to_string(),
                ..crate::RequestContext::default()
            };
            let (context, pool) = self.resolve_project_store(context, true, "send_system_now")?;
            let request = notif_pb::SendNotificationRequest {
                tenant_id: tenant_id.to_string(),
                project_id: project_id.to_string(),
                event_type: event_type.to_string(),
                channels: vec![channel],
                recipient_id: recipient_id.to_string(),
                recipient_address: recipient_address.to_string(),
                variables,
                locale: model::template_locale_or_default(locale)
                    .unwrap_or_else(|_| model::DEFAULT_TEMPLATE_LOCALE.to_string()),
                ..Default::default()
            };
            let builtin = model::builtin_authn_templates(event_type, channel);
            let rendered = match handlers::render_notification_logs(
                self, &context, &request, &builtin,
            )
            .await
            {
                Ok(logs) => logs.into_iter().next(),
                Err(status) if is_template_not_found(&status) => None,
                Err(status) => return Err(status),
            };
            let Some(mut log) = rendered else {
                return Ok(false);
            };
            // Bounded well below the usual 30 s call deadline, so the caller
            // still hears that a hung provider did not take the message.
            let timeout =
                config::notification_delivery_timeout().min(std::time::Duration::from_secs(10));
            let key = delivery::idempotency_key(&log.log_id, model::channel_to_db(channel));
            let sent = delivery::send_to_provider(
                provider_http_client(),
                runtime,
                &provider,
                &delivery::ProviderMessage {
                    idempotency_key: &key,
                    to: &log.recipient_address,
                    subject: &log.rendered_subject,
                    body: &log.rendered_body,
                },
                timeout,
            )
            .await;
            let (status, status_db, last_error, message_id) = match &sent {
                Ok(id) => (NotificationStatus::Sent, "SENT", "", id.as_str()),
                Err(reason) => (NotificationStatus::Failed, "FAILED", reason.as_str(), ""),
            };
            log.status = status as i32;
            log.error_message = last_error.to_string();
            model::redact_secret_log(&mut log);
            // The provider already answered: a record that cannot be written
            // does not change whether the message was sent.
            match handlers::persist_notification_logs(self, &context, std::slice::from_ref(&log))
                .await
            {
                Ok(()) => {
                    if let Ok(notification_id) = uuid::Uuid::parse_str(&log.log_id) {
                        let intent = delivery::NotificationDeliveryIntent {
                            log_id: log.log_id.clone(),
                            template_id: log.template_id.clone(),
                            tenant_id: log.tenant_id.clone(),
                            project_id: log.project_id.clone(),
                            channel,
                            recipient_id: log.recipient_id.clone(),
                            event_type: log.event_type.clone(),
                            correlation_id: log.correlation_id.clone(),
                            recipient_address: log.recipient_address.clone(),
                            rendered_subject: log.rendered_subject.clone(),
                            rendered_body: log.rendered_body.clone(),
                        };
                        delivery::record_attempt_outcome(
                            &pool,
                            self.outbox_relation.as_deref(),
                            Some(&self.metrics),
                            notification_id,
                            &intent,
                            &provider.provider,
                            status_db,
                            last_error,
                            message_id,
                            true,
                        )
                        .await;
                    }
                }
                Err(err) => {
                    tracing::warn!(event_type, error = %err, "sent notification could not be recorded");
                }
            }
            match sent {
                Ok(_) => Ok(true),
                Err(reason) => Err(crate::runtime::executor_utils::retryable_status(
                    "notification",
                    "send_system_now",
                    crate::runtime::executor_utils::HTTP_RETRYABLE_BACKOFF_MS,
                    format!("the delivery provider did not accept the message: {reason}"),
                )),
            }
        }
    }

    /// Resolve and pin one physical Postgres authority for the request project.
    /// Empty project metadata names the explicit `default` project. Typed/raw
    /// operations carry the selected instance so routing cannot split their writes.
    pub(crate) fn resolve_project_store(
        &self,
        mut context: crate::RequestContext,
        write: bool,
        operation: &str,
    ) -> Result<(crate::RequestContext, PgPool), Status> {
        context.project_id = match context.project_id.trim() {
            "" => DEFAULT_PROJECT_ID.to_string(),
            project_id => project_id.to_string(),
        };
        let runtime = self.require_runtime()?;
        let catalog = self.catalog.as_deref().ok_or_else(|| {
            notification_capability_status(
                operation,
                "active_project_catalog",
                "notification direct-store operation requires the live project catalog",
            )
        })?;
        if !catalog
            .active_project_ids()
            .iter()
            .any(|active| active == &context.project_id)
        {
            return Err(notification_capability_status(
                operation,
                "active_project_catalog",
                format!(
                    "notification project '{}' has no ACTIVE catalog, and another project's is never used for it: run `udb up`, or `udb catalog bootstrap --project <id>`",
                    context.project_id
                ),
            ));
        }
        let (pool, instance) =
            runtime.native_store_postgres_binding_for_service("notification", write, &context)?;
        context.target_backend = "postgres".to_string();
        context.target_instance = instance.unwrap_or_default();
        Ok((context, pool))
    }
}

/// Whether a send was refused only because no template applies.
fn is_template_not_found(status: &Status) -> bool {
    status.code() == tonic::Code::NotFound
        && status
            .metadata()
            .get("error-reason")
            .and_then(|value| value.to_str().ok())
            == Some(config::TEMPLATE_NOT_FOUND)
}

impl Default for NotificationServiceImpl {
    fn default() -> Self {
        Self::new()
    }
}

#[tonic::async_trait]
impl NotificationService for NotificationServiceImpl {
    async fn send_notification(
        &self,
        request: Request<notif_pb::SendNotificationRequest>,
    ) -> Result<Response<notif_pb::SendNotificationResponse>, Status> {
        handlers::send_notification(self, request).await
    }

    async fn get_notification(
        &self,
        request: Request<notif_pb::GetNotificationRequest>,
    ) -> Result<Response<notif_pb::GetNotificationResponse>, Status> {
        handlers::get_notification(self, request).await
    }

    async fn list_notifications(
        &self,
        request: Request<notif_pb::ListNotificationsRequest>,
    ) -> Result<Response<notif_pb::ListNotificationsResponse>, Status> {
        handlers::list_notifications(self, request).await
    }

    async fn retry_notification(
        &self,
        request: Request<notif_pb::RetryNotificationRequest>,
    ) -> Result<Response<notif_pb::RetryNotificationResponse>, Status> {
        handlers::retry_notification(self, request).await
    }

    async fn report_delivery(
        &self,
        request: Request<notif_pb::ReportDeliveryRequest>,
    ) -> Result<Response<notif_pb::ReportDeliveryResponse>, Status> {
        handlers::report_delivery(self, request).await
    }

    async fn upsert_template(
        &self,
        request: Request<notif_pb::UpsertTemplateRequest>,
    ) -> Result<Response<notif_pb::UpsertTemplateResponse>, Status> {
        handlers::upsert_template(self, request).await
    }

    async fn get_template(
        &self,
        request: Request<notif_pb::GetTemplateRequest>,
    ) -> Result<Response<notif_pb::GetTemplateResponse>, Status> {
        handlers::get_template(self, request).await
    }

    async fn list_templates(
        &self,
        request: Request<notif_pb::ListTemplatesRequest>,
    ) -> Result<Response<notif_pb::ListTemplatesResponse>, Status> {
        handlers::list_templates(self, request).await
    }

    async fn get_delivery_stats(
        &self,
        request: Request<notif_pb::GetDeliveryStatsRequest>,
    ) -> Result<Response<notif_pb::GetDeliveryStatsResponse>, Status> {
        handlers::get_delivery_stats(self, request).await
    }

    async fn set_preference(
        &self,
        request: Request<notif_pb::SetPreferenceRequest>,
    ) -> Result<Response<notif_pb::SetPreferenceResponse>, Status> {
        handlers::set_preference(self, request).await
    }

    async fn get_preference(
        &self,
        request: Request<notif_pb::GetPreferenceRequest>,
    ) -> Result<Response<notif_pb::GetPreferenceResponse>, Status> {
        handlers::get_preference(self, request).await
    }

    async fn list_preferences(
        &self,
        request: Request<notif_pb::ListPreferencesRequest>,
    ) -> Result<Response<notif_pb::ListPreferencesResponse>, Status> {
        handlers::list_preferences(self, request).await
    }
}

impl DataBrokerService {
    /// Build the native `NotificationService`. No startup/default pool is retained:
    /// every RPC resolves and pins its request project's physical authority.
    pub(crate) fn build_notification_service(&self) -> NotificationServiceImpl {
        let runtime = self.runtime.load_full();
        let outbox = runtime.config().cdc.outbox_relation();
        let channels = Some(runtime.channels().clone());
        for problem in delivery_provider_problems(&runtime.config().notification_delivery_providers)
        {
            tracing::warn!("{problem}");
        }
        NotificationServiceImpl::new()
            .with_runtime(Some(runtime))
            .with_live_runtime(Some(self.runtime.clone()))
            .with_catalog(Some(self.catalog.clone()))
            .with_outbox(Some(outbox))
            .with_channels(channels)
            .with_metrics(self.metrics.clone())
    }
}
