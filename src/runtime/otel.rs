//! Phase 10: OpenTelemetry trace propagation for the native control plane.
//!
//! This module wires W3C trace-context through the gRPC boundary in two layers,
//! deliberately split so the slim, no-`otel` build keeps compiling:
//!
//!   * **Always compiled (pure plumbing, no otel crates).** A [`tokio::task_local`]
//!     holds the current [`TraceContext`]; [`current_trace_context`] reads it (an
//!     empty default outside any scope) and [`scope`] runs a future inside a given
//!     context. [`TraceExtractLayer`] is a tonic-compatible tower layer that reads
//!     the inbound `traceparent` / `tracestate` / `x-correlation-id` request
//!     metadata, builds a `TraceContext`, and runs the inner service inside the
//!     task-local scope. It mirrors `MethodSecurityLayer` (a `wrap`-based tower
//!     `Service`) so the parent mounts it the same way.
//!
//!   * **Feature-gated OTLP export (`#[cfg(feature = "otel")]`).** [`init_otel`]
//!     installs a `tracing-opentelemetry` OTLP layer onto the subscriber when
//!     `UDB_OTEL_ENABLED` is truthy or `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
//!     Without the feature it is a no-op that logs once. The default (no-`otel`)
//!     `cargo check` must stay green, so every otel-crate reference is gated.
//!
//! The trace context this module scopes is what the compliance-envelope builders
//! and the CDC→Kafka publish path read via [`current_trace_context`], so an
//! inbound `traceparent` flows all the way to the audit row and the egress Kafka
//! header (continuing the distributed trace across the broker).

use tonic::body::BoxBody;
use tonic::codegen::http;
use tonic::codegen::{Context, Future, Pin, Poll, Service};

pub use crate::runtime::observability::TraceContext;

tokio::task_local! {
    /// The trace context for the currently-executing request. Set by
    /// [`TraceExtractLayer`] (or [`scope`]) for the duration of the inner future;
    /// outside any scope, [`current_trace_context`] returns an empty default.
    static CURRENT_TRACE: TraceContext;
}

/// The trace context for the current task, or an empty default when none is in
/// scope. Cheap to call from any depth inside a request (envelope builders, the
/// authz boundary, the CDC publish path) — it clones the scoped value.
pub fn current_trace_context() -> TraceContext {
    CURRENT_TRACE.try_with(|tc| tc.clone()).unwrap_or_default()
}

/// Run `fut` with `ctx` installed as the current trace context. Any
/// [`current_trace_context`] call inside `fut` (transitively) observes `ctx`.
pub async fn scope<F>(ctx: TraceContext, fut: F) -> F::Output
where
    F: Future,
{
    CURRENT_TRACE.scope(ctx, fut).await
}

/// The authenticated principal + authorization decision for the current request,
/// established at the method-security gate. The immutable service identity and
/// non-secret credential identifier are scoped with the authorization decision so
/// native compliance events retain the lineage of the credential that was actually
/// verified, rather than reconstructing identity from request headers.
#[derive(Clone, Default)]
pub struct RequestPrincipal {
    pub subject: String,
    pub service_identity: String,
    pub credential_type: i32,
    pub credential_id: String,
    pub auth_method: String,
    pub decision_id: String,
    pub policy_revision: String,
}

tokio::task_local! {
    /// The authenticated principal for the current request, set by the
    /// method-security layer AFTER the credential is validated. Empty for public
    /// RPCs or outside any scope. Read centrally by the native outbox path so every
    /// native compliance event records the real `actor`/`auth_method` without each
    /// handler threading it (Phase 10).
    static CURRENT_PRINCIPAL: RequestPrincipal;
}

/// The authenticated subject for the current request, or empty when none is in
/// scope (public RPC, or called outside a request). Phase 10 audit `actor` source.
pub fn current_actor() -> String {
    CURRENT_PRINCIPAL
        .try_with(|p| p.subject.clone())
        .unwrap_or_default()
}

/// The credential type the current principal authenticated with (e.g.
/// `bearer_jwt`), or empty outside an authenticated request. Phase 10 audit
/// `auth_method` source.
pub fn current_auth_method() -> String {
    CURRENT_PRINCIPAL
        .try_with(|p| p.auth_method.clone())
        .unwrap_or_default()
}

/// The immutable service identity verified for the current request, when one was
/// present on the credential or durable certificate binding.
pub fn current_service_identity() -> String {
    CURRENT_PRINCIPAL
        .try_with(|p| p.service_identity.clone())
        .unwrap_or_default()
}

/// Numeric `udb.core.common.v1.CredentialType` used for the current request.
pub fn current_credential_type() -> i32 {
    CURRENT_PRINCIPAL
        .try_with(|p| p.credential_type)
        .unwrap_or_default()
}

/// Non-secret credential lineage (`jti`, key prefix, or certificate binding id).
pub fn current_credential_id() -> String {
    CURRENT_PRINCIPAL
        .try_with(|p| p.credential_id.clone())
        .unwrap_or_default()
}

/// The id of the method-security gate authorization decision for the current
/// request, or empty for public/unauthenticated calls. Phase 10 audit
/// `decision_id` source for gate-authorized native events.
pub fn current_decision_id() -> String {
    CURRENT_PRINCIPAL
        .try_with(|p| p.decision_id.clone())
        .unwrap_or_default()
}

/// The policy (contract) revision whose endpoint-security rules authorized the
/// current request at the method-security gate, or empty for public calls. Phase
/// 10 audit `policy_revision` source for gate-authorized native events.
pub fn current_policy_revision() -> String {
    CURRENT_PRINCIPAL
        .try_with(|p| p.policy_revision.clone())
        .unwrap_or_default()
}

/// Run `fut` with `principal` installed as the current authenticated principal.
/// The method-security layer wraps each authenticated handler in this scope.
pub async fn scope_principal<F>(principal: RequestPrincipal, fut: F) -> F::Output
where
    F: Future,
{
    CURRENT_PRINCIPAL.scope(principal, fut).await
}

/// Build a [`TraceContext`] from inbound gRPC request headers. Reads the W3C
/// `traceparent` (falling back to an empty context if absent/malformed) and
/// enriches it with `x-correlation-id` so logs and the compliance envelope share
/// one correlation id even when no traceparent is present.
fn context_from_headers(headers: &http::HeaderMap) -> TraceContext {
    let mut ctx = headers
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .and_then(TraceContext::from_traceparent)
        .unwrap_or_default();

    if let Some(corr) = headers
        .get("x-correlation-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        ctx.correlation_id = corr.to_string();
    } else if let Some(req_id) = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // No correlation id supplied — fall back to the request id so the audit
        // row still has a stable correlation token.
        ctx.correlation_id = req_id.to_string();
    }

    ctx
}

/// The header a correlation id travels in, both ways.
pub const CORRELATION_ID_HEADER: &str = "x-correlation-id";

/// Give a request a correlation id when the method it calls requires a request
/// context (`request_context_required`) and the caller sent none, so that a
/// plain generated stub is served like an SDK. Returns the id made, which the
/// response carries back. An id the caller did send (`x-correlation-id`,
/// `x-request-id` or `traceparent`) is never replaced or added to.
fn supply_request_context(path: &str, headers: &mut http::HeaderMap) -> Option<http::HeaderValue> {
    let required = crate::runtime::service::method_security::method_security(path)
        .is_some_and(|security| security.request_context_required);
    let sent = [CORRELATION_ID_HEADER, "x-request-id", "traceparent"]
        .into_iter()
        .any(|name| {
            headers
                .get(name)
                .is_some_and(|value| !value.as_bytes().trim_ascii().is_empty())
        });
    if !required || sent {
        return None;
    }
    let id = http::HeaderValue::from_str(&format!("udb-{}", uuid::Uuid::new_v4())).ok()?;
    headers.insert(CORRELATION_ID_HEADER, id.clone());
    Some(id)
}

/// Tower layer that extracts inbound trace context and runs the wrapped tonic
/// service inside the [`current_trace_context`] task-local scope. Stateless and
/// `Clone`; the parent mounts it like [`crate::runtime::service::method_security::MethodSecurityLayer`]
/// via `wrap`.
#[derive(Clone, Default)]
pub struct TraceExtractLayer;

/// Response header carrying the broker's version (`CARGO_PKG_VERSION`) on
/// every gRPC response. SDKs compare it with their own version.
pub const UDB_VERSION_HEADER: &str = "x-udb-version";

impl TraceExtractLayer {
    pub fn new() -> Self {
        Self
    }

    /// Wrap a tonic service so each request runs inside the trace-context scope
    /// derived from its inbound `traceparent`. Mirrors `MethodSecurityLayer::wrap`
    /// (an inherent method, not the `tower::Layer` trait) so the wiring reads
    /// `trace.wrap(XServer::new(svc))` and composes with the security layer.
    pub fn wrap<S>(&self, inner: S) -> TraceExtractService<S> {
        TraceExtractService { inner }
    }
}

// Also expose the standard `tower::Layer` trait so the parent can mount trace
// extraction ONCE on the shared `ServiceBuilder` (`make_layer`) that every gRPC
// listener already uses, rather than wrapping each service individually.
impl<S> tower::Layer<S> for TraceExtractLayer {
    type Service = TraceExtractService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        self.wrap(inner)
    }
}

#[derive(Clone)]
pub struct TraceExtractService<S> {
    inner: S,
}

// Preserve the wrapped service's gRPC name so tonic's router still dispatches it.
impl<S> tonic::server::NamedService for TraceExtractService<S>
where
    S: tonic::server::NamedService,
{
    const NAME: &'static str = S::NAME;
}

impl<S, ReqBody> Service<http::Request<ReqBody>> for TraceExtractService<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<BoxBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Send + 'static,
{
    type Response = http::Response<BoxBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<http::Response<BoxBody>, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
        let path = req.uri().path().to_string();
        // Before anything reads the headers: the security gate, the handlers and
        // the audit trail all see the same id.
        let supplied = supply_request_context(&path, req.headers_mut());
        let ctx = context_from_headers(req.headers());
        // Standard tower clone-and-swap: `self.inner` is the copy `poll_ready`
        // readied, so drive it to completion and leave a fresh clone behind for
        // the next request (mirrors how tonic-generated services dispatch).
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        // One server span per gRPC request, named by the method path. This
        // instruments EVERY handler on EVERY listener in one place (Phase 10
        // "spans through gRPC handlers"); deeper `#[tracing::instrument]` spans
        // (executor calls, CDC publish, saga compensation, authz decisions) nest
        // under it via the tracing span tree.
        let span = tracing::info_span!(
            "grpc.request",
            "otel.name" = %path,
            "otel.kind" = "server",
            correlation_id = %ctx.correlation_id,
            trace_id = %ctx.trace_id,
        );
        // Link the broker span to the inbound W3C trace so a distributed trace
        // started at the SDK continues through the broker (otel build only).
        #[cfg(feature = "otel")]
        set_span_parent_from_inbound(&span, &ctx);
        let fut = inner.call(req);
        // Every response on every listener says which broker build answered, so
        // an SDK can warn about (or refuse) a version it was not built for and
        // an operator can spot a mixed-version fleet from any client log.
        let fut = async move {
            let mut response = fut.await?;
            if let Some(id) = supplied {
                response.headers_mut().insert(CORRELATION_ID_HEADER, id);
            }
            response.headers_mut().insert(
                UDB_VERSION_HEADER,
                http::HeaderValue::from_static(env!("CARGO_PKG_VERSION")),
            );
            Ok::<http::Response<BoxBody>, S::Error>(response)
        };
        let scoped = CURRENT_TRACE.scope(ctx, fut);
        Box::pin(tracing::Instrument::instrument(scoped, span))
    }
}

/// Parent a broker request span to the inbound W3C trace context so the
/// distributed trace from the SDK continues across the broker. Only meaningful
/// when the `otel` feature is compiled; a no-op otherwise.
#[cfg(feature = "otel")]
fn set_span_parent_from_inbound(span: &tracing::Span, ctx: &TraceContext) {
    use opentelemetry::Context as OtelContext;
    use opentelemetry::trace::{
        SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
    };
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;

    if ctx.trace_id.is_empty() || ctx.parent_span_id.is_empty() {
        return;
    }
    let (Ok(trace_id), Ok(parent_span)) = (
        TraceId::from_hex(&ctx.trace_id),
        SpanId::from_hex(&ctx.parent_span_id),
    ) else {
        return;
    };
    let remote = SpanContext::new(
        trace_id,
        parent_span,
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    span.set_parent(OtelContext::new().with_remote_span_context(remote));
}

/// Initialize OpenTelemetry OTLP trace export. Only active when the `otel`
/// feature is compiled AND export is requested at runtime (`UDB_OTEL_ENABLED`
/// truthy, or `OTEL_EXPORTER_OTLP_ENDPOINT` set). The trace-context extraction /
/// propagation plumbing (the task-local + [`TraceExtractLayer`]) works regardless
/// of this function — it is metadata→task-local plumbing with no otel crate.
///
/// Returns `true` when an OTLP exporter was installed, `false` otherwise.
///
/// ORDERING: call this at startup before ordinary request handling. When
/// `runtime-logging` is compiled, this installs one subscriber containing both
/// the normal fmt logger and the OTLP tracing layer so enabling OTEL does not
/// suppress human or JSON logs.
#[cfg(feature = "otel")]
pub fn init_otel() -> bool {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig as _;

    if !otel_export_requested() {
        tracing::info!(
            "otel: OTLP export not requested (set UDB_OTEL_ENABLED or OTEL_EXPORTER_OTLP_ENDPOINT)"
        );
        return false;
    }

    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:4317".to_string());
    // Spans carry tenant identifiers and request attributes: with
    // UDB_OUTBOUND_TLS_REQUIRED on, a plaintext collector must be on loopback
    // (a local collector agent) or the export stays off.
    if let Err(reason) =
        crate::runtime::transport_policy::check_secret_url(&endpoint, "OTEL_EXPORTER_OTLP_ENDPOINT")
    {
        tracing::error!("otel: OTLP export not enabled: {reason}");
        return false;
    }

    let exporter = match opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(&endpoint)
        .build()
    {
        Ok(exporter) => exporter,
        Err(e) => {
            tracing::warn!("otel: failed to build OTLP span exporter ({endpoint}): {e}");
            return false;
        }
    };

    let provider = opentelemetry_sdk::trace::TracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .build();
    let tracer = provider.tracer("udb");
    let _ = opentelemetry::global::set_tracer_provider(provider);

    if init_otel_subscriber(tracer).is_err() {
        tracing::info!(
            "otel: OTLP exporter installed (endpoint={endpoint}); a subscriber was already set"
        );
    } else {
        tracing::info!("otel: OTLP trace export enabled (endpoint={endpoint})");
    }
    true
}

#[cfg(all(feature = "otel", feature = "runtime-logging"))]
fn init_otel_subscriber(
    tracer: opentelemetry_sdk::trace::Tracer,
) -> Result<(), tracing_subscriber::util::TryInitError> {
    use crate::runtime::pretty_log::PrettyLog;
    use tracing_subscriber::{EnvFilter, layer::SubscriberExt as _, util::SubscriberInitExt as _};

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(crate::runtime::observability::DEFAULT_LOG_FILTER));
    let subscriber = tracing_subscriber::registry()
        .with(filter)
        .with(tracing_opentelemetry::layer().with_tracer(tracer));

    if log_json_enabled() {
        subscriber
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(crate::runtime::observability::log_writer())
                    .json(),
            )
            .try_init()
    } else {
        subscriber
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(crate::runtime::observability::log_writer())
                    .event_format(PrettyLog {
                        colors: log_colors_enabled(),
                    }),
            )
            .try_init()
    }
}

#[cfg(all(feature = "otel", not(feature = "runtime-logging")))]
fn init_otel_subscriber(
    tracer: opentelemetry_sdk::trace::Tracer,
) -> Result<(), tracing_subscriber::util::TryInitError> {
    use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

    tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(tracer))
        .try_init()
}

#[cfg(all(feature = "otel", feature = "runtime-logging"))]
fn log_json_enabled() -> bool {
    std::env::var("UDB_LOG_JSON")
        .map(|v| match v.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            other => {
                eprintln!(
                    "unrecognized UDB_LOG_JSON value '{other}'; expected 1/0, true/false, yes/no, or on/off"
                );
                false
            }
        })
        .unwrap_or(false)
}

#[cfg(all(feature = "otel", feature = "runtime-logging"))]
fn log_colors_enabled() -> bool {
    std::env::var("NO_COLOR").is_err()
        && std::env::var("UDB_NO_COLOR")
            .map(|v| match v.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => false,
                "0" | "false" | "no" | "off" => true,
                other => {
                    eprintln!(
                        "unrecognized UDB_NO_COLOR value '{other}'; expected 1/0, true/false, yes/no, or on/off"
                    );
                    true
                }
            })
            .unwrap_or(true)
}

/// No-op when the `otel` feature is not compiled. Logs once so an operator who set
/// `UDB_OTEL_ENABLED` on a slim build understands why no traces are exported.
#[cfg(not(feature = "otel"))]
pub fn init_otel() -> bool {
    if otel_export_requested() {
        tracing::info!(
            "otel: export requested but the `otel` feature is not compiled; rebuild with --features otel"
        );
    }
    false
}

/// True when OTLP export is requested via env: `UDB_OTEL_ENABLED` truthy, or the
/// standard `OTEL_EXPORTER_OTLP_ENDPOINT` set.
fn otel_export_requested() -> bool {
    let enabled = std::env::var("UDB_OTEL_ENABLED")
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false);
    enabled
        || std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn version_header_crosses_real_unary_refusal_and_stream_transport() {
        use std::time::Duration;
        use tokio_stream::wrappers::TcpListenerStream;
        use tonic_health::pb::HealthCheckRequest;
        use tonic_health::pb::health_check_response::ServingStatus;
        use tonic_health::pb::health_client::HealthClient;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind version-header transport");
        let address = listener.local_addr().expect("bound transport address");
        let (mut reporter, health) = tonic_health::server::health_reporter();
        reporter
            .set_service_status("version-wire", tonic_health::ServingStatus::Serving)
            .await;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .layer(TraceExtractLayer::new())
                .add_service(health)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = stopped.await;
                })
                .await
        });
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .expect("version-header endpoint")
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(5))
            .connect()
            .await
            .expect("connect actual version-header transport");
        let mut client = HealthClient::new(channel);
        let assert_version = |metadata: &tonic::metadata::MetadataMap| {
            let versions = metadata.get_all(UDB_VERSION_HEADER);
            let mut values = versions.iter();
            let version = values
                .next()
                .expect("actual response advertises broker version");
            assert_eq!(version.to_str().unwrap(), env!("CARGO_PKG_VERSION"));
            assert!(
                values.next().is_none(),
                "broker version is a singleton header"
            );
        };
        let mut request = tonic::Request::new(HealthCheckRequest {
            service: "version-wire".to_string(),
        });
        request.metadata_mut().insert(
            UDB_VERSION_HEADER,
            "caller-spoofed-version".parse().unwrap(),
        );
        let response = client.check(request).await.expect("real unary success");
        assert_version(response.metadata());
        assert_eq!(response.into_inner().status, ServingStatus::Serving as i32);

        let refusal = client
            .check(HealthCheckRequest {
                service: "missing-version-wire-service".to_string(),
            })
            .await
            .expect_err("real health service refuses an unknown service");
        assert_eq!(refusal.code(), tonic::Code::NotFound);
        assert_version(refusal.metadata());

        let response = client
            .watch(HealthCheckRequest {
                service: "version-wire".to_string(),
            })
            .await
            .expect("real streaming response");
        assert_version(response.metadata());
        let mut stream = response.into_inner();
        let first = tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .expect("first health message arrives")
            .expect("health stream remains successful")
            .expect("health stream emits current status");
        assert_eq!(first.status, ServingStatus::Serving as i32);
        drop(stream);
        drop(client);
        stop.send(()).expect("stop version-header transport");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("version-header transport shuts down")
            .expect("version-header server task joins")
            .expect("version-header server shuts down successfully");
    }

    #[tokio::test]
    async fn current_trace_context_is_empty_outside_scope() {
        let tc = current_trace_context();
        assert!(!tc.is_present(), "no scope ⇒ empty trace context");
    }

    #[tokio::test]
    async fn scope_exposes_the_scoped_context() {
        let ctx = TraceContext {
            trace_id: "0af7651916cd43dd8448eb211c80319c".to_string(),
            span_id: "b7ad6b7169203331".to_string(),
            parent_span_id: String::new(),
            correlation_id: "corr-123".to_string(),
        };
        let observed = scope(ctx.clone(), async { current_trace_context() }).await;
        assert_eq!(observed.trace_id, ctx.trace_id);
        assert_eq!(observed.span_id, ctx.span_id);
        assert_eq!(observed.correlation_id, "corr-123");
        // Leaving the scope restores the empty default.
        assert!(!current_trace_context().is_present());
    }

    /// Records the `x-correlation-id` the layer handed to the wrapped service.
    #[derive(Clone, Default)]
    struct Seen(std::sync::Arc<std::sync::Mutex<Option<String>>>);

    impl Service<http::Request<BoxBody>> for Seen {
        type Response = http::Response<BoxBody>;
        type Error = std::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
            *self.0.lock().unwrap() = req
                .headers()
                .get(CORRELATION_ID_HEADER)
                .map(|v| v.to_str().unwrap().to_string());
            Box::pin(async { Ok(http::Response::new(tonic::codegen::empty_body())) })
        }
    }

    /// `(what the handler saw, what the response returned)`.
    async fn correlation_of(
        path: &str,
        sent: &[(&'static str, &str)],
    ) -> (Option<String>, Option<String>) {
        let seen = Seen::default();
        let mut service = TraceExtractLayer::new().wrap(seen.clone());
        let mut builder = http::Request::builder().uri(path);
        for (name, value) in sent {
            builder = builder.header(*name, *value);
        }
        let request = builder.body(tonic::codegen::empty_body()).unwrap();
        let response = service.call(request).await.expect("call");
        let returned = response
            .headers()
            .get(CORRELATION_ID_HEADER)
            .map(|v| v.to_str().unwrap().to_string());
        let handled = seen.0.lock().unwrap().clone();
        (handled, returned)
    }

    #[tokio::test]
    async fn a_missing_correlation_id_is_supplied_and_returned() {
        let requires = crate::runtime::service::method_security::method_security_registry()
            .iter()
            .find(|(_, security)| security.request_context_required)
            .map(|(path, _)| path.clone())
            .expect("a method that requires a request context");

        let (handled, returned) = correlation_of(&requires, &[]).await;
        assert!(handled.as_deref().is_some_and(|id| id.starts_with("udb-")));
        assert_eq!(handled, returned);
        // Two requests never share one.
        assert_ne!(correlation_of(&requires, &[]).await.0, handled);
        // A blank header is not an id.
        let (handled, _) = correlation_of(&requires, &[(CORRELATION_ID_HEADER, "")]).await;
        assert!(handled.is_some_and(|id| id.starts_with("udb-")));

        // Whatever the caller sent is left exactly as sent.
        let (handled, returned) =
            correlation_of(&requires, &[(CORRELATION_ID_HEADER, "mine")]).await;
        assert_eq!(handled.as_deref(), Some("mine"));
        assert_eq!(returned, None);
        for name in ["x-request-id", "traceparent"] {
            let (handled, returned) = correlation_of(&requires, &[(name, "theirs")]).await;
            assert_eq!((handled, returned), (None, None), "{name}");
        }

        // A method that requires no request context is not touched.
        let (handled, returned) = correlation_of("/udb.services.v1.DataBroker/Select", &[]).await;
        assert_eq!((handled, returned), (None, None));
    }

    #[test]
    fn header_extraction_reads_traceparent_and_correlation() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "traceparent",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
                .parse()
                .unwrap(),
        );
        headers.insert("x-correlation-id", "corr-abc".parse().unwrap());
        let ctx = context_from_headers(&headers);
        assert_eq!(ctx.trace_id, "0af7651916cd43dd8448eb211c80319c");
        assert_eq!(ctx.parent_span_id, "b7ad6b7169203331");
        assert_eq!(ctx.correlation_id, "corr-abc");
    }

    #[test]
    fn header_extraction_tolerates_missing_traceparent() {
        let headers = http::HeaderMap::new();
        let ctx = context_from_headers(&headers);
        assert!(!ctx.is_present());
    }
}
