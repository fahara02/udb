//! The leader-elected notification delivery worker + generic provider adapter for
//! the native `NotificationService` (master-plan 9.13), extracted verbatim. The
//! provider/credential/intent value types are always compiled (the `ReportDelivery`
//! unit guards exercise the redaction doctrine); the provider-config parsing, the
//! durable intent loader, the vault-decrypt + SSRF-revalidating HTTP dispatch, and
//! the leader-tick entry points are `#[cfg(feature = "http-client")]` — no
//! `http-client` feature means no external HTTP delivery worker.
//!
//! `serve()` spawns [`run_notification_delivery_worker_once`] under
//! `singleton::WORKER_NOTIFICATION_DELIVERY` when `http-client` is built. Provider
//! configuration is intentionally generic and envelope-based:
//! `UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON` (or `notification_delivery_providers`
//! in the config file) describes any HTTP provider: URL, method, headers, body
//! template, sealed credential and success condition. No provider is named or
//! special-cased in code. The SSRF guard at delivery time REUSES the webhook lane's
//! `webhook_service::resolve_and_validate_target` (never re-implemented).

#[cfg(feature = "http-client")]
use std::sync::{Arc, OnceLock};

#[cfg(feature = "http-client")]
use sqlx::{PgPool, Row};
#[cfg(feature = "http-client")]
use uuid::Uuid;

#[cfg(feature = "http-client")]
use crate::metrics::MetricsRecorder;
#[cfg(feature = "http-client")]
use crate::proto::udb::core::notification::entity::v1 as notif_entity_pb;
#[cfg(feature = "http-client")]
use crate::runtime::DataBrokerRuntime;

#[cfg(feature = "http-client")]
use super::super::native_helpers::{NativeEventContext, enqueue_outbox_event_in_tx};
#[cfg(feature = "http-client")]
use super::config::{
    NO_PROVIDER_FAILURE_REASON, NOTIFICATION_DELIVERY_PROVIDERS_ENV,
    TOPIC_NOTIFICATION_DEAD_LETTERED, delivery_exhausted_retries, max_delivery_attempts,
    notification_backoff_base_secs, notification_backoff_cap_secs,
    notification_no_provider_grace_secs,
};
#[cfg(feature = "http-client")]
use super::events::{
    NotificationDeliveryEvent, enqueue_delivery_event_in_tx, enqueue_suppressed_event_in_tx,
};
#[cfg(feature = "http-client")]
use super::model::{channel_from_db, channel_to_db, delivery_attempt_model, log_model};
#[cfg(feature = "http-client")]
use super::store::{
    log_transition_allowed_prev, recipient_opted_out_db, suppress_log_if_pending,
    transition_log_status, write_delivery_attempt,
};

/// A decrypted provider credential in flight. Redacting `Debug` from day one so
/// the secret never leaks into a log line or panic (the redaction doctrine,
/// mirroring `vault_service::PlaintextSecret`).
#[allow(dead_code)]
pub(crate) struct ProviderCredential(pub(crate) String);

impl std::fmt::Debug for ProviderCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ProviderCredential")
            .field(&"[redacted]")
            .finish()
    }
}

/// How a delivery provider authenticates each POST. The actual secret is ALWAYS
/// the vault-sealed `wrapped_credential` (decrypted only at delivery time); only
/// the NON-secret scheme parameters (header/field names, basic username) live
/// here, so the redaction doctrine holds — no variant ever carries a plaintext
/// secret and `Debug` is safe to derive.
#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub(crate) enum ProviderAuth {
    /// `Authorization: Bearer <credential>` (the default; back-compatible with the
    /// previous bearer-only adapter).
    #[default]
    Bearer,
    /// A custom API-key header: `<header>: <credential>` (e.g. `X-API-Key`).
    ApiKey { header: String },
    /// HTTP Basic — `<username>:<credential>` (the credential is the password).
    Basic { username: String },
    /// HMAC-SHA256 over the exact request body, keyed by `<credential>`, hex-encoded
    /// into `<header>` (e.g. `X-Signature`).
    Hmac { header: String },
    /// The credential goes into the request body, where the provider's
    /// `body_template` says `{{credential}}`.
    Body,
}

/// HTTP method of a provider request. Only methods that carry a body: a GET
/// would put the message, and so an auth code, into the URL.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum ProviderMethod {
    #[default]
    Post,
    Put,
    Patch,
}

#[cfg(feature = "http-client")]
impl ProviderMethod {
    fn http_method(self) -> reqwest::Method {
        match self {
            Self::Post => reqwest::Method::POST,
            Self::Put => reqwest::Method::PUT,
            Self::Patch => reqwest::Method::PATCH,
        }
    }
}

/// How the rendered body is encoded on the wire.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum ProviderBodyFormat {
    #[default]
    Json,
    /// `application/x-www-form-urlencoded`, from the top-level fields of the
    /// rendered JSON object.
    Form,
}

/// When a provider's answer counts as sent. The default is any 2xx status.
/// Gateways that answer 200 to a refused message need `json_path`.
#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub(crate) struct ProviderSuccess {
    /// Accepted 2xx status codes (empty = any 2xx).
    pub statuses: Vec<u16>,
    /// A path into the JSON answer that must be present...
    pub json_path: Option<String>,
    /// ...and, when not empty, equal to one of these values.
    pub equals: Vec<String>,
}

#[allow(dead_code)]
impl ProviderSuccess {
    pub(crate) fn accepts_status(&self, status: u16) -> bool {
        (200..=299).contains(&status)
            && (self.statuses.is_empty() || self.statuses.contains(&status))
    }

    /// `Err` says which condition failed, without quoting the answer (a gateway
    /// may echo the message, and so the code, back).
    pub(crate) fn accepts_body(&self, answer: &serde_json::Value) -> Result<(), String> {
        let Some(path) = &self.json_path else {
            return Ok(());
        };
        let value = extract_json_path(answer, path);
        if value.is_empty() {
            return Err(format!("provider answer has no value at '{path}'"));
        }
        if !self.equals.is_empty() && !self.equals.contains(&value) {
            return Err(format!(
                "provider answer at '{path}' is not a configured success value"
            ));
        }
        Ok(())
    }
}

/// Where a `body_template` puts the decrypted credential.
pub(crate) const CREDENTIAL_PLACEHOLDER: &str = "{{credential}}";

/// One configured delivery provider for a channel. `wrapped_credential` is the
/// vault-sealed API key (the `udb-aead:` envelope `encrypt_secret_at_rest`
/// produces); it is decrypted ONLY at the moment of use and never stored
/// plaintext or logged.
#[allow(dead_code)]
#[derive(Clone)]
pub(crate) struct NotificationDeliveryProvider {
    pub channel: i32,
    pub provider: String,
    /// The provider's HTTPS API endpoint (SSRF-validated at delivery time).
    pub endpoint_url: String,
    pub wrapped_credential: String,
    pub method: ProviderMethod,
    /// Fixed, NON-secret request headers (`Debug` prints their names only).
    pub headers: Vec<(String, String)>,
    pub body_format: ProviderBodyFormat,
    /// E-1: optional JSON request-body template so a provider whose API is not the
    /// default `{to,subject,body}` shape (e.g. a regional SMS gateway) works from
    /// config, without a translating sidecar. Placeholders `{{to}}`, `{{subject}}`,
    /// `{{body}}` are substituted with JSON-escaped values, then parsed as JSON.
    /// `{{credential}}` is the decrypted credential, for gateways that take it in
    /// the body.
    /// `None`/empty keeps the default body shape.
    pub body_template: Option<String>,
    /// Per-provider auth scheme applied to the POST (default `Bearer`).
    pub auth: ProviderAuth,
    /// When the provider's answer counts as sent (default any 2xx).
    pub success: ProviderSuccess,
    /// Header name carrying the stable idempotency key so a crash-retry POST can't
    /// double-send (the provider dedupes on it). Empty disables the header; the
    /// default is `Idempotency-Key`.
    pub idempotency_header: String,
    /// Response header to read the provider's real message-id from (preferred, no
    /// body read). `None` falls back to `message_id_json_path`.
    pub message_id_header: Option<String>,
    /// Dot-separated JSON path into the response body for the provider's message-id
    /// (e.g. `data.id`, `messages.0.id`) when it isn't returned in a header.
    pub message_id_json_path: Option<String>,
}

/// The default idempotency header when a provider config doesn't override it.
#[allow(dead_code)]
pub(crate) const DEFAULT_IDEMPOTENCY_HEADER: &str = "Idempotency-Key";

/// Render a provider's `body_template` into the JSON request body by substituting
/// the JSON-escaped recipient/subject/body, then parsing the result. Returns an
/// error (never a silent default) when the template does not produce valid JSON,
/// so a misconfigured template is caught rather than silently mis-sending.
pub(crate) fn render_provider_body(
    template: &str,
    credential: &str,
    to: &str,
    subject: &str,
    body: &str,
) -> Result<serde_json::Value, String> {
    // JSON-escaped inner form (no surrounding quotes), safe to splice inside the
    // template's existing string quotes.
    let esc = |s: &str| -> String {
        let quoted = serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string());
        quoted[1..quoted.len().saturating_sub(1)].to_string()
    };
    // The credential goes in first: message text that happens to contain
    // `{{credential}}` must never be replaced by it.
    let rendered = template
        .replace(CREDENTIAL_PLACEHOLDER, &esc(credential))
        .replace("{{to}}", &esc(to))
        .replace("{{subject}}", &esc(subject))
        .replace("{{body}}", &esc(body));
    serde_json::from_str(&rendered)
        .map_err(|err| format!("notification body_template did not render to valid JSON: {err}"))
}

/// A JSON string, number or bool as text; `None` for anything else.
#[allow(dead_code)]
fn json_scalar_text(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(text) => Some(text.clone()),
        serde_json::Value::Number(number) => Some(number.to_string()),
        serde_json::Value::Bool(flag) => Some(flag.to_string()),
        _ => None,
    }
}

/// The `Content-Type` and exact request-body text for a rendered body. A form
/// body needs a flat JSON object.
#[allow(dead_code)]
pub(crate) fn encode_provider_body(
    format: ProviderBodyFormat,
    body: &serde_json::Value,
) -> Result<(&'static str, String), String> {
    match format {
        ProviderBodyFormat::Json => serde_json::to_string(body)
            .map(|text| ("application/json", text))
            .map_err(|err| format!("notification body serialization failed: {err}")),
        ProviderBodyFormat::Form => {
            let fields = body
                .as_object()
                .ok_or("a form body_template must render to a JSON object")?;
            let mut pairs = Vec::with_capacity(fields.len());
            for (name, value) in fields {
                let value = json_scalar_text(value).ok_or_else(|| {
                    format!("form field '{name}' must be a string, a number or a boolean")
                })?;
                pairs.push(format!(
                    "{}={}",
                    urlencoding::encode(name),
                    urlencoding::encode(&value)
                ));
            }
            Ok(("application/x-www-form-urlencoded", pairs.join("&")))
        }
    }
}

// Redacting Debug so a provider config never leaks its wrapped credential.
impl std::fmt::Debug for NotificationDeliveryProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotificationDeliveryProvider")
            .field("channel", &self.channel)
            .field("provider", &self.provider)
            .field("endpoint_url", &self.endpoint_url)
            .field("wrapped_credential", &"[redacted]")
            .field("method", &self.method)
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>(),
            )
            .field("body_format", &self.body_format)
            .field("auth", &self.auth)
            .field("success", &self.success)
            .field("idempotency_header", &self.idempotency_header)
            .field("message_id_header", &self.message_id_header)
            .field("message_id_json_path", &self.message_id_json_path)
            .finish()
    }
}

/// The concrete authentication to apply to a provider POST, computed purely from
/// the scheme + decrypted credential (+ body, for HMAC). Kept separate from the
/// reqwest builder so it is unit-testable without a live client. Never
/// `Debug`-printed — it carries the live credential / HMAC signature.
#[allow(dead_code)]
pub(crate) enum ProviderAuthApplication {
    /// `Authorization: Bearer <token>`.
    Bearer(String),
    /// `Authorization: Basic base64(username:password)`.
    Basic { username: String, password: String },
    /// A single explicit header (api-key value or HMAC signature).
    Header { name: String, value: String },
    /// Nothing to add: the body template already carries the credential.
    InBody,
}

/// Compute the auth application for a provider POST. `credential` is the decrypted
/// secret (used, never logged); `body` is the exact request-body string (read only
/// to sign the HMAC scheme). Pure + unit-tested per scheme.
#[allow(dead_code)]
pub(crate) fn build_auth_application(
    auth: &ProviderAuth,
    credential: &str,
    body: &str,
) -> ProviderAuthApplication {
    match auth {
        ProviderAuth::Bearer => ProviderAuthApplication::Bearer(credential.to_string()),
        ProviderAuth::ApiKey { header } => ProviderAuthApplication::Header {
            name: header.clone(),
            value: credential.to_string(),
        },
        ProviderAuth::Basic { username } => ProviderAuthApplication::Basic {
            username: username.clone(),
            password: credential.to_string(),
        },
        ProviderAuth::Hmac { header } => {
            // Sign the exact bytes we send, keyed by the decrypted credential; reuse
            // the shared HMAC-SHA256 primitive (no hand-rolled crypto).
            let mac = crate::runtime::security::hmac_sha256(credential.as_bytes(), body.as_bytes());
            let hex: String = mac.iter().map(|byte| format!("{byte:02x}")).collect();
            ProviderAuthApplication::Header {
                name: header.clone(),
                value: hex,
            }
        }
        ProviderAuth::Body => ProviderAuthApplication::InBody,
    }
}

/// A stable idempotency key for a (log, channel) delivery so a crash-retry POST
/// can't double-send (the provider dedupes on it): `<log_id>:<channel_db>`. Pure +
/// unit-tested.
#[allow(dead_code)]
pub(crate) fn idempotency_key(log_id: &str, channel_db: &str) -> String {
    format!("{log_id}:{channel_db}")
}

/// Extract a provider's real message-id from a dot-separated JSON path
/// (e.g. `data.id`, `messages.0.id`). Object keys and array indices are both
/// resolved; a scalar (string/number/bool) is stringified, anything else (missing
/// key, non-scalar terminus) yields "". Pure + unit-tested.
#[allow(dead_code)]
pub(crate) fn extract_json_path(value: &serde_json::Value, path: &str) -> String {
    let mut current = value;
    for segment in path.split('.').filter(|part| !part.is_empty()) {
        current = match current {
            serde_json::Value::Object(map) => match map.get(segment) {
                Some(next) => next,
                None => return String::new(),
            },
            serde_json::Value::Array(items) => {
                match segment.parse::<usize>().ok().and_then(|idx| items.get(idx)) {
                    Some(next) => next,
                    None => return String::new(),
                }
            }
            _ => return String::new(),
        };
    }
    match current {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Number(number) => number.to_string(),
        serde_json::Value::Bool(flag) => flag.to_string(),
        _ => String::new(),
    }
}

/// Whether a queued intent can NEVER be delivered because its channel requires a
/// recipient address but none was provided. EMAIL/SMS/PUSH require an address;
/// IN_APP legitimately has none (delivered in-app) and must never be failed for
/// this — otherwise a valid in-app notification would be wrongly marked FAILED.
/// A permanent condition: the worker fails such a row out of the PENDING queue
/// instead of leaving it to loop forever. Pure + unit-tested.
#[allow(dead_code)]
pub(crate) fn missing_recipient_should_fail(channel: i32, recipient_address: &str) -> bool {
    use crate::proto::udb::core::notification::entity::v1::NotificationChannel as C;
    if !recipient_address.trim().is_empty() {
        return false;
    }
    matches!(
        C::try_from(channel).unwrap_or(C::Unspecified),
        C::Email | C::Sms | C::Push
    )
}

/// The most of a provider's answer the broker reads (for the success condition
/// and the message id).
#[cfg(feature = "http-client")]
const MAX_PROVIDER_RESPONSE_BYTES: usize = 64 * 1024;

/// One rendered message on its way to a provider. No `Debug`: the body of an
/// auth message carries a live code.
#[cfg(feature = "http-client")]
pub(crate) struct ProviderMessage<'a> {
    pub idempotency_key: &'a str,
    pub to: &'a str,
    pub subject: &'a str,
    pub body: &'a str,
}

/// The HTTP client every provider request uses: bounded, and without redirects,
/// so an accepted https endpoint cannot bounce the message or the credential to
/// a target the SSRF guard never saw.
#[cfg(feature = "http-client")]
pub(crate) fn provider_http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(super::config::notification_delivery_timeout())
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|err| {
                panic!("notification delivery HTTP client could not be built: {err}")
            })
    })
}

/// Read at most [`MAX_PROVIDER_RESPONSE_BYTES`] of the answer as JSON; `Null`
/// when it is larger, unreadable or not JSON.
#[cfg(feature = "http-client")]
async fn read_provider_json(mut resp: reqwest::Response) -> serde_json::Value {
    let mut body = Vec::new();
    while let Ok(Some(chunk)) = resp.chunk().await {
        if body.len() + chunk.len() > MAX_PROVIDER_RESPONSE_BYTES {
            return serde_json::Value::Null;
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null)
}

/// Send one message to `provider` and judge the answer by the provider's
/// success condition. `Ok` is the provider's message id ("" when none is
/// configured or returned). The error is a delivery diagnostic: never the
/// credential, the message or the recipient.
#[cfg(feature = "http-client")]
pub(crate) async fn send_to_provider(
    http: &reqwest::Client,
    runtime: &DataBrokerRuntime,
    provider: &NotificationDeliveryProvider,
    message: &ProviderMessage<'_>,
    timeout: std::time::Duration,
) -> Result<String, String> {
    if !crate::runtime::security::outbound_delivery_enabled() {
        return Err(crate::runtime::security::OUTBOUND_DELIVERY_OFF.to_string());
    }
    // SSRF guard at DELIVERY time (reuse the webhook resolver; defeats DNS
    // rebinding). A blocked target never becomes deliverable, so fail closed.
    validate_provider_target(&provider.endpoint_url)
        .await
        .map_err(|status| status.message().to_string())?;
    // Decrypt the provider credential ONLY at use; never log it.
    let credential = runtime
        .decrypt_secret_at_rest(&provider.wrapped_credential)
        .map(ProviderCredential)
        .map_err(|_| "provider credential unavailable (vault sealed?)".to_string())?;
    // E-1: build the request body from the provider's template when set, else the
    // default `{to,subject,body}` shape. Encoded ONCE so the HMAC scheme signs
    // exactly the bytes sent.
    let request_body = match provider
        .body_template
        .as_deref()
        .filter(|template| !template.trim().is_empty())
    {
        Some(template) => render_provider_body(
            template,
            &credential.0,
            message.to,
            message.subject,
            message.body,
        )?,
        None => serde_json::json!({
            "to": message.to,
            "subject": message.subject,
            "body": message.body,
        }),
    };
    let (content_type, body_text) = encode_provider_body(provider.body_format, &request_body)?;
    let mut builder = http
        .request(
            provider.method.http_method(),
            provider.endpoint_url.as_str(),
        )
        .timeout(timeout)
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .body(body_text.clone());
    for (name, value) in &provider.headers {
        builder = builder.header(name.as_str(), value.as_str());
    }
    if !provider.idempotency_header.trim().is_empty() {
        builder = builder.header(
            provider.idempotency_header.as_str(),
            message.idempotency_key,
        );
    }
    builder = match build_auth_application(&provider.auth, credential.0.as_str(), &body_text) {
        ProviderAuthApplication::Bearer(token) => builder.bearer_auth(token),
        ProviderAuthApplication::Basic { username, password } => {
            builder.basic_auth(username, Some(password))
        }
        ProviderAuthApplication::Header { name, value } => {
            builder.header(name.as_str(), value.as_str())
        }
        ProviderAuthApplication::InBody => builder,
    };
    // The error text names the failure, not the URL (it may carry an account id).
    let resp = builder
        .send()
        .await
        .map_err(|err| err.without_url().to_string())?;
    let status = resp.status();
    if !provider.success.accepts_status(status.as_u16()) {
        return Err(format!("provider returned status {status}"));
    }
    // A message id in a configured response header needs no body.
    let header_id = provider
        .message_id_header
        .as_deref()
        .filter(|name| !name.trim().is_empty())
        .and_then(|name| resp.headers().get(name))
        .and_then(|value| value.to_str().ok())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let id_path = provider
        .message_id_json_path
        .as_deref()
        .filter(|path| !path.trim().is_empty() && header_id.is_none());
    if provider.success.json_path.is_none() && id_path.is_none() {
        return Ok(header_id.unwrap_or_default());
    }
    let answer = read_provider_json(resp).await;
    provider.success.accepts_body(&answer)?;
    Ok(header_id
        .or_else(|| id_path.map(|path| extract_json_path(&answer, path)))
        .unwrap_or_default())
}

#[cfg(feature = "http-client")]
fn parse_delivery_channel(value: &serde_json::Value) -> Option<i32> {
    match value {
        serde_json::Value::Number(n) => n.as_i64().and_then(|v| i32::try_from(v).ok()),
        serde_json::Value::String(raw) => {
            let raw = raw.trim();
            if let Ok(n) = raw.parse::<i32>() {
                return Some(n);
            }
            let normalized = raw.to_ascii_uppercase().replace('-', "_");
            let channel = match normalized.as_str() {
                "EMAIL" => notif_entity_pb::NotificationChannel::Email,
                "SMS" => notif_entity_pb::NotificationChannel::Sms,
                "PUSH" => notif_entity_pb::NotificationChannel::Push,
                "IN_APP" => notif_entity_pb::NotificationChannel::InApp,
                "WEBHOOK" => notif_entity_pb::NotificationChannel::Webhook,
                _ => return None,
            };
            Some(channel as i32)
        }
        _ => None,
    }
}

/// Parse the per-provider `auth` config into a [`ProviderAuth`]. Accepts either a
/// bare scheme string (`"bearer"`) or an object `{ "scheme": ..., ... }`. Only the
/// non-secret scheme parameters are read here; the secret is always the sealed
/// `wrapped_credential`. An absent/unknown scheme falls back to `Bearer`.
#[cfg(feature = "http-client")]
fn parse_provider_auth(value: Option<&serde_json::Value>) -> ProviderAuth {
    let Some(value) = value else {
        return ProviderAuth::Bearer;
    };
    let (scheme, obj) = match value {
        serde_json::Value::String(raw) => (raw.trim().to_ascii_lowercase(), None),
        serde_json::Value::Object(map) => {
            let scheme = map
                .get("scheme")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("bearer")
                .trim()
                .to_ascii_lowercase();
            (scheme, Some(map))
        }
        _ => return ProviderAuth::Bearer,
    };
    let field = |key: &str| -> Option<String> {
        obj.and_then(|map| map.get(key))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    match scheme.as_str() {
        "api_key" | "apikey" | "api-key" => ProviderAuth::ApiKey {
            header: field("header").unwrap_or_else(|| "X-API-Key".to_string()),
        },
        "basic" => ProviderAuth::Basic {
            username: field("username").unwrap_or_default(),
        },
        "hmac" => ProviderAuth::Hmac {
            header: field("header").unwrap_or_else(|| "X-Signature".to_string()),
        },
        "body" => ProviderAuth::Body,
        // "bearer" and anything unrecognized fail safe to the bearer default.
        _ => ProviderAuth::Bearer,
    }
}

/// Keys a provider entry may carry. Anything else is reported, so a misspelt
/// `success` does not silently leave a provider judged by its status alone.
#[cfg(feature = "http-client")]
const PROVIDER_KEYS: &[&str] = &[
    "channel",
    "provider",
    "endpoint_url",
    "url",
    "wrapped_credential",
    "credential",
    "method",
    "headers",
    "body_format",
    "body_template",
    "auth",
    "success",
    "idempotency_header",
    "message_id_header",
    "message_id_json_path",
];

/// Headers the broker sets itself; a credential belongs in the sealed
/// `wrapped_credential` with an `auth` scheme, never in `headers`.
#[cfg(feature = "http-client")]
const RESERVED_PROVIDER_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "content-type",
    "content-length",
    "transfer-encoding",
    "connection",
    "host",
];

#[cfg(feature = "http-client")]
fn parse_provider_headers(
    value: Option<&serde_json::Value>,
) -> Result<Vec<(String, String)>, String> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let map = value
        .as_object()
        .ok_or("headers must be an object of header name to value")?;
    let mut headers = Vec::with_capacity(map.len());
    for (name, value) in map {
        if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_err() {
            return Err(format!("headers: '{name}' is not a valid header name"));
        }
        if RESERVED_PROVIDER_HEADERS
            .iter()
            .any(|reserved| name.eq_ignore_ascii_case(reserved))
        {
            return Err(format!(
                "headers: '{name}' is set by the broker; use auth and body_format instead"
            ));
        }
        let value = value
            .as_str()
            .filter(|value| reqwest::header::HeaderValue::from_str(value).is_ok())
            .ok_or_else(|| format!("headers: the value of '{name}' is not a valid header value"))?;
        headers.push((name.clone(), value.to_string()));
    }
    Ok(headers)
}

#[cfg(feature = "http-client")]
fn parse_provider_success(value: Option<&serde_json::Value>) -> Result<ProviderSuccess, String> {
    let Some(value) = value else {
        return Ok(ProviderSuccess::default());
    };
    let map = value
        .as_object()
        .ok_or("success must be an object with statuses, json_path and equals")?;
    if let Some(key) = map
        .keys()
        .find(|key| !matches!(key.as_str(), "statuses" | "json_path" | "equals"))
    {
        return Err(format!("success: unknown key '{key}'"));
    }
    let statuses = match map.get("statuses") {
        None => Vec::new(),
        Some(list) => list
            .as_array()
            .and_then(|list| {
                list.iter()
                    .map(|status| {
                        status
                            .as_u64()
                            .filter(|status| (200..=299).contains(status))
                            .map(|status| status as u16)
                    })
                    .collect::<Option<Vec<u16>>>()
            })
            .filter(|list| !list.is_empty())
            .ok_or("success.statuses must be a non-empty list of 2xx status codes")?,
    };
    let json_path = match map.get("json_path") {
        None => None,
        Some(path) => Some(
            path.as_str()
                .map(str::trim)
                .filter(|path| !path.is_empty())
                .ok_or("success.json_path must be a dot-separated path such as data.status")?
                .to_string(),
        ),
    };
    let equals = match map.get("equals") {
        None => Vec::new(),
        Some(serde_json::Value::Array(values)) => values
            .iter()
            .map(json_scalar_text)
            .collect::<Option<Vec<_>>>()
            .filter(|values| !values.is_empty())
            .ok_or("success.equals must be a value or a non-empty list of values")?,
        Some(value) => vec![
            json_scalar_text(value)
                .ok_or("success.equals must be a value or a non-empty list of values")?,
        ],
    };
    if json_path.is_none() && !equals.is_empty() {
        return Err("success.equals needs success.json_path".to_string());
    }
    Ok(ProviderSuccess {
        statuses,
        json_path,
        equals,
    })
}

/// One provider entry, or why it cannot be used. The reason never quotes the
/// credential.
#[cfg(feature = "http-client")]
fn parse_delivery_provider(
    item: &serde_json::Value,
) -> Result<NotificationDeliveryProvider, String> {
    let obj = item.as_object().ok_or("must be an object")?;
    let optional_string = |key: &str| -> Option<String> {
        obj.get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let channel = obj
        .get("channel")
        .and_then(parse_delivery_channel)
        .ok_or("channel must be one of EMAIL, SMS, PUSH, IN_APP, WEBHOOK")?;
    let provider = optional_string("provider").ok_or("provider (a name you choose) is missing")?;
    let endpoint_url = optional_string("endpoint_url")
        .or_else(|| optional_string("url"))
        .ok_or("endpoint_url is missing")?;
    let wrapped_credential = optional_string("wrapped_credential")
        .or_else(|| optional_string("credential"))
        .ok_or("wrapped_credential is missing")?;
    let method = match optional_string("method") {
        None => ProviderMethod::default(),
        Some(raw) => match raw.to_ascii_uppercase().as_str() {
            "POST" => ProviderMethod::Post,
            "PUT" => ProviderMethod::Put,
            "PATCH" => ProviderMethod::Patch,
            _ => return Err("method must be POST, PUT or PATCH".to_string()),
        },
    };
    let body_format = match optional_string("body_format") {
        None => ProviderBodyFormat::default(),
        Some(raw) => match raw.to_ascii_lowercase().as_str() {
            "json" => ProviderBodyFormat::Json,
            "form" => ProviderBodyFormat::Form,
            _ => return Err("body_format must be json or form".to_string()),
        },
    };
    let body_template = optional_string("body_template");
    let auth = parse_provider_auth(obj.get("auth"));
    if auth == ProviderAuth::Body
        && !body_template
            .as_deref()
            .is_some_and(|template| template.contains(CREDENTIAL_PLACEHOLDER))
    {
        return Err(format!(
            "auth scheme body needs {CREDENTIAL_PLACEHOLDER} in body_template"
        ));
    }
    // A template that cannot render must be found at configuration time, not
    // when a person waits for a code.
    if let Some(template) = &body_template {
        let sample = render_provider_body(template, "c", "+10000000", "s", "b")?;
        encode_provider_body(body_format, &sample)?;
    }
    // Default the idempotency header on; an explicit "" opts out.
    let idempotency_header = obj
        .get("idempotency_header")
        .and_then(serde_json::Value::as_str)
        .map(|value| value.trim().to_string())
        .unwrap_or_else(|| DEFAULT_IDEMPOTENCY_HEADER.to_string());
    Ok(NotificationDeliveryProvider {
        channel,
        provider,
        endpoint_url,
        wrapped_credential,
        method,
        headers: parse_provider_headers(obj.get("headers"))?,
        body_format,
        body_template,
        auth,
        success: parse_provider_success(obj.get("success"))?,
        idempotency_header,
        message_id_header: optional_string("message_id_header"),
        message_id_json_path: optional_string("message_id_json_path"),
    })
}

/// The usable providers of a configured list (unusable entries are left out;
/// [`delivery_provider_problems`] names them).
#[cfg(feature = "http-client")]
pub(crate) fn parse_delivery_providers(
    items: &[serde_json::Value],
) -> Vec<NotificationDeliveryProvider> {
    items
        .iter()
        .filter_map(|item| parse_delivery_provider(item).ok())
        .collect()
}

/// What is wrong with a configured provider list, one line per finding, for the
/// operator's log and the reload report. Never quotes a credential.
#[cfg(feature = "http-client")]
pub(crate) fn delivery_provider_problems(items: &[serde_json::Value]) -> Vec<String> {
    let mut problems = Vec::new();
    for (index, item) in items.iter().enumerate() {
        if let Err(reason) = parse_delivery_provider(item) {
            problems.push(format!(
                "notification delivery provider #{index} is not used: {reason}"
            ));
        }
        for key in item
            .as_object()
            .into_iter()
            .flat_map(|map| map.keys())
            .filter(|key| !PROVIDER_KEYS.contains(&key.as_str()))
        {
            problems.push(format!(
                "notification delivery provider #{index} has an unknown key '{key}'"
            ));
        }
    }
    problems
}

#[cfg(not(feature = "http-client"))]
pub(crate) fn delivery_provider_problems(_items: &[serde_json::Value]) -> Vec<String> {
    Vec::new()
}

#[cfg(all(feature = "http-client", test))]
pub(crate) fn parse_notification_delivery_providers_json(
    raw: &str,
) -> Vec<NotificationDeliveryProvider> {
    serde_json::from_str::<Vec<serde_json::Value>>(raw.trim())
        .map(|items| parse_delivery_providers(&items))
        .unwrap_or_default()
}

/// The delivery providers of the broker's current configuration
/// (`UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON`, else
/// `notification_delivery_providers` in the config file). Pass the LIVE
/// runtime's config, so a config reload takes effect on the next message.
#[cfg(feature = "http-client")]
pub(crate) fn notification_delivery_providers(
    config: &crate::runtime::config::UdbConfig,
) -> Vec<NotificationDeliveryProvider> {
    parse_delivery_providers(&config.notification_delivery_providers)
}

/// One queued notification intent (a PENDING NotificationLog) the worker drains.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct NotificationDeliveryIntent {
    pub log_id: String,
    pub template_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub channel: i32,
    /// The recipient's user id (preference key) — carried so the worker can run the
    /// durable opt-out check at delivery time, not only at send.
    pub recipient_id: String,
    /// The originating event type — the second half of the opt-out preference key
    /// (event-specific preference, falling back to the tenant-wide default).
    pub event_type: String,
    pub correlation_id: String,
    pub recipient_address: String,
    pub rendered_subject: String,
    pub rendered_body: String,
}

#[cfg(feature = "http-client")]
fn intent_from_row(row: &sqlx::postgres::PgRow) -> Result<NotificationDeliveryIntent, String> {
    let channel_db: String = row
        .try_get("channel")
        .map_err(|err| format!("decode notification delivery channel failed: {err}"))?;
    Ok(NotificationDeliveryIntent {
        log_id: row
            .try_get("log_id")
            .map_err(|err| format!("decode notification delivery log id failed: {err}"))?,
        template_id: row
            .try_get("template_id")
            .map_err(|err| format!("decode notification delivery template failed: {err}"))?,
        tenant_id: row
            .try_get("tenant_id")
            .map_err(|err| format!("decode notification delivery tenant failed: {err}"))?,
        project_id: row
            .try_get("project_id")
            .map_err(|err| format!("decode notification delivery project failed: {err}"))?,
        channel: channel_from_db(&channel_db),
        recipient_id: row
            .try_get("recipient_id")
            .map_err(|err| format!("decode notification delivery recipient id failed: {err}"))?,
        event_type: row
            .try_get("event_type")
            .map_err(|err| format!("decode notification delivery event type failed: {err}"))?,
        correlation_id: row
            .try_get("correlation_id")
            .map_err(|err| format!("decode notification delivery correlation failed: {err}"))?,
        recipient_address: row
            .try_get("recipient_address")
            .map_err(|err| format!("decode notification delivery recipient failed: {err}"))?,
        rendered_subject: row
            .try_get("rendered_subject")
            .map_err(|err| format!("decode notification delivery subject failed: {err}"))?,
        rendered_body: row
            .try_get("rendered_body")
            .map_err(|err| format!("decode notification delivery body failed: {err}"))?,
    })
}

#[cfg(feature = "http-client")]
async fn load_notification_delivery_intents(
    pool: &PgPool,
    project_id: &str,
    batch: i64,
) -> Result<Vec<NotificationDeliveryIntent>, String> {
    let log = log_model();
    let attempt = delivery_attempt_model();
    let log_rel = log.relation.clone();
    let attempt_rel = attempt.relation.clone();
    let limit = batch.max(1);
    // Exponential-backoff knobs (resolved once). The delay after the latest FAILED
    // attempt is `min(cap, base * 2^(attempt_count - 1))` — replicating the pure
    // `next_retry_delay_secs` — so a failing provider is re-POSTed with a growing gap
    // instead of every interval (the retry storm). Passed as binds so the SQL, not a
    // hardcode, carries the tunables.
    let backoff_base = notification_backoff_base_secs();
    let backoff_cap = notification_backoff_cap_secs();
    // The worker is intentionally cross-tenant inside ONE exact project. Delivery
    // attempts enforce FORCE RLS, so install the internal platform-admin escape
    // only transaction-locally; explicit log/attempt project predicates below
    // remain mandatory and prevent the bypass from becoming cross-project.
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| format!("begin notification delivery scan failed: {err}"))?;
    sqlx::query(
        "SELECT set_config('app.platform_admin', 'true', true), \
                set_config('app.current_project_id', $1, true)",
    )
    .bind(project_id)
    .execute(&mut *tx)
    .await
    .map_err(|err| format!("set notification delivery scan context failed: {err}"))?;
    let rows = sqlx::query(&format!(
        "SELECT \
            l.{log_id}::TEXT AS log_id, \
            COALESCE(l.{template_id}::TEXT, '') AS template_id, \
            l.{tenant_id}::TEXT AS tenant_id, \
            COALESCE(l.{project_id}::TEXT, '') AS project_id, \
            l.{channel}::TEXT AS channel, \
            COALESCE(l.{recipient_id}::TEXT, '') AS recipient_id, \
            COALESCE(l.{event_type}::TEXT, '') AS event_type, \
            COALESCE(l.{correlation_id}::TEXT, '') AS correlation_id, \
            COALESCE(l.{recipient_address}::TEXT, '') AS recipient_address, \
            COALESCE(l.{rendered_subject}::TEXT, '') AS rendered_subject, \
            COALESCE(l.{rendered_body}::TEXT, '') AS rendered_body \
         FROM {log_rel} l \
         LEFT JOIN LATERAL ( \
             SELECT a.{attempt_count} AS attempt_count, \
                    a.{attempt_updated_at} AS updated_at, \
                    LEAST( \
                        $5::double precision, \
                        $4::double precision \
                            * power(2::double precision, LEAST(a.{attempt_count} - 1, 12)::double precision) \
                    ) AS delay_cap \
             FROM {attempt_rel} a \
             WHERE a.{attempt_notification_id} = l.{log_id} \
               AND a.{attempt_channel} = l.{channel} \
               AND a.{attempt_tenant} = l.{tenant_id} \
               AND a.{attempt_project} = l.{project_id} \
               AND a.{attempt_status} = 'FAILED' \
             ORDER BY a.{attempt_updated_at} DESC \
             LIMIT 1 \
         ) last_fail ON TRUE \
         WHERE l.{status} = $1 \
           AND COALESCE(l.{tenant_id}::TEXT, '') <> '' \
           AND l.{project_id} = $6 \
           AND NOT EXISTS ( \
               SELECT 1 FROM {attempt_rel} a \
               WHERE a.{attempt_notification_id} = l.{log_id} \
                 AND a.{attempt_channel} = l.{channel} \
                 AND a.{attempt_tenant} = l.{tenant_id} \
                 AND a.{attempt_project} = l.{project_id} \
                 AND a.{attempt_status} IN ($2, $3) \
           ) \
           AND ( \
               last_fail.updated_at IS NULL \
               OR now() >= last_fail.updated_at \
                    + make_interval(secs => (0.5 + 0.5 * random()) * last_fail.delay_cap) \
           ) \
         ORDER BY l.{created_at} ASC, l.{log_id} ASC \
         LIMIT $7",
        log_id = log.q("log_id"),
        template_id = log.q("template_id"),
        tenant_id = log.q("tenant_id"),
        project_id = log.q("project_id"),
        channel = log.q("channel"),
        recipient_id = log.q("recipient_id"),
        event_type = log.q("event_type"),
        correlation_id = log.q("correlation_id"),
        recipient_address = log.q("recipient_address"),
        rendered_subject = log.q("rendered_subject"),
        rendered_body = log.q("rendered_body"),
        status = log.q("status"),
        created_at = log.q("created_at"),
        attempt_notification_id = attempt.q("notification_id"),
        attempt_channel = attempt.q("channel"),
        attempt_tenant = attempt.q("tenant_id"),
        attempt_project = attempt.q("project_id"),
        attempt_status = attempt.q("status"),
        attempt_count = attempt.q("attempt_count"),
        attempt_updated_at = attempt.q("updated_at"),
    ))
    .bind("PENDING")
    .bind("SENT")
    .bind("DELIVERED")
    .bind(backoff_base)
    .bind(backoff_cap)
    .bind(project_id)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await
    .map_err(|err| format!("load notification delivery intents failed: {err}"))?;
    tx.commit()
        .await
        .map_err(|err| format!("commit notification delivery scan failed: {err}"))?;

    rows.iter().map(intent_from_row).collect()
}

/// Atomically move a queued notification to SUPPRESSED and publish the public
/// opt-out event. A missing/misconfigured outbox therefore leaves the row
/// PENDING for a later safe retry instead of creating silent terminal state.
#[cfg(feature = "http-client")]
async fn record_suppression_outcome(
    pool: &PgPool,
    outbox_relation: Option<&str>,
    notification_id: Uuid,
    intent: &NotificationDeliveryIntent,
) -> Result<(), String> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| format!("begin notification suppression transaction failed: {err}"))?;
    let context = crate::RequestContext {
        tenant_id: intent.tenant_id.clone(),
        project_id: intent.project_id.clone(),
        ..crate::RequestContext::default()
    };
    crate::runtime::core::set_request_local_settings(&mut tx, &context)
        .await
        .map_err(|err| format!("set notification suppression context failed: {err}"))?;
    let moved = suppress_log_if_pending(
        &mut *tx,
        notification_id,
        &intent.tenant_id,
        &intent.project_id,
    )
    .await
    .map_err(|err| format!("notification suppression transition failed: {err}"))?;
    if !moved {
        return Ok(());
    }
    let log = notif_entity_pb::NotificationLog {
        log_id: intent.log_id.clone(),
        template_id: intent.template_id.clone(),
        event_type: intent.event_type.clone(),
        channel: intent.channel,
        recipient_id: intent.recipient_id.clone(),
        tenant_id: intent.tenant_id.clone(),
        project_id: intent.project_id.clone(),
        correlation_id: intent.correlation_id.clone(),
        status: notif_entity_pb::NotificationStatus::Suppressed as i32,
        ..Default::default()
    };
    enqueue_suppressed_event_in_tx(&mut *tx, outbox_relation, &log).await?;
    tx.commit()
        .await
        .map_err(|err| format!("commit notification suppression transaction failed: {err}"))?;
    Ok(())
}

/// Atomically write the terminal `NotificationDeliveryAttempt` (via the shared
/// `write_delivery_attempt` upsert), transition the parent, and enqueue canonical
/// plus compatibility events. The worker logs a transaction failure and safely
/// retries the idempotency-keyed dispatch on a later pass. `last_error` is a
/// delivery diagnostic — NEVER a credential.
#[cfg(feature = "http-client")]
#[allow(clippy::too_many_arguments)]
pub(super) async fn record_attempt_outcome(
    pool: &PgPool,
    outbox_relation: Option<&str>,
    _metrics: Option<&Arc<dyn MetricsRecorder>>,
    notification_id: Uuid,
    intent: &NotificationDeliveryIntent,
    provider: &str,
    status_db: &str,
    last_error: &str,
    provider_message_id: &str,
    // A permanent failure (e.g. a missing recipient address) moves the log to the
    // terminal FAILED state on THIS attempt rather than waiting for the bounded
    // retry budget to exhaust — retrying a permanent error just loops.
    force_terminal: bool,
) {
    let channel_db = channel_to_db(intent.channel);
    let recorded: Result<(), String> = async {
        let mut tx = pool
            .begin()
            .await
            .map_err(|err| format!("begin delivery outcome transaction failed: {err}"))?;
        let context = crate::RequestContext {
            tenant_id: intent.tenant_id.clone(),
            project_id: intent.project_id.clone(),
            ..crate::RequestContext::default()
        };
        crate::runtime::core::set_request_local_settings(&mut tx, &context)
            .await
            .map_err(|err| format!("set delivery outcome context failed: {err}"))?;
        // Capture the stored attempt row: its `attempt_count` (bumped by the
        // upsert on every attempt) drives the bounded-retry FAILED transition.
        let attempt_row = write_delivery_attempt(
            &mut *tx,
            notification_id,
            &intent.tenant_id,
            &intent.project_id,
            channel_db,
            provider,
            status_db,
            last_error,
            provider_message_id,
        )
        .await
        .map_err(|err| format!("delivery attempt write failed: {err}"))?;
        let attempt_count = attempt_row
            .as_ref()
            .and_then(|row| row.try_get::<i32, _>("attempt_count").ok())
            .unwrap_or(0);
        let mut will_retry = status_db == "FAILED";

        // The attempt, parent state, dead-letter event (when applicable), and
        // delivery event commit together. Provider dispatch is idempotency-keyed,
        // so a rollback is safely retried by the next leader pass.
        let allowed_prev = log_transition_allowed_prev(status_db);
        if !allowed_prev.is_empty() {
            transition_log_status(
                &mut *tx,
                notification_id,
                &intent.tenant_id,
                &intent.project_id,
                status_db,
                allowed_prev,
            )
            .await
            .map_err(|err| format!("notification log status transition failed: {err}"))?;
        } else if status_db == "FAILED" {
            if force_terminal || delivery_exhausted_retries(attempt_count, max_delivery_attempts())
            {
                will_retry = false;
                let moved = transition_log_status(
                    &mut *tx,
                    notification_id,
                    &intent.tenant_id,
                    &intent.project_id,
                    "FAILED",
                    &["PENDING", "SENT"],
                )
                .await
                .map_err(|err| format!("notification log FAILED transition failed: {err}"))?;
                if moved {
                    let reason = if force_terminal {
                        "permanent_failure"
                    } else {
                        "max_attempts_exhausted"
                    };
                    enqueue_outbox_event_in_tx(
                        &mut *tx,
                        outbox_relation,
                        TOPIC_NOTIFICATION_DEAD_LETTERED,
                        &intent.log_id,
                        &intent.tenant_id,
                        &intent.project_id,
                        serde_json::json!({
                            "log_id": intent.log_id,
                            "tenant_id": intent.tenant_id,
                            "project_id": intent.project_id,
                            "channel": channel_db,
                            "provider": provider,
                            "status": "FAILED",
                            "reason": reason,
                            "attempt_count": attempt_count,
                            "last_error": last_error,
                        }),
                        NativeEventContext {
                            operation: "notification.dead_letter".to_string(),
                            outcome: "failure".to_string(),
                            target_resource: intent.log_id.clone(),
                            ..NativeEventContext::default()
                        },
                    )
                    .await?;
                }
            }
        }
        // A secret-bearing body (an auth code) is scrubbed once no further
        // attempt will read it.
        if super::model::is_secret_bearing_event(&intent.event_type) && !will_retry {
            super::store::scrub_secret_body(
                &mut *tx,
                notification_id,
                &intent.tenant_id,
                &intent.project_id,
            )
            .await
            .map_err(|err| format!("scrub secret notification body failed: {err}"))?;
        }
        enqueue_delivery_event_in_tx(
            &mut *tx,
            outbox_relation,
            &NotificationDeliveryEvent {
                log_id: &intent.log_id,
                template_id: &intent.template_id,
                event_type: &intent.event_type,
                tenant_id: &intent.tenant_id,
                project_id: &intent.project_id,
                correlation_id: &intent.correlation_id,
                channel_db,
                provider,
                status_db,
                provider_message_id,
                error_detail: last_error,
                retry_attempt: attempt_count.saturating_sub(1),
                will_retry,
            },
        )
        .await?;
        tx.commit()
            .await
            .map_err(|err| format!("commit delivery outcome transaction failed: {err}"))?;
        Ok(())
    }
    .await;
    if let Err(error) = recorded {
        tracing::warn!(log_id = %intent.log_id, %error, "notification delivery outcome transaction rolled back");
    }
}

/// TEST-ONLY: lets the delivery pass POST to a cleartext `http://` LOOPBACK
/// provider (`http://127.0.0.1:<port>/...`) so a live seam test can run a local
/// provider. Compiled only into test builds; production keeps the full https +
/// SSRF guard ([`validate_provider_target`]) for every provider endpoint.
#[cfg(all(feature = "http-client", test))]
pub(crate) static ALLOW_LOOPBACK_HTTP_DELIVERY_FOR_TEST: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The delivery-time SSRF guard for a provider endpoint: the webhook lane's
/// `resolve_and_validate_target` (https only, DNS-rebinding-safe). In test
/// builds only, a loopback `http://ip:port` URL is accepted directly when
/// [`ALLOW_LOOPBACK_HTTP_DELIVERY_FOR_TEST`] is set.
#[cfg(feature = "http-client")]
async fn validate_provider_target(url: &str) -> Result<(), tonic::Status> {
    #[cfg(test)]
    if ALLOW_LOOPBACK_HTTP_DELIVERY_FOR_TEST.load(std::sync::atomic::Ordering::SeqCst)
        && let Some(addr) = url
            .strip_prefix("http://")
            .and_then(|rest| rest.split('/').next())
            .and_then(|hostport| hostport.parse::<std::net::SocketAddr>().ok())
        && addr.ip().is_loopback()
    {
        return Ok(());
    }
    crate::runtime::service::webhook_service::resolve_and_validate_target(url).await
}

/// Run ONE leader pass of notification delivery (the consumer shape `serve()`
/// spawns under `NativeWorkerHost::spawn_while_leader(WORKER_NOTIFICATION_DELIVERY)`).
/// For each queued intent: find the channel's provider, SSRF-revalidate its URL at
/// delivery time (DNS rebinding), decrypt its credential through the vault transit
/// seam (used, never logged), attempt delivery, and write a
/// `NotificationDeliveryAttempt` + emit the terminal event. Returns the count
/// delivered. Best-effort per intent: one failing provider never aborts the pass.
#[cfg(feature = "http-client")]
#[cfg_attr(test, allow(dead_code))]
#[allow(dead_code)]
pub(crate) async fn run_notification_delivery_once(
    http: &reqwest::Client,
    runtime: &DataBrokerRuntime,
    pool: &PgPool,
    outbox_relation: Option<&str>,
    providers: &[NotificationDeliveryProvider],
    intents: &[NotificationDeliveryIntent],
    metrics: Option<&Arc<dyn MetricsRecorder>>,
) -> Result<u64, String> {
    let mut delivered: u64 = 0;
    for intent in intents {
        let Ok(notification_id) = Uuid::parse_str(intent.log_id.trim()) else {
            continue;
        };
        // Opt-out enforced at DELIVERY time, not only at send: a preference set
        // AFTER the original send (or re-queued via a manual retry) must still
        // suppress delivery. Fail-closed — on a lookup error, skip this intent
        // (leave it PENDING for a later pass) rather than risk delivering to an
        // opted-out recipient. An empty/non-UUID recipient id has no preference key,
        // so it is delivered normally (its address, if required, is checked below).
        // Authentication codes are exempt (see send_notification_in_context).
        let opt_out_applies = !super::model::is_secret_bearing_event(&intent.event_type);
        if let Ok(recipient_uuid) = Uuid::parse_str(intent.recipient_id.trim())
            && opt_out_applies
        {
            match recipient_opted_out_db(
                // Preferences filter by tenant and project: without both, an
                // opt-out is not found and the message goes out.
                crate::runtime::system_scope::tenant_project(
                    pool,
                    &intent.tenant_id,
                    &intent.project_id,
                ),
                recipient_uuid,
                &intent.tenant_id,
                &intent.project_id,
                intent.channel,
                &intent.event_type,
            )
            .await
            {
                Ok(true) => {
                    // Suppress and emit in one transaction, then skip the provider
                    // POST entirely — no attempt row, no dead-letter.
                    if let Err(err) =
                        record_suppression_outcome(pool, outbox_relation, notification_id, intent)
                            .await
                    {
                        tracing::warn!(log_id = %intent.log_id, error = %err, "notification opt-out suppression transaction rolled back");
                    }
                    continue;
                }
                Ok(false) => {}
                Err(err) => {
                    tracing::warn!(log_id = %intent.log_id, error = %err, "notification opt-out check failed; skipping delivery this pass");
                    continue;
                }
            }
        }
        // An address-bearing channel (EMAIL/SMS/PUSH) with an empty
        // `recipient_address` can NEVER be delivered — without this it would sit
        // PENDING and be re-scanned forever. Fail it out of the queue with a clear
        // reason (permanent → terminal FAILED on this attempt). IN_APP has no
        // address by design and is never failed here.
        if missing_recipient_should_fail(intent.channel, &intent.recipient_address) {
            record_attempt_outcome(
                pool,
                outbox_relation,
                metrics,
                notification_id,
                intent,
                "",
                "FAILED",
                "missing recipient address",
                "",
                true,
            )
            .await;
            continue;
        }
        // The provider configured for this channel.
        let Some(provider) = providers.iter().find(|p| p.channel == intent.channel) else {
            record_attempt_outcome(
                pool,
                outbox_relation,
                metrics,
                notification_id,
                intent,
                "",
                "FAILED",
                "no delivery provider configured for channel",
                "",
                false,
            )
            .await;
            continue;
        };
        // A stable idempotency key (log_id:channel) lets the provider dedupe a
        // crash-retry so it can't double-send.
        let key = idempotency_key(&intent.log_id, channel_to_db(intent.channel));
        let message = ProviderMessage {
            idempotency_key: &key,
            to: &intent.recipient_address,
            subject: &intent.rendered_subject,
            body: &intent.rendered_body,
        };
        let (status_db, last_error, provider_message_id) = match send_to_provider(
            http,
            runtime,
            provider,
            &message,
            super::config::notification_delivery_timeout(),
        )
        .await
        {
            Ok(message_id) => {
                delivered = delivered.saturating_add(1);
                ("SENT", String::new(), message_id)
            }
            Err(reason) => ("FAILED", reason, String::new()),
        };
        record_attempt_outcome(
            pool,
            outbox_relation,
            metrics,
            notification_id,
            intent,
            &provider.provider,
            status_db,
            &last_error,
            &provider_message_id,
            false,
        )
        .await;
    }
    Ok(delivered)
}

/// Run one leader-owned delivery pass from durable `NotificationLog` rows.
/// `providers` is the current configuration ([`notification_delivery_providers`]).
/// A queued intent whose channel has NO configured provider is never silently
/// left PENDING forever: the worker warns (once per channel), flags the service
/// degraded, and after the no-provider grace window
/// (`UDB_NOTIFICATION_NO_PROVIDER_GRACE_SECS`) fails it out of the queue as
/// FAILED with a stated reason. Within the grace window it stays PENDING so a
/// provider rollout can still drain it.
#[cfg(feature = "http-client")]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_notification_delivery_worker_once(
    http: &reqwest::Client,
    runtime: Arc<DataBrokerRuntime>,
    pool: &PgPool,
    project_id: &str,
    outbox_relation: Option<&str>,
    batch: i64,
    metrics: Option<&Arc<dyn MetricsRecorder>>,
    providers: &[NotificationDeliveryProvider],
) -> Result<i64, String> {
    run_notification_delivery_worker_pass(
        http,
        runtime,
        pool,
        project_id,
        outbox_relation,
        batch,
        metrics,
        providers,
        notification_no_provider_grace_secs(),
    )
    .await
}

/// Whether a configured provider can serve this intent's channel, or the
/// intent is a permanently undeliverable empty-address row the delivery pass
/// fails out itself. Pure — the routing split is unit-tested on it.
#[allow(dead_code)]
pub(crate) fn intent_is_routable(
    channel: i32,
    recipient_address: &str,
    providers: &[NotificationDeliveryProvider],
) -> bool {
    missing_recipient_should_fail(channel, recipient_address)
        || providers.iter().any(|provider| provider.channel == channel)
}

/// Warn ONCE per channel (per process) that queued notifications have no
/// delivery provider, so the log is not flooded every pass.
#[cfg(feature = "http-client")]
fn warn_no_provider_once(channel_db: &str, project_id: &str) {
    static WARNED: OnceLock<std::sync::Mutex<std::collections::BTreeSet<String>>> = OnceLock::new();
    let warned = WARNED.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeSet::new()));
    let first = warned
        .lock()
        .map(|mut set| set.insert(channel_db.to_string()))
        .unwrap_or(false);
    if first {
        tracing::warn!(
            channel = channel_db,
            project_id,
            env = NOTIFICATION_DELIVERY_PROVIDERS_ENV,
            "notifications are queued for a channel with no delivery provider configured; \
             they will be FAILED after the no-provider grace window"
        );
    }
}

/// The subset of `log_ids` (within `project_id`) whose row is older than
/// `grace_secs` — i.e. past the no-provider grace window.
#[cfg(feature = "http-client")]
async fn logs_past_grace(
    pool: &PgPool,
    project_id: &str,
    log_ids: &[Uuid],
    grace_secs: i64,
) -> Result<std::collections::BTreeSet<Uuid>, String> {
    if log_ids.is_empty() {
        return Ok(std::collections::BTreeSet::new());
    }
    let log = log_model();
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| format!("begin notification grace scan failed: {err}"))?;
    // Same transaction-local, project-pinned platform scan as the intent loader.
    sqlx::query(
        "SELECT set_config('app.platform_admin', 'true', true), \
                set_config('app.current_project_id', $1, true)",
    )
    .bind(project_id)
    .execute(&mut *tx)
    .await
    .map_err(|err| format!("set notification grace scan context failed: {err}"))?;
    let rows: Vec<Uuid> = sqlx::query_scalar(&format!(
        "SELECT {log_id} FROM {rel} \
         WHERE {log_id} = ANY($1::UUID[]) AND {project_id} = $2 \
           AND {created_at} < NOW() - make_interval(secs => $3::DOUBLE PRECISION)",
        rel = log.relation,
        log_id = log.q("log_id"),
        project_id = log.q("project_id"),
        created_at = log.q("created_at"),
    ))
    .bind(log_ids)
    .bind(project_id)
    .bind(grace_secs.max(0) as f64)
    .fetch_all(&mut *tx)
    .await
    .map_err(|err| format!("notification grace scan failed: {err}"))?;
    tx.commit()
        .await
        .map_err(|err| format!("commit notification grace scan failed: {err}"))?;
    Ok(rows.into_iter().collect())
}

/// One delivery pass with explicit providers and grace window (the
/// single-pass seam [`run_notification_delivery_worker_once`] delegates to, and
/// that live tests drive directly). Returns the count delivered.
#[cfg(feature = "http-client")]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_notification_delivery_worker_pass(
    http: &reqwest::Client,
    runtime: Arc<DataBrokerRuntime>,
    pool: &PgPool,
    project_id: &str,
    outbox_relation: Option<&str>,
    batch: i64,
    metrics: Option<&Arc<dyn MetricsRecorder>>,
    providers: &[NotificationDeliveryProvider],
    no_provider_grace_secs: i64,
) -> Result<i64, String> {
    let intents = load_notification_delivery_intents(pool, project_id, batch).await?;
    let (deliverable, unroutable): (Vec<_>, Vec<_>) = intents.into_iter().partition(|intent| {
        intent_is_routable(intent.channel, &intent.recipient_address, providers)
    });

    if !unroutable.is_empty() {
        // This gap persists until a provider for the channel is configured:
        // flag it on the health gauge.
        if let Some(metrics) = metrics {
            metrics.set_native_service_degraded("notification", true);
        }
        for intent in &unroutable {
            warn_no_provider_once(channel_to_db(intent.channel), project_id);
        }
        let ids: Vec<Uuid> = unroutable
            .iter()
            .filter_map(|intent| Uuid::parse_str(intent.log_id.trim()).ok())
            .collect();
        let expired = logs_past_grace(pool, project_id, &ids, no_provider_grace_secs).await?;
        for intent in &unroutable {
            let Ok(notification_id) = Uuid::parse_str(intent.log_id.trim()) else {
                continue;
            };
            if !expired.contains(&notification_id) {
                continue;
            }
            // Permanent for this deployment's configuration: terminal FAILED on
            // this attempt (attempt row + dead-letter + delivery event, atomically).
            record_attempt_outcome(
                pool,
                outbox_relation,
                metrics,
                notification_id,
                intent,
                "",
                "FAILED",
                NO_PROVIDER_FAILURE_REASON,
                "",
                true,
            )
            .await;
        }
    }

    if deliverable.is_empty() {
        return Ok(0);
    }
    let delivered = run_notification_delivery_once(
        http,
        runtime.as_ref(),
        pool,
        outbox_relation,
        providers,
        &deliverable,
        metrics,
    )
    .await?;
    Ok(i64::try_from(delivered).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod delivery_tests {
    use super::{
        ProviderAuth, ProviderAuthApplication, ProviderBodyFormat, ProviderSuccess,
        build_auth_application, encode_provider_body, extract_json_path, idempotency_key,
        missing_recipient_should_fail, render_provider_body,
    };
    use crate::proto::udb::core::notification::entity::v1::NotificationChannel as C;

    // ── item 1: per-provider auth scheme ────────────────────────────────────
    #[test]
    fn bearer_auth_uses_the_credential_as_the_token() {
        match build_auth_application(&ProviderAuth::Bearer, "sekret", "{}") {
            ProviderAuthApplication::Bearer(token) => assert_eq!(token, "sekret"),
            _ => panic!("bearer scheme must produce a bearer token"),
        }
    }

    #[test]
    fn api_key_auth_sets_the_configured_header_to_the_credential() {
        match build_auth_application(
            &ProviderAuth::ApiKey {
                header: "X-API-Key".to_string(),
            },
            "sekret",
            "{}",
        ) {
            ProviderAuthApplication::Header { name, value } => {
                assert_eq!(name, "X-API-Key");
                assert_eq!(value, "sekret");
            }
            _ => panic!("api_key scheme must produce a header"),
        }
    }

    #[test]
    fn basic_auth_uses_the_credential_as_the_password() {
        match build_auth_application(
            &ProviderAuth::Basic {
                username: "svc-user".to_string(),
            },
            "sekret",
            "{}",
        ) {
            ProviderAuthApplication::Basic { username, password } => {
                assert_eq!(username, "svc-user");
                assert_eq!(password, "sekret");
            }
            _ => panic!("basic scheme must produce basic credentials"),
        }
    }

    #[test]
    fn hmac_auth_signs_the_body_into_the_configured_header() {
        let body = r#"{"to":"a@example.com"}"#;
        let app = build_auth_application(
            &ProviderAuth::Hmac {
                header: "X-Signature".to_string(),
            },
            "sekret",
            body,
        );
        let expected = {
            let mac = crate::runtime::security::hmac_sha256(b"sekret", body.as_bytes());
            mac.iter().map(|b| format!("{b:02x}")).collect::<String>()
        };
        match app {
            ProviderAuthApplication::Header { name, value } => {
                assert_eq!(name, "X-Signature");
                assert_eq!(value.len(), 64, "hex HMAC-SHA256 is 64 chars: {value}");
                assert_eq!(
                    value, expected,
                    "signature must be HMAC-SHA256(credential, body)"
                );
                // The body must change the signature (it is over the body, not fixed).
                let other = build_auth_application(
                    &ProviderAuth::Hmac {
                        header: "X-Signature".to_string(),
                    },
                    "sekret",
                    r#"{"to":"b@example.com"}"#,
                );
                if let ProviderAuthApplication::Header { value: v2, .. } = other {
                    assert_ne!(
                        value, v2,
                        "a different body must yield a different signature"
                    );
                }
            }
            _ => panic!("hmac scheme must produce a header"),
        }
    }

    // ── item 2: idempotency key + JSON-path message-id ──────────────────────
    #[test]
    fn idempotency_key_is_stable_per_log_and_channel() {
        assert_eq!(idempotency_key("log-abc", "EMAIL"), "log-abc:EMAIL");
        // Same inputs → same key (a crash-retry POST reuses it, so the provider
        // dedupes); a different channel is a distinct delivery, hence a distinct key.
        assert_eq!(
            idempotency_key("log-abc", "EMAIL"),
            idempotency_key("log-abc", "EMAIL")
        );
        assert_ne!(
            idempotency_key("log-abc", "EMAIL"),
            idempotency_key("log-abc", "SMS")
        );
    }

    #[test]
    fn extract_json_path_walks_objects_and_array_indices() {
        let body = serde_json::json!({
            "data": { "id": "msg-42" },
            "messages": [ { "id": "m0" }, { "id": "m1" } ],
            "count": 7
        });
        assert_eq!(extract_json_path(&body, "data.id"), "msg-42");
        assert_eq!(extract_json_path(&body, "messages.1.id"), "m1");
        assert_eq!(extract_json_path(&body, "count"), "7");
        // A missing key or a non-scalar terminus yields "" (never panics).
        assert_eq!(extract_json_path(&body, "data.missing"), "");
        assert_eq!(extract_json_path(&body, "data"), "");
    }

    // ── item 3: empty recipient_address decision ────────────────────────────
    #[test]
    fn empty_address_fails_email_but_never_in_app() {
        // EMAIL/SMS/PUSH with no address can never be delivered → fail out.
        assert!(missing_recipient_should_fail(C::Email as i32, ""));
        assert!(missing_recipient_should_fail(C::Email as i32, "   "));
        assert!(missing_recipient_should_fail(C::Sms as i32, ""));
        assert!(missing_recipient_should_fail(C::Push as i32, ""));
        // IN_APP legitimately has no address → must NOT be failed.
        assert!(!missing_recipient_should_fail(C::InApp as i32, ""));
        // A present address is always fine, regardless of channel.
        assert!(!missing_recipient_should_fail(
            C::Email as i32,
            "a@example.com"
        ));
    }

    #[test]
    fn template_substitutes_and_parses_a_non_default_shape() {
        // A regional SMS gateway whose API is NOT {to,subject,body}.
        let tmpl = r#"{"msisdn": "{{to}}", "text": "{{body}}", "sender": "UDB"}"#;
        let body = render_provider_body(tmpl, "", "+8801700000000", "ignored", "your code is 4242")
            .unwrap();
        assert_eq!(body["msisdn"], "+8801700000000");
        assert_eq!(body["text"], "your code is 4242");
        assert_eq!(body["sender"], "UDB");
    }

    #[test]
    fn template_escapes_values_to_stay_valid_json() {
        // A body with quotes/newlines must not break the JSON.
        let body = render_provider_body(
            r#"{"text": "{{body}}"}"#,
            "",
            "x",
            "y",
            "he said \"hi\"\nl2",
        )
        .unwrap();
        assert_eq!(body["text"], "he said \"hi\"\nl2");
    }

    #[test]
    fn invalid_template_errors_rather_than_silently_sending() {
        let err = render_provider_body(r#"{"text": "{{body}}""#, "", "x", "y", "z").unwrap_err();
        assert!(err.contains("valid JSON"), "got: {err}");
    }

    #[test]
    fn credential_goes_only_where_the_template_says() {
        let tmpl = r#"{"key": "{{credential}}", "to": "{{to}}", "text": "{{body}}"}"#;
        let body = render_provider_body(tmpl, "s3cr\"et", "+1", "", "code {{credential}}").unwrap();
        assert_eq!(body["key"], "s3cr\"et");
        assert_eq!(
            body["text"], "code {{credential}}",
            "message text never pulls the credential in"
        );
    }

    #[test]
    fn form_body_is_encoded_from_the_flat_template_object() {
        let body = serde_json::json!({"to": "+88017", "text": "a&b=c d", "flash": 0});
        let (content_type, text) = encode_provider_body(ProviderBodyFormat::Form, &body).unwrap();
        assert_eq!(content_type, "application/x-www-form-urlencoded");
        let mut pairs: Vec<&str> = text.split('&').collect();
        pairs.sort_unstable();
        assert_eq!(pairs, ["flash=0", "text=a%26b%3Dc%20d", "to=%2B88017"]);
        let nested = serde_json::json!({"to": {"n": 1}});
        assert!(encode_provider_body(ProviderBodyFormat::Form, &nested).is_err());
    }

    #[test]
    fn success_condition_reads_status_and_answer() {
        let any = ProviderSuccess::default();
        assert!(any.accepts_status(202) && !any.accepts_status(302));
        assert!(any.accepts_body(&serde_json::Value::Null).is_ok());
        let strict = ProviderSuccess {
            statuses: vec![200],
            json_path: Some("result.status".to_string()),
            equals: vec!["accepted".to_string(), "1".to_string()],
        };
        assert!(strict.accepts_status(200) && !strict.accepts_status(202));
        for ok in [
            serde_json::json!({"result": {"status": "accepted"}}),
            serde_json::json!({"result": {"status": 1}}),
        ] {
            assert!(strict.accepts_body(&ok).is_ok(), "{ok}");
        }
        let refused = serde_json::json!({"result": {"status": "echo 424242"}});
        let reason = strict.accepts_body(&refused).unwrap_err();
        assert!(
            !reason.contains("424242"),
            "the answer is not quoted: {reason}"
        );
        assert!(strict.accepts_body(&serde_json::Value::Null).is_err());
    }
}
