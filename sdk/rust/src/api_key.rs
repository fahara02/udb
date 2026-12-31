//! Service-account API keys, exchanged for a short-lived bearer and kept fresh.
//!
//! The broker's native control plane refuses a raw `x-api-key`, and the bearer
//! `AuthnService.Authenticate` returns for a key has no refresh token. So the
//! key travels only inside that typed request, and [`ApiKeySession`] exchanges
//! it again before the bearer expires:
//!
//! - a call made in the last fifth of the bearer's life (or within the skew of
//!   its expiry) renews it first;
//! - concurrent calls share one exchange;
//! - a refused key (revoked, expired, unknown) is returned to the caller at once
//!   and the old bearer is dropped; the key is not tried again before a backoff
//!   (1s doubling to 60s) has passed, and calls in between are refused locally;
//! - a temporary outage keeps the bearer that is still valid.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;
use tonic::transport::Channel;
use tonic::{Code, Status};

use crate::auth::{jittered_backoff, transient, LOGIN_ATTEMPTS};
use crate::metadata::Metadata;
use crate::proto::udb::core::authn::services::v1 as authn;
use crate::proto::udb::core::authn::services::v1::authn_service_client::AuthnServiceClient;

const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_CAP: Duration = Duration::from_secs(60);
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(30);
/// A bearer refused this soon after it was issued is not exchanged again:
/// another exchange cannot help.
const REJECTED_RENEW_INTERVAL: Duration = Duration::from_secs(5);

/// A service-account API key kept exchanged for a bearer. Cheap to clone; the
/// clones share one bearer.
#[derive(Clone)]
pub struct ApiKeySession {
    inner: Arc<Inner>,
}

struct Inner {
    client: AuthnServiceClient<Channel>,
    api_key: String,
    meta: Metadata,
    skew: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    bearer: String,
    issued_at: Option<Instant>,
    expires_at: Option<Instant>,
    renew_at: Option<Instant>,
    principal: Option<authn::Principal>,
    /// The first principal verified; a renewal must be the same account.
    bound: Option<(String, String, i32)>,
    /// The bearer the broker refused before its expiry.
    rejected: String,
    failures: u32,
    retry_at: Option<Instant>,
    last_error: Option<Status>,
}

impl State {
    fn usable(&self, now: Instant) -> bool {
        !self.bearer.is_empty() && self.expires_at.is_some_and(|at| now < at)
    }

    fn fresh(&self, now: Instant) -> bool {
        self.usable(now) && self.renew_at.is_some_and(|at| now < at)
    }
}

/// Hand-written rather than derived: a derived `Debug` would print the key and
/// the bearer.
impl std::fmt::Debug for ApiKeySession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiKeySession")
            .field("tenant_id", &self.inner.meta.tenant_id)
            .field("project_id", &self.inner.meta.project_id)
            .field("skew", &self.inner.skew)
            .field("api_key", &"<redacted>")
            .finish()
    }
}

impl ApiKeySession {
    /// How long before expiry the bearer is renewed at the latest.
    pub const DEFAULT_SKEW: Duration = Duration::from_secs(30);

    /// `channel` must reach the listener that serves `AuthnService` (the native
    /// listener). `meta` supplies the tenant and project hints, the requested
    /// scopes and the audit fields. Nothing is sent until the first call; use
    /// [`ApiKeySession::connect`] to have a refused key reported at once.
    pub fn new(channel: Channel, api_key: impl Into<String>, meta: Metadata) -> Self {
        Self::with_skew(channel, api_key, meta, Self::DEFAULT_SKEW)
    }

    /// [`ApiKeySession::new`] renewing `skew` before expiry, or in the last
    /// fifth of the bearer's life when that is earlier.
    pub fn with_skew(
        channel: Channel,
        api_key: impl Into<String>,
        mut meta: Metadata,
        skew: Duration,
    ) -> Self {
        // The exchange carries the key in its request body and no bearer.
        meta.bearer_token.clear();
        Self {
            inner: Arc::new(Inner {
                client: AuthnServiceClient::new(channel),
                api_key: api_key.into(),
                meta,
                skew,
                state: Mutex::new(State::default()),
            }),
        }
    }

    /// [`ApiKeySession::new`], and make the first exchange now.
    pub async fn connect(
        channel: Channel,
        api_key: impl Into<String>,
        meta: Metadata,
    ) -> Result<Self, Status> {
        let session = Self::new(channel, api_key, meta);
        session.access_token().await?;
        Ok(session)
    }

    /// The bearer to send, exchanging the key first when it is due.
    pub async fn access_token(&self) -> Result<String, Status> {
        // Holding the lock across the exchange is what makes it single-flighted.
        let mut state = self.inner.state.lock().await;
        let now = Instant::now();
        if state.fresh(now) {
            return Ok(state.bearer.clone());
        }
        if let (Some(at), Some(err)) = (state.retry_at, state.last_error.clone()) {
            if now < at {
                return if state.usable(now) {
                    Ok(state.bearer.clone())
                } else {
                    Err(err)
                };
            }
        }
        let attempts = if state.usable(now) { 1 } else { LOGIN_ATTEMPTS };
        let mut outcome = self.exchange(&mut state).await;
        let mut attempt = 1;
        while attempt < attempts && outcome.as_ref().is_err_and(transient) {
            tokio::time::sleep(jittered_backoff(attempt, BACKOFF_BASE, BACKOFF_CAP)).await;
            attempt += 1;
            outcome = self.exchange(&mut state).await;
        }
        match outcome {
            Ok(()) => Ok(state.bearer.clone()),
            Err(err) => {
                if refused(&err) {
                    state.bearer.clear();
                }
                let now = Instant::now();
                state.failures = state.failures.saturating_add(1);
                state.retry_at =
                    Some(now + jittered_backoff(state.failures, BACKOFF_BASE, BACKOFF_CAP));
                state.last_error = Some(err.clone());
                if state.usable(now) {
                    Ok(state.bearer.clone())
                } else {
                    Err(err)
                }
            }
        }
    }

    /// `base` with the identity the broker verified for the key and the current
    /// bearer. The audit fields (purpose, correlation id, catalog version) stay
    /// those of `base`.
    pub async fn metadata_for(&self, base: &Metadata) -> Result<Metadata, Status> {
        let bearer = self.access_token().await?;
        let mut meta = base.clone().with_bearer_token(bearer);
        if let Some(principal) = self.inner.state.lock().await.principal.as_ref() {
            meta.tenant_id = principal.tenant_id.clone();
            meta.project_id = principal.project_id.clone();
            meta.user_id = principal.user_id.clone();
            meta.service_identity = principal.service_identity.clone();
            meta.scopes = principal.scopes.clone();
        }
        Ok(meta)
    }

    /// The session's own metadata with the current bearer, for native clients.
    pub async fn authenticated_metadata(&self) -> Result<Metadata, Status> {
        self.metadata_for(&self.inner.meta).await
    }

    /// The principal the broker verified for the key, once exchanged.
    pub async fn principal(&self) -> Option<authn::Principal> {
        self.inner.state.lock().await.principal.clone()
    }

    /// Why the last exchange failed; `None` after a successful one.
    pub async fn last_error(&self) -> Option<Status> {
        self.inner.state.lock().await.last_error.clone()
    }

    /// Report that the broker refused `access_token` before its expiry. Returns
    /// true when a repeat of the refused call can carry a newly exchanged one.
    pub async fn reject(&self, access_token: &str) -> bool {
        if access_token.is_empty() {
            return false;
        }
        let mut state = self.inner.state.lock().await;
        if access_token == state.rejected {
            // Already marked by a concurrent call.
            return true;
        }
        let just_issued = state
            .issued_at
            .is_some_and(|at| at.elapsed() < REJECTED_RENEW_INTERVAL);
        if access_token != state.bearer || just_issued {
            return false;
        }
        state.rejected = access_token.to_string();
        state.bearer.clear();
        true
    }

    async fn exchange(&self, state: &mut State) -> Result<(), Status> {
        let meta = &self.inner.meta;
        let mut request = tonic::Request::new(authn::AuthnRequest {
            api_key: self.inner.api_key.clone(),
            tenant_hint: meta.tenant_id.clone(),
            project_hint: meta.project_id.clone(),
            requested_scopes: meta.scopes.clone(),
            ..Default::default()
        });
        let mut sent = meta.clone();
        if sent.correlation_id.is_empty() {
            let id = RandomState::new().build_hasher().finish();
            sent.correlation_id = format!("udb-rust-{id:016x}");
        }
        sent.apply(&mut request)?;
        request.set_timeout(EXCHANGE_TIMEOUT);

        let reply = self
            .inner
            .client
            .clone()
            .authenticate(request)
            .await?
            .into_inner();
        if reply.access_token.is_empty() {
            return Err(Status::unauthenticated(
                "udb: exchange API key: the broker returned no bearer (is the key active and \
                 bound to a service account grant?)",
            ));
        }
        let Some(principal) = reply.principal else {
            return Err(Status::unauthenticated(
                "udb: exchange API key: the broker returned no verified principal",
            ));
        };
        let now_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let lifetime = u64::try_from(reply.expires_at_unix)
            .unwrap_or(0)
            .saturating_sub(now_unix);
        if lifetime == 0 {
            return Err(Status::internal(
                "udb: exchange API key: returned bearer is expired",
            ));
        }
        let identity = (
            principal.principal_id.clone(),
            principal.subject.clone(),
            principal.account_kind,
        );
        if state.bound.as_ref().is_some_and(|bound| *bound != identity) {
            return Err(Status::failed_precondition(
                "udb: exchange API key: the renewal verified as a different principal",
            ));
        }

        let lifetime = Duration::from_secs(lifetime);
        let lead = (lifetime / 5).max(self.inner.skew).min(lifetime);
        let now = Instant::now();
        state.bearer = reply.access_token;
        state.issued_at = Some(now);
        state.expires_at = Some(now + lifetime);
        state.renew_at = Some(now + (lifetime - lead));
        state.principal = Some(principal);
        state.bound = Some(identity);
        state.failures = 0;
        state.retry_at = None;
        state.last_error = None;
        Ok(())
    }
}

/// Whether the broker refused the key itself, as opposed to failing to answer.
fn refused(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unauthenticated
            | Code::PermissionDenied
            | Code::FailedPrecondition
            | Code::InvalidArgument
            | Code::NotFound
    )
}
