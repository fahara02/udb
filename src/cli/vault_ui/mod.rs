//! `udb vault ui`: the vault as a web page, served by this binary.
//!
//! The server has no rights of its own. A person signs in with their UDB account and
//! every click is a normal vault call with that person's token, so the broker's
//! scopes, rules, limits and audit decide. The token stays in this process; the
//! browser holds a random session id in a cookie no script can read.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Request as HttpRequest, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Semaphore};
use tonic::Request;
use tonic::transport::Channel;
use udb::proto::udb::core::authn::services::v1 as authn_pb;
use udb::proto::udb::core::authn::services::v1::authn_service_client::AuthnServiceClient;
use udb::proto::udb::core::vault::services::v1 as vault_pb;
use udb::proto::udb::core::vault::services::v1::vault_service_client::VaultServiceClient;

use super::authz_cli::attach_correlation_id;
use super::saved_login::{PASSWORD_CHANGE_REQUIRED, claim, claim_list, reason};
use super::vault_cli::{Words, first_set};

const PAGE: &str = include_str!("page.html");
const SCRIPT: &str = include_str!("page.js");
const STYLE: &str = include_str!("page.css");

/// Everything comes from this server and nothing may frame, embed or submit the page.
const CONTENT_POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
     connect-src 'self'; img-src 'self'; form-action 'none'; base-uri 'none'; \
     frame-ancestors 'none'";

/// The page's own header; a form or a link of another site cannot set it.
const GUARD_HEADER: &str = "x-udb-vault";
const BODY_LIMIT: usize = 2 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 256;
const MAX_SESSIONS: usize = 1000;
const RENEW_BEFORE: Duration = Duration::from_secs(60);

struct Session {
    access_token: String,
    refresh_token: String,
    ends: Instant,
    last_used: Instant,
    tenant: String,
    project: String,
    user: String,
    /// Another random value the page sends with every change.
    guard: String,
}

struct Ui {
    channel: Channel,
    target: String,
    /// `scheme://host[:port]` of the page. Requests for another host or from another
    /// page are refused.
    origins: Vec<String>,
    secure: bool,
    idle: Duration,
    tenant: String,
    project: String,
    sessions: Mutex<HashMap<String, Arc<Mutex<Session>>>>,
}

/// An answer that is not a result: the status and a message for the person.
struct Refusal(StatusCode, String);

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        (self.0, axum::Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<tonic::Status> for Refusal {
    fn from(status: tonic::Status) -> Self {
        use tonic::Code;
        let code = match status.code() {
            Code::Unauthenticated => StatusCode::UNAUTHORIZED,
            Code::PermissionDenied => StatusCode::FORBIDDEN,
            Code::NotFound => StatusCode::NOT_FOUND,
            Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            Code::AlreadyExists | Code::Aborted => StatusCode::CONFLICT,
            Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
            Code::Unimplemented => {
                return Self(
                    StatusCode::NOT_IMPLEMENTED,
                    "This broker is older than this udb: upgrade the broker.".to_string(),
                );
            }
            _ => StatusCode::BAD_GATEWAY,
        };
        Self(code, status.message().to_string())
    }
}

fn ended() -> Refusal {
    Refusal(
        StatusCode::UNAUTHORIZED,
        "Your sign-in has ended. Sign in again.".to_string(),
    )
}

fn random() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// How the page is reached, from the flags.
#[derive(Debug, PartialEq, Eq)]
struct Reach {
    listen: SocketAddr,
    tls: Option<(String, String)>,
    origins: Vec<String>,
    secure: bool,
}

fn reach(words: &Words) -> Result<Reach, String> {
    let listen: SocketAddr = match words.get("--listen") {
        "" => "127.0.0.1:8250",
        address => address,
    }
    .parse()
    .map_err(|_| "--listen needs an address and a port, such as 127.0.0.1:8250".to_string())?;
    let tls = match (words.get("--page-cert"), words.get("--page-key")) {
        ("", "") => None,
        ("", _) | (_, "") => return Err("give --page-cert and --page-key together".to_string()),
        (cert, key) => Some((cert.to_string(), key.to_string())),
    };
    let scheme = if tls.is_some() { "https" } else { "http" };
    let public = words.get("--public-url").trim_end_matches('/');
    let mut origins = Vec::new();
    if !public.is_empty() {
        let uri: Uri = public
            .parse()
            .map_err(|_| format!("--public-url '{public}' is not an address"))?;
        let (Some(scheme), Some(authority)) = (uri.scheme_str(), uri.authority()) else {
            return Err("--public-url needs https:// and the host".to_string());
        };
        if uri.path() != "/" || uri.query().is_some() || authority.as_str().contains('@') {
            return Err("--public-url is the address of a host, without a path".to_string());
        }
        origins.push(format!("{scheme}://{authority}").to_lowercase());
    }
    if listen.ip().is_loopback() {
        let port = listen.port();
        for host in ["127.0.0.1", "localhost", "[::1]"] {
            origins.push(format!("{scheme}://{host}:{port}"));
        }
    } else if origins.is_empty() {
        return Err(format!(
            "{listen} can be reached from other computers: say under which address with \
             --public-url https://<host>"
        ));
    }
    let secure = origins[0].starts_with("https://");
    if !secure && !(listen.ip().is_loopback() && public.is_empty()) {
        return Err(
            "secrets are only shown over https: --public-url needs https://, with --page-cert and \
             --page-key here or a proxy in front that has the certificate"
                .to_string(),
        );
    }
    Ok(Reach {
        listen,
        tls,
        origins,
        secure,
    })
}

pub(super) async fn serve(words: &Words) -> Result<String, String> {
    let reach = reach(words)?;
    let minutes = words.number("--idle-minutes")?.unwrap_or(15);
    if !(1..=720).contains(&minutes) {
        return Err("--idle-minutes is between 1 and 720".to_string());
    }
    // The broker of `udb login` when the environment names none. Its token is not used.
    super::saved_login::activate().await?;
    let target = super::broker_connect::auth_target();
    super::broker_connect::refuse_open_password_path(&target, words.has("--allow-plaintext"))?;
    let ui = Arc::new(Ui {
        channel: super::broker_connect::connect(&target).await?,
        target,
        secure: reach.secure,
        idle: Duration::from_secs(minutes as u64 * 60),
        tenant: first_set(words.get("--tenant"), "UDB_TENANT_ID", None),
        project: first_set(words.get("--project"), "UDB_PROJECT_ID", None),
        sessions: Mutex::default(),
        origins: reach.origins,
    });
    let tls = match &reach.tls {
        Some((cert, key)) => Some(tls_acceptor(cert, key)?),
        None => None,
    };
    let listener = tokio::net::TcpListener::bind(reach.listen)
        .await
        .map_err(|err| format!("cannot listen on {}: {err}", reach.listen))?;
    eprintln!(
        "The vault page of {} is at {}\nStop it with Ctrl+C.",
        ui.target, ui.origins[0]
    );
    tokio::spawn(end_idle_sessions(ui.clone()));
    tokio::select! {
        () = accept(listener, tls, app(ui.clone())) => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    let open: Vec<_> = ui.sessions.lock().await.drain().map(|(_, s)| s).collect();
    for session in open {
        end_at_broker(&ui, &session).await;
    }
    Ok("Stopped. Every sign-in of the page was ended.".to_string())
}

fn tls_acceptor(cert: &str, key: &str) -> Result<tokio_rustls::TlsAcceptor, String> {
    use rustls::pki_types::pem::PemObject as _;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|err| format!("--page-cert {cert}: {err}"))?;
    let key =
        PrivateKeyDer::from_pem_file(key).map_err(|err| format!("--page-key {key}: {err}"))?;
    let mut config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(|err| format!("the certificate and its key cannot be used: {err}"))?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

async fn accept(
    listener: tokio::net::TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    app: Router,
) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let Ok(slot) = slots.clone().acquire_owned().await else {
            return;
        };
        let Ok((stream, _)) = listener.accept().await else {
            // Out of file handles, or the peer is gone already.
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let (app, tls) = (app.clone(), tls.clone());
        tokio::spawn(async move {
            match tls {
                None => answer(stream, app).await,
                Some(tls) => {
                    let handshake =
                        tokio::time::timeout(Duration::from_secs(10), tls.accept(stream));
                    if let Ok(Ok(stream)) = handshake.await {
                        answer(stream, app).await;
                    }
                }
            }
            drop(slot);
        });
    }
}

async fn answer<S>(stream: S, app: Router)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
    let mut server = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
    server
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(15));
    let service = hyper_util::service::TowerToHyperService::new(app);
    // A connection that breaks is the browser's business.
    let _ = server.serve_connection(TokioIo::new(stream), service).await;
}

fn app(ui: Arc<Ui>) -> Router {
    let file = |kind: &'static str, text: &'static str| {
        get(move || async move { ([(header::CONTENT_TYPE, kind)], text) })
    };
    Router::new()
        .route("/", file("text/html; charset=utf-8", PAGE))
        .route("/page.js", file("text/javascript; charset=utf-8", SCRIPT))
        .route("/page.css", file("text/css; charset=utf-8", STYLE))
        .route("/api/:call", post(call))
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(middleware::from_fn_with_state(ui.clone(), guard))
        .with_state(ui)
}

fn text<'a>(headers: &'a HeaderMap, name: impl header::AsHeaderName) -> &'a str {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
}

/// Refuse a request that did not come from this page, and forbid the browser to keep
/// or embed the answer.
async fn guard(State(ui): State<Arc<Ui>>, request: HttpRequest, next: Next) -> Response {
    let headers = request.headers();
    let host = match request.uri().authority() {
        Some(authority) => authority.as_str().to_lowercase(),
        None => text(headers, header::HOST).to_lowercase(),
    };
    // A foreign name that points here is another site's script trying to read us.
    let known_host = ui
        .origins
        .iter()
        .any(|origin| origin.split_once("://").is_some_and(|(_, own)| own == host));
    let own_page = request.method() == axum::http::Method::GET
        || (ui
            .origins
            .iter()
            .any(|origin| origin == &text(headers, header::ORIGIN).to_lowercase())
            && !text(headers, GUARD_HEADER).is_empty()
            && text(headers, header::CONTENT_TYPE).starts_with("application/json"));
    let mut response = if known_host && own_page {
        next.run(request).await
    } else {
        Refusal(
            StatusCode::FORBIDDEN,
            "This request does not come from the vault page.".to_string(),
        )
        .into_response()
    };
    let headers = response.headers_mut();
    for (name, value) in [
        (header::CONTENT_SECURITY_POLICY, CONTENT_POLICY),
        (header::CACHE_CONTROL, "no-store"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::X_FRAME_OPTIONS, "DENY"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    if ui.secure {
        headers.insert(
            header::STRICT_TRANSPORT_SECURITY,
            HeaderValue::from_static("max-age=31536000"),
        );
    }
    response
}

impl Ui {
    /// With https the `__Host-` prefix makes the browser refuse a cookie another host
    /// of the same domain planted.
    fn cookie_name(&self) -> &'static str {
        if self.secure {
            "__Host-udb_vault"
        } else {
            "udb_vault"
        }
    }

    fn cookie(&self, value: &str) -> HeaderValue {
        let end = if value.is_empty() { "; Max-Age=0" } else { "" };
        let secure = if self.secure { "; Secure" } else { "" };
        HeaderValue::from_str(&format!(
            "{}={value}; Path=/; HttpOnly; SameSite=Strict{secure}{end}",
            self.cookie_name()
        ))
        .expect("a session id is hexadecimal")
    }

    fn session_id(&self, headers: &HeaderMap) -> String {
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find(|(name, _)| *name == self.cookie_name())
            .map(|(_, value)| value.to_string())
            .unwrap_or_default()
    }

    /// The session of the browser, with a token that is still good.
    async fn session(&self, headers: &HeaderMap, changing: bool) -> Result<Caller, Refusal> {
        let id = self.session_id(headers);
        let session = self
            .sessions
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(ended)?;
        let mut session = session.lock().await;
        if session.last_used.elapsed() > self.idle {
            return Err(ended());
        }
        if changing && text(headers, GUARD_HEADER) != session.guard {
            return Err(Refusal(
                StatusCode::FORBIDDEN,
                "Load the page again.".to_string(),
            ));
        }
        if session.ends < Instant::now() + RENEW_BEFORE {
            match self.renew(&mut session).await {
                Ok(()) => {}
                Err(refusal) => {
                    if refusal.0 == StatusCode::UNAUTHORIZED {
                        self.sessions.lock().await.remove(&id);
                    }
                    return Err(refusal);
                }
            }
        }
        session.last_used = Instant::now();
        Ok(Caller {
            token: session.access_token.clone(),
            tenant: session.tenant.clone(),
            project: session.project.clone(),
            user: session.user.clone(),
            guard: session.guard.clone(),
        })
    }

    async fn renew(&self, session: &mut Session) -> Result<(), Refusal> {
        let mut request = Request::new(authn_pb::RefreshTokenRequest {
            refresh_token: session.refresh_token.clone(),
            ..Default::default()
        });
        attach_correlation_id(&mut request);
        let answer = AuthnServiceClient::new(self.channel.clone())
            .refresh_token(request)
            .await
            .map_err(|status| match status.code() {
                tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => Refusal::from(status),
                _ => ended(),
            })?
            .into_inner();
        session.access_token = answer.access_token;
        if !answer.refresh_token.is_empty() {
            session.refresh_token = answer.refresh_token;
        }
        session.ends =
            Instant::now() + Duration::from_secs(answer.access_token_expires_in.max(0) as u64);
        Ok(())
    }
}

/// Who asks, for one call.
struct Caller {
    token: String,
    tenant: String,
    project: String,
    user: String,
    guard: String,
}

impl Caller {
    fn request<T>(&self, message: T) -> Result<Request<T>, Refusal> {
        let mut request = Request::new(message);
        attach_correlation_id(&mut request);
        request.set_timeout(Duration::from_secs(30));
        for (name, value) in [
            ("authorization", format!("Bearer {}", self.token)),
            ("x-tenant-id", self.tenant.clone()),
            ("x-udb-project-id", self.project.clone()),
        ] {
            if !value.is_empty() {
                let value = value.parse().map_err(|_| ended())?;
                request.metadata_mut().insert(name, value);
            }
        }
        Ok(request)
    }

    fn describe(&self, ui: &Ui) -> Value {
        json!({
            "user": self.user,
            "tenant": self.tenant,
            "project": self.project,
            "broker": ui.target,
            "scopes": claim_list(&self.token, "scopes"),
            "guard": self.guard,
            "idle_seconds": ui.idle.as_secs(),
        })
    }
}

async fn end_at_broker(ui: &Ui, session: &Mutex<Session>) {
    let session = session.lock().await;
    let mut request = Request::new(authn_pb::LogoutRequest {
        session_id: claim(&session.access_token, "jti"),
        revoke_reason: "udb vault ui".to_string(),
        ..Default::default()
    });
    attach_correlation_id(&mut request);
    request.set_timeout(Duration::from_secs(5));
    if let Ok(bearer) = format!("Bearer {}", session.access_token).parse() {
        request.metadata_mut().insert("authorization", bearer);
        let _ = AuthnServiceClient::new(ui.channel.clone())
            .logout(request)
            .await;
    }
}

async fn end_idle_sessions(ui: Arc<Ui>) {
    loop {
        tokio::time::sleep(Duration::from_secs(20)).await;
        let all: Vec<_> = ui
            .sessions
            .lock()
            .await
            .iter()
            .map(|(id, session)| (id.clone(), session.clone()))
            .collect();
        for (id, session) in all {
            let idle = session.lock().await.last_used.elapsed() > ui.idle;
            if idle {
                ui.sessions.lock().await.remove(&id);
                end_at_broker(&ui, &session).await;
            }
        }
    }
}

/// One field of the page's request, as text.
fn field(body: &Value, name: &str) -> String {
    body.get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn number(body: &Value, name: &str) -> i32 {
    body.get(name)
        .and_then(Value::as_i64)
        .and_then(|number| i32::try_from(number).ok())
        .unwrap_or(0)
}

fn seconds(at: Option<prost_types::Timestamp>) -> Option<i64> {
    at.map(|at| at.seconds)
}

async fn call(
    State(ui): State<Arc<Ui>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body: Value = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(_) => {
            return Refusal(StatusCode::BAD_REQUEST, "not JSON".to_string()).into_response();
        }
    };
    let result = match name.as_str() {
        "sign-in" => return sign_in(&ui, &headers, &body).await.into_response(),
        "own-password" => own_password(&ui, &body).await,
        "sign-out" => return sign_out(&ui, &headers).await,
        "me" => match ui.session(&headers, false).await {
            Ok(caller) => Ok(caller.describe(&ui)),
            // Not signed in yet is a state of the page, not a fault.
            Err(refusal) if refusal.0 == StatusCode::UNAUTHORIZED => Ok(json!({
                "user": null, "broker": ui.target, "tenant": ui.tenant, "project": ui.project,
            })),
            Err(refusal) => Err(refusal),
        },
        _ => match ui.session(&headers, true).await {
            Ok(caller) => vault_call(&ui, &caller, &name, &body).await,
            Err(refusal) => Err(refusal),
        },
    };
    match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(refusal) => refusal.into_response(),
    }
}

async fn sign_in(ui: &Ui, headers: &HeaderMap, body: &Value) -> Result<Response, Refusal> {
    let tenant = field(body, "tenant").trim().to_string();
    let mut request = Request::new(authn_pb::LoginRequest {
        username: field(body, "username").trim().to_string(),
        password: field(body, "password"),
        tenant_hint: tenant.clone(),
        project_hint: field(body, "project").trim().to_string(),
        totp_code: field(body, "code").trim().to_string(),
        mfa_otp_id: field(body, "code_id"),
        device_name: "udb vault ui".to_string(),
        ..Default::default()
    });
    attach_correlation_id(&mut request);
    request.set_timeout(Duration::from_secs(30));
    if !tenant.is_empty()
        && let Ok(tenant) = tenant.parse()
    {
        request.metadata_mut().insert("x-tenant-id", tenant);
    }
    let answer = match AuthnServiceClient::new(ui.channel.clone())
        .login(request)
        .await
    {
        Ok(answer) => answer.into_inner(),
        Err(status) if reason(&status) == PASSWORD_CHANGE_REQUIRED => {
            return Ok(axum::Json(json!({ "new_password": true })).into_response());
        }
        Err(status) => return Err(status.into()),
    };
    if answer.access_token.is_empty() {
        if answer.mfa_required {
            return Ok(axum::Json(json!({
                "second_factor": true,
                "code_id": answer.mfa_otp_id,
                "sent_to": answer.mfa_otp_destination_masked,
            }))
            .into_response());
        }
        return Err(Refusal(
            StatusCode::UNAUTHORIZED,
            "The broker did not accept the sign-in.".to_string(),
        ));
    }
    let project = match field(body, "project").trim() {
        "" => claim(&answer.access_token, "project_id"),
        project => project.to_string(),
    };
    let session = Session {
        tenant: claim(&answer.access_token, "tenant_id"),
        project,
        user: answer.user_id,
        ends: Instant::now() + Duration::from_secs(answer.access_token_expires_in.max(0) as u64),
        last_used: Instant::now(),
        access_token: answer.access_token,
        refresh_token: answer.refresh_token,
        guard: random(),
    };
    let about = Caller {
        token: session.access_token.clone(),
        tenant: session.tenant.clone(),
        project: session.project.clone(),
        user: session.user.clone(),
        guard: session.guard.clone(),
    }
    .describe(ui);
    let session = Arc::new(Mutex::new(session));
    // Always a new id, so an id somebody planted before is worth nothing.
    let id = random();
    let (old, full) = {
        let mut sessions = ui.sessions.lock().await;
        let old = sessions.remove(&ui.session_id(headers));
        let full = sessions.len() >= MAX_SESSIONS;
        if !full {
            sessions.insert(id.clone(), session.clone());
        }
        (old, full)
    };
    if let Some(old) = old {
        end_at_broker(ui, &old).await;
    }
    if full {
        end_at_broker(ui, &session).await;
        return Err(Refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "Too many people are signed in to this page. Try again later.".to_string(),
        ));
    }
    Ok(([(header::SET_COOKIE, ui.cookie(&id))], axum::Json(about)).into_response())
}

/// Replace the temporary password an administrator gave out.
async fn own_password(ui: &Ui, body: &Value) -> Result<Value, Refusal> {
    let mut request = Request::new(authn_pb::CompleteRequiredPasswordChangeRequest {
        username: field(body, "username").trim().to_string(),
        current_password: field(body, "password"),
        new_password: field(body, "new_password"),
        ..Default::default()
    });
    attach_correlation_id(&mut request);
    request.set_timeout(Duration::from_secs(30));
    if let Ok(tenant) = field(body, "tenant").trim().parse() {
        request.metadata_mut().insert("x-tenant-id", tenant);
    }
    AuthnServiceClient::new(ui.channel.clone())
        .complete_required_password_change(request)
        .await?;
    Ok(json!({}))
}

async fn sign_out(ui: &Ui, headers: &HeaderMap) -> Response {
    let session = ui.sessions.lock().await.remove(&ui.session_id(headers));
    if let Some(session) = session {
        end_at_broker(ui, &session).await;
    }
    ([(header::SET_COOKIE, ui.cookie(""))], axum::Json(json!({}))).into_response()
}

async fn vault_call(ui: &Ui, caller: &Caller, name: &str, body: &Value) -> Result<Value, Refusal> {
    let mut vault = VaultServiceClient::new(ui.channel.clone());
    let tenant_id = caller.tenant.clone();
    let project_id = caller.project.clone();
    let path = field(body, "name");
    Ok(match name {
        "status" => {
            let request = caller.request(vault_pb::SealStatusRequest { tenant_id })?;
            let status = vault.seal_status(request).await?.into_inner();
            json!({ "closed": status.sealed, "master_key": status.kek_configured })
        }
        "secrets" => {
            let request = caller.request(vault_pb::ListSecretsRequest {
                tenant_id,
                path_prefix: field(body, "prefix"),
                page_size: 200,
                page_token: field(body, "page_token"),
                ..Default::default()
            })?;
            let page = vault.list_secrets(request).await?.into_inner();
            json!({
                "rows": page.secrets.into_iter().map(|s| json!({
                    "name": s.secret_path, "version": s.latest_version, "state": s.state,
                })).collect::<Vec<_>>(),
                "page_token": page.next_page_token,
            })
        }
        "secret-versions" => {
            // The newest 500; `udb vault secret versions` lists every one.
            let request = caller.request(vault_pb::ListSecretVersionsRequest {
                tenant_id,
                secret_path: path,
                page_size: 500,
                page_token: String::new(),
            })?;
            let answer = vault.list_secret_versions(request).await?.into_inner();
            json!({ "rows": answer.versions.into_iter().map(|v| json!({
                "version": v.version, "state": v.state, "at": seconds(v.created_at),
            })).collect::<Vec<_>>() })
        }
        "secret-value" => {
            let request = caller.request(vault_pb::GetSecretRequest {
                tenant_id,
                secret_path: path,
                version: number(body, "version"),
            })?;
            let answer = vault.get_secret(request).await?.into_inner();
            json!({ "value": answer.secret_value, "version": answer.version })
        }
        "secret-put" => {
            let request = caller.request(vault_pb::PutSecretRequest {
                tenant_id,
                secret_path: path,
                secret_value: field(body, "value"),
                // The version the person saw: a newer one is never covered unseen.
                expected_version: number(body, "expected_version"),
                metadata_json: String::new(),
            })?;
            json!({ "version": vault.put_secret(request).await?.into_inner().version })
        }
        "secret-delete" => {
            let request = caller.request(vault_pb::DeleteSecretRequest {
                tenant_id,
                secret_path: path,
            })?;
            vault.delete_secret(request).await?;
            json!({})
        }
        "secret-undelete" => {
            let request = caller.request(vault_pb::UndeleteSecretRequest {
                tenant_id,
                secret_path: path,
            })?;
            json!({ "version": vault.undelete_secret(request).await?.into_inner().version })
        }
        "secret-destroy" => {
            let request = caller.request(vault_pb::DestroySecretRequest {
                tenant_id,
                secret_path: path,
                confirmation_token: field(body, "confirm"),
            })?;
            let answer = vault.destroy_secret(request).await?.into_inner();
            json!({ "versions": answer.destroyed_versions })
        }
        "keys" => {
            let request = caller.request(vault_pb::ListTransitKeysRequest {
                tenant_id,
                name_prefix: field(body, "prefix"),
                page_size: 200,
                page_token: field(body, "page_token"),
            })?;
            let page = vault.list_transit_keys(request).await?.into_inner();
            json!({
                "rows": page.keys.into_iter().map(|k| json!({
                    "name": k.key_name, "algorithm": k.algorithm,
                    "version": k.active_version, "versions": k.version_count,
                })).collect::<Vec<_>>(),
                "page_token": page.next_page_token,
            })
        }
        "key-create" => {
            let request = caller.request(vault_pb::CreateTransitKeyRequest {
                tenant_id,
                key_name: path,
                algorithm: field(body, "algorithm"),
            })?;
            json!({ "version": vault.create_transit_key(request).await?.into_inner().version })
        }
        "key-rotate" => {
            let request = caller.request(vault_pb::RotateTransitKeyRequest {
                tenant_id,
                key_name: path,
            })?;
            json!({ "version": vault.rotate_transit_key(request).await?.into_inner().version })
        }
        "encrypt" => {
            let request = caller.request(vault_pb::EncryptRequest {
                tenant_id,
                key_name: path,
                plaintext: field(body, "text"),
            })?;
            json!({ "text": vault.encrypt(request).await?.into_inner().ciphertext })
        }
        "decrypt" => {
            let request = caller.request(vault_pb::DecryptRequest {
                tenant_id,
                key_name: path,
                ciphertext: field(body, "text"),
            })?;
            json!({ "text": vault.decrypt(request).await?.into_inner().plaintext })
        }
        "logins" => {
            let request = caller.request(vault_pb::ListDatabaseCredentialsRequest {
                tenant_id,
                project_id,
                role_name: String::new(),
                include_revoked: false,
                page_size: 200,
                page_token: field(body, "page_token"),
            })?;
            let page = vault.list_database_credentials(request).await?.into_inner();
            json!({
                "rows": page.credentials.into_iter().map(|c| json!({
                    "lease": c.lease_id, "role": c.role_name, "name": c.username,
                    "state": c.state, "ends": seconds(c.expires_at),
                })).collect::<Vec<_>>(),
                "page_token": page.next_page_token,
            })
        }
        "login-create" => {
            let request = caller.request(vault_pb::GenerateDatabaseCredentialsRequest {
                tenant_id,
                project_id,
                role_name: path,
                ttl_seconds: number(body, "ttl_seconds"),
                idempotency_key: uuid::Uuid::new_v4().to_string(),
            })?;
            let login = vault
                .generate_database_credentials(request)
                .await?
                .into_inner();
            json!({
                "name": login.username, "password": login.password,
                "ttl_seconds": login.lease_ttl_seconds,
            })
        }
        "login-revoke" => {
            let request = caller.request(vault_pb::RevokeDatabaseCredentialsRequest {
                tenant_id,
                project_id,
                lease_id: field(body, "lease"),
                reason: field(body, "reason"),
            })?;
            vault.revoke_database_credentials(request).await?;
            json!({})
        }
        _ => {
            return Err(Refusal(
                StatusCode::NOT_FOUND,
                "There is no such call.".to_string(),
            ));
        }
    })
}

#[cfg(test)]
mod tests;
