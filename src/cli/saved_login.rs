//! The sign-in `udb login` keeps for later commands: which broker, which tenant,
//! and tokens that renew themselves.
//!
//! The file is owner-only. Its token is used only when the environment names no
//! token of its own, and only for the broker it was issued by: an address set in
//! the environment that differs from the saved one never receives it.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tonic::Request;
use udb::proto::udb::core::authn::entity::v1::DevicePollStatus;
use udb::proto::udb::core::authn::services::v1 as authn_pb;
use udb::proto::udb::core::authn::services::v1::authn_service_client::AuthnServiceClient;

use super::authz_cli::attach_correlation_id;
use super::broker_connect::{auth_target, connect};
use super::private_file;

/// Renew a token that ends within this time.
const RENEW_BEFORE_SECONDS: i64 = 60;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct SavedLogin {
    /// The control-plane address, as `UDB_AUTH_TARGET`.
    pub(super) target: String,
    #[serde(default)]
    pub(super) tls_ca: String,
    #[serde(default)]
    pub(super) tenant_id: String,
    #[serde(default)]
    pub(super) project_id: String,
    #[serde(default)]
    pub(super) user_id: String,
    pub(super) access_token: String,
    #[serde(default)]
    refresh_token: String,
    expires_at_unix: i64,
}

static ACTIVE: OnceLock<SavedLogin> = OnceLock::new();

/// The sign-in [`activate`] chose for this process.
pub(super) fn active() -> Option<&'static SavedLogin> {
    ACTIVE.get()
}

fn env_value(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn file() -> Result<PathBuf, String> {
    if let Some(path) = env_value("UDB_LOGIN_FILE") {
        return Ok(PathBuf::from(path));
    }
    let home = env_value("HOME")
        .or_else(|| env_value("USERPROFILE"))
        .ok_or("no home directory to keep the sign-in in: set UDB_LOGIN_FILE")?;
    Ok(Path::new(&home).join(".udb").join("login.json"))
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

fn read(path: &Path) -> Result<Option<SavedLogin>, String> {
    if !path.exists() {
        return Ok(None);
    }
    private_file::check(path).map_err(|err| format!("{}: {err}", path.display()))?;
    let text = std::fs::read_to_string(path)
        .map_err(|err| format!("cannot read {}: {err}", path.display()))?;
    serde_json::from_str(&text).map(Some).map_err(|_| {
        format!(
            "{} is not a sign-in this version can read: run `udb login` again",
            path.display()
        )
    })
}

fn write(path: &Path, login: &SavedLogin) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|err| format!("cannot create {}: {err}", parent.display()))?;
    }
    let text = serde_json::to_vec_pretty(login).map_err(|err| err.to_string())?;
    private_file::replace(path, &text)
}

/// Whether the environment leaves room for the saved sign-in.
fn applies(login: &SavedLogin) -> bool {
    if env_value("UDB_AUTH_TOKEN").is_some() || env_value("UDB_BEARER_TOKEN").is_some() {
        return false;
    }
    let configured = ["UDB_AUTH_TARGET", "UDB_GRPC_TARGET", "UDB_GRPC_ADDR"]
        .into_iter()
        .find_map(env_value);
    configured.is_none_or(|_| auth_target() == login.target)
}

/// The token a command sends: the environment's, else the one of the saved sign-in.
/// The sign-in is active only when the environment names none.
pub(super) fn bearer() -> Option<String> {
    active()
        .map(|login| login.access_token.clone())
        .or_else(|| env_value("UDB_AUTH_TOKEN"))
        .or_else(|| env_value("UDB_BEARER_TOKEN"))
}

/// The stable `UDB_*` reason of a refusal.
pub(super) fn reason(status: &tonic::Status) -> String {
    use prost::Message as _;
    status
        .metadata()
        .get_bin("udb-error-detail-bin")
        .and_then(|raw| raw.to_bytes().ok())
        .and_then(|raw| udb::proto::ErrorDetail::decode(raw.as_ref()).ok())
        .map(|detail| detail.reason)
        .unwrap_or_default()
}

/// The refusal of a sign-in with a temporary password.
pub(super) const PASSWORD_CHANGE_REQUIRED: &str = "UDB_PASSWORD_CHANGE_REQUIRED";

/// Use the saved sign-in for this process when it applies, renewed if it is about
/// to end.
pub(super) async fn activate() -> Result<(), String> {
    let path = file()?;
    let Some(login) = read(&path)?.filter(applies) else {
        return Ok(());
    };
    let login = if login.expires_at_unix - now() > RENEW_BEFORE_SECONDS {
        login
    } else {
        renew(&path).await?
    };
    let _ = ACTIVE.set(login);
    Ok(())
}

/// One renewal at a time: a refresh token works once, and using an old one again
/// ends the whole sign-in.
struct RenewLock(PathBuf);

impl RenewLock {
    async fn take(path: &Path) -> Result<Self, String> {
        let lock = path.with_extension("lock");
        for _ in 0..150 {
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&lock)
            {
                Ok(_) => return Ok(Self(lock)),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    let abandoned = std::fs::metadata(&lock)
                        .and_then(|meta| meta.modified())
                        .ok()
                        .and_then(|at| at.elapsed().ok())
                        .is_some_and(|age| age > Duration::from_secs(60));
                    if abandoned {
                        let _ = std::fs::remove_file(&lock);
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                // Windows answers "access denied" while the last holder removes it.
                Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(err) => return Err(format!("cannot create {}: {err}", lock.display())),
            }
        }
        Err(format!(
            "another udb command is renewing the sign-in and does not finish; if none is running, \
             delete {}",
            lock.display()
        ))
    }
}

impl Drop for RenewLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn renew(path: &Path) -> Result<SavedLogin, String> {
    let _lock = RenewLock::take(path).await?;
    // Another command may have renewed it while this one waited.
    let mut login = read(path)?.ok_or("the sign-in is gone: run `udb login`")?;
    if login.expires_at_unix - now() > RENEW_BEFORE_SECONDS {
        return Ok(login);
    }
    if login.refresh_token.is_empty() {
        return Err("the sign-in has ended: run `udb login`".to_string());
    }
    let mut request = Request::new(authn_pb::RefreshTokenRequest {
        refresh_token: login.refresh_token.clone(),
        ..Default::default()
    });
    attach_correlation_id(&mut request);
    let answer = AuthnServiceClient::new(connect_saved(&login).await?)
        .refresh_token(request)
        .await
        .map_err(|status| match status.code() {
            tonic::Code::Unauthenticated | tonic::Code::PermissionDenied => {
                "the sign-in has ended: run `udb login`".to_string()
            }
            _ => format!("the sign-in could not be renewed: {}", status.message()),
        })?
        .into_inner();
    login.access_token = answer.access_token;
    if !answer.refresh_token.is_empty() {
        login.refresh_token = answer.refresh_token;
    }
    login.expires_at_unix = now() + i64::from(answer.access_token_expires_in);
    write(path, &login)?;
    Ok(login)
}

async fn connect_saved(login: &SavedLogin) -> Result<tonic::transport::Channel, String> {
    super::broker_connect::connect_with_ca(&login.target, &login.tls_ca).await
}

/// `udb login` input, as typed.
#[derive(Debug, Default)]
pub(super) struct LoginOptions {
    pub(super) url: String,
    pub(super) tenant: String,
    pub(super) project: String,
    /// Sign in with a password instead of the browser.
    pub(super) username: String,
    pub(super) password_file: String,
    /// The broker is on a private network without TLS.
    pub(super) allow_plaintext: bool,
}

pub(super) fn run_login_command(args: &[String]) -> i32 {
    use super::vault_cli::{Words, run_to_exit};
    const VALUES: &[&str] = &[
        "--url",
        "--tenant",
        "--project",
        "--user",
        "--password-file",
    ];
    let words = match Words::parse(args, VALUES, &["--allow-plaintext"]) {
        Ok(words) if words.words.is_empty() => words,
        Ok(_) => {
            eprintln!("udb login takes no words; see `udb help login`");
            return 2;
        }
        Err(err) => {
            eprintln!("udb login: {err}; see `udb help login`");
            return 2;
        }
    };
    let value = |name: &str| words.get(name).to_string();
    run_to_exit(
        "udb login",
        login(LoginOptions {
            url: value("--url"),
            tenant: value("--tenant"),
            project: value("--project"),
            username: value("--user"),
            password_file: value("--password-file"),
            allow_plaintext: words.has("--allow-plaintext"),
        }),
    )
}

struct Tokens {
    user_id: String,
    access_token: String,
    refresh_token: String,
    expires_in: i32,
}

/// The unverified claims of our own access token. The broker verifies it on every
/// call; here it only says which tenant the sign-in belongs to.
pub(super) fn claim(token: &str, name: &str) -> String {
    claims(token)
        .and_then(|claims| claims.get(name)?.as_str().map(str::to_string))
        .unwrap_or_default()
}

/// A claim that is a list, or a text of words with spaces between them.
pub(super) fn claim_list(token: &str, name: &str) -> Vec<String> {
    match claims(token).as_ref().and_then(|claims| claims.get(name)) {
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect(),
        Some(serde_json::Value::String(words)) => {
            words.split_whitespace().map(str::to_string).collect()
        }
        _ => Vec::new(),
    }
}

fn claims(token: &str) -> Option<serde_json::Value> {
    use base64::Engine as _;
    token
        .split('.')
        .nth(1)
        .and_then(|part| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(part)
                .ok()
        })
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
}

pub(super) async fn login(options: LoginOptions) -> Result<String, String> {
    let target = match options.url.trim() {
        "" => auth_target(),
        url => super::authz_cli::client_target_addr(url),
    };
    super::broker_connect::refuse_open_password_path(&target, options.allow_plaintext)?;
    let tls_ca = env_value("UDB_TLS_CA_FILE")
        .map(|path| {
            std::path::absolute(&path)
                .map(|path| path.display().to_string())
                .unwrap_or(path)
        })
        .unwrap_or_default();
    let channel = connect(&target).await?;
    let mut client = AuthnServiceClient::new(channel);
    let tokens = if options.username.trim().is_empty() {
        with_browser(&mut client, &options).await?
    } else {
        with_password(&mut client, &options).await?
    };
    let tenant_id = claim(&tokens.access_token, "tenant_id");
    let project_id = match options.project.trim() {
        "" => claim(&tokens.access_token, "project_id"),
        project => project.to_string(),
    };
    let path = file()?;
    write(
        &path,
        &SavedLogin {
            target: target.clone(),
            tls_ca,
            tenant_id: tenant_id.clone(),
            project_id,
            user_id: tokens.user_id.clone(),
            access_token: tokens.access_token,
            refresh_token: tokens.refresh_token,
            expires_at_unix: now() + i64::from(tokens.expires_in),
        },
    )?;
    Ok(format!(
        "Signed in to {target} as {} (tenant {tenant_id}).\nThe sign-in is kept in {} and renews \
         itself. `udb logout` ends it.",
        tokens.user_id,
        path.display()
    ))
}

async fn with_browser(
    client: &mut AuthnServiceClient<tonic::transport::Channel>,
    options: &LoginOptions,
) -> Result<Tokens, String> {
    if options.tenant.trim().is_empty() {
        return Err("--tenant <id or code> says which tenant to sign in to".to_string());
    }
    let mut request = Request::new(authn_pb::StartDeviceAuthorizationRequest {
        tenant_hint: options.tenant.trim().to_string(),
        project_hint: options.project.trim().to_string(),
        client_name: "UDB command line".to_string(),
        device_name: env_value("COMPUTERNAME")
            .or_else(|| env_value("HOSTNAME"))
            .unwrap_or_else(|| "udb-cli".to_string()),
        user_agent: concat!("udb-cli/", env!("CARGO_PKG_VERSION")).to_string(),
        ..Default::default()
    });
    attach_correlation_id(&mut request);
    let started = client
        .start_device_authorization(request)
        .await
        .map_err(|status| {
            format!(
                "the broker did not start a browser sign-in: {}\nTo sign in with a password: \
                 udb login --user <name> --tenant <id or code>",
                status.message()
            )
        })?
        .into_inner();
    match started.verification_uri.trim() {
        "" => eprintln!(
            "In an app where you are signed in, approve this code:  {}",
            started.user_code
        ),
        page => eprintln!("Open {page} and enter this code:  {}", started.user_code),
    }
    eprintln!("Approve it only if you started this sign-in. Waiting ...");
    let ends = now() + i64::from(started.expires_in);
    let mut wait = started.interval_seconds.max(1) as u64;
    loop {
        tokio::time::sleep(Duration::from_secs(wait)).await;
        if now() > ends {
            return Err("the code ran out: run `udb login` again".to_string());
        }
        let mut request = Request::new(authn_pb::PollDeviceAuthorizationRequest {
            device_code: started.device_code.clone(),
            ..Default::default()
        });
        attach_correlation_id(&mut request);
        let answer = match client.poll_device_authorization(request).await {
            Ok(answer) => answer.into_inner(),
            Err(status) if status.code() == tonic::Code::Unavailable => continue,
            Err(status) => return Err(format!("sign-in failed: {}", status.message())),
        };
        wait = wait.max(answer.interval_seconds.max(0) as u64);
        match answer.status() {
            DevicePollStatus::Approved => {
                return Ok(Tokens {
                    user_id: answer.user_id,
                    access_token: answer.access_token,
                    refresh_token: answer.refresh_token,
                    expires_in: answer.access_token_expires_in,
                });
            }
            DevicePollStatus::AuthorizationPending | DevicePollStatus::SlowDown => {}
            DevicePollStatus::AccessDenied => return Err("the sign-in was denied".to_string()),
            _ => return Err("the code ran out: run `udb login` again".to_string()),
        }
    }
}

async fn with_password(
    client: &mut AuthnServiceClient<tonic::transport::Channel>,
    options: &LoginOptions,
) -> Result<Tokens, String> {
    let password = match options.password_file.trim() {
        "" => super::vault_cli::prompt_hidden("Password: ")?,
        path => super::auth::read_login_password(Path::new(path))?,
    };
    let mut login = authn_pb::LoginRequest {
        username: options.username.trim().to_string(),
        password,
        tenant_hint: options.tenant.trim().to_string(),
        project_hint: options.project.trim().to_string(),
        device_name: "udb-cli".to_string(),
        ..Default::default()
    };
    let (mut code_asked, mut password_changed) = (false, false);
    loop {
        let mut request = Request::new(login.clone());
        attach_correlation_id(&mut request);
        if let Ok(tenant) = options.tenant.trim().parse()
            && !options.tenant.trim().is_empty()
        {
            request.metadata_mut().insert("x-tenant-id", tenant);
        }
        let answer = match client.login(request).await {
            Ok(answer) => answer.into_inner(),
            Err(status) if reason(&status) == PASSWORD_CHANGE_REQUIRED && !password_changed => {
                password_changed = true;
                login.password = replace_temporary_password(client, &login).await?;
                // A code already used does not work twice.
                login.totp_code = String::new();
                login.mfa_otp_id = String::new();
                code_asked = false;
                continue;
            }
            Err(status) => return Err(format!("sign-in refused: {}", status.message())),
        };
        if !answer.access_token.is_empty() {
            return Ok(Tokens {
                user_id: answer.user_id,
                access_token: answer.access_token,
                refresh_token: answer.refresh_token,
                expires_in: answer.access_token_expires_in,
            });
        }
        if !answer.mfa_required || code_asked {
            return Err("the broker did not accept the sign-in".to_string());
        }
        code_asked = true;
        login.totp_code = super::vault_cli::prompt_hidden(&if answer.mfa_otp_id.is_empty() {
            "Code from your authenticator app: ".to_string()
        } else {
            format!("Code sent to {}: ", answer.mfa_otp_destination_masked)
        })?;
        login.mfa_otp_id = answer.mfa_otp_id;
    }
}

/// An administrator gave this password out; the account gets one only its owner knows.
async fn replace_temporary_password(
    client: &mut AuthnServiceClient<tonic::transport::Channel>,
    login: &authn_pb::LoginRequest,
) -> Result<String, String> {
    eprintln!("This password was given to you for the first sign-in only. Choose your own.");
    let new_password = super::vault_cli::prompt_hidden("New password: ")?;
    if super::vault_cli::prompt_hidden("New password again: ")? != new_password {
        return Err("the two new passwords differ; nothing was changed".to_string());
    }
    let mut request = Request::new(authn_pb::CompleteRequiredPasswordChangeRequest {
        username: login.username.clone(),
        current_password: login.password.clone(),
        new_password: new_password.clone(),
        ..Default::default()
    });
    attach_correlation_id(&mut request);
    if let Ok(tenant) = login.tenant_hint.parse()
        && !login.tenant_hint.is_empty()
    {
        request.metadata_mut().insert("x-tenant-id", tenant);
    }
    client
        .complete_required_password_change(request)
        .await
        .map_err(|status| format!("the password was not changed: {}", status.message()))?;
    Ok(new_password)
}

/// End the saved sign-in at the broker and delete it here. The file goes even when
/// the broker cannot be reached; the message then says so.
pub(super) async fn logout() -> Result<String, String> {
    let path = file()?;
    let Some(login) = read(&path)? else {
        return Ok("You are not signed in.".to_string());
    };
    let ended = async {
        let login = if login.expires_at_unix > now() {
            login
        } else {
            renew(&path).await?
        };
        let mut request = Request::new(authn_pb::LogoutRequest {
            session_id: claim(&login.access_token, "jti"),
            revoke_reason: "udb logout".to_string(),
            ..Default::default()
        });
        attach_correlation_id(&mut request);
        let bearer = format!("Bearer {}", login.access_token)
            .parse()
            .map_err(|_| "the saved token is damaged".to_string())?;
        request.metadata_mut().insert("authorization", bearer);
        AuthnServiceClient::new(connect_saved(&login).await?)
            .logout(request)
            .await
            .map_err(|status| status.message().to_string())
    }
    .await;
    std::fs::remove_file(&path)
        .map_err(|err| format!("cannot delete {}: {err}", path.display()))?;
    Ok(match ended {
        Ok(_) => "Signed out.".to_string(),
        Err(err) => format!(
            "The sign-in was deleted on this computer, but the broker did not end it: {err}"
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_saved_login_round_trips_through_a_private_file() {
        let dir = std::env::temp_dir().join(format!("udb-login-{}", uuid::Uuid::new_v4()));
        let path = dir.join("login.json");
        assert!(read(&path).expect("no file").is_none());
        let mut login = SavedLogin {
            target: "https://udb.example.com".to_string(),
            access_token: "a".to_string(),
            refresh_token: "r".to_string(),
            expires_at_unix: 7,
            ..SavedLogin::default()
        };
        write(&path, &login).expect("write");
        login.access_token = "b".to_string();
        write(&path, &login).expect("replace");
        let back = read(&path).expect("read").expect("saved");
        assert_eq!(
            (back.access_token.as_str(), back.refresh_token.as_str()),
            ("b", "r")
        );
        std::fs::write(&path, "{").expect("damage");
        assert!(read(&path).expect_err("damaged").contains("udb login"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_claim_is_read_from_the_token_and_missing_ones_are_empty() {
        use base64::Engine as _;
        let body =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(r#"{"tenant_id":"t-1"}"#);
        let token = format!("h.{body}.s");
        assert_eq!(claim(&token, "tenant_id"), "t-1");
        assert_eq!(claim(&token, "project_id"), "");
        assert_eq!(claim("garbage", "tenant_id"), "");
    }
}
