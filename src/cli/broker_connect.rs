//! The one way a CLI command connects to a broker: which address, over
//! plaintext or TLS, and with which client certificate.

use std::env;
use std::error::Error as _;
use std::fs;
use std::time::Duration;

use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use super::DEFAULT_GRPC_TARGET_ADDR;
use super::authz_cli::client_target_addr;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

const CA_FILE: &str = "UDB_TLS_CA_FILE";
const CERT_FILE: &str = "UDB_TLS_CERT_FILE";
const KEY_FILE: &str = "UDB_TLS_KEY_FILE";
const SERVER_NAME: &str = "UDB_TLS_SERVER_NAME";

/// The flags every command takes, and the variable each one sets. The same
/// variables configure the SDKs.
const TLS_FLAGS: [(&str, &str); 4] = [
    ("--tls-ca", CA_FILE),
    ("--tls-cert", CERT_FILE),
    ("--tls-key", KEY_FILE),
    ("--tls-server-name", SERVER_NAME),
];

/// Take the TLS flags out of `args`, returning the variables they set. Every
/// command accepts them, before or after its own arguments.
pub(crate) fn take_tls_flags(
    args: &mut Vec<String>,
) -> Result<Vec<(&'static str, String)>, String> {
    let mut taken = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let (name, inline) = match args[index].split_once('=') {
            Some((name, value)) => (name.to_string(), Some(value.to_string())),
            None => (args[index].clone(), None),
        };
        let Some((flag, variable)) = TLS_FLAGS.iter().find(|(flag, _)| *flag == name) else {
            index += 1;
            continue;
        };
        args.remove(index);
        let value = match inline {
            Some(value) => value,
            None if index < args.len() && !args[index].starts_with("--") => args.remove(index),
            None => String::new(),
        };
        if value.trim().is_empty() {
            return Err(format!("{flag} needs a value"));
        }
        taken.push((*variable, value));
    }
    Ok(taken)
}

/// How to reach a broker over TLS, from the variables above.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct TlsFiles {
    ca: Option<String>,
    cert: Option<String>,
    key: Option<String>,
    server_name: Option<String>,
    /// `UDB_TLS=true`: TLS without naming a file.
    requested: bool,
}

impl TlsFiles {
    fn from_env() -> Self {
        let get = |name: &str| {
            env::var(name)
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        Self {
            ca: get(CA_FILE).or_else(|| {
                super::saved_login::active()
                    .map(|login| login.tls_ca.clone())
                    .filter(|ca| !ca.is_empty())
            }),
            cert: get(CERT_FILE),
            key: get(KEY_FILE),
            server_name: get(SERVER_NAME),
            requested: get("UDB_TLS")
                .is_some_and(|value| value == "1" || value.eq_ignore_ascii_case("true")),
        }
    }

    fn wants_tls(&self) -> bool {
        self.requested || self.ca.is_some() || self.cert.is_some() || self.key.is_some()
    }

    /// `target` as a URL. A bare address is TLS when TLS is configured; an
    /// explicit `http://` never silently drops the certificates.
    fn url(&self, target: &str) -> Result<String, String> {
        let target = target.trim();
        if target.starts_with("https://") {
            return Ok(target.to_string());
        }
        if target.starts_with("http://") {
            if self.wants_tls() {
                return Err(format!(
                    "{target} is a plaintext address, but TLS is configured (--tls-ca, \
                     --tls-cert, --tls-key or UDB_TLS*): use https:// or drop the TLS settings"
                ));
            }
            return Ok(target.to_string());
        }
        let scheme = if self.wants_tls() { "https" } else { "http" };
        Ok(format!("{scheme}://{target}"))
    }

    fn client_config(&self) -> Result<ClientTlsConfig, String> {
        // Without a CA of its own the broker's certificate must be a public one.
        let mut config = match self.ca.as_deref() {
            Some(ca) => ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(read_pem("--tls-ca", CA_FILE, ca)?)),
            None => ClientTlsConfig::new().with_webpki_roots(),
        };
        match (self.cert.as_deref(), self.key.as_deref()) {
            (Some(cert), Some(key)) => {
                config = config.identity(Identity::from_pem(
                    read_pem("--tls-cert", CERT_FILE, cert)?,
                    read_pem("--tls-key", KEY_FILE, key)?,
                ));
            }
            (None, None) => {}
            _ => {
                return Err(
                    "a client certificate needs both --tls-cert (UDB_TLS_CERT_FILE) and \
                     --tls-key (UDB_TLS_KEY_FILE)"
                        .to_string(),
                );
            }
        }
        if let Some(name) = &self.server_name {
            config = config.domain_name(name);
        }
        Ok(config)
    }
}

fn read_pem(flag: &str, variable: &str, path: &str) -> Result<Vec<u8>, String> {
    let pem =
        fs::read(path).map_err(|err| format!("{flag} ({variable}): cannot read {path}: {err}"))?;
    if !pem.windows(11).any(|window| window == b"-----BEGIN ") {
        return Err(format!("{flag} ({variable}): {path} holds no PEM"));
    }
    Ok(pem)
}

/// The control-plane address: the one of the saved sign-in in use, `UDB_AUTH_TARGET`,
/// else the data-plane one.
pub(super) fn auth_target() -> String {
    if let Some(login) = super::saved_login::active() {
        return login.target.clone();
    }
    env::var("UDB_AUTH_TARGET")
        .map(|addr| client_target_addr(&addr))
        .unwrap_or_else(|_| data_target())
}

/// The data-plane address: `UDB_GRPC_TARGET`, else `UDB_GRPC_ADDR` with a bind
/// host rewritten to the loopback, else the default.
pub(super) fn data_target() -> String {
    env::var("UDB_GRPC_TARGET")
        .or_else(|_| env::var("UDB_GRPC_ADDR"))
        .map(|addr| client_target_addr(&addr))
        .unwrap_or_else(|_| DEFAULT_GRPC_TARGET_ADDR.to_string())
}

/// An endpoint for `target` (`host:port` or a URL), TLS applied.
fn endpoint(target: &str) -> Result<Endpoint, String> {
    endpoint_with(target, &TlsFiles::from_env())
}

fn endpoint_with(target: &str, tls: &TlsFiles) -> Result<Endpoint, String> {
    let url = tls.url(target)?;
    let secure = url.starts_with("https://");
    let endpoint = Endpoint::from_shared(url)
        .map_err(|_| format!("'{target}' is not a valid broker address"))?
        .connect_timeout(CONNECT_TIMEOUT);
    if !secure {
        return Ok(endpoint);
    }
    endpoint
        .tls_config(tls.client_config()?)
        .map_err(|err| format!("the TLS files are not usable: {}", describe(&err)))
}

/// Connect to `target`, naming it and the underlying cause on failure.
pub(super) async fn connect(target: &str) -> Result<Channel, String> {
    connect_endpoint(endpoint(target)?).await
}

/// Refuse to send a password over a network that can read it. Loopback stays on this
/// computer; `allowed` is the person's word that the network in between is private.
pub(super) fn refuse_open_password_path(target: &str, allowed: bool) -> Result<(), String> {
    check_password_path(&TlsFiles::from_env().url(target)?, allowed)
}

fn check_password_path(url: &str, allowed: bool) -> Result<(), String> {
    let uri: tonic::transport::Uri = url
        .parse()
        .map_err(|_| format!("'{url}' is not an address"))?;
    let host = uri.host().unwrap_or("").trim_matches(['[', ']']);
    let local = host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if allowed || local || uri.scheme_str() == Some("https") {
        return Ok(());
    }
    Err(format!(
        "{url} has no TLS, so anyone on the way could read the password and the sign-in. Use \
         https://, or add --allow-plaintext when the network in between is private"
    ))
}

/// [`connect`] for a saved sign-in: its CA is used unless the environment names one.
pub(super) async fn connect_with_ca(target: &str, ca: &str) -> Result<Channel, String> {
    let mut tls = TlsFiles::from_env();
    if tls.ca.is_none() && !ca.trim().is_empty() {
        tls.ca = Some(ca.to_string());
    }
    connect_endpoint(endpoint_with(target, &tls)?).await
}

/// [`connect`] with a deadline on every call made over the channel.
pub(super) async fn connect_with_timeout(
    target: &str,
    timeout: Duration,
) -> Result<Channel, String> {
    connect_endpoint(endpoint(target)?.timeout(timeout)).await
}

async fn connect_endpoint(endpoint: Endpoint) -> Result<Channel, String> {
    endpoint.connect().await.map_err(|err| {
        let cause = describe(&err);
        let hint = if cause.contains("UnknownIssuer") {
            "\nIts certificate is signed by a private CA: pass --tls-ca <ca.pem> or set \
                 UDB_TLS_CA_FILE"
        } else {
            ""
        };
        format!("cannot connect to {}: {cause}{hint}", endpoint.uri())
    })
}

/// tonic's own text is only "transport error"; the cause is in its sources.
fn describe(err: &tonic::transport::Error) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.ends_with(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_string()).collect()
    }

    #[test]
    fn a_password_only_travels_encrypted_or_on_this_computer() {
        for fine in [
            "https://udb.example.com",
            "http://127.0.0.1:50061",
            "http://localhost:1",
            "http://[::1]:1",
        ] {
            assert!(check_password_path(fine, false).is_ok(), "{fine}");
        }
        for open in [
            "http://udb.example.com",
            "http://10.0.0.7:50061",
            "http://localhost.example.com",
        ] {
            assert!(check_password_path(open, false).is_err(), "{open}");
            assert!(check_password_path(open, true).is_ok(), "{open}");
        }
    }

    #[test]
    fn tls_flags_are_taken_from_anywhere_in_the_command() {
        let mut given = args(&[
            "--tls-ca",
            "ca.pem",
            "auth",
            "grant",
            "list",
            "--tenant",
            "t",
            "--tls-cert=c.pem",
            "--tls-key",
            "k.pem",
        ]);
        let taken = take_tls_flags(&mut given).expect("flags");
        assert_eq!(given, args(&["auth", "grant", "list", "--tenant", "t"]));
        assert_eq!(
            taken,
            vec![
                (CA_FILE, "ca.pem".to_string()),
                (CERT_FILE, "c.pem".to_string()),
                (KEY_FILE, "k.pem".to_string()),
            ]
        );
    }

    #[test]
    fn a_tls_flag_without_a_value_is_refused() {
        for given in [
            &["auth", "--tls-ca"][..],
            &["auth", "--tls-ca", "--tenant", "t"],
            &["auth", "--tls-ca="],
        ] {
            let err = take_tls_flags(&mut args(given)).expect_err("no value");
            assert!(err.contains("--tls-ca needs a value"), "{err}");
        }
    }

    #[test]
    fn the_scheme_follows_the_tls_settings_and_never_drops_them() {
        let plain = TlsFiles::default();
        assert_eq!(plain.url("h:1").as_deref(), Ok("http://h:1"));
        assert_eq!(plain.url("https://h:1").as_deref(), Ok("https://h:1"));
        let tls = TlsFiles {
            ca: Some("ca.pem".to_string()),
            ..TlsFiles::default()
        };
        assert_eq!(tls.url("h:1").as_deref(), Ok("https://h:1"));
        assert!(tls.url("http://h:1").is_err());
    }

    #[test]
    fn unusable_tls_settings_name_the_flag() {
        crate::cli::install_default_crypto_provider();
        // Without a CA of its own the public ones are used.
        assert!(endpoint_with("https://h:1", &TlsFiles::default()).is_ok());
        let err = endpoint_with(
            "h:1",
            &TlsFiles {
                ca: Some("/does/not/exist.pem".to_string()),
                ..TlsFiles::default()
            },
        )
        .expect_err("missing file");
        assert!(err.contains("UDB_TLS_CA_FILE"), "{err}");

        let ca = env::temp_dir().join(format!("udb-cli-ca-{}.pem", uuid::Uuid::new_v4()));
        fs::write(&ca, "-----BEGIN CERTIFICATE-----\n").expect("write");
        let err = endpoint_with(
            "h:1",
            &TlsFiles {
                ca: Some(ca.display().to_string()),
                cert: Some(ca.display().to_string()),
                ..TlsFiles::default()
            },
        )
        .expect_err("certificate without a key");
        let _ = fs::remove_file(&ca);
        assert!(err.contains("--tls-key"), "{err}");
    }
}
