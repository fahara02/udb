//! `udb vault …`: secrets, encryption keys and expiring database logins.
//!
//! A secret value is never a command argument, because arguments stay in the shell
//! history and in the process list: it comes from a file, from standard input or
//! from a hidden prompt. It is printed only with `--show`.

use std::io::{IsTerminal, Read, Write};
use std::path::Path;

use serde_json::json;
use tonic::Request;
use tonic::transport::Channel;
use udb::proto::udb::core::vault::services::v1 as vault_pb;
use udb::proto::udb::core::vault::services::v1::vault_service_client::VaultServiceClient;

use super::authz_cli::with_metadata;
use super::broker_connect::{auth_target, connect};
use super::{private_file, saved_login};

pub(super) const USAGE: &str = "\
udb vault status
udb vault secret put <path> [--value-file <file>] [--expected-version <n>]
udb vault secret get <path> [--version <n>] (--show | --out <file>)
udb vault secret list [<prefix>]
udb vault secret versions <path>
udb vault secret delete <path>
udb vault secret undelete <path>
udb vault secret destroy <path> --confirm <path>
udb vault key create <name> [--algorithm aes256-gcm-siv|ed25519|hmac-sha256]
udb vault key list [<prefix>]
udb vault key show <name>
udb vault key rotate <name>
udb vault encrypt <key> [--in <file>] [--out <file>]
udb vault decrypt <key> [--in <file>] (--show | --out <file>)
udb vault db-login create <role> --out <file> [--ttl <seconds>]
udb vault db-login list [--role <role>] [--all]
udb vault db-login revoke <lease id> --reason <text>
udb vault ui [--listen 127.0.0.1:8250] [--public-url https://<host>] [--page-cert <pem> --page-key <pem>] [--idle-minutes <n>]
Every command takes --tenant <id> and --project <id>; `udb login` or UDB_TENANT_ID
and UDB_PROJECT_ID set them once.";

/// The words and flags of one command. A flag it does not know is refused, so a
/// typing error never runs something else.
pub(super) struct Words {
    pub(super) words: Vec<String>,
    flags: Vec<(String, String)>,
}

impl Words {
    pub(super) fn parse(
        args: &[String],
        values: &[&str],
        switches: &[&str],
    ) -> Result<Self, String> {
        let (mut words, mut flags) = (Vec::new(), Vec::new());
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            if !arg.starts_with("--") {
                words.push(arg.clone());
                continue;
            }
            let (name, inline) = match arg.split_once('=') {
                Some((name, value)) => (name, Some(value.to_string())),
                None => (arg.as_str(), None),
            };
            if switches.contains(&name) && inline.is_none() {
                flags.push((name.to_string(), String::new()));
            } else if values.contains(&name) {
                let value = inline
                    .or_else(|| args.next().filter(|next| !next.starts_with("--")).cloned())
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| format!("{name} needs a value"))?;
                flags.push((name.to_string(), value));
            } else {
                return Err(format!("{name} is not a flag of this command"));
            }
        }
        Ok(Self { words, flags })
    }

    pub(super) fn get(&self, name: &str) -> &str {
        self.flags
            .iter()
            .rev()
            .find(|(flag, _)| flag == name)
            .map_or("", |(_, value)| value.as_str())
    }

    pub(super) fn has(&self, name: &str) -> bool {
        self.flags.iter().any(|(flag, _)| flag == name)
    }

    pub(super) fn number(&self, name: &str) -> Result<Option<i32>, String> {
        match self.get(name) {
            "" => Ok(None),
            text => text
                .parse()
                .ok()
                .filter(|number| *number >= 0)
                .map(Some)
                .ok_or_else(|| format!("{name} needs a whole number, not '{text}'")),
        }
    }
}

/// Ask for a value without showing it.
pub(super) fn prompt_hidden(question: &str) -> Result<String, String> {
    if !std::io::stdin().is_terminal() {
        return Err(format!(
            "'{}' can only be answered in a terminal",
            question.trim().trim_end_matches(':')
        ));
    }
    let answer = rpassword::prompt_password(question).map_err(|err| err.to_string())?;
    if answer.is_empty() {
        return Err("nothing was typed".to_string());
    }
    Ok(answer)
}

/// The value to store: `--value-file`/`--in`, standard input, or a hidden prompt.
/// One newline at the very end is an editor's, not the value's.
fn read_value(file: &str, question: &str) -> Result<String, String> {
    let mut text = if !file.is_empty() && file != "-" {
        std::fs::read_to_string(file).map_err(|err| format!("cannot read {file} as text: {err}"))?
    } else if std::io::stdin().is_terminal() {
        return prompt_hidden(question);
    } else {
        let mut text = String::new();
        std::io::stdin()
            .read_to_string(&mut text)
            .map_err(|err| format!("cannot read standard input as text: {err}"))?;
        text
    };
    if text.ends_with('\n') {
        text.pop();
        if text.ends_with('\r') {
            text.pop();
        }
    }
    if text.is_empty() {
        return Err("the value is empty".to_string());
    }
    Ok(text)
}

/// Hand a value over: to a private file, or to standard output with `--show`.
fn hand_over(words: &Words, value: &str) -> Result<String, String> {
    match (words.get("--out"), words.has("--show")) {
        ("", true) => {
            let mut out = std::io::stdout();
            out.write_all(value.as_bytes())
                .and_then(|()| {
                    if out.is_terminal() {
                        out.write_all(b"\n")
                    } else {
                        Ok(())
                    }
                })
                .map_err(|err| err.to_string())?;
            Ok(String::new())
        }
        ("", false) => Err(
            "say where the value goes: --out <file> writes a file only you can read, --show \
             prints it"
                .to_string(),
        ),
        (_, true) => Err("use --out or --show, not both".to_string()),
        (file, false) => {
            private_file::publish(Path::new(file), value.as_bytes())
                .map_err(|err| format!("{file}: {err}"))?;
            Ok(format!("Written to {file}, readable by you only."))
        }
    }
}

/// A connected caller: the vault, and the tenant and project it asks for.
pub(super) struct Vault {
    pub(super) client: VaultServiceClient<Channel>,
    pub(super) tenant: String,
    pub(super) project: String,
}

pub(super) fn first_set(flag: &str, variable: &str, saved: Option<&str>) -> String {
    [
        flag.to_string(),
        std::env::var(variable).unwrap_or_default(),
        saved.unwrap_or_default().to_string(),
    ]
    .into_iter()
    .map(|value| value.trim().to_string())
    .find(|value| !value.is_empty())
    .unwrap_or_default()
}

impl Vault {
    pub(super) async fn open(tenant: &str, project: &str) -> Result<Self, String> {
        saved_login::activate().await?;
        let saved = saved_login::active();
        let tenant = first_set(
            tenant,
            "UDB_TENANT_ID",
            saved.map(|login| login.tenant_id.as_str()),
        );
        if tenant.is_empty() {
            return Err(
                "no tenant: run `udb login`, or give --tenant <id> (UDB_TENANT_ID)".to_string(),
            );
        }
        let project = first_set(
            project,
            "UDB_PROJECT_ID",
            saved.map(|login| login.project_id.as_str()),
        );
        let channel = connect(&auth_target()).await?;
        Ok(Self {
            client: VaultServiceClient::new(channel),
            tenant,
            project,
        })
    }

    pub(super) fn request<T>(&self, message: T) -> Request<T> {
        let mut request = with_metadata(message);
        for (header, value) in [
            ("x-tenant-id", &self.tenant),
            ("x-udb-project-id", &self.project),
        ] {
            if !value.is_empty()
                && let Ok(value) = value.parse()
            {
                request.metadata_mut().insert(header, value);
            }
        }
        request
    }

    pub(super) async fn put(
        &mut self,
        path: &str,
        value: String,
        expected: Option<i32>,
    ) -> Result<i32, String> {
        let expected_version = match expected {
            Some(version) => version,
            None => self
                .versions(path)
                .await?
                .first()
                .map_or(0, |latest| latest.version),
        };
        let request = self.request(vault_pb::PutSecretRequest {
            tenant_id: self.tenant.clone(),
            secret_path: path.to_string(),
            secret_value: value,
            expected_version,
            metadata_json: String::new(),
        });
        let answer = self.client.put_secret(request).await.map_err(refused)?;
        Ok(answer.into_inner().version)
    }

    pub(super) async fn value(
        &mut self,
        path: &str,
        version: i32,
    ) -> Result<String, tonic::Status> {
        let request = self.request(vault_pb::GetSecretRequest {
            tenant_id: self.tenant.clone(),
            secret_path: path.to_string(),
            version,
        });
        Ok(self
            .client
            .get_secret(request)
            .await?
            .into_inner()
            .secret_value)
    }

    pub(super) async fn secrets(
        &mut self,
        prefix: &str,
    ) -> Result<Vec<vault_pb::SecretSummary>, String> {
        let (mut all, mut page_token) = (Vec::new(), String::new());
        loop {
            let request = self.request(vault_pb::ListSecretsRequest {
                tenant_id: self.tenant.clone(),
                path_prefix: prefix.to_string(),
                page_size: 500,
                page_token,
                ..Default::default()
            });
            let page = self
                .client
                .list_secrets(request)
                .await
                .map_err(refused)?
                .into_inner();
            all.extend(page.secrets);
            page_token = page.next_page_token;
            if page_token.is_empty() {
                return Ok(all);
            }
        }
    }

    async fn versions(&mut self, path: &str) -> Result<Vec<vault_pb::SecretVersionInfo>, String> {
        let mut all = Vec::new();
        let mut page_token = String::new();
        loop {
            let request = self.request(vault_pb::ListSecretVersionsRequest {
                tenant_id: self.tenant.clone(),
                secret_path: path.to_string(),
                page_size: 500,
                page_token,
            });
            let page = self
                .client
                .list_secret_versions(request)
                .await
                .map_err(refused)?
                .into_inner();
            all.extend(page.versions);
            page_token = page.next_page_token;
            if page_token.is_empty() {
                return Ok(all);
            }
        }
    }
}

/// The broker's own words, and the next step where one is known.
pub(super) fn refused(status: tonic::Status) -> String {
    let next = match status.code() {
        tonic::Code::Unauthenticated => {
            "\nSign in with `udb login`, or set UDB_AUTH_TOKEN for a service."
        }
        tonic::Code::Unimplemented => "\nThis broker is older than this udb: upgrade the broker.",
        _ => "",
    };
    format!("{}{next}", status.message())
}

fn when(at: Option<prost_types::Timestamp>) -> String {
    at.and_then(|at| chrono::DateTime::from_timestamp(at.seconds, 0))
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_default()
}

/// Rows in even columns; `empty` when there are none.
pub(super) fn table(header: &[&str], rows: &[Vec<String>], empty: &str) -> String {
    if rows.is_empty() {
        return empty.to_string();
    }
    let header: Vec<String> = header.iter().map(|name| name.to_string()).collect();
    let lines: Vec<&Vec<String>> = std::iter::once(&header).chain(rows).collect();
    let widths: Vec<usize> = (0..header.len())
        .map(|column| {
            lines
                .iter()
                .filter_map(|line| line.get(column))
                .map(|cell| cell.chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    lines
        .iter()
        .map(|line| {
            line.iter()
                .zip(&widths)
                .map(|(cell, width)| format!("{cell:<width$}"))
                .collect::<Vec<_>>()
                .join("  ")
                .trim_end()
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Run an async command and print its result: 0 when it worked, 1 when not.
pub(super) fn run_to_exit(
    name: &str,
    command: impl std::future::Future<Output = Result<String, String>>,
) -> i32 {
    let result = tokio::runtime::Runtime::new()
        .map_err(|err| format!("cannot start: {err}"))
        .and_then(|runtime| runtime.block_on(command));
    match result {
        Ok(text) => {
            if !text.is_empty() {
                println!("{text}");
            }
            0
        }
        Err(err) => {
            eprintln!("{name}: {err}");
            1
        }
    }
}

pub(crate) fn run_vault_command(args: &[String]) -> i32 {
    let words = match Words::parse(
        args,
        &[
            "--tenant",
            "--project",
            "--value-file",
            "--expected-version",
            "--version",
            "--out",
            "--in",
            "--confirm",
            "--algorithm",
            "--ttl",
            "--role",
            "--reason",
            "--listen",
            "--public-url",
            "--idle-minutes",
            // The certificate of the page; the --tls-* flags are about the broker.
            "--page-cert",
            "--page-key",
        ],
        &["--show", "--all", "--allow-plaintext"],
    ) {
        Ok(words) => words,
        Err(err) => {
            eprintln!("udb vault: {err}\n\n{USAGE}");
            return 2;
        }
    };
    let parts: Vec<&str> = words.words.iter().map(String::as_str).collect();
    if !is_command(&parts) {
        eprintln!("{USAGE}");
        return 2;
    }
    run_to_exit("udb vault", run(&parts, &words))
}

fn is_command(parts: &[&str]) -> bool {
    matches!(
        parts,
        ["status"]
            | ["ui"]
            | ["secret", "list"]
            | ["secret", "list", _]
            | [
                "secret",
                "put" | "get" | "versions" | "delete" | "undelete" | "destroy",
                _
            ]
            | ["key", "list"]
            | ["key", "create" | "list" | "show" | "rotate", _]
            | ["encrypt" | "decrypt", _]
            | ["db-login", "list"]
            | ["db-login", "create" | "revoke", _]
    )
}

async fn run(parts: &[&str], words: &Words) -> Result<String, String> {
    // What can be refused without the broker is refused before a value is asked for.
    match parts {
        ["secret", "get", _] | ["decrypt", _]
            if words.get("--out").is_empty() == !words.has("--show") =>
        {
            return hand_over(words, "");
        }
        ["secret", "destroy", path] if words.get("--confirm") != *path => {
            return Err(format!(
                "destroy deletes every version of '{path}' for good, and no backup of the vault \
                 can open it again. To do it, add --confirm {path}"
            ));
        }
        ["db-login", "create", _] if words.get("--out").is_empty() => {
            return Err("--out <file> says where the login is written".to_string());
        }
        ["db-login", "revoke", _] if words.get("--reason").is_empty() => {
            return Err("--reason <text> is kept in the audit log".to_string());
        }
        _ => {}
    }
    if parts == ["ui"] {
        return super::vault_ui::serve(words).await;
    }
    let mut vault = Vault::open(words.get("--tenant"), words.get("--project")).await?;
    let tenant_id = vault.tenant.clone();
    let project_id = vault.project.clone();
    match parts {
        ["status"] => {
            let request = vault.request(vault_pb::SealStatusRequest { tenant_id });
            let status = vault
                .client
                .seal_status(request)
                .await
                .map_err(refused)?
                .into_inner();
            let state = match (status.sealed, status.kek_configured) {
                (true, _) => "The vault is closed: the broker has no master key.\nSet \
                              UDB_ENCRYPTION_KEY (32 bytes, base64) on the broker and start it \
                              again. Keep a copy of the key: without it nothing in the vault can \
                              be read."
                    .to_string(),
                (false, true) => "The vault is open, and its master key is set.".to_string(),
                (false, false) => "The vault is open WITHOUT a master key. That is for \
                                   development only: set UDB_ENCRYPTION_KEY on the broker."
                    .to_string(),
            };
            if status.without_name_rules.is_empty() {
                return Ok(state);
            }
            let kinds: Vec<&str> = status
                .without_name_rules
                .iter()
                .map(|kind| match kind.as_str() {
                    "secret" => "secrets",
                    "key" => "encryption keys",
                    "db_login" => "database logins",
                    other => other,
                })
                .collect();
            Ok(format!(
                "{state}\nNo policy rule says who may use which {}: whoever may make the call may \
                 use all of them. Add rules to the policy file, for example action \
                 vault.secret.read with resource env/<project>/<stage>/<group>/*.",
                kinds.join(", ")
            ))
        }
        ["secret", "put", path] => {
            let expected = words.number("--expected-version")?;
            let value = read_value(words.get("--value-file"), &format!("Value of {path}: "))?;
            let version = vault.put(path, value, expected).await?;
            Ok(format!("Stored {path}, version {version}."))
        }
        ["secret", "get", path] => {
            let version = words.number("--version")?.unwrap_or(0);
            let value = vault.value(path, version).await.map_err(refused)?;
            hand_over(words, &value)
        }
        ["secret", "list", rest @ ..] => {
            let rows: Vec<_> = vault
                .secrets(rest.first().copied().unwrap_or(""))
                .await?
                .into_iter()
                .map(|s| vec![s.secret_path, s.latest_version.to_string(), s.state])
                .collect();
            Ok(table(
                &["PATH", "VERSION", "STATE"],
                &rows,
                "No secret you may list.",
            ))
        }
        ["secret", "versions", path] => {
            let rows: Vec<_> = vault
                .versions(path)
                .await?
                .into_iter()
                .map(|v| vec![v.version.to_string(), v.state, when(v.created_at)])
                .collect();
            Ok(table(
                &["VERSION", "STATE", "STORED"],
                &rows,
                "There is no such secret.",
            ))
        }
        ["secret", "delete", path] => {
            let request = vault.request(vault_pb::DeleteSecretRequest {
                tenant_id,
                secret_path: path.to_string(),
            });
            vault.client.delete_secret(request).await.map_err(refused)?;
            Ok(format!(
                "Deleted {path}. `udb vault secret undelete {path}` brings it back."
            ))
        }
        ["secret", "undelete", path] => {
            let request = vault.request(vault_pb::UndeleteSecretRequest {
                tenant_id,
                secret_path: path.to_string(),
            });
            let answer = vault
                .client
                .undelete_secret(request)
                .await
                .map_err(refused)?;
            Ok(format!(
                "{path} is back, version {}.",
                answer.into_inner().version
            ))
        }
        ["secret", "destroy", path] => {
            let request = vault.request(vault_pb::DestroySecretRequest {
                tenant_id,
                secret_path: path.to_string(),
                confirmation_token: path.to_string(),
            });
            let answer = vault
                .client
                .destroy_secret(request)
                .await
                .map_err(refused)?;
            Ok(format!(
                "Destroyed {} version(s) of {path} for good.",
                answer.into_inner().destroyed_versions
            ))
        }
        ["key", "create", name] => {
            let request = vault.request(vault_pb::CreateTransitKeyRequest {
                tenant_id,
                key_name: name.to_string(),
                algorithm: words.get("--algorithm").to_string(),
            });
            let answer = vault
                .client
                .create_transit_key(request)
                .await
                .map_err(refused)?;
            Ok(format!(
                "Created key {name}, version {}.",
                answer.into_inner().version
            ))
        }
        ["key", "list", rest @ ..] => {
            let (mut rows, mut page_token) = (Vec::new(), String::new());
            loop {
                let request = vault.request(vault_pb::ListTransitKeysRequest {
                    tenant_id: tenant_id.clone(),
                    name_prefix: rest.first().copied().unwrap_or("").to_string(),
                    page_size: 500,
                    page_token,
                });
                let page = vault
                    .client
                    .list_transit_keys(request)
                    .await
                    .map_err(refused)?
                    .into_inner();
                rows.extend(page.keys.into_iter().map(|key| {
                    vec![
                        key.key_name,
                        key.algorithm,
                        key.active_version.to_string(),
                        key.version_count.to_string(),
                    ]
                }));
                page_token = page.next_page_token;
                if page_token.is_empty() {
                    break;
                }
            }
            Ok(table(
                &["NAME", "ALGORITHM", "ACTIVE", "VERSIONS"],
                &rows,
                "No key you may list.",
            ))
        }
        ["key", "show", name] => {
            let request = vault.request(vault_pb::GetTransitKeyRequest {
                tenant_id,
                key_name: name.to_string(),
            });
            let key = vault
                .client
                .get_transit_key(request)
                .await
                .map_err(refused)?
                .into_inner();
            if !key.exists {
                return Err(format!("there is no key '{name}'"));
            }
            let rows: Vec<_> = key
                .versions
                .into_iter()
                .map(|v| vec![v.version.to_string(), v.state, when(v.created_at)])
                .collect();
            Ok(format!(
                "{name} ({})\n{}",
                key.algorithm,
                table(&["VERSION", "STATE", "CREATED"], &rows, "")
            ))
        }
        ["key", "rotate", name] => {
            let request = vault.request(vault_pb::RotateTransitKeyRequest {
                tenant_id,
                key_name: name.to_string(),
            });
            let answer = vault
                .client
                .rotate_transit_key(request)
                .await
                .map_err(refused)?;
            Ok(format!(
                "{name} now encrypts with version {}. Older versions still decrypt.",
                answer.into_inner().version
            ))
        }
        ["encrypt", key] => {
            let request_value = read_value(words.get("--in"), "Text to encrypt: ")?;
            let request = vault.request(vault_pb::EncryptRequest {
                tenant_id,
                key_name: key.to_string(),
                plaintext: request_value,
            });
            let sealed = vault
                .client
                .encrypt(request)
                .await
                .map_err(refused)?
                .into_inner()
                .ciphertext;
            // The result is not a secret.
            match words.get("--out") {
                "" => Ok(sealed),
                _ => hand_over(words, &sealed),
            }
        }
        ["decrypt", key] => {
            let ciphertext = read_value(words.get("--in"), "Text to decrypt: ")?;
            let request = vault.request(vault_pb::DecryptRequest {
                tenant_id,
                key_name: key.to_string(),
                ciphertext,
            });
            let opened = vault.client.decrypt(request).await.map_err(refused)?;
            hand_over(words, &opened.into_inner().plaintext)
        }
        ["db-login", "create", role] => {
            let out = words.get("--out");
            if Path::new(out).exists() {
                return Err(format!("{out} exists already"));
            }
            let request = vault.request(vault_pb::GenerateDatabaseCredentialsRequest {
                tenant_id: tenant_id.clone(),
                project_id: project_id.clone(),
                role_name: role.to_string(),
                ttl_seconds: words.number("--ttl")?.unwrap_or(0),
                idempotency_key: uuid::Uuid::new_v4().to_string(),
            });
            let login = vault
                .client
                .generate_database_credentials(request)
                .await
                .map_err(refused)?
                .into_inner();
            let text = json!({
                "username": login.username,
                "password": login.password,
                "lease_id": login.lease_id,
                "ends_in_seconds": login.lease_ttl_seconds,
            })
            .to_string();
            let written = hand_over(words, &text);
            if written.is_err() {
                // Nobody holds the password, so the login must not live on.
                let request = vault.request(vault_pb::RevokeDatabaseCredentialsRequest {
                    tenant_id,
                    project_id,
                    lease_id: login.lease_id,
                    reason: "the login could not be written".to_string(),
                });
                let _ = vault.client.revoke_database_credentials(request).await;
            }
            Ok(format!(
                "{}\nThe login {} ends in {} seconds.",
                written?, login.username, login.lease_ttl_seconds
            ))
        }
        ["db-login", "list"] => {
            let (mut rows, mut page_token) = (Vec::new(), String::new());
            loop {
                let request = vault.request(vault_pb::ListDatabaseCredentialsRequest {
                    tenant_id: tenant_id.clone(),
                    project_id: project_id.clone(),
                    role_name: words.get("--role").to_string(),
                    include_revoked: words.has("--all"),
                    page_size: 500,
                    page_token,
                });
                let page = vault
                    .client
                    .list_database_credentials(request)
                    .await
                    .map_err(refused)?
                    .into_inner();
                rows.extend(page.credentials.into_iter().map(|login| {
                    vec![
                        login.lease_id,
                        login.role_name,
                        login.username,
                        login.state,
                        when(login.expires_at),
                    ]
                }));
                page_token = page.next_page_token;
                if page_token.is_empty() {
                    break;
                }
            }
            Ok(table(
                &["LEASE", "ROLE", "USER", "STATE", "ENDS"],
                &rows,
                "No database login you may list.",
            ))
        }
        ["db-login", "revoke", lease] => {
            let request = vault.request(vault_pb::RevokeDatabaseCredentialsRequest {
                tenant_id,
                project_id,
                lease_id: lease.to_string(),
                reason: words.get("--reason").to_string(),
            });
            vault
                .client
                .revoke_database_credentials(request)
                .await
                .map_err(refused)?;
            Ok(format!("The login of lease {lease} no longer works."))
        }
        _ => Err(USAGE.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn an_unknown_flag_or_a_missing_value_is_refused() {
        let parse = |line: &str| Words::parse(&args(line), &["--out"], &["--show"]);
        let words = parse("secret get a/b --out=x --show").expect("parse");
        assert_eq!(words.words, ["secret", "get", "a/b"]);
        assert_eq!((words.get("--out"), words.has("--show")), ("x", true));
        for line in [
            "get --value secret",
            "get --out",
            "get --out --show",
            "get --show=1",
        ] {
            assert!(parse(line).is_err(), "{line}");
        }
    }

    #[test]
    fn only_whole_commands_are_commands() {
        for line in [
            "status",
            "secret list",
            "secret list env/",
            "key show k",
            "db-login list",
        ] {
            let words = args(line);
            assert!(
                is_command(&words.iter().map(String::as_str).collect::<Vec<_>>()),
                "{line}"
            );
        }
        for line in [
            "",
            "secret",
            "secret get",
            "secret put a VALUE",
            "key",
            "db-login revoke",
        ] {
            let words = args(line);
            assert!(
                !is_command(&words.iter().map(String::as_str).collect::<Vec<_>>()),
                "{line}"
            );
        }
    }

    #[tokio::test]
    async fn a_value_needs_a_destination_and_destroy_the_name_again() {
        for (line, wants) in [
            ("secret get a", "--out"),
            ("secret get a --show --out f", "not both"),
            ("secret destroy a", "--confirm a"),
            ("secret destroy a --confirm b", "--confirm a"),
            ("db-login create r", "--out"),
            ("db-login revoke l", "--reason"),
        ] {
            let words =
                Words::parse(&args(line), &["--out", "--confirm"], &["--show"]).expect(line);
            let parts: Vec<&str> = words.words.iter().map(String::as_str).collect();
            let err = run(&parts, &words).await.expect_err(line);
            assert!(err.contains(wants), "{line}: {err}");
        }
    }

    #[test]
    fn a_table_lines_up_its_columns() {
        let rows = vec![
            vec!["a".into(), "1".into()],
            vec!["long".into(), "22".into()],
        ];
        assert_eq!(
            table(&["N", "V"], &rows, "none"),
            "N     V\na     1\nlong  22"
        );
        assert_eq!(table(&["N"], &[], "none"), "none");
    }
}
