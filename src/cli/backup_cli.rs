//! `udb backup …`: back up one tenant's rows to object storage and restore them,
//! through the broker's backup service, with the saved sign-in or a token.
//!
//! This is not a database backup: see `docs/backup.md`.

use serde_json::json;
use tonic::Request;
use tonic::transport::Channel;
use udb::proto::udb::core::backup::services::v1 as backup_pb;
use udb::proto::udb::core::backup::services::v1::backup_service_client::BackupServiceClient;

use super::authz_cli::with_metadata;
use super::broker_connect::{auth_target, connect};
use super::saved_login;
use super::vault_cli::{Words, first_set, refused, run_to_exit};

pub(super) const USAGE: &str = "\
udb backup start [--policy <name>]
udb backup list [--kind BACKUP|RESTORE]
udb backup show <backup id>
udb backup restore <backup id> --target-tenant <id> --confirm <target tenant id>
                   [--source-tenant <id>] [--allow-cross-tenant]
Every command takes --tenant <id> and --project <id>; `udb login` or UDB_TENANT_ID
and UDB_PROJECT_ID set them once.";

struct Backups {
    client: BackupServiceClient<Channel>,
    tenant: String,
    project: String,
}

impl Backups {
    async fn open(tenant: &str, project: &str) -> Result<Self, String> {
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
            client: BackupServiceClient::new(channel),
            tenant,
            project,
        })
    }

    fn request<T>(&self, message: T) -> Request<T> {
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

    async fn start(&mut self, policy: &str) -> Result<String, String> {
        let request = self.request(backup_pb::StartTenantBackupRequest {
            tenant_id: self.tenant.clone(),
            policy_name: policy.to_string(),
            ..Default::default()
        });
        let done = self
            .client
            .start_tenant_backup(request)
            .await
            .map_err(refused)?
            .into_inner();
        if let Some(error) = done.error {
            return Err(error.message);
        }
        let mut out = format!(
            "Backup {}: {} row(s) in {} table(s).",
            done.backup_id, done.total_rows, done.table_count
        );
        for table in done.excluded {
            out.push_str(&format!(
                "\nNot in the backup: {}.{} ({})",
                table.schema, table.table, table.reason
            ));
        }
        Ok(out)
    }

    async fn list(&mut self, kind: &str) -> Result<String, String> {
        let (mut lines, mut page_token) = (Vec::new(), String::new());
        loop {
            let request = self.request(backup_pb::ListBackupsRequest {
                tenant_id: self.tenant.clone(),
                page_size: 100,
                page_token,
                kind: kind.to_string(),
            });
            let page = self
                .client
                .list_backups(request)
                .await
                .map_err(refused)?
                .into_inner();
            if let Some(error) = page.error {
                return Err(error.message);
            }
            for run in page.backups {
                lines.push(format!(
                    "{}\t{}\t{}\t{} row(s)",
                    run.backup_id, run.kind, run.status, run.total_rows
                ));
            }
            page_token = page.next_page_token;
            if page_token.is_empty() {
                break;
            }
        }
        if lines.is_empty() {
            return Ok("No backups.".to_string());
        }
        Ok(lines.join("\n"))
    }

    async fn show(&mut self, backup_id: &str) -> Result<String, String> {
        let request = self.request(backup_pb::GetBackupRequest {
            tenant_id: self.tenant.clone(),
            backup_id: backup_id.to_string(),
        });
        let found = self
            .client
            .get_backup(request)
            .await
            .map_err(refused)?
            .into_inner();
        if let Some(error) = found.error {
            return Err(error.message);
        }
        let run = found
            .backup
            .ok_or_else(|| format!("no backup {backup_id}"))?;
        let tables: Vec<_> = found
            .tables
            .iter()
            .map(|table| {
                json!({
                    "table": format!("{}.{}", table.schema, table.table),
                    "rows": table.row_count,
                })
            })
            .collect();
        let excluded: Vec<_> = found
            .excluded
            .iter()
            .map(|table| {
                json!({
                    "table": format!("{}.{}", table.schema, table.table),
                    "reason": table.reason,
                })
            })
            .collect();
        serde_json::to_string_pretty(&json!({
            "backup_id": run.backup_id,
            "kind": run.kind,
            "status": run.status,
            "tenant_id": run.tenant_id,
            "project_id": run.project_id,
            "rows": run.total_rows,
            "tables": tables,
            "not_included": excluded,
        }))
        .map_err(|err| err.to_string())
    }

    async fn restore(&mut self, backup_id: &str, words: &Words) -> Result<String, String> {
        let target = words.get("--target-tenant").to_string();
        let source = match words.get("--source-tenant") {
            "" => self.tenant.clone(),
            source => source.to_string(),
        };
        let request = self.request(backup_pb::RestoreTenantRequest {
            source_tenant_id: source,
            target_tenant_id: target,
            backup_id: backup_id.to_string(),
            confirmation_token: words.get("--confirm").to_string(),
            allow_cross_tenant: words.has("--allow-cross-tenant"),
            ..Default::default()
        });
        let done = self
            .client
            .restore_tenant(request)
            .await
            .map_err(refused)?
            .into_inner();
        if let Some(error) = done.error {
            return Err(error.message);
        }
        Ok(format!(
            "Restored {} row(s) in {} table(s); restore run {}.",
            done.restored_rows, done.restored_table_count, done.backup_id
        ))
    }
}

/// Why this command line cannot run, if it cannot.
fn refusal(parts: &[&str], words: &Words) -> Option<&'static str> {
    match parts {
        ["start"] | ["list"] | ["show", _] => None,
        ["restore", _] => {
            let target = words.get("--target-tenant");
            if target.is_empty() {
                Some("a restore needs --target-tenant <id>")
            } else if words.get("--confirm") != target {
                Some("a restore writes rows: repeat the target tenant id with --confirm")
            } else {
                None
            }
        }
        _ => Some(USAGE),
    }
}

pub(crate) fn run_backup_command(args: &[String]) -> i32 {
    let words = match Words::parse(
        args,
        &[
            "--tenant",
            "--project",
            "--policy",
            "--kind",
            "--target-tenant",
            "--source-tenant",
            "--confirm",
        ],
        &["--allow-cross-tenant"],
    ) {
        Ok(words) => words,
        Err(err) => {
            eprintln!("udb backup: {err}\n\n{USAGE}");
            return 2;
        }
    };
    let parts: Vec<&str> = words.words.iter().map(String::as_str).collect();
    if let Some(why) = refusal(&parts, &words) {
        eprintln!("{why}");
        return 2;
    }
    run_to_exit("udb backup", run(&parts, &words))
}

async fn run(parts: &[&str], words: &Words) -> Result<String, String> {
    let mut backups = Backups::open(words.get("--tenant"), words.get("--project")).await?;
    match parts {
        ["start"] => backups.start(words.get("--policy")).await,
        ["show", backup_id] => backups.show(backup_id).await,
        ["restore", backup_id] => backups.restore(backup_id, words).await,
        _ => backups.list(words.get("--kind")).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_needs_the_target_repeated() {
        let check = |args: &[&str]| {
            let args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
            let words = Words::parse(&args, &["--target-tenant", "--confirm"], &[]).expect("words");
            let parts: Vec<&str> = words.words.iter().map(String::as_str).collect();
            refusal(&parts, &words)
        };
        assert!(check(&["restore", "b1"]).is_some());
        assert!(check(&["restore", "b1", "--target-tenant", "t", "--confirm", "u"]).is_some());
        assert!(check(&["restore", "b1", "--target-tenant", "t", "--confirm", "t"]).is_none());
    }
}
