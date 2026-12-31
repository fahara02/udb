//! A `postgres://` DSN for the PostgreSQL client programs (`pg_dump`, `pg_restore`).

use std::process::Command;

/// A `postgres://` DSN taken apart, so its password travels in the environment
/// and never in an argument list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTarget {
    pub host: String,
    pub port: String,
    pub user: String,
    pub password: String,
    pub database: String,
    pub ssl: Vec<(&'static str, String)>,
}

impl PgTarget {
    pub fn parse(dsn: &str) -> Result<Self, String> {
        let decode = |text: &str| {
            urlencoding::decode(text)
                .map(|value| value.into_owned())
                .map_err(|_| "the DSN has an invalid percent escape".to_string())
        };
        let rest = dsn
            .strip_prefix("postgres://")
            .or_else(|| dsn.strip_prefix("postgresql://"))
            .ok_or("the DSN must be a postgres:// URL")?;
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, database) = rest.split_once('/').unwrap_or((rest, ""));
        let (credentials, address) = authority.rsplit_once('@').unwrap_or(("", authority));
        let (user, password) = credentials.split_once(':').unwrap_or((credentials, ""));
        let (host, port) = match address.strip_prefix('[') {
            Some(bracketed) => {
                let (host, after) = bracketed
                    .split_once(']')
                    .ok_or("the DSN host is malformed")?;
                (host, after.strip_prefix(':').unwrap_or(""))
            }
            None => address.split_once(':').unwrap_or((address, "")),
        };
        let ssl = query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .filter_map(|(key, value)| {
                let name = match key {
                    "sslmode" => "PGSSLMODE",
                    "sslrootcert" => "PGSSLROOTCERT",
                    "sslcert" => "PGSSLCERT",
                    "sslkey" => "PGSSLKEY",
                    _ => return None,
                };
                Some(decode(value).map(|value| (name, value)))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            host: decode(if host.is_empty() { "localhost" } else { host })?,
            port: if port.is_empty() { "5432" } else { port }.to_string(),
            user: decode(if user.is_empty() { "postgres" } else { user })?,
            password: decode(password)?,
            database: decode(database)?,
            ssl,
        })
    }

    /// The same server, another database.
    pub fn dsn_for(dsn: &str, database: &str) -> String {
        let (base, query) = dsn.split_once('?').unwrap_or((dsn, ""));
        let scheme_end = base.find("://").map_or(0, |at| at + 3);
        let base = match base[scheme_end..].find('/') {
            Some(slash) => &base[..scheme_end + slash],
            None => base,
        };
        let query = if query.is_empty() {
            String::new()
        } else {
            format!("?{query}")
        };
        format!("{base}/{database}{query}")
    }

    pub fn command(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        command.args(["--no-password", "--host", &self.host]).args([
            "--port",
            &self.port,
            "--username",
            &self.user,
        ]);
        if !self.password.is_empty() {
            command.env("PGPASSWORD", &self.password);
        }
        for (name, value) in &self.ssl {
            command.env(name, value);
        }
        command
    }

    /// `pg_restore`, with messages [`restore_succeeded`] can read. Must not be given
    /// `--exit-on-error`.
    pub fn restore_command(&self) -> Command {
        let mut command = self.command("pg_restore");
        command.env("LC_ALL", "C");
        command
    }

    pub fn is_local(&self) -> bool {
        matches!(self.host.as_str(), "localhost" | "127.0.0.1" | "::1")
    }
}

/// Whether `pg_restore` restored everything. From version 17 it first sets
/// `transaction_timeout`, which an older server does not know: that one refusal
/// changes nothing in the database, and any other error counts.
pub fn restore_succeeded(exit_ok: bool, stderr: &str) -> bool {
    if exit_ok {
        return true;
    }
    let lines = || stderr.lines().map(str::trim);
    let unknown_setting = lines()
        .filter(|line| *line == "Command was: SET transaction_timeout = 0;")
        .count();
    let errors = lines()
        .filter(|line| line.starts_with("pg_restore: error:"))
        .count();
    let ignored = format!("pg_restore: warning: errors ignored on restore: {unknown_setting}");
    unknown_setting > 0 && errors == unknown_setting && lines().any(|line| line == ignored)
}

#[cfg(test)]
mod tests {
    use super::restore_succeeded;

    const NEWER_CLIENT: &str = "pg_restore: error: could not execute query: ERROR:  unrecognized \
         configuration parameter \"transaction_timeout\"\n\
         Command was: SET transaction_timeout = 0;\n";

    #[test]
    fn only_the_setting_an_older_server_does_not_know_is_forgiven() {
        let count = |n: usize| format!("pg_restore: warning: errors ignored on restore: {n}\n");
        assert!(restore_succeeded(true, ""));
        assert!(restore_succeeded(
            false,
            &format!("{NEWER_CLIENT}{}", count(1))
        ));
        assert!(!restore_succeeded(false, ""));
        // It stopped there: nothing was restored.
        assert!(!restore_succeeded(false, NEWER_CLIENT));
        let table = "pg_restore: error: could not execute query: ERROR:  type \"x\" does not exist\n\
             Command was: CREATE TABLE a (b x);\n";
        assert!(!restore_succeeded(
            false,
            &format!("{NEWER_CLIENT}{table}{}", count(2))
        ));
        assert!(!restore_succeeded(false, &format!("{table}{}", count(1))));
    }
}
