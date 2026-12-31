//! The settings of a project, kept in the vault: `udb env list|push|pull` and
//! `udb run`.
//!
//! One setting is the secret `env/<project>/<environment>/<group>/<NAME>`. The
//! policy rules on those paths decide who gets which: a database engineer can have
//! `…/postgres/*` and nothing of `…/ai/*`.

use std::collections::BTreeMap;
use std::path::Path;

use super::private_file;
use super::vault_cli::{Vault, Words, refused, run_to_exit, table};

pub(super) const USAGE: &str = "\
udb env list --env <name> [--group <group>]
udb env push --env <name> --group <group> --from <file> [--replace]
udb env pull --env <name> [--group <group>] --out <file>
udb run --env <name> [--group <group>] -- <command> [arguments]
Every command takes --tenant <id> and --project <id>; `udb login` sets them once.";

const VALUES: &[&str] = &[
    "--env",
    "--group",
    "--from",
    "--out",
    "--tenant",
    "--project",
];

/// One part of a setting's path: it must not reach into another folder.
fn part<'a>(name: &str, value: &'a str) -> Result<&'a str, String> {
    let ok = !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        && !value.starts_with('.');
    if ok {
        Ok(value)
    } else {
        Err(format!(
            "{name} '{value}': use letters, digits, '-', '_' and '.'"
        ))
    }
}

fn valid_name(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// `env/<project>/<environment>/`, and the group folder when one is named.
fn folder(vault: &Vault, words: &Words) -> Result<String, String> {
    if vault.project.is_empty() {
        return Err("no project: give --project <id>".to_string());
    }
    let mut folder = format!(
        "env/{}/{}/",
        part("--project", &vault.project)?,
        part("--env", words.get("--env"))?
    );
    if !words.get("--group").is_empty() {
        folder.push_str(part("--group", words.get("--group"))?);
        folder.push('/');
    }
    Ok(folder)
}

/// The settings of a file, exactly as written. `$` has no meaning: a value is never
/// filled in from another one.
fn parse_settings(text: &str) -> Result<BTreeMap<String, String>, String> {
    let mut settings = BTreeMap::new();
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // The text of the line may hold a secret, so only its number is told.
        let wrong = |what: &str| format!("line {}: {what}", index + 1);
        let (name, raw) = line
            .strip_prefix("export ")
            .unwrap_or(line)
            .split_once('=')
            .ok_or_else(|| wrong("expected NAME=value"))?;
        let name = name.trim();
        if !valid_name(name) {
            return Err(wrong("the name is not a variable name"));
        }
        let value = parse_value(raw.trim()).map_err(wrong)?;
        if settings.insert(name.to_string(), value).is_some() {
            return Err(wrong(&format!("{name} is set twice")));
        }
    }
    Ok(settings)
}

fn parse_value(raw: &str) -> Result<String, &'static str> {
    let Some(quote) = raw.chars().next().filter(|c| matches!(c, '\'' | '"')) else {
        let end = raw.find(" #").unwrap_or(raw.len());
        return Ok(raw[..end].trim_end().to_string());
    };
    let mut value = String::new();
    let mut rest = raw[1..].chars();
    loop {
        match rest.next() {
            None => return Err("the closing quote is missing"),
            Some(c) if c == quote => break,
            Some('\\') if quote == '"' => match rest.next() {
                Some('n') => value.push('\n'),
                Some('r') => value.push('\r'),
                Some('t') => value.push('\t'),
                Some(c @ ('"' | '\\' | '$')) => value.push(c),
                _ => return Err("an unknown \\ sequence; use single quotes to keep it"),
            },
            Some(c) => value.push(c),
        }
    }
    let after = rest.as_str().trim_start();
    if after.is_empty() || after.starts_with('#') {
        Ok(value)
    } else {
        Err("there is text after the closing quote")
    }
}

/// `NAME='value'`, in a form every dotenv reader takes the same way. `None` when
/// there is no such form.
fn setting_line(name: &str, value: &str) -> Option<String> {
    if !value.contains(['\'', '\n', '\r']) {
        return Some(format!("{name}='{value}'"));
    }
    if value.contains(['"', '\\', '$', '`', '\r']) {
        return None;
    }
    Some(format!("{name}=\"{}\"", value.replace('\n', "\\n")))
}

struct Setting {
    name: String,
    path: String,
    group: String,
}

/// What the caller may list. Two groups with the same name are refused: which one
/// wins must not be a surprise.
async fn listed(vault: &mut Vault, folder: &str) -> Result<Vec<Setting>, String> {
    let mut settings: BTreeMap<String, Setting> = BTreeMap::new();
    for secret in vault.secrets(folder).await? {
        if secret.state != "ACTIVE" {
            continue;
        }
        let Some((group, name)) = secret.secret_path.rsplit_once('/') else {
            continue;
        };
        let group = group.rsplit('/').next().unwrap_or_default();
        if let Some(other) = settings.get(name) {
            return Err(format!(
                "{name} is set in the groups '{}' and '{group}': choose one with --group",
                other.group
            ));
        }
        settings.insert(
            name.to_string(),
            Setting {
                name: name.to_string(),
                group: group.to_string(),
                path: secret.secret_path.clone(),
            },
        );
    }
    Ok(settings.into_values().collect())
}

/// The values the caller may read, and the names it may list but not read.
async fn readable(
    vault: &mut Vault,
    folder: &str,
) -> Result<(Vec<(String, String)>, Vec<String>), String> {
    let (mut values, mut denied) = (Vec::new(), Vec::new());
    for setting in listed(vault, folder).await? {
        match vault.value(&setting.path, 0).await {
            Ok(value) => values.push((setting.name, value)),
            Err(status) if status.code() == tonic::Code::PermissionDenied => {
                denied.push(setting.name)
            }
            Err(status) => return Err(format!("{}: {}", setting.name, refused(status))),
        }
    }
    if values.is_empty() {
        return Err(format!(
            "there is no setting under {folder} that you may read{}",
            if denied.is_empty() {
                String::new()
            } else {
                format!("; not allowed: {}", denied.join(", "))
            }
        ));
    }
    Ok((values, denied))
}

fn not_allowed(denied: &[String]) -> String {
    if denied.is_empty() {
        String::new()
    } else {
        format!("\nNot allowed for you: {}.", denied.join(", "))
    }
}

pub(crate) fn run_env_command(args: &[String]) -> i32 {
    let words = match Words::parse(args, VALUES, &["--replace"]) {
        Ok(words) if words.words.len() == 1 => words,
        Ok(_) => {
            eprintln!("{USAGE}");
            return 2;
        }
        Err(err) => {
            eprintln!("udb env: {err}\n\n{USAGE}");
            return 2;
        }
    };
    let command = words.words[0].clone();
    run_to_exit("udb env", async move {
        match command.as_str() {
            "list" => list(&words).await,
            "push" => push(&words).await,
            "pull" => pull(&words).await,
            _ => Err(USAGE.to_string()),
        }
    })
}

async fn list(words: &Words) -> Result<String, String> {
    part("--env", words.get("--env"))?;
    let mut vault = Vault::open(words.get("--tenant"), words.get("--project")).await?;
    let folder = folder(&vault, words)?;
    let rows: Vec<_> = listed(&mut vault, &folder)
        .await?
        .into_iter()
        .map(|setting| vec![setting.name, setting.group])
        .collect();
    Ok(table(
        &["NAME", "GROUP"],
        &rows,
        &format!("There is no setting under {folder} that you may list."),
    ))
}

async fn push(words: &Words) -> Result<String, String> {
    part("--env", words.get("--env"))?;
    part("--group", words.get("--group"))?;
    let file = words.get("--from");
    if file.is_empty() {
        return Err("--from <file> names the file with the settings".to_string());
    }
    let text = std::fs::read_to_string(file).map_err(|err| format!("cannot read {file}: {err}"))?;
    let settings = parse_settings(&text).map_err(|err| format!("{file}: {err}"))?;
    if let Some((name, _)) = settings.iter().find(|(_, value)| value.is_empty()) {
        return Err(format!(
            "{file}: {name} is empty. Nothing was stored: give it a value or remove the line"
        ));
    }
    if settings.is_empty() {
        return Err(format!("{file} holds no setting"));
    }
    let mut vault = Vault::open(words.get("--tenant"), words.get("--project")).await?;
    let folder = folder(&vault, words)?;
    let existing: Vec<String> = vault
        .secrets(&folder)
        .await?
        .into_iter()
        .filter(|secret| secret.state == "ACTIVE")
        .map(|secret| secret.secret_path)
        .filter(|path| {
            path.strip_prefix(&folder)
                .is_some_and(|name| settings.contains_key(name))
        })
        .collect();
    if !existing.is_empty() && !words.has("--replace") {
        return Err(format!(
            "these exist already: {}. Nothing was stored. --replace stores new versions; the old \
             ones stay in the vault",
            existing.join(", ")
        ));
    }
    let mut stored = Vec::new();
    for (name, value) in settings {
        vault
            .put(&format!("{folder}{name}"), value, None)
            .await
            .map_err(|err| {
                format!(
                    "{name}: {err}\nStored before it: {}",
                    if stored.is_empty() {
                        "nothing".to_string()
                    } else {
                        stored.join(", ")
                    }
                )
            })?;
        stored.push(name);
    }
    Ok(format!("Stored under {folder}: {}.", stored.join(", ")))
}

async fn pull(words: &Words) -> Result<String, String> {
    part("--env", words.get("--env"))?;
    let out = words.get("--out");
    if out.is_empty() {
        return Err(
            "--out <file> names the file to write. `udb run` needs no file at all".to_string(),
        );
    }
    if Path::new(out).exists() {
        return Err(format!(
            "{out} exists already and is not changed: move it away, or name another file"
        ));
    }
    let mut vault = Vault::open(words.get("--tenant"), words.get("--project")).await?;
    let folder = folder(&vault, words)?;
    let (values, denied) = readable(&mut vault, &folder).await?;
    let mut text = format!("# {folder} from the UDB vault. Do not commit this file.\n");
    for (name, value) in &values {
        let line = setting_line(name, value).ok_or_else(|| {
            format!(
                "{name} cannot be written to such a file without changing it. Nothing was \
                 written: use `udb run`, which passes it exactly"
            )
        })?;
        text.push_str(&line);
        text.push('\n');
    }
    private_file::publish(Path::new(out), text.as_bytes())
        .map_err(|err| format!("{out}: {err}"))?;
    Ok(format!(
        "Wrote {} setting(s) to {out}, readable by you only. Keep it out of git.{}",
        values.len(),
        not_allowed(&denied)
    ))
}

pub(crate) fn run_run_command(args: &[String]) -> i32 {
    let split = args.iter().position(|arg| arg == "--");
    let command = split.map_or(&[][..], |at| &args[at + 1..]);
    let words = Words::parse(&args[..split.unwrap_or(args.len())], VALUES, &[]).and_then(|words| {
        part("--env", words.get("--env"))
            .map(|_| ())
            .map(|()| words)
    });
    let words = match words {
        Ok(words) if words.words.is_empty() && !command.is_empty() => words,
        Ok(_) => {
            eprintln!("udb run: put the command after --\n\n{USAGE}");
            return 2;
        }
        Err(err) => {
            eprintln!("udb run: {err}\n\n{USAGE}");
            return 2;
        }
    };
    let settings = tokio::runtime::Runtime::new()
        .map_err(|err| format!("cannot start: {err}"))
        .and_then(|runtime| {
            runtime.block_on(async {
                let mut vault = Vault::open(words.get("--tenant"), words.get("--project")).await?;
                let folder = folder(&vault, &words)?;
                readable(&mut vault, &folder).await
            })
        });
    let (values, denied) = match settings {
        Ok(settings) => settings,
        Err(err) => {
            eprintln!("udb run: {err}");
            return 1;
        }
    };
    if !denied.is_empty() {
        eprintln!("udb run:{}", not_allowed(&denied).replace('\n', " "));
    }
    match std::process::Command::new(&command[0])
        .args(&command[1..])
        .envs(values)
        .status()
    {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            eprintln!("udb run: cannot start {}: {err}", command[0]);
            127
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_are_read_exactly() {
        let text = "# note\nexport A=plain # why\nB='p@$$ #1'\nC=\"two\\nlines\"\nD=a$b\nE=\n";
        let got = parse_settings(text).expect("parse");
        let want = [
            ("A", "plain"),
            ("B", "p@$$ #1"),
            ("C", "two\nlines"),
            ("D", "a$b"),
            ("E", ""),
        ];
        assert_eq!(got.len(), want.len());
        for (name, value) in want {
            assert_eq!(got[name], value, "{name}");
        }
        for bad in ["A", "1A=x", "A='x", "A='x' y", "A=x\nA=y", "A=\"\\q\""] {
            let err = parse_settings(bad).expect_err(bad);
            assert!(err.starts_with("line "), "{err}");
        }
    }

    #[test]
    fn a_written_setting_reads_back_the_same_or_is_refused() {
        for value in [
            "x",
            "p@$$ #1",
            "a\\b",
            "it's",
            "two\nlines",
            "\"q\"",
            " spaces ",
        ] {
            let line = setting_line("A", value).expect(value);
            assert_eq!(parse_settings(&line).expect("read back")["A"], value);
            let read: Vec<_> = dotenvy::from_read_iter(line.as_bytes())
                .collect::<Result<_, _>>()
                .expect("dotenvy");
            assert_eq!(read, [("A".to_string(), value.to_string())]);
        }
        for value in ["it's $5", "a\n\"b\"", "a\r\nb"] {
            assert!(setting_line("A", value).is_none(), "{value:?}");
        }
    }

    #[test]
    fn a_path_part_cannot_leave_its_folder() {
        for bad in ["", "..", "a/b", "../x", ".hidden", "a b"] {
            assert!(part("--env", bad).is_err(), "{bad}");
        }
        assert_eq!(part("--env", "prod-1"), Ok("prod-1"));
    }
}
