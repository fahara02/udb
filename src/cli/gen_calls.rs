//! `udb gen calls [--server go|ts|python|none] [--client react|web|none]
//! [--server-dir <dir>] [--client-dir <dir>] [--package <go package>] [--force]`:
//! write everything a project needs for audio and video calls. The call client
//! is UDB's and is replaced on every run; the server file and the React view are
//! starting points the project owns, so an existing one is kept.

use std::path::{Path, PathBuf};

const CLIENT: &str = include_str!("../../call-templates/udb-call.js");
const CLIENT_TYPES: &str = include_str!("../../call-templates/udb-call.d.ts");
const REACT: &str = include_str!("../../call-templates/UdbCall.jsx");
const SERVER_GO: &str = include_str!("../../call-templates/server_go.tmpl");
const SERVER_TS: &str = include_str!("../../call-templates/server_ts.tmpl");
const SERVER_PYTHON: &str = include_str!("../../call-templates/server_python.tmpl");

/// What to write, as given on the command line (empty = the default).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct CallsPlan {
    pub(crate) server: String,
    pub(crate) client: String,
    pub(crate) server_dir: String,
    pub(crate) client_dir: String,
    pub(crate) package: String,
    pub(crate) force: bool,
}

struct CallFile {
    path: PathBuf,
    contents: String,
    /// The project edits it: never replaced without `--force`.
    owned: bool,
}

fn or<'a>(value: &'a str, default: &'a str) -> &'a str {
    match value.trim() {
        "" => default,
        value => value,
    }
}

fn go_package(name: &str) -> Result<String, String> {
    let valid = name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    valid
        .then(|| name.to_string())
        .ok_or_else(|| format!("--package '{name}' is not a Go package name"))
}

fn call_files(plan: &CallsPlan) -> Result<Vec<CallFile>, String> {
    let mut files = Vec::new();
    let mut add = |dir: &str, name: &str, contents: String, owned: bool| {
        files.push(CallFile {
            path: Path::new(dir).join(name),
            contents,
            owned,
        });
    };
    let server_dir = or(&plan.server_dir, "calls");
    match or(&plan.server, "none") {
        "go" => {
            let package = go_package(or(&plan.package, "calls"))?;
            add(
                server_dir,
                "calls.go",
                SERVER_GO.replace("__PACKAGE__", &package),
                true,
            );
        }
        "ts" | "typescript" | "node" => add(server_dir, "calls.ts", SERVER_TS.into(), true),
        "python" | "py" => add(server_dir, "calls.py", SERVER_PYTHON.into(), true),
        "none" => {}
        other => return Err(format!("--server '{other}' must be go, ts, python or none")),
    }
    let client_dir = or(&plan.client_dir, "calls-client");
    let react = match or(&plan.client, "react") {
        "react" => true,
        "web" => false,
        "none" => {
            if files.is_empty() {
                return Err("nothing to write: pass --server or --client".to_string());
            }
            return Ok(files);
        }
        other => return Err(format!("--client '{other}' must be react, web or none")),
    };
    let mut add = |name: &str, contents: &str, owned: bool| {
        files.push(CallFile {
            path: Path::new(client_dir).join(name),
            contents: contents.to_string(),
            owned,
        });
    };
    add("udb-call.js", CLIENT, false);
    add("udb-call.d.ts", CLIENT_TYPES, false);
    if react {
        add("UdbCall.jsx", REACT, true);
    }
    Ok(files)
}

/// Write the files under `root` and answer what happened to each.
pub(crate) fn generate(root: &Path, plan: &CallsPlan) -> Result<Vec<String>, String> {
    let mut report = Vec::new();
    for file in call_files(plan)? {
        let path = root.join(&file.path);
        let shown = file.path.display();
        let contents = file.contents.replace("\r\n", "\n");
        let present = match std::fs::read_to_string(&path) {
            Ok(text) => Some(text.replace("\r\n", "\n")),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(err) => return Err(format!("read {shown}: {err}")),
        };
        if present.as_deref() == Some(contents.as_str()) {
            report.push(format!("  unchanged  {shown}"));
            continue;
        }
        if present.is_some() && file.owned && !plan.force {
            report.push(format!("  kept       {shown} (yours; --force replaces it)"));
            continue;
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| format!("create {shown}: {err}"))?;
        }
        std::fs::write(&path, contents).map_err(|err| format!("write {shown}: {err}"))?;
        report.push(format!(
            "  {}  {shown}",
            if present.is_some() {
                "updated  "
            } else {
                "created  "
            }
        ));
    }
    Ok(report)
}

/// What is left for the person to do.
pub(crate) fn next_steps(plan: &CallsPlan) -> String {
    let mut steps = Vec::new();
    if or(&plan.client, "react") != "none" {
        steps.push("npm install livekit-client");
    }
    if or(&plan.server, "none") == "none" {
        steps.push("serve the calls: run again with --server go, ts or python");
    } else {
        steps.push("fill in `authorize` in the server file: until then it refuses everyone");
        steps.push("mount the handler where the client's `endpoint` points");
    }
    steps.push("give the broker a LiveKit server: UDB_LIVEKIT_URL, UDB_LIVEKIT_PUBLIC_URL, UDB_LIVEKIT_API_KEY, UDB_LIVEKIT_API_SECRET");
    let mut out = String::from("\nNext:\n");
    for (index, step) in steps.iter().enumerate() {
        out.push_str(&format!("  {}. {step}\n", index + 1));
    }
    out
}

#[cfg(test)]
mod gen_calls_tests {
    use super::*;

    #[test]
    fn the_client_is_updated_and_the_projects_files_are_kept() {
        let root = std::env::temp_dir().join(format!("udb-gen-calls-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let mut plan = CallsPlan {
            server: "go".into(),
            package: "web".into(),
            ..Default::default()
        };
        generate(&root, &plan).unwrap();
        let server = root.join("calls/calls.go");
        let view = root.join("calls-client/UdbCall.jsx");
        let client = root.join("calls-client/udb-call.js");
        let text = std::fs::read_to_string(&server).unwrap();
        assert!(text.contains("package web\n") && !text.contains("__PACKAGE__"));
        for path in [&server, &view, &client] {
            std::fs::write(path, "changed").unwrap();
        }
        let report = generate(&root, &plan).unwrap().join("\n");
        assert!(report.contains("kept"), "{report}");
        assert_eq!(std::fs::read_to_string(&server).unwrap(), "changed");
        assert_eq!(std::fs::read_to_string(&view).unwrap(), "changed");
        assert_ne!(std::fs::read_to_string(&client).unwrap(), "changed");
        plan.force = true;
        generate(&root, &plan).unwrap();
        assert_ne!(std::fs::read_to_string(&server).unwrap(), "changed");
    }

    #[test]
    fn every_server_refuses_until_the_project_says_who_may_join() {
        for (server, refusal) in [
            (
                "go",
                "return udbclient.CallPerson{}, udbclient.ErrCallForbidden\n\t\t},",
            ),
            ("ts", "throw new CallRefusal(\"FORBIDDEN\", "),
            ("python", "raise CallRefusal(\"FORBIDDEN\", "),
        ] {
            let plan = CallsPlan {
                server: server.into(),
                client: "none".into(),
                ..Default::default()
            };
            let files = call_files(&plan).unwrap();
            assert_eq!(files.len(), 1);
            let text = files[0].contents.replace("\r\n", "\n");
            assert!(text.contains(refusal), "{server}: {text}");
        }
    }

    #[test]
    fn wrong_choices_are_refused() {
        let plan = |server: &str, client: &str, package: &str| CallsPlan {
            server: server.into(),
            client: client.into(),
            package: package.into(),
            ..Default::default()
        };
        assert!(call_files(&plan("rust", "", "")).is_err());
        assert!(call_files(&plan("", "vue", "")).is_err());
        assert!(call_files(&plan("none", "none", "")).is_err());
        assert!(call_files(&plan("go", "", "My-Pkg")).is_err());
    }
}
