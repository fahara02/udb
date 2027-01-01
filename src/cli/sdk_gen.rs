//! `udb sdk generate` — FSM-driven, template-based SDK code generation.
//!
//! The per-language **robustness/client layer** (typed wrapper per RPC, retry,
//! deadlines, TLS, error mapping, CLI-bundling glue) is rendered from editable
//! templates under `sdk-templates/<lang>/` into `sdk/<lang>/`. The list of RPCs
//! the templates iterate comes from the embedded `FileDescriptorSet`
//! ([`udb::runtime::sdk_manifest::rpc_manifest`]) — proto is the single source of
//! truth, so the generated surface cannot drift from the wire contract. (The raw
//! message/service *stubs* remain a separate concern, produced by `buf generate`
//! per `buf.gen.yaml`; this generator never touches `gen/`.)
//!
//! The flow is an explicit finite-state machine, mirroring [`super::proto_export`]
//! and [`crate::control::engine::FsmState`]:
//!
//! ```text
//!   Start ─▶ LoadManifest ─▶ ResolveTemplates ─▶ Render ─▶ Completed
//!     └────────────┴────────────────┴──────────────┴──────▶ Failed
//! ```
//!
//! ## Template contract (language-agnostic)
//!
//! Each file under `sdk-templates/<lang>/` is materialized at the mirror path
//! under `sdk/<lang>/`. A `.tmpl` suffix is rendered then stripped; any other
//! file is copied verbatim. Skipped (never emitted): `sdkgen.yaml`/`sdkgen.toml`
//! (per-lang config), `README.md`/`TEMPLATES.md` (these document the *template*
//! and would otherwise clobber the SDK's own README), and dotfiles.
//!
//! Rendering substitutes:
//!   * **Scalars** anywhere: `{{UDB_VERSION}}`, `{{PROTOCOL_VERSION}}`, `{{LANG}}`,
//!     `{{RPC_COUNT}}`, `{{SERVICE_COUNT}}`, `{{GENERATED_NOTE}}`.
//!   * **Per-RPC blocks** — the lines between a line containing `@@UDB_RPC_BEGIN`
//!     and one containing `@@UDB_RPC_END` are repeated once per RPC, with the
//!     marker lines removed. An optional filter follows the BEGIN token, e.g.
//!     `@@UDB_RPC_BEGIN service=DataBroker kind=unary`. Per-RPC placeholders:
//!     `{{RPC_NAME}}`, `{{RPC_SNAKE}}`, `{{RPC_INPUT}}`, `{{RPC_INPUT_PKG}}`,
//!     `{{RPC_OUTPUT}}`, `{{RPC_OUTPUT_PKG}}`, `{{RPC_CLIENT_STREAMING}}`,
//!     `{{RPC_SERVER_STREAMING}}`, `{{RPC_KIND}}`, `{{RPC_PATH}}`,
//!     `{{RPC_CSRF_REQUIRED}}`, `{{RPC_INTERNAL_GRPC_ONLY}}`,
//!     `{{RPC_PUBLIC_LISTENER}}`, `{{RPC_CONTROL_PLANE_LISTENER}}`,
//!     `{{RPC_PEER_LISTENER}}`,
//!     `{{SERVICE_NAME}}`, `{{SERVICE_PKG}}`, `{{SERVICE_FULL}}`. The optional
//!     BEGIN filter also accepts `surface=public|control_plane|peer`,
//!     `auth=<mode>`, and `native_service=<id>` in addition to `service=`/`kind=`.
//!   * **Per-service blocks** — `@@UDB_SERVICE_BEGIN`/`@@UDB_SERVICE_END`, repeated
//!     per service, with `{{SERVICE_NAME}}`, `{{SERVICE_PKG}}`, `{{SERVICE_FULL}}`,
//!     `{{SERVICE_RPC_COUNT}}`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;

use udb::runtime::sdk_manifest::{
    EntityColumnDescriptor, EntityDescriptor, RpcDescriptor, entity_manifest,
    entity_manifest_from_proto_dir, rpc_manifest,
};

use super::{SdkAction, SdkSelector};

/// States of the SDK-generation FSM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SdkGenState {
    Start,
    LoadManifest,
    ResolveTemplates,
    Render,
    Completed,
    Failed,
}

impl SdkGenState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Start => "START",
            Self::LoadManifest => "LOAD_MANIFEST",
            Self::ResolveTemplates => "RESOLVE_TEMPLATES",
            Self::Render => "RENDER",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
        }
    }

    pub(crate) fn valid_transitions(self) -> &'static [SdkGenState] {
        use SdkGenState::*;
        match self {
            Start => &[LoadManifest, Failed],
            LoadManifest => &[ResolveTemplates, Failed],
            ResolveTemplates => &[Render, Failed],
            Render => &[Completed, Failed],
            Completed | Failed => &[],
        }
    }

    pub(crate) fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }
}

/// Entry point for `udb sdk <action>`.
pub(crate) fn run(
    action: SdkAction,
    lang: &str,
    against: &str,
    templates_dir: &str,
    out_dir: &str,
    selector: &SdkSelector,
) -> i32 {
    match action {
        SdkAction::Manifest => emit_manifest_json(),
        SdkAction::ListLangs => list_languages(templates_dir),
        SdkAction::Init => init_sdk(lang),
        SdkAction::Generate => generate(
            lang,
            templates_dir,
            out_dir,
            selector,
            None,
            OutputMode::Write,
        ),
        SdkAction::GenerateCheck => generate(
            lang,
            templates_dir,
            out_dir,
            selector,
            None,
            OutputMode::Check,
        ),
        SdkAction::Diff => sdk_diff(selector, against),
    }
}

/// W3 (tip 9): `udb sdk diff --project-proto <dir> --against <generated-file>`.
/// Regenerates the typed-entities file IN MEMORY from the current protos and
/// byte-compares it with the committed file — the sqlc-style CI verb that
/// catches both stale and hand-edited generated output. Exit 0 = current,
/// 1 = drift (with an entity-level summary), 2 = usage/IO error.
fn sdk_diff(selector: &SdkSelector, against: &str) -> i32 {
    let Some(proto_root) = selector.project_proto.as_deref() else {
        eprintln!("sdk diff requires --project-proto <dir> (the protos to regenerate from)");
        return 2;
    };
    if against.trim().is_empty() {
        eprintln!("sdk diff requires --against <generated-file> (the committed output)");
        return 2;
    }
    let committed = match std::fs::read_to_string(against) {
        Ok(text) => text,
        Err(err) => {
            eprintln!("sdk diff: cannot read {against}: {err}");
            return 2;
        }
    };
    let entities = match udb::runtime::sdk_manifest::entity_manifest_from_proto_dir(
        std::path::Path::new(proto_root),
    ) {
        Ok(entities) => entities,
        Err(err) => {
            eprintln!("sdk diff: {err}");
            return 2;
        }
    };
    let (lang, marker_prefix) = match Path::new(against)
        .extension()
        .and_then(|extension| extension.to_str())
    {
        Some("ts") => ("typescript", "export function "),
        Some("py") => ("python", "def "),
        _ => ("go", "func "),
    };
    let regenerated = match lang {
        "typescript" => render_ts_entities_file(&entities),
        "python" => render_py_entities_file(&entities),
        _ => {
            // The committed file's `package` line is authoritative for the comparison:
            // regenerating under a different package would drift on every line. This is
            // the SAME render+gofmt pipeline the write path uses, so a fresh file is
            // byte-comparable with the committed (gofmt-canonical) one.
            let package = committed
                .lines()
                .find_map(|line| line.strip_prefix("package "))
                .map(str::trim)
                .unwrap_or("udbgen")
                .to_string();
            render_go_entities_file_canonical(&entities, &package)
        }
    };
    let regenerated = match regenerated {
        Ok(regenerated) => regenerated,
        Err(err) => {
            eprintln!("sdk diff: {err}");
            return 2;
        }
    };
    let committed_normalized = committed.replace("\r\n", "\n");
    if group_of_generated_file(&committed_normalized).is_some() {
        eprintln!(
            "sdk diff: {against} holds one proto package; check the whole output with \
             `udb sdk generate --project-proto {proto_root} --lang <lang> --per-package --check`"
        );
        return 2;
    }
    // Name a generator-version mismatch explicitly. The content comparison below
    // does catch it — the version is in the header — but it reports it as
    // "STALE (0 of N entities drifted)", which reads like a false alarm and was
    // understood as "the check does not verify the generator version". Say what
    // actually differs, the way the broker refuses a mismatched
    // UDB_EXPECTED_VERSION.
    if let Some(stamped) = committed_generator_version(&committed_normalized)
        && stamped != UDB_PACKAGE_VERSION
    {
        eprintln!(
            "sdk diff: {against} was generated by udb {stamped}, this CLI is udb {UDB_PACKAGE_VERSION}. \
             Regenerate with `udb sdk generate --project-proto {proto_root} --lang {lang}` and commit. \
             A file produced by a superseded toolchain can be byte-identical in the parts \
             you read and still miss fixes made since."
        );
        return 1;
    }
    if regenerated == committed_normalized {
        println!(
            "sdk diff: {against} is current ({} entities)",
            entities.len()
        );
        return 0;
    }
    // Entity-level drift summary: compare each entity's marshalling section.
    let mut drifted = Vec::new();
    for entity in &entities {
        let marker = format!("{marker_prefix}{}ToUDBRecord(", entity.short_name);
        let fresh = section_after(&regenerated, &marker);
        let old = section_after(&committed_normalized, &marker);
        if fresh != old {
            drifted.push(entity.short_name.clone());
        }
    }
    eprintln!(
        "sdk diff: {against} is STALE ({} of {} entities drifted{}{}) — regenerate with \
         `udb sdk generate --project-proto {proto_root} --lang {lang}` and commit",
        drifted.len(),
        entities.len(),
        if drifted.is_empty() { "" } else { ": " },
        drifted.join(", "),
    );
    1
}

/// The `udb <version>` stamp from a generated file's header, if present.
///
/// The header line is `// udb 0.5.16 · project-proto manifest sha256: …`.
fn committed_generator_version(text: &str) -> Option<String> {
    text.lines()
        .take(10)
        .find_map(|line| {
            let line = line.trim_start();
            line.strip_prefix("// udb ")
                .or_else(|| line.strip_prefix("# udb "))
        })
        .and_then(|rest| rest.split_whitespace().next())
        .map(str::to_string)
}

/// The text from `marker` to the next top-level `func ` (or EOF) — one
/// entity's marshalling section, for the drift summary.
fn section_after<'a>(text: &'a str, marker: &str) -> &'a str {
    let Some(start) = text.find(marker) else {
        return "";
    };
    let rest = &text[start..];
    match rest[marker.len()..].find("\nfunc ") {
        Some(end) => &rest[..marker.len() + end],
        None => rest,
    }
}

/// Entry point for `udb orm scaffold` (master-plan 10.5).
///
/// ORM model generation is deliberately **not** a separate code path: it drives
/// the exact same [`generate`] FSM/template pipeline as `udb sdk generate`,
/// optionally scoped to a single entity via [`select_entities`]. There is no
/// second/duplicate generator here — the typed entity/repository wrappers come
/// from the same `@@UDB_ENTITY_BEGIN` template blocks rendered from the embedded
/// descriptor set, so generated models can never drift from the SDK surface or
/// the wire contract. `udb plan` / `udb sync-migrations` evolve the schema; this
/// regenerates the models that read/write it.
pub(crate) fn run_orm_scaffold(
    lang: &str,
    templates_dir: &str,
    out_dir: &str,
    entity: Option<&str>,
) -> i32 {
    generate(
        lang,
        templates_dir,
        out_dir,
        &SdkSelector::default(),
        entity,
        OutputMode::Write,
    )
}

/// Restrict the entity manifest to a single entity when `--entity <fqn>` is
/// passed. Accepts either the fully-qualified `pkg.Message` name or the bare
/// message name. Codegen STOPS (typed error) when the filter matches no known
/// entity — emitting an empty model set would be a silent lie. `None` (no
/// filter) returns the full manifest unchanged, so `udb sdk generate` behavior
/// is identical to before.
fn select_entities(
    entities: Vec<EntityDescriptor>,
    filter: Option<&str>,
) -> Result<Vec<EntityDescriptor>, String> {
    let Some(target) = filter.map(str::trim).filter(|t| !t.is_empty()) else {
        return Ok(entities);
    };
    let selected: Vec<EntityDescriptor> = entities
        .into_iter()
        .filter(|entity| entity_matches(entity, target))
        .collect();
    if selected.is_empty() {
        return Err(format!(
            "--entity `{target}` matched no annotated entity; pass the message name \
             (e.g. `User`) or its fully-qualified `pkg.Message` name (see `udb sdk manifest`)"
        ));
    }
    Ok(selected)
}

fn validate_repository_entities(entities: &[EntityDescriptor]) -> Result<(), String> {
    // Two entities with the same SHORT name collide in the emitted Go: every
    // helper is named from it (`<Short>ToUDBRecord`, `<Short>FromUDBRow`), as is
    // the per-package import alias. Emitting both produced a file with duplicate
    // declarations that gofmt accepts and `go build` rejects — the generator
    // silently producing uncompilable output, which is the failure mode this
    // whole surface keeps having.
    //
    // Reachable in practice: a consumer whose `--project-proto` root vendors
    // UDB's own protos alongside their own has two `MfaChallenge`, two `OTP` and
    // two `Session`. Refuse with both fully-qualified names so the fix (narrow
    // the proto root, or rename) is obvious.
    let mut by_short: std::collections::BTreeMap<&str, Vec<&str>> =
        std::collections::BTreeMap::new();
    for entity in entities {
        by_short
            .entry(entity.short_name.as_str())
            .or_default()
            .push(if entity.message_type.trim().is_empty() {
                entity.short_name.as_str()
            } else {
                entity.message_type.as_str()
            });
    }
    if let Some((short, fqns)) = by_short.iter().find(|(_, fqns)| fqns.len() > 1) {
        return Err(format!(
            "two entities share the short name `{short}` ({}), so the generated Go would \
             declare `{short}ToUDBRecord` twice and fail to compile. Narrow --project-proto to \
             one of them, or rename the message",
            fqns.join(", ")
        ));
    }
    for entity in entities {
        if !entity.unique_key_errors.is_empty() {
            return Err(format!(
                "entity `{}`: {}",
                entity.short_name,
                entity.unique_key_errors.join("; ")
            ));
        }
        if entity.primary_keys.is_empty() {
            let name = if entity.message_type.trim().is_empty() {
                entity.short_name.as_str()
            } else {
                entity.message_type.as_str()
            };
            return Err(format!(
                "entity `{name}` has no descriptor primary key; add a primary_key column \
                 annotation before generating repository wrappers"
            ));
        }
    }
    Ok(())
}

/// Whether `entity` is named by `target` — either its bare message name or its
/// fully-qualified `proto_package.Message` name.
fn entity_matches(entity: &EntityDescriptor, target: &str) -> bool {
    if entity.message_type == target {
        return true;
    }
    if entity.short_name == target {
        return true;
    }
    if !entity.proto_package.is_empty() {
        return format!("{}.{}", entity.proto_package, entity.short_name) == target;
    }
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequirementKind {
    Required,
    Recommended,
}

#[derive(Debug, Clone)]
struct SdkRequirement {
    name: &'static str,
    ok: bool,
    kind: RequirementKind,
    install: &'static str,
}

#[derive(Debug, Clone)]
struct SdkPreflight {
    lang: &'static str,
    title: &'static str,
    bootstrap: String,
    requirements: Vec<SdkRequirement>,
}

const UDB_PACKAGE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// T-1: the SDK templates embedded into the binary, so `udb sdk generate` works
/// from an INSTALLED binary in any directory — previously it read `sdk-templates/`
/// relative to CWD, so the flagship command only worked inside a UDB source
/// checkout. Mirrors the proto-catalog embedding in `native_catalog.rs`.
static EMBEDDED_SDK_TEMPLATES: include_dir::Dir<'_> =
    include_dir::include_dir!("$CARGO_MANIFEST_DIR/sdk-templates");

/// Resolve the templates directory to use. If `templates_dir` exists on disk
/// (source checkout, or an explicit `--templates <dir>` override), use it as-is.
/// Otherwise extract the embedded templates once to a version-keyed temp dir and
/// use that, so an installed binary is self-contained. The existing filesystem
/// render logic then runs unchanged against the returned path.
fn resolve_effective_templates_dir(templates_dir: &str) -> Result<PathBuf, String> {
    let fs_path = Path::new(templates_dir);
    if fs_path.is_dir() {
        return Ok(fs_path.to_path_buf());
    }
    let base = std::env::temp_dir().join(format!("udb-sdk-templates-{UDB_PACKAGE_VERSION}"));
    let sentinel = base.join(".udb-extracted");
    if !sentinel.exists() {
        std::fs::create_dir_all(&base)
            .map_err(|err| format!("create embedded-template cache `{}`: {err}", base.display()))?;
        // Manual recursive extraction rather than `Dir::extract`, so the output
        // layout is deterministic: `include_dir` file paths are relative to the
        // embedded root (`sdk-templates`), so each writes to `<base>/<lang>/…` and
        // the caller can use `<base>` directly (no crate-version-dependent nesting).
        extract_embedded_dir(&EMBEDDED_SDK_TEMPLATES, &base)
            .map_err(|err| format!("extract embedded SDK templates: {err}"))?;
        let _ = std::fs::write(&sentinel, b"1");
    }
    Ok(base)
}

/// Recursively write an embedded `include_dir::Dir` to `base`, preserving the
/// relative layout. Idempotent per file (overwrites), safe to re-run.
fn extract_embedded_dir(dir: &include_dir::Dir<'_>, base: &Path) -> std::io::Result<()> {
    for file in dir.files() {
        let path = base.join(file.path());
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, file.contents())?;
    }
    for sub in dir.dirs() {
        extract_embedded_dir(sub, base)?;
    }
    Ok(())
}

fn init_sdk(lang: &str) -> i32 {
    let languages = match resolve_init_languages(lang) {
        Ok(languages) => languages,
        Err(message) => {
            eprintln!("{message}");
            return 2;
        }
    };

    let mut missing_required = 0usize;
    println!(
        "sdk init preflight — checking {} language SDK(s) plus native feature tools",
        languages.len()
    );
    for lang in languages {
        let report = preflight_language(lang);
        missing_required += print_preflight_report(&report);
    }

    let native_report = native_feature_preflight();
    missing_required += print_preflight_report(&native_report);

    if missing_required == 0 {
        println!("\nsdk init preflight OK");
        0
    } else {
        eprintln!(
            "\nsdk init preflight found {missing_required} missing required prerequisite(s)."
        );
        eprintln!("Install the missing tools/extensions above, then rerun `udb sdk init`.");
        1
    }
}

fn print_preflight_report(report: &SdkPreflight) -> usize {
    let mut missing_required = 0usize;
    println!("\n{} ({})", report.title, report.lang);
    println!("  bootstrap: {}", report.bootstrap);
    for req in &report.requirements {
        let marker = if req.ok { "ok" } else { "missing" };
        let kind = match req.kind {
            RequirementKind::Required => "required",
            RequirementKind::Recommended => "recommended",
        };
        println!("  [{marker}] {kind}: {}", req.name);
        if !req.ok {
            println!("        install: {}", req.install);
            if req.kind == RequirementKind::Required {
                missing_required += 1;
            }
        }
    }
    missing_required
}

fn resolve_init_languages(lang: &str) -> Result<Vec<&'static str>, String> {
    let normalized = lang.trim().to_ascii_lowercase();
    if normalized.is_empty() || normalized == "all" {
        return Ok(vec![
            "typescript",
            "python",
            "go",
            "java",
            "csharp",
            "php",
            "rust",
        ]);
    }
    let lang = match normalized.as_str() {
        "ts" | "typescript" | "node" | "javascript" => "typescript",
        "py" | "python" => "python",
        "go" | "golang" => "go",
        "java" | "jvm" => "java",
        "cs" | "c#" | "csharp" | "dotnet" => "csharp",
        "php" | "laravel" | "symfony" => "php",
        "rust" | "rs" | "cargo" => "rust",
        other => {
            return Err(format!(
                "sdk init: unknown language `{other}`; expected all, typescript, python, go, java, csharp, php, or rust"
            ));
        }
    };
    Ok(vec![lang])
}

fn preflight_language(lang: &str) -> SdkPreflight {
    match lang {
        "typescript" => SdkPreflight {
            lang: "typescript",
            title: "TypeScript / Node SDK",
            bootstrap: format!("npm i @udb_plus/sdk@{UDB_PACKAGE_VERSION}"),
            requirements: vec![
                command_req(
                    "node",
                    "Node.js",
                    "Install Node.js 20+ from https://nodejs.org/",
                ),
                command_req("npm", "npm", "Install Node.js/npm, then run `npm install`."),
            ],
        },
        "python" => SdkPreflight {
            lang: "python",
            title: "Python SDK",
            bootstrap: format!("python -m pip install udb-client=={UDB_PACKAGE_VERSION}"),
            requirements: vec![
                any_command_req(
                    &["python", "python3", "py"],
                    "Python",
                    "Install Python 3.10+ and ensure `python` is on PATH.",
                ),
                any_command_req(
                    &["pip", "pip3"],
                    "pip",
                    "Install pip or run `python -m ensurepip --upgrade`.",
                ),
            ],
        },
        "go" => SdkPreflight {
            lang: "go",
            title: "Go SDK",
            bootstrap: format!("go get github.com/fahara02/udb/sdk/go@v{UDB_PACKAGE_VERSION}"),
            requirements: vec![command_req(
                "go",
                "Go toolchain",
                "Install Go 1.22+ from https://go.dev/dl/.",
            )],
        },
        "java" => SdkPreflight {
            lang: "java",
            title: "Java SDK",
            bootstrap: "mvn test  # or add the UDB Java client dependency in your pom.xml"
                .to_string(),
            requirements: vec![
                command_req(
                    "java",
                    "Java runtime/JDK",
                    "Install JDK 17+ and ensure `java` is on PATH.",
                ),
                command_req(
                    "mvn",
                    "Maven",
                    "Install Apache Maven and ensure `mvn` is on PATH.",
                ),
            ],
        },
        "csharp" => SdkPreflight {
            lang: "csharp",
            title: "C# / .NET SDK",
            bootstrap: format!("dotnet add package Udb.Client --version {UDB_PACKAGE_VERSION}"),
            requirements: vec![command_req(
                "dotnet",
                ".NET SDK",
                "Install .NET SDK 8+ from https://dotnet.microsoft.com/download.",
            )],
        },
        "php" => SdkPreflight {
            lang: "php",
            title: "PHP / Laravel SDK",
            bootstrap: format!("composer require fahara02/udb-laravel:^{UDB_PACKAGE_VERSION}"),
            requirements: vec![
                command_req(
                    "php",
                    "PHP CLI",
                    "Install PHP 8.1+ and ensure `php` is on PATH.",
                ),
                command_req(
                    "composer",
                    "Composer",
                    "Install Composer from https://getcomposer.org/.",
                ),
                php_extension_req(
                    "grpc",
                    RequirementKind::Required,
                    "Linux/macOS: `pecl install grpc` then add `extension=grpc.so`; Windows: download the matching PECL php_grpc.dll and add `extension=php_grpc.dll` to the active php.ini.",
                ),
                php_extension_req(
                    "protobuf",
                    RequirementKind::Recommended,
                    "Linux/macOS: `pecl install protobuf` then add `extension=protobuf.so`; Windows: download the matching PECL php_protobuf.dll and add `extension=php_protobuf.dll`. The Composer google/protobuf runtime works without it but is slower.",
                ),
            ],
        },
        "rust" => SdkPreflight {
            lang: "rust",
            title: "Rust SDK",
            bootstrap: format!("cargo add udb-client@{UDB_PACKAGE_VERSION}"),
            requirements: vec![
                command_req(
                    "cargo",
                    "Cargo (Rust)",
                    "Install Rust 1.88+ from https://rustup.rs/.",
                ),
                // Deliberately NOT a protoc requirement: `udb-client` vendors
                // protoc through `protoc-bin-vendored`, exactly as the broker
                // does, so a Rust consumer needs no system protobuf install.
            ],
        },
        _ => unreachable!("resolve_init_languages normalizes languages"),
    }
}

fn native_feature_preflight() -> SdkPreflight {
    SdkPreflight {
        lang: "native",
        title: "Native feature/toolchain preflight",
        bootstrap: "udb proto export --buf-yaml && buf generate && udb native doctor".to_string(),
        requirements: vec![
            command_req(
                "buf",
                "Buf CLI",
                "Install buf from https://buf.build/docs/installation, then rerun proto export/generation.",
            ),
            command_req_kind(
                "cmake",
                "CMake",
                RequirementKind::Recommended,
                "Install CMake and ensure it is on PATH; default Kafka/rdkafka builds use cmake-build.",
            ),
            command_req_kind(
                "perl",
                "Perl for vendored OpenSSL",
                RequirementKind::Recommended,
                "Install Strawberry Perl on Windows or system Perl on Linux/macOS; `--features webauthn` builds vendored OpenSSL through openssl-sys.",
            ),
            command_req_kind(
                "openssl",
                "OpenSSL CLI",
                RequirementKind::Recommended,
                "Install OpenSSL if you need certificate/key inspection; WebAuthn uses vendored OpenSSL but operators often need the CLI.",
            ),
            command_req_kind(
                "ffmpeg",
                "FFmpeg",
                RequirementKind::Recommended,
                "Install FFmpeg for native media/video transcode or caption pipelines before enabling those workloads.",
            ),
            command_req_kind(
                "ghz",
                "ghz gRPC load tester",
                RequirementKind::Recommended,
                "Install ghz from https://ghz.sh/ for scripts/native-load-test smoke and load checks.",
            ),
            command_req_kind(
                "docker",
                "Docker",
                RequirementKind::Recommended,
                "Install Docker Desktop or Docker Engine for local Postgres/Redis/Qdrant/MinIO/Kafka dependencies.",
            ),
            command_req_kind(
                "protoc",
                "protoc",
                RequirementKind::Recommended,
                "Install protoc if you use offline protobuf generation; buf-managed generation is preferred.",
            ),
        ],
    }
}

fn command_req(command: &'static str, name: &'static str, install: &'static str) -> SdkRequirement {
    command_req_kind(command, name, RequirementKind::Required, install)
}

fn command_req_kind(
    command: &'static str,
    name: &'static str,
    kind: RequirementKind,
    install: &'static str,
) -> SdkRequirement {
    SdkRequirement {
        name,
        ok: command_exists(command),
        kind,
        install,
    }
}

fn any_command_req(commands: &[&str], name: &'static str, install: &'static str) -> SdkRequirement {
    SdkRequirement {
        name,
        ok: commands.iter().any(|command| command_exists(command)),
        kind: RequirementKind::Required,
        install,
    }
}

fn php_extension_req(
    extension: &'static str,
    kind: RequirementKind,
    install: &'static str,
) -> SdkRequirement {
    SdkRequirement {
        name: extension,
        ok: php_extension_loaded(extension),
        kind,
        install,
    }
}

fn command_exists(command: &str) -> bool {
    let probe = if cfg!(windows) { "where" } else { "sh" };
    let mut cmd = ProcessCommand::new(probe);
    if cfg!(windows) {
        cmd.arg(command);
    } else {
        cmd.arg("-c")
            .arg(format!("command -v {command} >/dev/null 2>&1"));
    }
    cmd.output()
        .map(|out| out.status.success())
        .unwrap_or(false)
}

fn php_extension_loaded(extension: &str) -> bool {
    let output = ProcessCommand::new("php")
        .arg("-r")
        .arg(format!("exit(extension_loaded('{extension}') ? 0 : 1);"))
        .output();
    output.map(|out| out.status.success()).unwrap_or(false)
}

/// Print the RPC manifest (proto-derived) as JSON, grouped by service.
fn emit_manifest_json() -> i32 {
    let manifest = rpc_manifest();
    if manifest.is_empty() {
        eprintln!("sdk manifest: no RPCs found (build mismatch)");
        return 1;
    }
    let mut services: Vec<String> = manifest.iter().map(|r| r.service_full()).collect();
    services.sort();
    services.dedup();

    let service_objs: Vec<serde_json::Value> = services
        .iter()
        .map(|full| {
            let rpcs: Vec<serde_json::Value> = manifest
                .iter()
                .filter(|r| &r.service_full() == full)
                .map(rpc_to_json)
                .collect();
            serde_json::json!({ "service": full, "rpc_count": rpcs.len(), "rpcs": rpcs })
        })
        .collect();

    let doc = serde_json::json!({
        "udb_version": env!("CARGO_PKG_VERSION"),
        "protocol_version": udb::runtime::native_catalog::protocol_version(),
        "service_count": services.len(),
        "rpc_count": manifest.len(),
        // master-plan 10.6: per-backend ORM capability tier, derived at build
        // time from BackendKind::orm_tier() (a projection of BackendTier — no
        // parallel enum). Surfaced here so generators/tooling can embed it.
        "backend_orm_tiers": backend_orm_tiers_json(),
        "services": service_objs,
    });
    match serde_json::to_string_pretty(&doc) {
        Ok(text) => {
            println!("{text}");
            0
        }
        Err(err) => {
            eprintln!("sdk manifest: serialize: {err}");
            1
        }
    }
}

fn rpc_to_json(rpc: &RpcDescriptor) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert("method".to_string(), serde_json::json!(&rpc.method));
    obj.insert(
        "method_snake".to_string(),
        serde_json::json!(&rpc.method_snake),
    );
    obj.insert(
        "method_alias".to_string(),
        serde_json::json!(&rpc.method_alias),
    );
    obj.insert(
        "method_alias_snake".to_string(),
        serde_json::json!(&rpc.method_alias_snake),
    );
    obj.insert(
        "method_alias_camel".to_string(),
        serde_json::json!(&rpc.method_alias_camel),
    );
    obj.insert(
        "method_alias_pascal".to_string(),
        serde_json::json!(&rpc.method_alias_pascal),
    );
    obj.insert(
        "rest_operation_id".to_string(),
        serde_json::json!(&rpc.rest_operation_id),
    );
    obj.insert("input".to_string(), serde_json::json!(&rpc.input_short));
    obj.insert("input_pkg".to_string(), serde_json::json!(&rpc.input_pkg));
    obj.insert("output".to_string(), serde_json::json!(&rpc.output_short));
    obj.insert("output_pkg".to_string(), serde_json::json!(&rpc.output_pkg));
    obj.insert(
        "client_streaming".to_string(),
        serde_json::json!(rpc.client_streaming),
    );
    obj.insert(
        "server_streaming".to_string(),
        serde_json::json!(rpc.server_streaming),
    );
    obj.insert("kind".to_string(), serde_json::json!(rpc.kind()));
    obj.insert("path".to_string(), serde_json::json!(rpc.grpc_path()));
    obj.insert("http_verb".to_string(), serde_json::json!(&rpc.http_verb));
    obj.insert("http_path".to_string(), serde_json::json!(&rpc.http_path));
    obj.insert("http_body".to_string(), serde_json::json!(&rpc.http_body));
    obj.insert(
        "http_response_body".to_string(),
        serde_json::json!(&rpc.http_response_body),
    );
    obj.insert(
        "native_service_id".to_string(),
        serde_json::json!(&rpc.native_service_id),
    );
    obj.insert(
        "logical_service_id".to_string(),
        serde_json::json!(&rpc.logical_service_id),
    );
    obj.insert(
        "sdk_facade_name".to_string(),
        serde_json::json!(&rpc.sdk_facade_name),
    );
    obj.insert(
        "cli_scaffold_group".to_string(),
        serde_json::json!(&rpc.cli_scaffold_group),
    );
    obj.insert("auth_mode".to_string(), serde_json::json!(&rpc.auth_mode));
    obj.insert("roles".to_string(), serde_json::json!(&rpc.roles));
    obj.insert("scopes".to_string(), serde_json::json!(&rpc.scopes));
    obj.insert("policy_ref".to_string(), serde_json::json!(&rpc.policy_ref));
    obj.insert(
        "tenant_required".to_string(),
        serde_json::json!(rpc.tenant_required),
    );
    obj.insert(
        "tenant_field".to_string(),
        serde_json::json!(&rpc.tenant_field),
    );
    obj.insert(
        "project_field".to_string(),
        serde_json::json!(&rpc.project_field),
    );
    obj.insert(
        "credential_types".to_string(),
        serde_json::json!(&rpc.credential_types),
    );
    obj.insert(
        "requires_postgres".to_string(),
        serde_json::json!(rpc.requires_postgres),
    );
    obj.insert(
        "requires_redis".to_string(),
        serde_json::json!(rpc.requires_redis),
    );
    obj.insert(
        "requires_object_store".to_string(),
        serde_json::json!(rpc.requires_object_store),
    );
    obj.insert(
        "requires_kafka".to_string(),
        serde_json::json!(rpc.requires_kafka),
    );
    obj.insert(
        "requires_feature".to_string(),
        serde_json::json!(&rpc.requires_feature),
    );
    obj.insert(
        "default_enabled".to_string(),
        serde_json::json!(rpc.default_enabled),
    );
    obj.insert("surface".to_string(), serde_json::json!(&rpc.surface));
    obj.insert(
        "listener_kind".to_string(),
        serde_json::json!(&rpc.listener_kind),
    );
    obj.insert(
        "global_enablement_key".to_string(),
        serde_json::json!(&rpc.global_enablement_key),
    );
    obj.insert(
        "service_enablement_key".to_string(),
        serde_json::json!(&rpc.service_enablement_key),
    );
    obj.insert(
        "required_dependencies".to_string(),
        serde_json::json!(&rpc.required_dependencies),
    );
    obj.insert(
        "disabled_service_error_contract".to_string(),
        serde_json::json!(&rpc.disabled_service_error_contract),
    );
    obj.insert(
        "browser_safe".to_string(),
        serde_json::json!(rpc.browser_safe),
    );
    obj.insert(
        "server_only".to_string(),
        serde_json::json!(rpc.server_only),
    );
    obj.insert(
        "default_deadline_ms".to_string(),
        serde_json::json!(rpc.default_deadline_ms),
    );
    obj.insert(
        "default_max_attempts".to_string(),
        serde_json::json!(rpc.default_max_attempts),
    );
    obj.insert(
        "csrf_required".to_string(),
        serde_json::json!(rpc.csrf_required),
    );
    obj.insert(
        "internal_grpc_only".to_string(),
        serde_json::json!(rpc.internal_grpc_only),
    );
    obj.insert(
        "public_listener_allowed".to_string(),
        serde_json::json!(rpc.public_listener_allowed),
    );
    obj.insert(
        "control_plane_listener_allowed".to_string(),
        serde_json::json!(rpc.control_plane_listener_allowed),
    );
    obj.insert(
        "peer_listener_allowed".to_string(),
        serde_json::json!(rpc.peer_listener_allowed),
    );
    obj.insert(
        "operation_kind".to_string(),
        serde_json::json!(&rpc.operation_kind),
    );
    obj.insert("read_only".to_string(), serde_json::json!(rpc.read_only));
    obj.insert(
        "replay_safe".to_string(),
        serde_json::json!(rpc.replay_safe),
    );
    serde_json::Value::Object(obj)
}

/// List the language template directories available under `templates_dir`.
fn list_languages(templates_dir: &str) -> i32 {
    // T-1: fall back to the embedded templates when no on-disk dir exists.
    let root = match resolve_effective_templates_dir(templates_dir) {
        Ok(root) => root,
        Err(err) => {
            eprintln!("sdk list-langs: {err}");
            return 1;
        }
    };
    let root = root.as_path();
    if !root.is_dir() {
        eprintln!("sdk list-langs: template dir `{templates_dir}` not found");
        return 1;
    }
    let mut langs: Vec<String> = Vec::new();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) => {
            eprintln!("sdk list-langs: read `{templates_dir}`: {err}");
            return 1;
        }
    };
    for entry in entries.flatten() {
        if entry.path().is_dir() {
            langs.push(entry.file_name().to_string_lossy().to_string());
        }
    }
    langs.sort();
    if langs.is_empty() {
        println!("(no language templates under {templates_dir})");
    } else {
        for lang in &langs {
            println!("{lang}");
        }
    }
    0
}

/// Drive the generation FSM for one language or `all`. `entity_filter`, when
/// `Some`, scopes the rendered entity/repository models to a single entity
/// (used by `udb orm scaffold --entity`); `None` renders every entity exactly
/// as `udb sdk generate` always has.
fn generate(
    lang: &str,
    templates_dir: &str,
    out_dir: &str,
    selector: &SdkSelector,
    entity_filter: Option<&str>,
    output_mode: OutputMode,
) -> i32 {
    let mut fsm = Fsm::new();
    if let Err(err) = validate_entities_only(selector, lang) {
        return fsm.fail(err);
    }

    // ── Start ─▶ LoadManifest ───────────────────────────────────────────────
    if fsm.go(SdkGenState::LoadManifest).is_err() {
        return 1;
    }
    let full_manifest = rpc_manifest();
    if full_manifest.is_empty() {
        return fsm.fail("RPC manifest empty (descriptor-set build mismatch)".to_string());
    }
    // Apply CLI selectors (surface/service/native-only/deps/strict). With no
    // flags this is a clone of the full manifest — behavior is unchanged.
    let manifest = match apply_selectors(&full_manifest, selector) {
        Ok(filtered) => filtered,
        Err(err) => return fsm.fail(err),
    };
    // B1: source the ENTITY manifest from the consumer's own proto tree when
    // `--project-proto <dir>` is given (the RPC surface above stays UDB's). This is
    // what lets `udb sdk generate` emit typed repositories for a consumer's
    // entities instead of only UDB's embedded ones.
    let base_entities = if let Some(proto_root) = selector.project_proto.as_deref() {
        match entity_manifest_from_proto_dir(Path::new(proto_root)) {
            Ok(entities) => {
                fsm.note(format!(
                    "loaded {} consumer entity(ies) from --project-proto {proto_root}",
                    entities.len()
                ));
                entities
            }
            Err(err) => return fsm.fail(err),
        }
    } else {
        entity_manifest()
    };
    let entities = match select_entities(base_entities, entity_filter) {
        Ok(entities) => entities,
        Err(err) => return fsm.fail(err),
    };
    if let Err(err) = validate_repository_entities(&entities) {
        return fsm.fail(err);
    }
    if manifest.is_empty() {
        return fsm.fail(
            "selectors matched no RPCs — relax --surface/--service/--native-services".to_string(),
        );
    }
    if manifest.len() != full_manifest.len() {
        fsm.note(format!(
            "selectors retained {} of {} RPC(s)",
            manifest.len(),
            full_manifest.len()
        ));
    }
    if selector.include_deps {
        // Accepted but a documented no-op: see `apply_selectors` — proto asserts
        // no inter-service dependency edges to expand against.
        fsm.note(
            "--include-deps: no derivable inter-service edges; selection unchanged".to_string(),
        );
    }
    let service_count = manifest
        .iter()
        .map(|r| r.service_full())
        .collect::<BTreeSet<_>>()
        .len();
    fsm.note(format!(
        "{} RPC(s) across {service_count} service(s) from embedded descriptors",
        manifest.len()
    ));

    // ── LoadManifest ─▶ ResolveTemplates ────────────────────────────────────
    if fsm.go(SdkGenState::ResolveTemplates).is_err() {
        return 1;
    }
    // T-1: use the on-disk dir if present, else the embedded templates.
    let templates_root = match resolve_effective_templates_dir(templates_dir) {
        Ok(root) => root,
        Err(err) => return fsm.fail(err),
    };
    let templates_root = templates_root.as_path();
    if !templates_root.is_dir() {
        return fsm.fail(format!(
            "template dir `{templates_dir}` not found and no embedded templates available"
        ));
    }
    let langs = match resolve_langs(templates_root, lang) {
        Ok(langs) if !langs.is_empty() => langs,
        Ok(_) => {
            return fsm.fail(if lang == "all" {
                format!("no language templates under `{templates_dir}`")
            } else {
                format!("no template dir `{templates_dir}/{lang}`")
            });
        }
        Err(err) => return fsm.fail(err),
    };
    fsm.note(format!("languages: {}", langs.join(", ")));
    // Before any file is written: a missing Go toolchain must not leave half a run.
    if selector.project_proto.is_some()
        && langs.iter().any(|name| name == "go")
        && let Err(err) = gofmt_canonicalize("package check\n")
    {
        return fsm.fail(err);
    }

    // ── ResolveTemplates ─▶ Render ──────────────────────────────────────────
    if fsm.go(SdkGenState::Render).is_err() {
        return 1;
    }
    let scalars = base_scalars(&manifest, service_count);
    let mut output = GenerationOutput::new(output_mode);
    let mut total_rendered = 0usize;
    let mut total_copied = 0usize;
    let single_language = canonical_lang(lang) != "all";
    for lang_name in &langs {
        let lang_tmpl_dir = templates_root.join(lang_name);
        let lang_out_dir = language_out_dir(out_dir, lang_name, single_language);
        let nested = lang_out_dir.join(lang_name);
        if lang_out_dir == Path::new(out_dir) && nested.is_dir() {
            fsm.note(format!(
                "--out already ends in `{lang_name}`, so files go directly into it; `{}` may hold \
                 output of an earlier version",
                nested.to_string_lossy().replace('\\', "/")
            ));
        }
        let mut lang_scalars = scalars.clone();
        lang_scalars.push(("LANG".to_string(), lang_name.clone()));
        // `--entities-only`: the client tree beside the entities file is not needed,
        // because a consumer already imports the published SDK.
        let templated = if selector.entities_only || selector.per_package {
            Ok((0, 0))
        } else {
            render_language(
                &lang_tmpl_dir,
                &lang_out_dir,
                &manifest,
                &entities,
                &lang_scalars,
                &mut output,
            )
        };
        match templated {
            Ok((rendered, copied)) => {
                total_rendered += rendered;
                total_copied += copied;
                fsm.note(format!(
                    "{lang_name}: {rendered} rendered, {copied} copied → {}",
                    lang_out_dir.to_string_lossy().replace('\\', "/")
                ));
            }
            Err(err) => return fsm.fail(format!("{lang_name}: {err}")),
        }

        // B3: for `--project-proto` + Go, also emit a typed proto<->record
        // marshalling file INTO the consumer's package. Rendered directly (not via
        // the string-template engine) because it must aggregate file-level Go
        // imports of the consumer's own proto packages — which the per-entity block
        // expander cannot do. This is what deletes the hand-written marshalling
        // (protorecord, udb_record/udb_helpers, and the `map[string]any{…}` in each
        // repository).
        if selector.per_package {
            match emit_entity_groups(lang_name, &lang_out_dir, &entities, selector, &mut output) {
                Ok((written, notes)) => {
                    total_rendered += written;
                    for note in notes {
                        fsm.note(note);
                    }
                }
                Err(err) => return fsm.fail(err),
            }
            continue;
        }
        if selector.project_proto.is_some() {
            let leftover = existing_group_files(&lang_out_dir, lang_name);
            if !leftover.is_empty() {
                fsm.note(format!(
                    "{lang_name}: {} per-package file(s) from `--per-package` are still in the \
                     output folder; a run without that option does not update or remove them",
                    leftover.len()
                ));
            }
        }
        if selector.project_proto.is_some() && lang_name == "go" {
            let go_pkg = selector.go_package.as_deref().unwrap_or("udbentities");
            // Render + gofmt-canonicalize BEFORE writing, so a fail-closed (#3) or a
            // formatter failure (#8) leaves any prior file intact.
            let content = match render_go_entities_file_canonical(&entities, go_pkg) {
                Ok(content) => content,
                Err(err) => return fsm.fail(err),
            };
            let file_path = lang_out_dir.join("udb_entities_gen.go");
            if let Err(err) = output.emit(&file_path, content.as_bytes()) {
                return fsm.fail(err);
            }
            total_rendered += 1;
            fsm.note(format!(
                "go: typed entity marshalling → {}",
                file_path.to_string_lossy().replace('\\', "/")
            ));
        }
        // The TypeScript counterpart: typed rows, mappers, keys, column constants
        // and tables for the consumer's own entities.
        if selector.project_proto.is_some() && lang_name == "typescript" {
            let content = match render_ts_entities_file(&entities) {
                Ok(content) => content,
                Err(err) => return fsm.fail(err),
            };
            let file_path = lang_out_dir.join("udb_entities_gen.ts");
            if let Err(err) = output.emit(&file_path, content.as_bytes()) {
                return fsm.fail(err);
            }
            total_rendered += 1;
            fsm.note(format!(
                "typescript: typed entity tables → {}",
                file_path.to_string_lossy().replace('\\', "/")
            ));
        }
        if selector.project_proto.is_some() && lang_name == "python" {
            let content = match render_py_entities_file(&entities) {
                Ok(content) => content,
                Err(err) => return fsm.fail(err),
            };
            let file_path = lang_out_dir.join("udb_entities_gen.py");
            if let Err(err) = output.emit(&file_path, content.as_bytes()) {
                return fsm.fail(err);
            }
            total_rendered += 1;
            fsm.note(format!(
                "python: typed entity tables → {}",
                file_path.to_string_lossy().replace('\\', "/")
            ));
        }
    }

    if !output.stale.is_empty() {
        for path in &output.stale {
            eprintln!("sdk generate --check: missing or stale {}", path.display());
        }
        return fsm.fail(format!(
            "{} generated file(s) are missing or stale; regenerate with the same options",
            output.stale.len()
        ));
    }

    // ── Render ─▶ Completed ─────────────────────────────────────────────────
    if fsm.go(SdkGenState::Completed).is_err() {
        return 1;
    }
    if output_mode == OutputMode::Check {
        println!(
            "\nsdk generate --check: {} generated file(s) are current across {} language(s).",
            total_rendered + total_copied,
            langs.len()
        );
    } else {
        println!(
            "\nsdk generate {} — {total_rendered} file(s) rendered, {total_copied} copied across \
             {} language(s).\nRaw proto stubs are produced separately by `buf generate`.",
            fsm.state.as_str(),
            langs.len()
        );
    }
    0
}

/// `--out` is the SDK root and each language goes into `<out>/<lang>`. When one
/// language is asked for and `--out` already ends in its directory, that is the
/// directory, not `<out>/<lang>/<lang>`.
fn language_out_dir(out_dir: &str, lang_name: &str, single_language: bool) -> PathBuf {
    let out = Path::new(out_dir);
    if single_language && out.file_name().is_some_and(|name| name == lang_name) {
        out.to_path_buf()
    } else {
        out.join(lang_name)
    }
}

/// `--entities-only` names one file, which exists only for a consumer's protos in
/// Go, TypeScript and Python. Refuse anything else rather than write nothing and
/// report success.
fn validate_entities_only(selector: &SdkSelector, lang: &str) -> Result<(), String> {
    if !selector.only.is_empty() && !selector.per_package {
        return Err("--only names proto packages and requires --per-package".to_string());
    }
    if selector.per_package {
        if selector.project_proto.is_none() {
            return Err("--per-package requires --project-proto <dir>".to_string());
        }
        if !matches!(canonical_lang(lang), "go" | "typescript" | "python") {
            return Err(format!(
                "--per-package writes the entity files and requires --lang go, ts or python, \
                 got --lang {lang}"
            ));
        }
    }
    if !selector.entities_only {
        return Ok(());
    }
    if selector.project_proto.is_none() {
        return Err("--entities-only requires --project-proto <dir>".to_string());
    }
    if !matches!(canonical_lang(lang), "go" | "typescript" | "python") {
        return Err(format!(
            "--entities-only writes the udb_entities_gen file and requires --lang go, ts or \
             python, got --lang {lang}"
        ));
    }
    Ok(())
}

// ── One file per proto package (`--per-package`) ────────────────────────────
//
// A group is the proto package of an entity. Every file is a function of its own
// group only (plus the udb version), so changes to two different packages never
// touch the same file.

const GENERATED_BY: &str = "Code generated by `udb sdk generate --project-proto`. DO NOT EDIT.";
const GROUP_MARKER: &str = "UDB group: ";

fn comment_prefix(lang: &str) -> &'static str {
    if lang == "python" { "#" } else { "//" }
}

fn entity_file_extension(lang: &str) -> &'static str {
    match lang {
        "go" => "go",
        "typescript" => "ts",
        _ => "py",
    }
}

/// A proto package as part of a file name and identifier.
fn group_slug(group: &str) -> String {
    group.replace('.', "_")
}

fn group_file_name(group: &str, lang: &str) -> String {
    format!(
        "udb_entities_{}_gen.{}",
        group_slug(group),
        entity_file_extension(lang)
    )
}

/// The group a generated per-package file holds; `None` for any file that does not
/// start with UDB's own header and group line.
fn group_of_generated_file(text: &str) -> Option<String> {
    let mut lines = text.lines();
    let first = lines.next()?;
    let prefix = ["//", "#"]
        .into_iter()
        .find(|prefix| first == format!("{prefix} {GENERATED_BY}"))?;
    lines
        .next()?
        .strip_prefix(&format!("{prefix} {GROUP_MARKER}"))
        .map(|group| group.trim().to_string())
        .filter(|group| !group.is_empty())
}

/// The per-package files in `dir` that UDB wrote, by group.
fn existing_group_files(dir: &Path, lang: &str) -> BTreeMap<String, PathBuf> {
    let suffix = format!("_gen.{}", entity_file_extension(lang));
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeMap::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.starts_with("udb_entities_") || !name.ends_with(&suffix) {
                return None;
            }
            let text = std::fs::read_to_string(entry.path()).ok()?;
            let group = group_of_generated_file(&text)?;
            (name == group_file_name(&group, lang)).then(|| (group, entry.path()))
        })
        .collect()
}

/// The entities of each proto package, sorted, without the relations: a relation is
/// declared by another table, possibly of another package, and these files do not
/// use it, so it must not move this package's hash.
fn entity_groups(
    entities: &[EntityDescriptor],
) -> Result<BTreeMap<String, Vec<EntityDescriptor>>, String> {
    let mut groups: BTreeMap<String, Vec<EntityDescriptor>> = BTreeMap::new();
    for entity in entities {
        let group = entity.proto_package.trim();
        if group.is_empty() {
            return Err(format!(
                "entity `{}` has no proto package, so --per-package has no file to put it in; \
                 declare `package` in its proto file",
                entity.short_name
            ));
        }
        let mut entity = entity.clone();
        entity.relations = Vec::new();
        groups.entry(group.to_string()).or_default().push(entity);
    }
    let mut files: BTreeMap<String, &str> = BTreeMap::new();
    for (group, members) in &mut groups {
        members.sort_by(|a, b| {
            a.message_type
                .cmp(&b.message_type)
                .then_with(|| a.table.cmp(&b.table))
        });
        if let Some(other) = files.insert(group_slug(group).to_ascii_lowercase(), group) {
            return Err(format!(
                "the proto packages `{other}` and `{group}` would be written to the same file; \
                 rename one of them"
            ));
        }
    }
    Ok(groups)
}

/// Put the group line under the header and name the check that covers this file.
fn mark_group_file(content: &str, lang: &str, group: &str) -> Result<String, String> {
    let prefix = comment_prefix(lang);
    let Some((header, rest)) = content.split_once('\n') else {
        return Err("generated entity file has no header line".to_string());
    };
    let rest: Vec<String> = rest
        .split('\n')
        .map(|line| {
            if line.starts_with(&format!("{prefix} Verify freshness in CI:")) {
                format!(
                    "{prefix} Verify freshness in CI: `udb sdk generate --project-proto <dir> --per-package --check`"
                )
            } else {
                line.to_string()
            }
        })
        .collect();
    Ok(format!(
        "{header}\n{prefix} {GROUP_MARKER}{group}\n{}",
        rest.join("\n")
    ))
}

/// What every per-package Go file shares. It depends on the udb version and the Go
/// package name only.
fn render_go_shared_file(package: &str) -> Result<String, String> {
    let mut out = format!(
        "// {GENERATED_BY}\n\
         //\n\
         // udb {UDB_PACKAGE_VERSION} · shared by the per-package entity files\n\n\
         package {package}\n\n\
         import (\n\
         \t\"encoding/base64\"\n\
         \t\"encoding/json\"\n\
         \t\"fmt\"\n\
         \t\"strconv\"\n\
         \t\"time\"\n\n\
         \t\"google.golang.org/protobuf/encoding/protojson\"\n\
         \t\"google.golang.org/protobuf/proto\"\n\
         \t\"google.golang.org/protobuf/reflect/protoreflect\"\n\
         )\n\n"
    );
    out.push_str(GO_UDB_COLUMN_TYPE);
    out.push_str(&go_coercion_helpers(true, true));
    gofmt_canonicalize(&out)
}

/// Write (or check) one entity file per proto package. Returns the number of files
/// rendered and what to tell the caller.
fn emit_entity_groups(
    lang: &str,
    dir: &Path,
    entities: &[EntityDescriptor],
    selector: &SdkSelector,
    output: &mut GenerationOutput,
) -> Result<(usize, Vec<String>), String> {
    let groups = entity_groups(entities)?;
    let existing = existing_group_files(dir, lang);
    let only: BTreeSet<&str> = selector.only.iter().map(String::as_str).collect();
    let known: BTreeSet<&str> = groups
        .keys()
        .chain(existing.keys())
        .map(String::as_str)
        .collect();
    let unknown: Vec<&str> = only.difference(&known).copied().collect();
    if !unknown.is_empty() {
        return Err(format!(
            "--only names unknown proto package(s) {}; known: {}",
            unknown.join(", "),
            known.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    let wanted = |group: &str| only.is_empty() || only.contains(group);
    let go_package = selector.go_package.as_deref().unwrap_or("udbentities");
    let single = dir.join(format!("udb_entities_gen.{}", entity_file_extension(lang)));
    let single_text = std::fs::read_to_string(&single).unwrap_or_default();
    let single_is_ours = single_text.lines().next()
        == Some(format!("{} {GENERATED_BY}", comment_prefix(lang)).as_str());

    if !only.is_empty() {
        // The other files stay as they are, so they must already be complete and,
        // in Go, fit the shared file this run writes.
        let missing: Vec<&str> = groups
            .keys()
            .map(String::as_str)
            .filter(|group| !wanted(group) && !existing.contains_key(*group))
            .collect();
        let unsplit =
            single_is_ours && (lang != "go" || single_text.contains("const GeneratedManifestHash"));
        if unsplit || !missing.is_empty() {
            return Err(format!(
                "--only needs the output to be split already ({}); run once with --per-package \
                 and without --only",
                if unsplit {
                    format!("{} still holds every package", single.display())
                } else {
                    format!("no file yet for {}", missing.join(", "))
                }
            ));
        }
        if lang == "go" {
            let package_line = format!("package {go_package}");
            for (group, path) in existing.iter().filter(|(group, _)| !wanted(group)) {
                let text = std::fs::read_to_string(path)
                    .map_err(|err| format!("read {}: {err}", path.display()))?;
                if committed_generator_version(&text).as_deref() != Some(UDB_PACKAGE_VERSION)
                    || !text.lines().any(|line| line.trim_end() == package_line)
                {
                    return Err(format!(
                        "the file of `{group}` was generated by another udb version or for \
                         another --go-package; regenerate every package (run without --only)"
                    ));
                }
            }
        }
    }

    // Render everything first: a refusal leaves the earlier files as they were.
    let mut files: Vec<(PathBuf, String)> = Vec::new();
    for (group, members) in groups.iter().filter(|(group, _)| wanted(group)) {
        let content = match lang {
            "go" => gofmt_canonicalize(&mark_group_file(
                &render_go_entity_code(members, go_package, Some(group.as_str()))?,
                lang,
                group,
            )?)?,
            "typescript" => mark_group_file(&render_ts_entities_file(members)?, lang, group)?,
            _ => mark_group_file(&render_py_entities_file(members)?, lang, group)?,
        };
        files.push((dir.join(group_file_name(group, lang)), content));
    }
    if lang == "go" {
        files.push((single.clone(), render_go_shared_file(go_package)?));
    }

    let mut notes = Vec::new();
    for (path, content) in &files {
        output.emit(path, content.as_bytes())?;
        notes.push(format!(
            "{lang}: {}",
            path.to_string_lossy().replace('\\', "/")
        ));
    }
    let mut gone: Vec<&PathBuf> = existing
        .iter()
        .filter(|(group, _)| wanted(group) && !groups.contains_key(*group))
        .map(|(_, path)| path)
        .collect();
    // Go reuses the single file's name for the shared file.
    if lang != "go" && only.is_empty() && single_is_ours {
        gone.push(&single);
    }
    for path in gone {
        output.remove(path)?;
        notes.push(format!(
            "{lang}: no entity left for {}",
            path.to_string_lossy().replace('\\', "/")
        ));
    }
    Ok((files.len(), notes))
}

/// B3: render a self-contained Go file of TYPED marshalling for the consumer's
/// entities. Emits, per entity, `<Entity>ToUDBRecord(*T) (map[string]any, error)` and
/// `<Entity>FromUDBRow(row) (*T, error)`, plus a small set of once-per-file
/// coercion helpers. Derived entirely from [`EntityColumnDescriptor`] (B2). This
/// replaces a consumer's hand-written proto<->record conversion. Correctness of
/// the GENERATED Go is verified by the litmus compile (`go build` on the output);
/// the Rust here is the emitter.
///
/// Returns `Err` (FAILS CLOSED) when an entity has a field with no column
/// round-trip — a message stored in a non-JSON column — rather than silently
/// omitting it, and when an entity has no (or an unparseable) Go
/// `language_classes` entry, which used to drop the entity from the file with
/// no error. Every other shape is emitted inline or through the reflective
/// field codec; nothing is skipped.
fn entity_manifest_hash(entities: &[EntityDescriptor]) -> String {
    use sha2::{Digest, Sha256};
    let mut sorted: Vec<&EntityDescriptor> = entities.iter().collect();
    sorted.sort_by(|a, b| a.message_type.cmp(&b.message_type));
    let canonical = serde_json::to_string(&sorted).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(canonical.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// Protos in one folder may name the same Go import differently, and two imports may
/// share a name. A Go file imports a path once under one name, so settle that first:
/// the lexically first alias a path was given, and a numbered one on a collision.
fn entities_with_settled_go_aliases(entities: &[EntityDescriptor]) -> Vec<EntityDescriptor> {
    let mut given: BTreeMap<String, String> = BTreeMap::new();
    let mut note = |token: Option<&str>| {
        if let Some((path, alias, _)) = token.and_then(parse_go_type) {
            given
                .entry(path)
                .and_modify(|current| {
                    if alias < *current {
                        current.clone_from(&alias);
                    }
                })
                .or_insert(alias);
        }
    };
    for entity in entities {
        note(entity.language_classes.get("go").map(String::as_str));
        for column in &entity.columns {
            note(column.enum_go_import.as_deref());
            note(column.predicate_go_import.as_deref());
        }
    }
    let mut taken: BTreeMap<String, String> = BTreeMap::new();
    let mut settled: BTreeMap<String, String> = BTreeMap::new();
    for (path, alias) in given {
        let mut unique = alias.clone();
        let mut suffix = 2;
        while taken.contains_key(&unique) {
            unique = format!("{alias}{suffix}");
            suffix += 1;
        }
        taken.insert(unique.clone(), path.clone());
        settled.insert(path, unique);
    }
    let settle = |token: &str| -> String {
        match parse_go_type(token) {
            Some((path, _, type_name)) => {
                format!("{path};{}.{type_name}", settled[&path])
            }
            None => token.to_string(),
        }
    };
    entities
        .iter()
        .cloned()
        .map(|mut entity| {
            if let Some(token) = entity.language_classes.get("go").cloned() {
                entity
                    .language_classes
                    .insert("go".to_string(), settle(&token));
            }
            for column in &mut entity.columns {
                column.enum_go_import = column.enum_go_import.as_deref().map(&settle);
                column.predicate_go_import = column.predicate_go_import.as_deref().map(&settle);
            }
            entity
        })
        .collect()
}

fn render_go_entities_file(entities: &[EntityDescriptor], package: &str) -> Result<String, String> {
    render_go_entity_code(entities, package, None)
}

/// `group` is the proto package when the file is one of several: the helpers and the
/// `UDBColumn` type then live in the shared file, and the hash constant is named for
/// the group, so that no two files declare the same name.
fn render_go_entity_code(
    entities: &[EntityDescriptor],
    package: &str,
    group: Option<&str>,
) -> Result<String, String> {
    let entities = entities_with_settled_go_aliases(entities);
    let entities = entities.as_slice();
    // First pass: which entities are renderable + what imports/helpers are needed.
    let mut proto_imports: BTreeMap<String, String> = BTreeMap::new();
    let mut needs_time = false;
    let mut needs_timestamppb = false;
    let mut needs_strings = false;
    let mut needs_json_message = false;
    let mut renderable: Vec<(&EntityDescriptor, String, String)> = Vec::new();
    for entity in entities {
        let Some(go_type) = entity
            .language_classes
            .get("go")
            .filter(|value| !value.trim().is_empty())
        else {
            return Err(format!(
                "entity {} has no Go language class, so no typed Go code can be generated for it; \
                 set `option go_package = \"<import path>;<package>\"` in its proto file (the \
                 manifest records it as language_classes[\"go\"] = \"<import path>;<package>.{}\")",
                entity.message_type, entity.short_name
            ));
        };
        let Some((path, alias, type_name)) = parse_go_type(go_type) else {
            return Err(format!(
                "entity {} has an unparseable Go language class {go_type:?}; expected \
                 \"<import path>;<package>.<Type>\" (from the proto file's go_package option)",
                entity.message_type
            ));
        };
        proto_imports.insert(path, alias.clone());
        for column in &entity.columns {
            // Reflective fields need no inline type imports. Keep this scan in
            // step with the emit arms or the generated file will not compile.
            if !column.declared_in_proto
                || column.is_array
                || !column.oneof_group.is_empty()
                || is_complex_map_column(column)
            {
                continue;
            }
            if is_message_json_column(column) {
                needs_json_message = true;
            }
            if is_go_timestamp(&column.proto_type) {
                needs_time = true;
                needs_timestamppb = true;
            }
            if !column.enum_values.is_empty() {
                // Text enum storage without declared CHECK values trims the prefix
                // (the short token) when the type is known; with declared values it
                // goes through `udbclient.EnumText`. Numeric enum storage and
                // unresolved types use the codec.
                let qualifiable = !column.enum_cross_package || column.enum_go_import.is_some();
                if qualifiable && go_enum_text_column(column) && column.check_values.is_empty() {
                    needs_strings = true;
                }
                // A qualifiable cross-package enum imports its OWN Go package so the
                // read path can name its `<Type>_value` map and cast the value.
                if column.enum_cross_package
                    && let Some((enum_path, enum_alias, _)) =
                        column.enum_go_import.as_deref().and_then(parse_go_type)
                {
                    proto_imports.insert(enum_path, enum_alias);
                }
            }
        }
        renderable.push((entity, alias, type_name));
    }

    // FAIL CLOSED before emitting anything. Repeated fields, maps and enums
    // from another package go through the reflective field codec
    // (`udbclient.EncodeField` / `DecodeField`), so every remaining shape has a
    // round-trip except a message stored in a column that is not JSON: there
    // is no column value to hold it, and dropping it would lose data silently.
    for (entity, alias, _) in &renderable {
        if !entity.unique_key_errors.is_empty() {
            return Err(format!(
                "entity `{}`: {}",
                entity.short_name,
                entity.unique_key_errors.join("; ")
            ));
        }
        for column in &entity.columns {
            if column.declared_in_proto
                && !column.is_array
                && !(column.is_json || column.is_jsonb)
                && !is_go_timestamp(&column.proto_type)
                && column.enum_values.is_empty()
                && go_map_types(&column.proto_type).is_none()
                && matches!(go_scalar_kind(&column.proto_type), GoScalar::Unknown)
            {
                return Err(format!(
                    "entity `{}`: field `{}` is a message ({}) stored in a {} column. A message \
                     needs a JSON/JSONB column (set `sql_type: \"JSONB\"` on its pg_column), or \
                     flatten it into scalar fields.",
                    entity.short_name, column.field_name, column.proto_type, column.sql_type,
                ));
            }
            if column.declared_in_proto {
                let (_, imports) = go_predicate_type(column, entity, alias)?;
                for (path, imported_alias) in imports {
                    if path == "google.golang.org/protobuf/types/known/timestamppb" {
                        needs_timestamppb = true;
                    } else {
                        proto_imports.insert(path, imported_alias);
                    }
                }
            }
        }
    }

    // W3 (tip 9): the semantic input stamp — a sha256 over the canonical
    // serialization of the (sorted) entity descriptors. Regenerating from
    // identical protos is byte-identical; any proto change moves the hash. The
    // udb version line is informational (protoc-gen-go's lesson: don't make
    // toolchain bumps churn every file — the HASH is the contract).
    let manifest_hash = entity_manifest_hash(entities);

    let mut out = String::new();
    out.push_str(&format!(
        "// Code generated by `udb sdk generate --project-proto`. DO NOT EDIT.\n\
         //\n\
         // udb {} · project-proto manifest sha256: {manifest_hash}\n\
         // Verify freshness in CI: `udb sdk diff --project-proto <dir> --against <this file>`\n\
         //\n",
        env!("CARGO_PKG_VERSION"),
    ));
    out.push_str(
        "// Typed UDB record marshalling for your entities. Replaces hand-written\n\
         // proto <-> map[string]any conversion (e.g. protorecord, udb_record.go,\n\
         // udb_helpers.go, and the `map[string]any{…}` in each repository).\n\
         //\n\
         // NULL handling — read this before using the full-record write path:\n\
         //   * proto3 `optional` fields have explicit presence (a pointer). Unset\n\
         //     means the key is OMITTED from the record, so the column keeps its\n\
         //     SQL NULL.\n\
         //   * A NULLABLE string WITHOUT `optional` cannot express \"unset\" in Go —\n\
         //     \"\" and unset are the same value. To avoid silently replacing SQL\n\
         //     NULL with \"\" (unique indexes treat two \"\"s as duplicates while two\n\
         //     NULLs coexist, and format CHECKs reject \"\"), an empty string is\n\
         //     OMITTED from the record too.\n\
         //   * So: to store a genuine empty string, declare the field `optional`\n\
         //     (or NOT NULL). Otherwise \"\" is indistinguishable from NULL here.\n\n",
    );
    out.push_str(&format!("package {package}\n\n"));

    // Imports (std first, then the consumer's proto packages, deterministic order).
    // The always-emitted coercion helpers reference encoding/base64 (bytes),
    // encoding/json (json.Number / JSON columns), fmt (fail-closed errors) and
    // strconv (unsigned parse), so those std imports are always present and used.
    out.push_str("import (\n");
    out.push_str("\t\"context\"\n");
    out.push_str("\t\"encoding/base64\"\n");
    out.push_str("\t\"encoding/json\"\n");
    out.push_str("\t\"fmt\"\n");
    out.push_str("\t\"strconv\"\n");
    if needs_strings {
        out.push_str("\t\"strings\"\n");
    }
    if needs_time {
        out.push_str("\t\"time\"\n");
    }
    out.push_str("\n\t\"github.com/fahara02/udb/sdk/go/udbclient\"\n");
    if !proto_imports.is_empty() || needs_timestamppb || needs_json_message {
        out.push('\n');
    }
    // The protobuf reflection imports serve only the shared helper.
    if needs_json_message && group.is_none() {
        out.push_str("\t\"google.golang.org/protobuf/encoding/protojson\"\n");
        out.push_str("\t\"google.golang.org/protobuf/proto\"\n");
        out.push_str("\t\"google.golang.org/protobuf/reflect/protoreflect\"\n");
    }
    if needs_timestamppb {
        out.push_str("\t\"google.golang.org/protobuf/types/known/timestamppb\"\n");
    }
    for (path, alias) in &proto_imports {
        out.push_str(&format!("\t{alias} \"{path}\"\n"));
    }
    out.push_str(")\n\n");
    if group.is_some() {
        // Which of the standard imports a package's entities use depends on their
        // columns; a blank reference keeps each file compiling on its own.
        out.push_str(
            "var (\n\t_ = context.Background\n\t_ = base64.StdEncoding\n\t_ = json.Marshal\n\t_ = fmt.Errorf\n\t_ = strconv.Itoa\n",
        );
        if needs_strings {
            out.push_str("\t_ = strings.TrimPrefix\n");
        }
        if needs_time {
            out.push_str("\t_ = time.Parse\n");
        }
        if needs_timestamppb {
            out.push_str("\t_ = timestamppb.New\n");
        }
        out.push_str(")\n\n");
    }

    for (entity, alias, type_name) in &renderable {
        let qualified = format!("{alias}.{type_name}");
        // ── ToUDBRecord (write path) ──────────────────────────────────────────
        out.push_str(&format!(
            "// {name}ToUDBRecord converts a *{qualified} into a UDB record. It returns\n\
             // an error when a column cannot be encoded (a message-valued JSON\n\
             // column whose protojson encoding fails), so a write never silently\n\
             // drops a field.\n\
             func {name}ToUDBRecord(m *{qualified}) (map[string]any, error) {{\n\
             \tif m == nil {{\n\t\treturn nil, nil\n\t}}\n\tr := map[string]any{{}}\n",
            name = entity.short_name,
        ));
        for column in &entity.columns {
            // Broker-injected audit columns (created_at/…) have no getter on the
            // consumer's message — the broker fills their defaults server-side.
            if !column.declared_in_proto {
                continue;
            }
            out.push_str(&go_to_record_stmt(column));
        }
        out.push_str("\treturn r, nil\n}\n\n");

        // ── FromUDBRow (read path) ────────────────────────────────────────────
        out.push_str(&format!(
            "// {name}FromUDBRow converts a UDB row into a *{qualified}. A value that\n\
             // cannot be decoded into its message field fails the read (the row is\n\
             // rejected) instead of silently decoding to a zero value.\n\
             func {name}FromUDBRow(row map[string]any) (*{qualified}, error) {{\n\
             {redacted}\tm := &{qualified}{{}}\n",
            name = entity.short_name,
            redacted = {
                let protected: Vec<String> = entity
                    .columns
                    .iter()
                    .filter(|column| {
                        column.declared_in_proto && (column.is_pii || column.is_encrypted)
                    })
                    .map(|column| format!("{:?}", column.field_name))
                    .collect();
                if protected.is_empty() {
                    String::new()
                } else {
                    format!(
                        "\trow = udbWithoutRedacted(row, {})\n",
                        protected.join(", ")
                    )
                }
            },
        ));
        for column in &entity.columns {
            if !column.declared_in_proto {
                continue;
            }
            out.push_str(&go_from_row_stmt(column, alias));
        }
        out.push_str("\treturn m, nil\n}\n\n");
    }

    // W3: machine-checkable stamp — code can assert the generated layer
    // matches the protos it was built from.
    out.push_str(&format!(
        "// GeneratedManifestHash is the sha256 of the entity manifest this file\n\
         // was generated from (see the header). Assert it in tests to catch a\n\
         // stale generated layer at build time.\n\
         const {constant} = \"{manifest_hash}\"\n\n",
        constant = match group {
            Some(group) => format!("{}ManifestHash", go_pascal(&group_slug(group))),
            None => "GeneratedManifestHash".to_string(),
        },
    ));

    // W6 (tip 8): the column-policy table AS DATA — the same facts the
    // marshalling above bakes into behavior, published for consumer policy
    // code and linters (Prisma-DMMF-style). One struct type per file.
    // Emitted WITHOUT hand-alignment padding (single space after each field name):
    // the write-site gofmt canonicalization (#8) column-aligns the fields, so
    // reproducing gofmt's alignment here by hand would only risk drifting from it.
    if group.is_none() {
        out.push_str(GO_UDB_COLUMN_TYPE);
    }
    for (entity, _, _) in &renderable {
        out.push_str(&format!(
            "// {name}Columns is the column-policy table for {name}.\n\
             var {name}Columns = map[string]UDBColumn{{\n",
            name = entity.short_name,
        ));
        for column in &entity.columns {
            let blind_index = column_blind_index(entity, column);
            let tokens = if column.enum_values.is_empty() {
                "nil".to_string()
            } else {
                format!(
                    "[]string{{{}}}",
                    column
                        .enum_values
                        .iter()
                        .map(|token| format!("{token:?}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            out.push_str(&format!(
                "\t{key:?}: {{SQLType: {sql:?}, NotNull: {not_null}, HasPresence: {presence}, \
                 IsArray: {array}, JSON: {json}, JSONB: {jsonb}, ExcludeFromInsert: {excl}, \
                 PII: {pii}, Encrypted: {enc}, BlindIndex: {bidx:?}, EnumTokens: {tokens}, \
                 DeclaredInProto: {declared}}},\n",
                key = column.field_name,
                sql = column.sql_type,
                not_null = column.not_null,
                presence = column.has_presence,
                array = column.is_array,
                json = column.is_json,
                jsonb = column.is_jsonb,
                excl = column.exclude_from_insert,
                pii = column.is_pii,
                enc = column.is_encrypted,
                bidx = blind_index,
                declared = column.declared_in_proto,
            ));
        }
        out.push_str("}\n\n");
    }

    // W8 (tip 6): typed repositories on the new surface — List/Get compose
    // SelectPage/Select with the typed decode above; the guarded writes
    // delegate to the SDK's CAS verbs. Kills the hand-written per-entity
    // data-access layer (filters, paging, tenant threading, CAS plumbing).
    out.push_str("// ── Typed repositories (generated) ───────────────────────────────────\n\n");
    for (entity, alias, type_name) in &renderable {
        let name = &entity.short_name;
        let qualified = format!("{alias}.{type_name}");
        let keys = entity
            .primary_keys
            .iter()
            .map(|k| format!("{k:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!(
"// {name}Repo is a typed data-access layer for {name}: paged typed lists,\n\
// typed point reads, and CAS-guarded writes — zero hand-written glue.\n\
type {name}Repo struct {{ E *udbclient.Entity }}\n\n\
// New{name}Repo binds a UDB client to typed {name} access.\n\
func New{name}Repo(c *udbclient.Client) {name}Repo {{\n\
\treturn {name}Repo{{E: c.Entity({fqn:?}, udbclient.Key({keys}))}}\n\
}}\n\n\
// List pages through rows matching where, decoded to typed messages. A row that\n\
// fails to decode fails the whole page (no partially-zeroed results). hasMore\n\
// reports a full page: keep paging with the returned token. For the number of\n\
// matching rows use SelectPage with PageOptions.IncludeTotal.\n\
func (r {name}Repo) List(ctx context.Context, where map[string]any, opts udbclient.PageOptions) ([]*{qualified}, string, bool, error) {{\n\
\tpage, err := r.E.SelectPage(ctx, where, opts)\n\
\tif err != nil {{\n\t\treturn nil, \"\", false, err\n\t}}\n\
\tout := make([]*{qualified}, 0, len(page.Rows))\n\
\tfor _, row := range page.Rows {{\n\
\t\titem, err := {name}FromUDBRow(row)\n\
\t\tif err != nil {{\n\t\t\treturn nil, \"\", false, err\n\t\t}}\n\
\t\tout = append(out, item)\n\t}}\n\
\treturn out, page.NextPageToken, page.HasMore, nil\n\
}}\n\n\
// Count returns how many rows match where.\n\
func (r {name}Repo) Count(ctx context.Context, where map[string]any) (int64, error) {{\n\
\tpage, err := r.E.SelectPage(ctx, where, udbclient.PageOptions{{Limit: 1, IncludeTotal: true}})\n\
\tif err != nil {{\n\t\treturn 0, err\n\t}}\n\
\treturn page.ExactTotal, nil\n\
}}\n\n\
// Get returns the single row identified by its FULL primary key. where must pin\n\
// every primary-key column by equality; a partial key is rejected before the RPC\n\
// (use FindFirst for an arbitrary-filter lookup). Returns (nil, nil) when absent,\n\
// and a cardinality error if the key somehow matches more than one row.\n\
func (r {name}Repo) Get(ctx context.Context, where map[string]any) (*{qualified}, error) {{\n\
\tfor _, pk := range []string{{{keys}}} {{\n\
\t\tif _, ok := where[pk]; !ok {{\n\
\t\t\treturn nil, fmt.Errorf({get_pk_msg:?}, pk)\n\t\t}}\n\t}}\n\
\tpage, err := r.E.SelectPage(ctx, where, udbclient.PageOptions{{Limit: 2}})\n\
\tif err != nil {{\n\t\treturn nil, err\n\t}}\n\
\tif len(page.Rows) == 0 {{\n\t\treturn nil, nil\n\t}}\n\
\tif len(page.Rows) > 1 {{\n\
\t\treturn nil, fmt.Errorf({get_card_msg:?}, len(page.Rows))\n\t}}\n\
\treturn {name}FromUDBRow(page.Rows[0])\n\
}}\n\n\
// FindFirst returns the first row matching an ARBITRARY filter (not necessarily\n\
// the primary key), or (nil, nil) when none match. Use Get for a primary-key\n\
// point read with a cardinality guarantee.\n\
func (r {name}Repo) FindFirst(ctx context.Context, where map[string]any) (*{qualified}, error) {{\n\
\tpage, err := r.E.SelectPage(ctx, where, udbclient.PageOptions{{Limit: 1}})\n\
\tif err != nil {{\n\t\treturn nil, err\n\t}}\n\
\tif len(page.Rows) == 0 {{\n\t\treturn nil, nil\n\t}}\n\
\treturn {name}FromUDBRow(page.Rows[0])\n\
}}\n\n\
// UpdateGuarded is a CAS partial update: SET only changes on the rows matched\n\
// by where, only if expected still equals the current row. An empty expected map\n\
// is rejected before the RPC — a guarded update must never silently degrade into\n\
// an unconditional one (use Update for that).\n\
func (r {name}Repo) UpdateGuarded(ctx context.Context, where, changes, expected map[string]any) error {{\n\
\tif len(expected) == 0 {{\n\
\t\treturn fmt.Errorf({upd_cas_msg:?})\n\t}}\n\
\t_, err := r.E.Update(ctx, where, changes, udbclient.WithUpdateExpected(expected))\n\
\treturn err\n\
}}\n\n\
// DeleteGuarded deletes the matched row only if expected still equals it. An\n\
// empty expected map is rejected before the RPC (use Delete for an unconditional\n\
// delete).\n\
func (r {name}Repo) DeleteGuarded(ctx context.Context, where, expected map[string]any) error {{\n\
\tif len(expected) == 0 {{\n\
\t\treturn fmt.Errorf({del_cas_msg:?})\n\t}}\n\
\t_, err := r.E.Delete(ctx, where, udbclient.WithDeleteExpected(expected))\n\
\treturn err\n\
}}\n\n",
            fqn = entity.message_type,
            get_pk_msg = format!(
                "{name}.Get: primary key %q missing from filter; use FindFirst for a partial-key lookup"
            ),
            get_card_msg = format!(
                "{name}.Get: primary key matched %d rows, expected at most 1"
            ),
            upd_cas_msg = format!(
                "{name}.UpdateGuarded: expected precondition is empty; refusing to run an unconditional update"
            ),
            del_cas_msg = format!(
                "{name}.DeleteGuarded: expected precondition is empty; refusing to run an unconditional delete"
            ),
        ));
    }

    // Typed stores on the generic udbclient.Table: one constructor and one
    // primary-key struct per entity, so callers address rows with a typed key
    // instead of a map, and the store layer itself is udb's, not the app's.
    out.push_str("// ── Typed stores and keys (generated) ──────────────────────────────\n\n");
    for (entity, alias, type_name) in &renderable {
        out.push_str(&render_go_table_and_key(
            entity,
            &format!("{alias}.{type_name}"),
            alias,
        )?);
    }

    if group.is_none() {
        out.push_str(&go_coercion_helpers(needs_time, needs_json_message));
    }
    Ok(out)
}

const GO_UDB_COLUMN_TYPE: &str = "// UDBColumn describes one column's write/read policy facts, generated from\n\
         // the proto + manifest truth. Consumers build policy-shaped writes on\n\
         // this instead of maintaining tribal knowledge per repository.\n\
         type UDBColumn struct {\n\
         \tSQLType string\n\
         \tNotNull bool\n\
         \tHasPresence bool\n\
         \tIsArray bool\n\
         \tJSON bool\n\
         \tJSONB bool\n\
         \tExcludeFromInsert bool\n\
         \tPII bool\n\
         \tEncrypted bool\n\
         \t// BlindIndex names the filterable HMAC sibling column (empty = none).\n\
         \tBlindIndex string\n\
         \tEnumTokens []string\n\
         \t// DeclaredInProto is false for broker-injected audit columns — they\n\
         \t// have no getter and are server-populated.\n\
         \tDeclaredInProto bool\n\
         }\n\n";

/// Typed row keys and predicates reuse the public Table/descriptor codec.
fn render_go_table_and_key(
    entity: &EntityDescriptor,
    qualified: &str,
    alias: &str,
) -> Result<String, String> {
    let name = &entity.short_name;
    let mut out = format!(
        "// {name}TableName is the table {name} is stored in.\nconst {name}TableName = {:?}\n\n",
        entity.table
    );
    out.push_str(&format!(
        "// {name}Table is the typed store for {name}.\nfunc {name}Table(u *udbclient.Udb) *udbclient.Table[*{qualified}] {{\n\treturn udbclient.TableOf[*{qualified}](u)\n}}\n\n"
    ));
    // Column names as compile-checked identifiers, for Patch, Fields, OrderBy,
    // filters and expected values: a renamed or removed column fails the build.
    let mut column_fields = std::collections::BTreeSet::new();
    let columns: Vec<(String, &str)> = entity
        .columns
        .iter()
        .filter(|column| column.declared_in_proto)
        .map(|column| (go_pascal(&column.field_name), column.field_name.as_str()))
        .filter(|(identifier, _)| column_fields.insert(identifier.clone()))
        .collect();
    if !columns.is_empty() {
        out.push_str(&format!(
            "// {name}Column names the columns of {name}, for example in\n// {name}Table(u).Patch(ctx, key, udbclient.Record{{{name}Column.{}: value}}).\nvar {name}Column = struct {{\n",
            columns[0].0
        ));
        for (identifier, _) in &columns {
            out.push_str(&format!("\t{identifier} string\n"));
        }
        out.push_str("}{\n");
        for (identifier, field) in &columns {
            out.push_str(&format!("\t{identifier}: {field:?},\n"));
        }
        out.push_str("}\n\n");
    }
    let mut emitted = std::collections::BTreeSet::new();
    let keys = std::iter::once((format!("{name}Key"), &entity.primary_keys)).chain(
        entity.unique_keys.iter().map(|key| {
            (
                format!(
                    "{name}By{}",
                    key.iter().map(|field| go_pascal(field)).collect::<String>()
                ),
                key,
            )
        }),
    );
    for (type_name, key) in keys {
        if !emitted.insert(type_name.clone()) {
            return Err(format!(
                "entity `{name}`: generated key name {type_name:?} is ambiguous"
            ));
        }
        let mut fields = String::new();
        let mut entries = Vec::new();
        let mut field_names = std::collections::BTreeSet::new();
        for field in key {
            let matches: Vec<_> = entity
                .columns
                .iter()
                .filter(|column| {
                    column.column_name.eq_ignore_ascii_case(field)
                        || column.field_name.eq_ignore_ascii_case(field)
                })
                .collect();
            if matches.len() != 1 {
                return Err(format!(
                    "entity `{name}`: key column {field:?} resolves to {} declared fields",
                    matches.len()
                ));
            }
            let column = matches[0];
            if !column.declared_in_proto
                || column.is_array
                || is_complex_map_column(column)
                || go_map_types(&column.proto_type).is_some()
                || is_message_json_column(column)
            {
                return Err(format!(
                    "entity `{name}`: key column {field:?} has unsupported composite value type {}",
                    column.proto_type
                ));
            }
            if column.enum_cross_package
                && column.enum_go_import.is_none()
                && !column.enum_values.is_empty()
                && go_enum_text_column(column)
            {
                return Err(format!(
                    "entity `{name}`: key field {:?} is the enum {} of another package, whose Go \
                     type is unknown: add `option go_package` to the proto file that declares it, \
                     and keep that file under --project-proto",
                    column.field_name,
                    column.proto_type.trim_start_matches('.')
                ));
            }
            let (go_type, _) = go_predicate_type(column, entity, alias)?;
            let go_field = go_pascal(&column.field_name);
            if !field_names.insert(go_field.clone()) {
                return Err(format!(
                    "entity `{name}`: key fields collide as {go_field:?}"
                ));
            }
            fields.push_str(&format!("\t{go_field} {go_type}\n"));
            let value = match go_scalar_kind(&column.proto_type) {
                GoScalar::Int64 => format!("strconv.FormatInt(k.{go_field}, 10)"),
                GoScalar::Uint64 => format!("strconv.FormatUint(k.{go_field}, 10)"),
                GoScalar::Bytes => format!("base64.StdEncoding.EncodeToString(k.{go_field})"),
                _ if !column.enum_values.is_empty() && go_enum_text_column(column) => {
                    go_enum_key_text(column, &format!("k.{go_field}.String()"))
                }
                _ if !column.enum_values.is_empty() => {
                    format!("json.Number(strconv.FormatInt(int64(k.{go_field}), 10))")
                }
                _ if is_go_timestamp(&column.proto_type) => {
                    let layout = if column.sql_type.eq_ignore_ascii_case("DATE") {
                        "2006-01-02"
                    } else {
                        "2006-01-02T15:04:05.999999999Z07:00"
                    };
                    format!(
                        "func() any {{ if k.{go_field} == nil || k.{go_field}.CheckValid() != nil {{ return nil }}; return k.{go_field}.AsTime().UTC().Format({layout:?}) }}()"
                    )
                }
                _ => format!("k.{go_field}"),
            };
            entries.push(format!("{:?}: {value}", column.field_name));
        }
        out.push_str(&format!("// {type_name} addresses {name} by a declared effective key.\ntype {type_name} struct {{\n{fields}}}\n\n// Row converts the key for Table calls without losing 64-bit precision.\nfunc (k {type_name}) Row() udbclient.RowKey {{\n\treturn udbclient.RowKey{{{}}}\n}}\n\n", entries.join(", ")));
    }
    let mut fields = String::new();
    let mut values = Vec::new();
    let mut names = std::collections::BTreeSet::new();
    for column in entity
        .columns
        .iter()
        .filter(|column| column.declared_in_proto)
    {
        let (go_type, _) = go_predicate_type(column, entity, alias)?;
        let go_field = go_pascal(&column.field_name);
        if !names.insert(go_field.clone()) {
            return Err(format!(
                "entity `{name}`: predicate fields collide as {go_field:?}"
            ));
        }
        if column.enum_cross_package
            && column.enum_go_import.is_none()
            && !column.enum_values.is_empty()
        {
            fields.push_str(&format!("\t// {go_field} accepts numeric protobuf enum values; the descriptor codec validates and encodes them.\n"));
        }
        fields.push_str(&format!("\t{go_field} udbclient.Column[{go_type}]\n"));
        values.push(format!(
            "{go_field}: udbclient.ColumnOf[{go_type}]((*{qualified})(nil), {:?})",
            column.field_name
        ));
    }
    let values = values
        .into_iter()
        .map(|value| format!("\t{value},"))
        .collect::<Vec<_>>()
        .join("\n");
    out.push_str(&format!("// {name}Where supplies descriptor-backed typed predicates for Table.Select.\n// Value and null predicates return a filter and an encoding error.\nvar {name}Where = struct {{\n{fields}}}{{\n{values}\n}}\n\n"));
    Ok(out)
}

/// Name an actual protobuf getter value type, including repeated/map values.
fn go_predicate_type(
    column: &EntityColumnDescriptor,
    entity: &EntityDescriptor,
    alias: &str,
) -> Result<(String, Vec<(String, String)>), String> {
    let mut imports = Vec::new();
    let value_type = |token: &str,
                      foreign: Option<&str>,
                      imports: &mut Vec<(String, String)>|
     -> Result<String, String> {
        if let Some(scalar) = go_scalar_type_name(token) {
            return Ok(scalar.to_string());
        }
        if let Some((path, imported_alias, name)) = foreign.and_then(parse_go_type) {
            imports.push((path, imported_alias.clone()));
            if let Some(name) = name.strip_prefix('*') {
                return Ok(format!("*{imported_alias}.{name}"));
            }
            return Ok(format!("{imported_alias}.{name}"));
        }
        let token = token.trim_start_matches('.');
        // A consumer may supply protoc import mappings without go_package.
        // Preserve its reflective codec; int32 is the protobuf enum number.
        if column.enum_cross_package
            && column.enum_go_import.is_none()
            && !column.enum_values.is_empty()
            && token == column.proto_type.trim_start_matches('.')
        {
            return Ok("int32".to_string());
        }
        let well_known = match token {
            "google.protobuf.Timestamp" => Some(("timestamppb", "Timestamp")),
            "google.protobuf.Struct" => Some(("structpb", "Struct")),
            "google.protobuf.Value" => Some(("structpb", "Value")),
            "google.protobuf.ListValue" => Some(("structpb", "ListValue")),
            _ => None,
        };
        if let Some((pkg, name)) = well_known {
            imports.push((
                format!("google.golang.org/protobuf/types/known/{pkg}"),
                pkg.to_string(),
            ));
            return Ok(format!("*{pkg}.{name}"));
        }
        let local = token
            .strip_prefix(&format!("{}.", entity.proto_package))
            .unwrap_or(token);
        if local.contains('.') && !token.starts_with(&format!("{}.", entity.proto_package)) {
            return Err(format!(
                "entity `{}`: predicate field {:?} type {token:?} has no resolvable Go import",
                entity.short_name, column.field_name
            ));
        }
        let name = local.replace('.', "_");
        if !column.enum_values.is_empty() && token == column.proto_type.trim_start_matches('.') {
            Ok(format!("{alias}.{name}"))
        } else {
            Ok(format!("*{alias}.{name}"))
        }
    };
    let token = column.proto_type.trim();
    let mut go_type = if let Some(inner) = token
        .strip_prefix("map<")
        .and_then(|inner| inner.strip_suffix('>'))
    {
        let (key, value) = inner
            .split_once(',')
            .ok_or_else(|| format!("invalid map type {token:?}"))?;
        let key = go_scalar_type_name(key.trim())
            .ok_or_else(|| format!("invalid map key type {token:?}"))?;
        let value = value_type(
            value.trim(),
            column.predicate_go_import.as_deref(),
            &mut imports,
        )?;
        format!("map[{key}]{value}")
    } else {
        value_type(
            token,
            column
                .predicate_go_import
                .as_deref()
                .or(column.enum_go_import.as_deref()),
            &mut imports,
        )?
    };
    if column.is_array {
        go_type = format!("[]{go_type}");
    }
    Ok((go_type, imports))
}

/// Render the typed Go entity file AND canonicalize it with gofmt (#8). Used by
/// the `udb sdk generate --project-proto` write path and `udb sdk diff` so both
/// compare/emit byte-identical, gofmt-canonical output. A gofmt failure (a broken
/// toolchain, or — a generator bug — Go the formatter rejects) surfaces as a
/// generation error, leaving any previously-written file intact.
fn render_go_entities_file_canonical(
    entities: &[EntityDescriptor],
    package: &str,
) -> Result<String, String> {
    let raw = render_go_entities_file(entities, package)?;
    gofmt_canonicalize(&raw)
}

/// Canonicalize Go source through `gofmt` (reads a temp file, returns the
/// formatted bytes). Errors when `gofmt` is unavailable or rejects the input.
fn gofmt_canonicalize(src: &str) -> Result<String, String> {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let path = std::env::temp_dir().join(format!("udb-gofmt-{}-{stamp}.go", std::process::id()));
    std::fs::write(&path, src).map_err(|err| format!("gofmt: write temp file: {err}"))?;
    let result = ProcessCommand::new("gofmt").arg(&path).output();
    let _ = std::fs::remove_file(&path);
    let output = result.map_err(|err| {
        format!(
            "gofmt is required to emit the typed Go entity layer but could not be run ({err}); \
             install the Go toolchain (gofmt ships with it) and re-run"
        )
    })?;
    if !output.status.success() {
        return Err(format!(
            "gofmt rejected the generated Go (this is a udb generator bug — please report it): {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout).map_err(|err| format!("gofmt: non-UTF-8 output: {err}"))
}

/// Parse an `EntityDescriptor` Go type token `"import/path;alias.TypeName"` into
/// `(import_path, alias, TypeName)`.
/// The default protobuf JSON name of a field: underscores removed and the next
/// letter capitalized, exactly as protoc derives `json_name`.
fn ts_json_name(field_name: &str) -> String {
    let mut out = String::with_capacity(field_name.len());
    let mut upper_next = false;
    for ch in field_name.chars() {
        if ch == '_' {
            upper_next = true;
        } else if upper_next {
            out.extend(ch.to_uppercase());
            upper_next = false;
        } else {
            out.push(ch);
        }
    }
    out
}

/// A BIGINT-range integer reads as `number | string` so a value beyond
/// `Number.MAX_SAFE_INTEGER` keeps its digits; a column stored in 32 bits or
/// fewer is always exact as a number.
fn ts_column_is_wide_integer(column: &EntityColumnDescriptor) -> bool {
    matches!(
        go_scalar_kind(&column.proto_type),
        GoScalar::Int64 | GoScalar::Uint64
    ) && !matches!(
        column.sql_type.trim().to_ascii_uppercase().as_str(),
        "INT" | "INTEGER" | "INT4" | "SMALLINT" | "INT2" | "SERIAL" | "SMALLSERIAL"
    )
}

/// The TypeScript type of one column's value (without null or optionality).
fn ts_value_type(column: &EntityColumnDescriptor) -> String {
    if !column.enum_values.is_empty() {
        if column.is_array {
            return "(string | number)[]".to_string();
        }
        if !go_enum_text_column(column) {
            // The numeric named type `render_ts_enum_types` emits for an
            // integer-stored enum whose value numbers resolved.
            if ts_enum_has_numbers(column) {
                return format!("{}Number", go_enum_type_name(&column.proto_type));
            }
            return "number".to_string();
        }
        // The named type `render_ts_entities_file` emits once per proto enum.
        return go_enum_type_name(&column.proto_type).to_string();
    }
    let scalar = if is_go_timestamp(&column.proto_type) {
        "string"
    } else {
        match go_scalar_kind(&column.proto_type) {
            GoScalar::String | GoScalar::Bytes => {
                if (column.is_json || column.is_jsonb) && !column.is_array {
                    "unknown"
                } else {
                    "string"
                }
            }
            GoScalar::Bool => "boolean",
            GoScalar::Int32 | GoScalar::Uint32 | GoScalar::Float32 | GoScalar::Float64 => "number",
            GoScalar::Int64 | GoScalar::Uint64 => {
                if ts_column_is_wide_integer(column) {
                    "number | string"
                } else {
                    "number"
                }
            }
            GoScalar::Unknown => {
                if !column.is_array
                    && (is_message_json_column(column) || is_map_json_column(column))
                {
                    "Record<string, unknown>"
                } else {
                    "unknown"
                }
            }
        }
    };
    if column.is_array {
        if scalar.contains(' ') {
            format!("({scalar})[]")
        } else {
            format!("{scalar}[]")
        }
    } else {
        scalar.to_string()
    }
}

/// The named keys of one entity for the typed TypeScript and Python surfaces: the
/// primary key (empty when it has no usable key) and each declared unique key with
/// its generated name. A unique key over a composite value cannot address a row by
/// equality, so it is left out.
struct TypedEntityKeys<'a> {
    primary: Vec<&'a EntityColumnDescriptor>,
    unique: Vec<(String, Vec<&'a EntityColumnDescriptor>)>,
}

fn typed_entity_keys(entity: &EntityDescriptor) -> TypedEntityKeys<'_> {
    let resolve = |field: &String| {
        entity.columns.iter().find(|column| {
            column.declared_in_proto
                && (column.field_name.eq_ignore_ascii_case(field)
                    || column.column_name.eq_ignore_ascii_case(field))
        })
    };
    let primary = entity
        .primary_keys
        .iter()
        .map(resolve)
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default();
    let mut names = std::collections::BTreeSet::new();
    let mut unique = Vec::new();
    for key in &entity.unique_keys {
        let Some(columns) = key.iter().map(resolve).collect::<Option<Vec<_>>>() else {
            continue;
        };
        if columns.iter().any(|column| {
            column.is_array
                || is_message_json_column(column)
                || go_map_types(&column.proto_type).is_some()
        }) {
            continue;
        }
        let name = format!(
            "{}By{}",
            entity.short_name,
            columns
                .iter()
                .map(|column| go_pascal(&column.field_name))
                .collect::<String>()
        );
        if names.insert(name.clone()) {
            unique.push((name, columns));
        }
    }
    TypedEntityKeys { primary, unique }
}

/// The filterable HMAC sibling of a column, empty when it has none.
fn column_blind_index(entity: &EntityDescriptor, column: &EntityColumnDescriptor) -> String {
    if column.is_blind_index {
        return String::new();
    }
    let sibling = format!("{}_idx", column.column_name);
    if entity
        .columns
        .iter()
        .any(|other| other.column_name == sibling && other.is_blind_index)
    {
        sibling
    } else {
        String::new()
    }
}

/// The columns an update of the whole row never writes, besides the key: the same
/// rule as Go's `EncodeRecord` in update mode.
fn update_excluded_fields(entity: &EntityDescriptor) -> Vec<&str> {
    entity
        .columns
        .iter()
        .filter(|column| {
            column.declared_in_proto
                && (column.generated
                    || column.exclude_from_update
                    || column.field_name == entity.tenant_field
                    || column.field_name == entity.project_field)
        })
        .map(|column| column.field_name.as_str())
        .collect()
}

/// A TypeScript `["a", "b"]` array literal.
fn ts_string_array(values: &[String]) -> String {
    format!(
        "[{}]",
        values
            .iter()
            .map(|value| format!("{value:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// A Go `[]string{...}` literal.
fn go_string_slice(values: &[String]) -> String {
    format!(
        "[]string{{{}}}",
        values
            .iter()
            .map(|value| format!("{value:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// The stored text of a text enum key value `full` (a Go `string` expression):
/// the short token, or the matching entry of the column's declared CHECK values.
fn go_enum_key_text(column: &EntityColumnDescriptor, full: &str) -> String {
    let prefix = enum_common_prefix(&column.enum_values);
    if column.check_values.is_empty() {
        format!("strings.TrimPrefix({full}, {prefix:?})")
    } else {
        format!(
            "udbclient.EnumKeyText({full}, {prefix:?}, {})",
            go_string_slice(&column.check_values)
        )
    }
}

/// True when an enum column carries its proto enum's value numbers, one per value
/// name, so an integer-stored column can be given a named numeric type.
fn ts_enum_has_numbers(column: &EntityColumnDescriptor) -> bool {
    !column.enum_values.is_empty() && column.enum_numbers.len() == column.enum_values.len()
}

/// True for a column stored as enum value text, which crosses the mappers.
fn column_is_text_enum(column: &EntityColumnDescriptor) -> bool {
    !column.enum_values.is_empty() && !column.is_array && go_enum_text_column(column)
}

fn refuse_short_name_collisions(
    entities: &[EntityDescriptor],
    language: &str,
) -> Result<(), String> {
    let mut names = std::collections::BTreeSet::new();
    for entity in entities {
        if !names.insert(entity.short_name.as_str()) {
            return Err(format!(
                "two entities are named `{}`, so their generated {language} names collide; \
                 generate them from separate --project-proto directories",
                entity.short_name
            ));
        }
    }
    Ok(())
}

/// The TypeScript `as const` object and type for each proto enum the entities'
/// columns use, in first-use order. The keys are the value names without the
/// enum's common prefix; the values stay the full proto value names, which is what
/// a decoded row carries. An enum an INTEGER column stores also gets a
/// `<Enum>Number` object and type whose values are the proto enum's numbers, which
/// is what that column carries (when the numbers did not resolve, the column stays
/// `number`). Two enums that would share a name, or an enum named like a generated
/// or referenced name, refuse generation rather than being renamed.
fn render_ts_enum_types(entities: &[EntityDescriptor]) -> Result<String, String> {
    let mut taken: BTreeMap<String, String> = [
        "GeneratedManifestHash",
        "UdbColumn",
        "TypedRepo",
        "TypedTable",
        "udbBigInt",
        "udbEnumFromText",
        "udbEnumToText",
        "EntityHost",
        "TypedTableSpec",
        "UDBColumn",
        "Record",
        "Partial",
        "Readonly",
        "Pick",
    ]
    .into_iter()
    .map(|name| {
        (
            name.to_string(),
            "a name the generated file uses".to_string(),
        )
    })
    .collect();
    for entity in entities {
        let name = &entity.short_name;
        let mut generated: Vec<String> = [
            "",
            "Key",
            "Fields",
            "Columns",
            "Where",
            "ToFields",
            "ToUDBRecord",
            "FromUDBRow",
            "Spec",
            "Table",
            "TableName",
            "Repo",
        ]
        .iter()
        .map(|suffix| format!("{name}{suffix}"))
        .collect();
        generated.extend(typed_entity_keys(entity).unique.into_iter().map(|(n, _)| n));
        for type_name in generated {
            taken
                .entry(type_name)
                .or_insert_with(|| format!("generated for entity `{}`", entity.message_type));
        }
    }

    let mut enums: Vec<(String, String, &Vec<String>)> = Vec::new();
    for entity in entities {
        for column in entity
            .columns
            .iter()
            .filter(|column| column.declared_in_proto && !column.enum_values.is_empty())
        {
            // A bare reference names an enum of the entity's own package; qualify it
            // so two packages' bare `Status` are told apart.
            let written = column.proto_type.trim_start_matches('.');
            let qualified;
            let proto_type = if written.contains('.') || entity.proto_package.is_empty() {
                written
            } else {
                qualified = format!("{}.{written}", entity.proto_package);
                qualified.as_str()
            };
            let name = go_enum_type_name(proto_type).to_string();
            if let Some((_, seen_type, seen_values)) =
                enums.iter().find(|(seen, _, _)| *seen == name)
            {
                // A relative nested reference (`Ticket.Status`) and its full name
                // are the same enum.
                let same_type = seen_type == proto_type
                    || seen_type.ends_with(&format!(".{proto_type}"))
                    || proto_type.ends_with(&format!(".{seen_type}"));
                if !same_type || *seen_values != &column.enum_values {
                    return Err(format!(
                        "two proto enums are named `{name}` (`{seen_type}` and `{proto_type}`, \
                         used by column `{}` of `{}`), so their generated TypeScript types \
                         collide; rename one enum or generate them from separate \
                         --project-proto directories",
                        column.field_name, entity.message_type
                    ));
                }
                continue;
            }
            if let Some(owner) = taken.get(&name) {
                return Err(format!(
                    "proto enum `{proto_type}` (column `{}` of `{}`) would generate the \
                     TypeScript type `{name}`, which collides with a name {owner}; rename the \
                     enum or the message",
                    column.field_name, entity.message_type
                ));
            }
            enums.push((name, proto_type.to_string(), &column.enum_values));
        }
    }

    // The integer-stored enums whose numbers resolved, named `<Enum>Number`.
    let mut numeric: Vec<(String, String, &Vec<String>, &Vec<i32>)> = Vec::new();
    for entity in entities {
        for column in entity.columns.iter().filter(|column| {
            column.declared_in_proto
                && !column.is_array
                && !go_enum_text_column(column)
                && ts_enum_has_numbers(column)
        }) {
            let written = column.proto_type.trim_start_matches('.');
            let qualified;
            let proto_type = if written.contains('.') || entity.proto_package.is_empty() {
                written
            } else {
                qualified = format!("{}.{written}", entity.proto_package);
                qualified.as_str()
            };
            let name = format!("{}Number", go_enum_type_name(proto_type));
            if let Some((_, seen_type, seen_values, seen_numbers)) =
                numeric.iter().find(|(seen, _, _, _)| *seen == name)
            {
                let same_type = seen_type == proto_type
                    || seen_type.ends_with(&format!(".{proto_type}"))
                    || proto_type.ends_with(&format!(".{seen_type}"));
                if !same_type
                    || *seen_values != &column.enum_values
                    || *seen_numbers != &column.enum_numbers
                {
                    return Err(format!(
                        "two proto enums would generate the TypeScript type `{name}` \
                         (`{seen_type}` and `{proto_type}`, used by column `{}` of `{}`); \
                         rename one enum or generate them from separate --project-proto \
                         directories",
                        column.field_name, entity.message_type
                    ));
                }
                continue;
            }
            let owner = taken.get(&name).cloned().or_else(|| {
                enums
                    .iter()
                    .find(|(seen, _, _)| *seen == name)
                    .map(|(_, seen_type, _)| format!("generated for proto enum `{seen_type}`"))
            });
            if let Some(owner) = owner {
                return Err(format!(
                    "proto enum `{proto_type}` (column `{}` of `{}`) would generate the \
                     TypeScript type `{name}`, which collides with a name {owner}; rename the \
                     enum or the message",
                    column.field_name, entity.message_type
                ));
            }
            numeric.push((
                name,
                proto_type.to_string(),
                &column.enum_values,
                &column.enum_numbers,
            ));
        }
    }

    let is_identifier = |key: &str| {
        let mut chars = key.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_' || c == '$')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
    };
    let mut out = String::new();
    for (name, proto_type, values) in enums {
        let prefix = enum_common_prefix(values);
        out.push_str(&format!(
            "/** Values of the proto enum `{proto_type}`, as a row carries them. */\n\
             export const {name} = {{\n"
        ));
        for value in values {
            let short = value
                .strip_prefix(prefix.as_str())
                .filter(|short| !short.is_empty())
                .unwrap_or(value);
            if is_identifier(short) {
                out.push_str(&format!("  {short}: {value:?},\n"));
            } else {
                out.push_str(&format!("  {short:?}: {value:?},\n"));
            }
        }
        out.push_str(&format!(
            "}} as const;\nexport type {name} = (typeof {name})[keyof typeof {name}];\n\n"
        ));
    }
    for (name, proto_type, values, numbers) in numeric {
        let prefix = enum_common_prefix(values);
        out.push_str(&format!(
            "/** Numbers of the proto enum `{proto_type}`, as an integer column carries them. */\n\
             export const {name} = {{\n"
        ));
        for (value, number) in values.iter().zip(numbers) {
            let short = value
                .strip_prefix(prefix.as_str())
                .filter(|short| !short.is_empty())
                .unwrap_or(value);
            if is_identifier(short) {
                out.push_str(&format!("  {short}: {number},\n"));
            } else {
                out.push_str(&format!("  {short:?}: {number},\n"));
            }
        }
        out.push_str(&format!(
            "}} as const;\nexport type {name} = (typeof {name})[keyof typeof {name}];\n\n"
        ));
    }
    Ok(out)
}

/// The typed TypeScript surface for a consumer's entities, with the same per-table
/// parts as the Go file: a row type, the mappers, column policy, typed predicates,
/// primary and unique key types, a typed table and a repository. Rows use protobuf
/// JSON names (camelCase); records use the proto field names the broker expects, so
/// the mapping lives only in this generated code.
fn render_ts_entities_file(entities: &[EntityDescriptor]) -> Result<String, String> {
    refuse_short_name_collisions(entities, "TypeScript")?;
    let mut body = render_ts_enum_types(entities)?;
    let (mut needs_big_int, mut needs_enum) = (false, false);
    let (mut needs_table, mut needs_repo) = (false, false);
    for entity in entities {
        let name = &entity.short_name;
        let columns: Vec<&EntityColumnDescriptor> = entity
            .columns
            .iter()
            .filter(|column| column.declared_in_proto)
            .collect();
        let keys = typed_entity_keys(entity);
        let is_key = |column: &EntityColumnDescriptor| {
            keys.primary
                .iter()
                .any(|key| key.field_name == column.field_name)
        };

        // A default read leaves PII columns out, so they are never promised.
        let required = |column: &EntityColumnDescriptor| {
            is_key(column)
                || (column.not_null
                    && !column.has_presence
                    && column.oneof_group.is_empty()
                    && !column.is_pii)
        };

        body.push_str(&format!(
            "/** The table {name} is stored in. */\n\
             export const {name}TableName = {:?};\n\n",
            entity.table
        ));
        body.push_str(&format!(
            "/** `{}` (table `{}`). A NULL column is absent from a row read from the broker. */\n\
             export interface {name} {{\n",
            entity.message_type, entity.table
        ));
        for column in &columns {
            let property = ts_json_name(&column.field_name);
            let value = ts_value_type(column);
            if required(column) {
                body.push_str(&format!("  {property}: {value};\n"));
            } else {
                body.push_str(&format!("  {property}?: {value} | null;\n"));
            }
        }
        body.push_str("}\n\n");

        let mut key_types = Vec::new();
        for (type_name, key_columns) in std::iter::once((format!("{name}Key"), &keys.primary))
            .chain(keys.unique.iter().map(|(n, c)| (n.clone(), c)))
        {
            if key_columns.is_empty() {
                continue;
            }
            let union = key_columns
                .iter()
                .map(|column| format!("{:?}", ts_json_name(&column.field_name)))
                .collect::<Vec<_>>()
                .join(" | ");
            // `Pick` would keep a nullable column optional, so `{}` would pass as a key.
            if key_columns.iter().all(|column| required(column)) {
                body.push_str(&format!(
                    "export type {type_name} = Pick<{name}, {union}>;\n\n"
                ));
            } else {
                body.push_str(&format!(
                    "export type {type_name} = {{ [K in {union}]: NonNullable<{name}[K]> }};\n\n"
                ));
            }
            key_types.push(type_name);
        }

        body.push_str(&format!(
            "/** Row property to the proto field name the broker uses. */\n\
             export const {name}Fields = {{\n"
        ));
        for column in &columns {
            body.push_str(&format!(
                "  {}: {:?},\n",
                ts_json_name(&column.field_name),
                column.field_name
            ));
        }
        body.push_str("} as const;\n\n");

        body.push_str(&format!(
            "/** The column policy of {name}, by proto field name. */\n\
             export const {name}Columns: Readonly<Record<string, UDBColumn>> = {{\n"
        ));
        for column in &entity.columns {
            body.push_str(&format!(
                "  {:?}: {{ sqlType: {:?}, notNull: {}, hasPresence: {}, isArray: {}, json: {}, \
                 jsonb: {}, excludeFromInsert: {}, pii: {}, encrypted: {}, blindIndex: {:?}, \
                 enumTokens: [{}], declaredInProto: {} }},\n",
                column.field_name,
                column.sql_type,
                column.not_null,
                column.has_presence,
                column.is_array,
                column.is_json,
                column.is_jsonb,
                column.exclude_from_insert,
                column.is_pii,
                column.is_encrypted,
                column_blind_index(entity, column),
                column
                    .enum_values
                    .iter()
                    .map(|token| format!("{token:?}"))
                    .collect::<Vec<_>>()
                    .join(", "),
                column.declared_in_proto,
            ));
        }
        body.push_str("};\n\n");

        body.push_str(&format!(
            "/** Typed predicates for {name}; each returns a filter for `select`. */\n\
             export const {name}Where = {{\n"
        ));
        for column in &columns {
            let prefix = if column_is_text_enum(column) {
                let allowed = if column.check_values.is_empty() {
                    String::new()
                } else {
                    format!(", {}", ts_string_array(&column.check_values))
                };
                format!(", {:?}{allowed}", enum_common_prefix(&column.enum_values))
            } else {
                String::new()
            };
            body.push_str(&format!(
                "  {}: new UdbColumn<{}>({:?}{prefix}),\n",
                ts_json_name(&column.field_name),
                ts_value_type(column),
                column.field_name
            ));
        }
        body.push_str("};\n\n");

        body.push_str(&format!(
            "function {name}ToFields(row: Partial<{name}>): Record<string, unknown> {{\n  \
             const r: Record<string, unknown> = {{}};\n"
        ));
        for column in &columns {
            let property = ts_json_name(&column.field_name);
            let field = &column.field_name;
            let value = if column_is_text_enum(column) {
                needs_enum = true;
                let allowed = if column.check_values.is_empty() {
                    String::new()
                } else {
                    format!(", {}", ts_string_array(&column.check_values))
                };
                format!(
                    "udbEnumToText(row.{property}, {:?}{allowed})",
                    enum_common_prefix(&column.enum_values)
                )
            } else {
                format!("row.{property}")
            };
            body.push_str(&format!(
                "  if (row.{property} !== undefined) r[{field:?}] = {value};\n"
            ));
        }
        body.push_str("  return r;\n}\n\n");

        body.push_str(&format!(
            "/** The record to write: properties that are undefined are omitted, null \
             writes SQL NULL. */\n\
             export function {name}ToUDBRecord(row: Partial<{name}>): Record<string, unknown> {{\n  \
             const r = {name}ToFields(row);\n"
        ));
        for column in columns
            .iter()
            .filter(|column| column.exclude_from_insert || column.generated)
        {
            body.push_str(&format!("  delete r[{:?}];\n", column.field_name));
        }
        for column in columns
            .iter()
            .filter(|column| empty_json_text_is_unset(column))
        {
            let field = &column.field_name;
            body.push_str(&format!(
                "  if (r[{field:?}] === \"\") delete r[{field:?}];\n"
            ));
        }
        body.push_str("  return r;\n}\n\n");

        body.push_str(&format!(
            "/** The typed row: a NULL or missing column is left out. */\n\
             export function {name}FromUDBRow(row: Record<string, unknown>): {name} {{\n  \
             const m: Record<string, unknown> = {{}};\n  let v: unknown;\n"
        ));
        for column in &columns {
            let property = ts_json_name(&column.field_name);
            let value = if column_is_text_enum(column) {
                needs_enum = true;
                format!(
                    "udbEnumFromText(v, {:?})",
                    enum_common_prefix(&column.enum_values)
                )
            } else if !column.is_array && ts_column_is_wide_integer(column) {
                needs_big_int = true;
                "udbBigInt(v)".to_string()
            } else {
                "v".to_string()
            };
            let unredacted = if column.is_pii || column.is_encrypted {
                " && v !== \"***MASKED***\""
            } else {
                ""
            };
            body.push_str(&format!(
                "  v = row[{:?}];\n  if (v !== null && v !== undefined{unredacted}) m.{property} = {value};\n",
                column.field_name
            ));
        }
        body.push_str(&format!("  return m as unknown as {name};\n}}\n\n"));

        needs_repo = true;
        let key_fields = keys
            .primary
            .iter()
            .map(|column| format!("{:?}", column.field_name))
            .collect::<Vec<_>>()
            .join(", ");
        let unique_fields = keys
            .unique
            .iter()
            .map(|(_, key_columns)| {
                let fields: Vec<String> = key_columns
                    .iter()
                    .map(|column| column.field_name.clone())
                    .collect();
                ts_string_array(&fields)
            })
            .collect::<Vec<_>>()
            .join(", ");
        body.push_str(&format!(
            "const {name}Spec: TypedTableSpec<{name}> = {{\n  \
             messageType: {:?},\n  \
             key: [{key_fields}],\n  \
             uniqueKeys: [{unique_fields}],\n  \
             updateExcluded: [{update_excluded}],\n  \
             fields: {name}Fields,\n  \
             toRecord: {name}ToUDBRecord,\n  \
             toFields: {name}ToFields,\n  \
             fromRow: {name}FromUDBRow,\n\
             }};\n\n",
            entity.message_type,
            update_excluded = update_excluded_fields(entity)
                .iter()
                .map(|field| format!("{field:?}"))
                .collect::<Vec<_>>()
                .join(", "),
        ));
        // A table addresses rows by key; an entity without one only has a repository.
        if !key_types.is_empty() {
            needs_table = true;
            body.push_str(&format!(
                "/** The typed table for {name}. Pass a `UdbProject`. */\n\
                 export function {name}Table(db: EntityHost): TypedTable<{name}, {keys}> {{\n  \
                 return new TypedTable<{name}, {keys}>(db, {name}Spec);\n}}\n\n",
                keys = key_types.join(" | "),
            ));
        }
        body.push_str(&format!(
            "/** Filter-first access to {name}: paged lists and guarded writes. */\n\
             export function {name}Repo(db: EntityHost): TypedRepo<{name}> {{\n  \
             return new TypedRepo<{name}>(db, {name}Spec);\n}}\n\n",
        ));
    }

    let mut imports = vec!["UdbColumn"];
    if needs_repo {
        imports.push("TypedRepo");
    }
    if needs_table {
        imports.push("TypedTable");
    }
    if needs_big_int {
        imports.push("udbBigInt");
    }
    if needs_enum {
        imports.push("udbEnumFromText");
        imports.push("udbEnumToText");
    }
    let manifest_hash = entity_manifest_hash(entities);
    let mut out = format!(
        "// Code generated by `udb sdk generate --project-proto`. DO NOT EDIT.\n\
         //\n\
         // udb {} · project-proto manifest sha256: {}\n\
         // Verify freshness in CI: `udb sdk diff --project-proto <dir> --against <this file>`\n\
         //\n\
         // Typed rows for your entities. Rows use protobuf JSON names (camelCase);\n\
         // the mappers below convert to and from the broker's proto field names.\n\
         // JSON and JSONB values are passed through unchanged, nested keys included.\n\
         // A row leaves out \"\" for a nullable JSON text column; a patch sends it and is refused.\n\
         // Clear a column with `table.patch(key, {{ column: null }})`.\n\n\
         import {{ {} }} from \"@udb_plus/sdk\";\n",
        env!("CARGO_PKG_VERSION"),
        manifest_hash,
        imports.join(", "),
    );
    if needs_repo {
        out.push_str(
            "import type { EntityHost, TypedTableSpec, UDBColumn } from \"@udb_plus/sdk\";\n\n",
        );
    } else {
        out.push_str("import type { UDBColumn } from \"@udb_plus/sdk\";\n\n");
    }
    out.push_str(&format!(
        "/** The manifest hash in the header, to assert on in tests. */\n\
         export const GeneratedManifestHash = \"{manifest_hash}\";\n\n"
    ));
    out.push_str(&body);
    Ok(out)
}

/// The Python type of one column's value (without None or optionality).
fn py_value_type(column: &EntityColumnDescriptor) -> String {
    if !column.enum_values.is_empty() {
        if column.is_array {
            return "list[str | int]".to_string();
        }
        if !go_enum_text_column(column) {
            return "int".to_string();
        }
        return format!(
            "Literal[{}]",
            column
                .enum_values
                .iter()
                .map(|token| format!("{token:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let scalar = if is_go_timestamp(&column.proto_type) {
        "str"
    } else {
        match go_scalar_kind(&column.proto_type) {
            GoScalar::String | GoScalar::Bytes => {
                if (column.is_json || column.is_jsonb) && !column.is_array {
                    "Any"
                } else {
                    "str"
                }
            }
            GoScalar::Bool => "bool",
            GoScalar::Int32 | GoScalar::Int64 | GoScalar::Uint32 | GoScalar::Uint64 => "int",
            GoScalar::Float32 | GoScalar::Float64 => "float",
            GoScalar::Unknown => {
                if !column.is_array
                    && (is_message_json_column(column) || is_map_json_column(column))
                {
                    "dict[str, Any]"
                } else {
                    "Any"
                }
            }
        }
    };
    if column.is_array {
        format!("list[{scalar}]")
    } else {
        scalar.to_string()
    }
}

/// A Python attribute for a proto field: a keyword gets a trailing underscore.
fn py_attribute(field_name: &str) -> String {
    const KEYWORDS: &[&str] = &[
        "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class",
        "continue", "def", "del", "elif", "else", "except", "finally", "for", "from", "global",
        "if", "import", "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return",
        "try", "while", "with", "yield",
    ];
    if KEYWORDS.contains(&field_name) {
        format!("{field_name}_")
    } else {
        field_name.to_string()
    }
}

fn py_bool(value: bool) -> &'static str {
    if value { "True" } else { "False" }
}

/// A Python tuple of string literals; one element keeps its trailing comma.
fn py_str_tuple<'a>(values: impl Iterator<Item = &'a str>) -> String {
    let items: Vec<String> = values.map(|value| format!("{value:?}")).collect();
    match items.len() {
        0 => "()".to_string(),
        1 => format!("({},)", items[0]),
        _ => format!("({})", items.join(", ")),
    }
}

/// The typed Python surface for a consumer's entities, with the same per-table
/// parts as the Go and TypeScript files. Rows are dicts keyed by proto field name,
/// so a TypedDict describes them and a NULL column is simply an absent key.
fn render_py_entities_file(entities: &[EntityDescriptor]) -> Result<String, String> {
    refuse_short_name_collisions(entities, "Python")?;
    let mut out = format!(
        "# Code generated by `udb sdk generate --project-proto`. DO NOT EDIT.\n\
         #\n\
         # udb {} · project-proto manifest sha256: {}\n\
         # Verify freshness in CI: `udb sdk diff --project-proto <dir> --against <this file>`\n\
         #\n\
         # Typed rows for your entities. Rows are dicts keyed by proto field name, and a\n\
         # NULL column is an absent key. JSON and JSONB values pass through unchanged.\n\
         # A row leaves out \"\" for a nullable JSON text column; a patch sends it and is refused.\n\
         # Clear a column with `table.patch(key, {{\"column\": None}})`.\n\n\
         from __future__ import annotations\n\n\
         from typing import Any, Literal, Mapping, TypedDict\n\n\
         from udb_client.table import (\n    AsyncRepo,\n    AsyncTable,\n    Column,\n    Repo,\n    Table,\n    TableSpec,\n    \
         UDBColumn,\n    udb_record_fields,\n    udb_row_from_record,\n)\n\n",
        env!("CARGO_PKG_VERSION"),
        entity_manifest_hash(entities),
    );
    out.push_str(&format!(
        "#: The manifest hash in the header, to assert on in tests.\n\
         GeneratedManifestHash = \"{}\"\n\n\n",
        entity_manifest_hash(entities)
    ));
    for entity in entities {
        let name = &entity.short_name;
        let columns: Vec<&EntityColumnDescriptor> = entity
            .columns
            .iter()
            .filter(|column| column.declared_in_proto)
            .collect();
        let keys = typed_entity_keys(entity);
        let is_key = |column: &EntityColumnDescriptor| {
            keys.primary
                .iter()
                .any(|key| key.field_name == column.field_name)
        };
        let entry = |column: &&EntityColumnDescriptor, optional: bool| {
            let value = py_value_type(column);
            if optional {
                format!("    {:?}: {value} | None,\n", column.field_name)
            } else {
                format!("    {:?}: {value},\n", column.field_name)
            }
        };
        // A functional TypedDict, because a proto field can be a Python keyword.
        let (required, optional): (Vec<_>, Vec<_>) = columns.iter().partition(|column| {
            is_key(column)
                || (column.not_null
                    && !column.has_presence
                    && column.oneof_group.is_empty()
                    && !column.is_pii)
        });
        out.push_str(&format!(
            "#: The table {name} is stored in.\n{name}TableName = {:?}\n\n",
            entity.table
        ));
        out.push_str(&format!(
            "_{name}Required = TypedDict(\"_{name}Required\", {{\n"
        ));
        for column in &required {
            out.push_str(&entry(column, false));
        }
        out.push_str(&format!(
            "}})\n_{name}Optional = TypedDict(\"_{name}Optional\", {{\n"
        ));
        for column in &optional {
            out.push_str(&entry(column, true));
        }
        out.push_str(&format!(
            "}}, total=False)\n\n\nclass {name}(_{name}Required, _{name}Optional):\n    \
             \"\"\"`{}` (table `{}`). A NULL column is absent from a row read from the broker.\"\"\"\n\n\n",
            entity.message_type, entity.table
        ));

        for (type_name, key_columns) in std::iter::once((format!("{name}Key"), &keys.primary))
            .chain(keys.unique.iter().map(|(n, c)| (n.clone(), c)))
        {
            if key_columns.is_empty() {
                continue;
            }
            out.push_str(&format!("{type_name} = TypedDict(\"{type_name}\", {{\n"));
            for column in key_columns {
                out.push_str(&entry(&column, false));
            }
            out.push_str("})\n\n");
        }

        out.push_str(&format!(
            "{name}Fields = {}\n\n",
            py_str_tuple(columns.iter().map(|column| column.field_name.as_str()))
        ));
        let enums: Vec<String> = columns
            .iter()
            .filter(|column| column_is_text_enum(column))
            .map(|column| {
                format!(
                    "{:?}: {:?}",
                    column.field_name,
                    enum_common_prefix(&column.enum_values)
                )
            })
            .collect();
        out.push_str(&format!("_{name}Enums = {{{}}}\n", enums.join(", ")));
        let enum_values: Vec<String> = columns
            .iter()
            .filter(|column| column_is_text_enum(column) && !column.check_values.is_empty())
            .map(|column| {
                format!(
                    "{:?}: {}",
                    column.field_name,
                    py_str_tuple(column.check_values.iter().map(String::as_str))
                )
            })
            .collect();
        out.push_str(&format!(
            "_{name}EnumValues = {{{}}}\n",
            enum_values.join(", ")
        ));
        out.push_str(&format!(
            "_{name}BigInts = {}\n",
            py_str_tuple(
                columns
                    .iter()
                    .filter(|column| !column.is_array && ts_column_is_wide_integer(column))
                    .map(|column| column.field_name.as_str())
            )
        ));
        out.push_str(&format!(
            "_{name}NoInsert = {}\n\n",
            py_str_tuple(
                columns
                    .iter()
                    .filter(|column| column.exclude_from_insert || column.generated)
                    .map(|column| column.field_name.as_str())
            )
        ));

        out.push_str(&format!(
            "#: The column policy of {name}, by proto field name.\n\
             {name}Columns: Mapping[str, UDBColumn] = {{\n"
        ));
        for column in &entity.columns {
            out.push_str(&format!(
                "    {:?}: UDBColumn(sql_type={:?}, not_null={}, has_presence={}, is_array={}, \
                 json={}, jsonb={}, exclude_from_insert={}, pii={}, encrypted={}, blind_index={:?}, \
                 enum_tokens={}, declared_in_proto={}),\n",
                column.field_name,
                column.sql_type,
                py_bool(column.not_null),
                py_bool(column.has_presence),
                py_bool(column.is_array),
                py_bool(column.is_json),
                py_bool(column.is_jsonb),
                py_bool(column.exclude_from_insert),
                py_bool(column.is_pii),
                py_bool(column.is_encrypted),
                column_blind_index(entity, column),
                py_str_tuple(column.enum_values.iter().map(String::as_str)),
                py_bool(column.declared_in_proto),
            ));
        }
        out.push_str("}\n\n\n");

        out.push_str(&format!(
            "class _{name}Where:\n    \
             \"\"\"Typed predicates for {name}; each returns a filter for `select`.\"\"\"\n\n"
        ));
        for column in &columns {
            let prefix = if column_is_text_enum(column) {
                let allowed = if column.check_values.is_empty() {
                    String::new()
                } else {
                    format!(
                        ", {}",
                        py_str_tuple(column.check_values.iter().map(String::as_str))
                    )
                };
                format!(", {:?}{allowed}", enum_common_prefix(&column.enum_values))
            } else {
                String::new()
            };
            out.push_str(&format!(
                "    {} = Column({:?}{prefix})\n",
                py_attribute(&column.field_name),
                column.field_name
            ));
        }
        out.push_str(&format!("\n\n{name}Where = _{name}Where\n\n\n"));

        let empty_unset: String = columns
            .iter()
            .filter(|column| empty_json_text_is_unset(column))
            .map(|column| {
                let field = &column.field_name;
                format!("    if record.get({field:?}) == \"\":\n        del record[{field:?}]\n")
            })
            .collect();
        out.push_str(&format!(
            "def {name}ToFields(row: Mapping[str, Any]) -> dict[str, Any]:\n    \
             return udb_record_fields(row, {name}Fields, _{name}Enums, _{name}EnumValues)\n\n\n\
             def {name}ToUDBRecord(row: Mapping[str, Any]) -> dict[str, Any]:\n    \
             \"\"\"The record to write: absent keys are omitted, None writes SQL NULL.\"\"\"\n    \
             record = {name}ToFields(row)\n    \
             for column in _{name}NoInsert:\n        \
             record.pop(column, None)\n\
             {empty_unset}    \
             return record\n\n\n\
             def {name}FromUDBRow(row: Mapping[str, Any]) -> {name}:\n    \
             \"\"\"The typed row: a NULL or missing column is left out.\"\"\"\n    \
             return udb_row_from_record(row, {name}Fields, _{name}Enums, _{name}BigInts, {protected})  # type: ignore[return-value]\n\n\n",
            protected = py_str_tuple(
                entity
                    .columns
                    .iter()
                    .filter(|column| column.is_pii || column.is_encrypted)
                    .map(|column| column.field_name.as_str())
            ),
        ));

        let unique_fields: Vec<String> = keys
            .unique
            .iter()
            .map(|(_, key_columns)| {
                py_str_tuple(key_columns.iter().map(|column| column.field_name.as_str()))
            })
            .collect();
        let unique_fields = match unique_fields.len() {
            1 => format!("({},)", unique_fields[0]),
            _ => format!("({})", unique_fields.join(", ")),
        };
        out.push_str(&format!(
            "_{name}Spec: TableSpec[{name}] = TableSpec(\n    \
             message_type={:?},\n    \
             key={},\n    \
             unique_keys={unique_fields},\n    \
             fields={name}Fields,\n    \
             update_excluded={},\n    \
             to_record={name}ToUDBRecord,\n    \
             to_fields={name}ToFields,\n    \
             from_row={name}FromUDBRow,\n)\n\n\n",
            entity.message_type,
            py_str_tuple(keys.primary.iter().map(|column| column.field_name.as_str())),
            py_str_tuple(update_excluded_fields(entity).into_iter()),
        ));
        // A table addresses rows by key; an entity without one only has a repository.
        if !keys.primary.is_empty() || !keys.unique.is_empty() {
            out.push_str(&format!(
                "def {name}Table(db: Any) -> Table[{name}]:\n    \
                 \"\"\"The typed table for {name}. Pass a `UdbProject`.\"\"\"\n    \
                 return Table(db, _{name}Spec)\n\n\n\
                 def Async{name}Table(db: Any) -> AsyncTable[{name}]:\n    \
                 \"\"\"{name}Table for a `UdbAsyncProject`; its calls are awaited.\"\"\"\n    \
                 return AsyncTable(db, _{name}Spec)\n\n\n"
            ));
        }
        out.push_str(&format!(
            "def {name}Repo(db: Any) -> Repo[{name}]:\n    \
             \"\"\"Filter-first access to {name}: paged lists and guarded writes.\"\"\"\n    \
             return Repo(db, _{name}Spec)\n\n\n\
             def Async{name}Repo(db: Any) -> AsyncRepo[{name}]:\n    \
             \"\"\"{name}Repo for a `UdbAsyncProject`; its calls are awaited.\"\"\"\n    \
             return AsyncRepo(db, _{name}Spec)\n\n\n"
        ));
    }
    Ok(out)
}

fn parse_go_type(go_type: &str) -> Option<(String, String, String)> {
    let (path, rest) = go_type.split_once(';')?;
    let (alias, type_name) = rest.rsplit_once('.')?;
    if path.trim().is_empty() || alias.trim().is_empty() || type_name.trim().is_empty() {
        return None;
    }
    Some((path.to_string(), alias.to_string(), type_name.to_string()))
}

/// The Go enum type name from a proto type token (its last dotted segment):
/// `acme.authn.entity.v1.UserStatus` -> `UserStatus`, `UserStatus` -> `UserStatus`.
fn go_enum_type_name(proto_type: &str) -> &str {
    proto_type
        .trim_start_matches('.')
        .rsplit('.')
        .next()
        .unwrap_or(proto_type)
}

/// Whether a proto type token denotes a `google.protobuf.Timestamp`.
fn is_go_timestamp(proto_type: &str) -> bool {
    proto_type
        .trim_start_matches('.')
        .ends_with("google.protobuf.Timestamp")
        || proto_type == "Timestamp"
}

/// Reuse the runtime metadata naming rule for fields and declared message types.
fn go_pascal(field_name: &str) -> String {
    udb::runtime::sdk_manifest::go_identifier(field_name)
}

/// Longest common `UPPER_SNAKE_` prefix of an enum's value names (e.g.
/// `USER_STATUS_` from `USER_STATUS_ACTIVE`/`USER_STATUS_SUSPENDED`), so the
/// generated code can trim it to the DB short token (`ACTIVE`).
pub(crate) fn enum_common_prefix(values: &[String]) -> String {
    if values.is_empty() {
        return String::new();
    }
    let first = &values[0];
    let mut end = first.len();
    for value in &values[1..] {
        let common = first
            .bytes()
            .zip(value.bytes())
            .take_while(|(a, b)| a == b)
            .count();
        end = end.min(common);
    }
    // Trim back to the last `_` so we cut whole segments, not mid-token.
    let prefix = &first[..end];
    match prefix.rfind('_') {
        Some(idx) => first[..=idx].to_string(),
        None => String::new(),
    }
}

/// Match the descriptor codec's SQL storage rule for protobuf enums.
fn go_enum_text_column(column: &EntityColumnDescriptor) -> bool {
    let sql_type = column.sql_type.trim().to_ascii_uppercase();
    ["VARCHAR", "CHARACTER VARYING", "TEXT", "CHAR", "CITEXT"]
        .iter()
        .any(|prefix| sql_type.starts_with(prefix))
}

/// The `r["field"] = …` statement for one column (proto -> record).
///
/// THE SYMMETRY RULE: this function must never write a column that
/// [`go_from_row_stmt`] cannot read back. Complex fields use the reflective
/// codec; a message stored outside JSON fails the render pre-scan.
/// A nullable JSON text column with no field presence: proto cannot tell "" from
/// unset, so a row mapper leaves "" out and the column keeps its value, in Go,
/// TypeScript and Python. A patch names its columns on purpose, so it still sends ""
/// and the broker refuses it.
fn empty_json_text_is_unset(column: &EntityColumnDescriptor) -> bool {
    (column.is_json || column.is_jsonb)
        && !column.is_array
        && !column.not_null
        && !column.has_presence
        && matches!(go_scalar_kind(&column.proto_type), GoScalar::String)
}

/// A protobuf MESSAGE stored in a JSON/JSONB column.
///
/// The JSON arms assume the getter yields TEXT. For a message field it yields
/// `*pb.Message`, so those arms emitted `json.RawMessage(m.GetX())` (not a
/// legal conversion) and `m.X = encoded` (a string into a message pointer):
/// six type errors per entity, and a package that does not compile.
///
/// Arrays, well-known timestamps and enums are matched by arms that run BEFORE
/// the JSON arm, so an `Unknown` scalar kind reaching here is a message. An
/// enum only lands here if its declaration was never parsed; the emitted
/// helper then fails closed at runtime rather than mis-decoding.
fn is_message_json_column(column: &EntityColumnDescriptor) -> bool {
    (column.is_json || column.is_jsonb)
        && !column.is_array
        && !is_go_timestamp(&column.proto_type)
        && column.enum_values.is_empty()
        // A proto `map<K,V>` is ALSO an `Unknown` scalar kind, and it is NOT a
        // message: its Go form is `map[K]V`, which does not implement
        // proto.Message. Routing it to the message arm produced Go that gofmt
        // accepted and `go build` rejected - a class nothing caught until the
        // generator's output was actually compiled.
        && go_map_types(&column.proto_type).is_none()
        && !column.proto_type.trim_start_matches('.').starts_with("map<")
        && matches!(go_scalar_kind(&column.proto_type), GoScalar::Unknown)
}

/// Go type name for a proto scalar, or `None` for anything non-scalar.
fn go_scalar_type_name(proto_type: &str) -> Option<&'static str> {
    Some(match go_scalar_kind(proto_type) {
        GoScalar::String => "string",
        GoScalar::Bool => "bool",
        GoScalar::Int32 => "int32",
        GoScalar::Int64 => "int64",
        GoScalar::Uint32 => "uint32",
        GoScalar::Uint64 => "uint64",
        GoScalar::Float32 => "float32",
        GoScalar::Float64 => "float64",
        GoScalar::Bytes => "[]byte",
        GoScalar::Unknown => return None,
    })
}

/// The Go map type for a proto `map<K,V>` column whose key AND value are both
/// scalars, e.g. `map<string, string>` -> `map[string]string`.
///
/// The lexer normalises a map field to a single `map<K,V>` token, so this parses
/// that token rather than a synthetic map-entry message. Returns `None` for a map
/// with a message/enum value, which uses the reflective field codec instead.
fn go_map_types(proto_type: &str) -> Option<String> {
    let inner = proto_type
        .trim()
        .trim_start_matches('.')
        .strip_prefix("map<")?
        .strip_suffix('>')?;
    let (k, v) = inner.split_once(',')?;
    let key = go_scalar_type_name(k.trim())?;
    let value = go_scalar_type_name(v.trim())?;
    // A []byte key is not valid Go map key syntax; protobuf forbids it too.
    if key == "[]byte" {
        return None;
    }
    Some(format!("map[{key}]{value}"))
}

/// A map column stored in a JSON/JSONB column, with a Go map form.
fn is_map_json_column(column: &EntityColumnDescriptor) -> bool {
    (column.is_json || column.is_jsonb)
        && !column.is_array
        && go_map_types(&column.proto_type).is_some()
}

fn is_complex_map_column(column: &EntityColumnDescriptor) -> bool {
    column
        .proto_type
        .trim()
        .trim_start_matches('.')
        .starts_with("map<")
        && go_map_types(&column.proto_type).is_none()
}

fn go_to_record_stmt(column: &EntityColumnDescriptor) -> String {
    let key = &column.field_name;
    let field = go_pascal(&column.field_name);
    let getter = format!("Get{field}");
    if column.is_array || !column.oneof_group.is_empty() || is_complex_map_column(column) {
        // The field codec preserves arrays, oneof presence and complex map
        // values without naming generated wrappers or losing exact integers.
        return format!(
            "\tif v, ok, err := udbclient.EncodeField(m, \"{key}\"); err != nil {{\n\t\treturn nil, fmt.Errorf(\"encode column %q: %w\", \"{key}\", err)\n\t}} else if ok {{\n\t\tr[\"{key}\"] = v\n\t}}\n"
        );
    }
    if is_go_timestamp(&column.proto_type) {
        // timestamppb is already a pointer, so nil covers unset for both the
        // presence and non-presence cases. A DATE column takes the date-only
        // form — RFC3339Nano fails a strict DATE bind.
        let layout = if column.sql_type.trim().eq_ignore_ascii_case("DATE") {
            "\"2006-01-02\"".to_string()
        } else {
            "time.RFC3339Nano".to_string()
        };
        return format!(
            "\tif v := m.{getter}(); v != nil {{\n\
             \t\tr[\"{key}\"] = v.AsTime().UTC().Format({layout})\n\t}}\n",
        );
    }
    if !column.enum_values.is_empty() {
        if !go_enum_text_column(column)
            || (column.enum_cross_package && column.enum_go_import.is_none())
        {
            // Numeric SQL enum storage must retain the protobuf number.
            // The same codec also supports foreign types without a Go import.
            return format!(
                "\tif v, ok, err := udbclient.EncodeField(m, \"{key}\"); err != nil {{\n\t\treturn nil, fmt.Errorf(\"encode column %q: %w\", \"{key}\", err)\n\t}} else if ok {{\n\t\tr[\"{key}\"] = v\n\t}}\n"
            );
        }
        let prefix = enum_common_prefix(&column.enum_values);
        if !column.check_values.is_empty() {
            // The column's CHECK lists its values: store the matching entry, and
            // refuse a value outside the list before the broker does.
            let stmt = format!(
                "if s, err := udbclient.EnumText(m.{getter}().String(), {prefix:?}, {allowed}); err != nil {{\n\t\treturn nil, fmt.Errorf(\"encode column %q: %w\", \"{key}\", err)\n\t}} else {{\n\t\tr[\"{key}\"] = s\n\t}}",
                allowed = go_string_slice(&column.check_values),
            );
            if column.has_presence {
                let stmt = stmt.replace("\n\t", "\n\t\t");
                return format!("\tif m.{field} != nil {{\n\t\t{stmt}\n\t}}\n");
            }
            return format!("\t{stmt}\n");
        }
        // No declared values: the short token (the name without the prefix).
        let expr = format!("strings.TrimPrefix(m.{getter}().String(), \"{prefix}\")");
        if column.has_presence {
            return format!("\tif m.{field} != nil {{\n\t\tr[\"{key}\"] = {expr}\n\t}}\n");
        }
        return format!("\tr[\"{key}\"] = {expr}\n");
    }
    // #10: a JSON/JSONB textual column embeds the PARSED JSON (json.RawMessage) so
    // the record is not double-encoded — record_json is built with json.Marshal,
    // which embeds a RawMessage verbatim (and validates it, rejecting malformed
    // JSON) instead of string-escaping the whole document as `r[key] = string`
    // would. An unset/empty nullable value is omitted so the column stays NULL.
    if column.is_json || column.is_jsonb {
        // A message goes through the SDK's field codec, not the text arms below,
        // so this helper, the typed table and `EncodeRecord` store one document
        // for one value and a CAS expectation built here matches the stored row.
        // Message fields are pointers in Go regardless of `optional`, so nil is
        // always the "unset" test; unset is omitted so the column keeps its SQL
        // NULL.
        if is_map_json_column(column) {
            // A Go map marshals with encoding/json directly - it is not a
            // proto.Message and must not reach the protojson helper.
            return format!(
                "\tif m.{field} != nil {{\n\t\tv, err := json.Marshal(m.{getter}())\n\t\tif err != nil {{\n\t\t\treturn nil, fmt.Errorf(\"encode column %q: %w\", \"{key}\", err)\n\t\t}}\n\t\tr[\"{key}\"] = json.RawMessage(v)\n\t}}\n"
            );
        }
        if is_message_json_column(column) {
            return format!(
                "\tif m.{field} != nil {{\n\t\tv, ok, err := udbclient.EncodeField(m, \"{key}\")\n\t\tif err != nil {{\n\t\t\treturn nil, fmt.Errorf(\"encode column %q: %w\", \"{key}\", err)\n\t\t}}\n\t\tif ok {{\n\t\t\tr[\"{key}\"] = v\n\t\t}}\n\t}}\n"
            );
        }
        if column.has_presence {
            return format!(
                "\tif m.{field} != nil {{\n\t\tr[\"{key}\"] = udbJSONColumn(m.{getter}())\n\t}}\n"
            );
        }
        if !column.not_null {
            return format!(
                "\tif v := m.{getter}(); v != \"\" {{\n\t\tr[\"{key}\"] = udbJSONColumn(v)\n\t}}\n"
            );
        }
        return format!("\tr[\"{key}\"] = udbJSONColumn(m.{getter}())\n");
    }
    if matches!(go_scalar_kind(&column.proto_type), GoScalar::Unknown) {
        // Message-typed (or unresolved-enum) column: no scalar round-trip.
        // Checked BEFORE the presence arm: an `optional` message field would
        // otherwise write a raw struct pointer.
        // Unreachable for declared fields (the render pre-scan refuses a
        // message outside a JSON column); kept total via the reflective codec.
        return format!(
            "\tif v, ok, err := udbclient.EncodeField(m, \"{key}\"); err != nil {{\n\t\treturn nil, fmt.Errorf(\"encode column %q: %w\", \"{key}\", err)\n\t}} else if ok {{\n\t\tr[\"{key}\"] = v\n\t}}\n"
        );
    }
    // #11: optional `bytes` — []byte is already nilable, so nil means unset (omit →
    // SQL NULL) while a present empty []byte{} is a real value to write. The
    // general presence arm below cannot express this (it guards a scalar pointer),
    // and the old fall-through wrote `null` for an unset optional bytes.
    if column.has_presence && matches!(go_scalar_kind(&column.proto_type), GoScalar::Bytes) {
        return format!("\tif m.{field} != nil {{\n\t\tr[\"{key}\"] = m.{getter}()\n\t}}\n");
    }
    // proto3 `optional` (non-bytes) renders as a pointer: an unset field must be
    // OMITTED from the record, never flattened to a zero value.
    if column.has_presence {
        return format!("\tif m.{field} != nil {{\n\t\tr[\"{key}\"] = m.{getter}()\n\t}}\n");
    }
    // Nullable string WITHOUT presence: Go cannot distinguish "" from unset, and
    // writing "" where the row held SQL NULL changes meaning — a unique index
    // treats two ""s as duplicates while two NULLs coexist, and format CHECKs
    // reject "". Omit the key so NULL round-trips as NULL. A column that must be
    // written as an empty string should be declared `optional` (presence) or
    // NOT NULL.
    if !column.not_null && matches!(go_scalar_kind(&column.proto_type), GoScalar::String) {
        return format!("\tif v := m.{getter}(); v != \"\" {{\n\t\tr[\"{key}\"] = v\n\t}}\n");
    }
    // Scalars (int*/bool/bytes/float, and NOT NULL strings) map straight into `any`.
    format!("\tr[\"{key}\"] = m.{getter}()\n")
}

/// The `m.Field = …` statement for one column (record -> proto). `alias` is the
/// entity's Go package alias, used to qualify enum types (which share the entity's
/// package in the common co-located-proto case).
fn go_from_row_stmt(column: &EntityColumnDescriptor, alias: &str) -> String {
    let key = &column.field_name;
    let field = go_pascal(&column.field_name);
    // The `decode column %q: %w` wrapper, shared by every fail-closed arm.
    let fail = |indent: &str| {
        format!("{indent}return nil, fmt.Errorf(\"decode column %q: %w\", \"{key}\", err)\n")
    };
    if column.is_array || !column.oneof_group.is_empty() || is_complex_map_column(column) {
        // Match the reflective write arm without naming oneof wrappers or map values.
        return format!(
            "\tif err := udbclient.DecodeField(m, \"{key}\", row[\"{key}\"]); err != nil {{\n{fail}\t}}\n",
            fail = fail("\t\t"),
        );
    }
    if is_go_timestamp(&column.proto_type) {
        // A malformed timestamp string now fails the row (#5); nil/empty leaves the
        // field unset (ok=false, no error).
        return format!(
            "\tif t, ok, err := udbAsTime(row[\"{key}\"]); err != nil {{\n{fail}\
             \t}} else if ok {{\n\
             \t\tm.{field} = timestamppb.New(t)\n\t}}\n",
            fail = fail("\t\t"),
        );
    }
    if !column.enum_values.is_empty() {
        if !go_enum_text_column(column)
            || (column.enum_cross_package && column.enum_go_import.is_none())
        {
            // Decode numeric enum values and unresolved foreign types through
            // the same descriptor codec used by ordinary typed Table reads.
            return format!(
                "\tif err := udbclient.DecodeField(m, \"{key}\", row[\"{key}\"]); err != nil {{\n{fail}\t}}\n",
                fail = fail("\t\t"),
            );
        }
        // The DB stores the enum as text: the short token, or the full name or
        // short token the column's enum_values list. Read it back through
        // protoc-gen-go's `<Type>_value` map. A same-package
        // enum uses the entity's own import alias; a cross-package enum uses the
        // foreign package's alias + type name resolved from `enum_go_import`.
        let (enum_alias, enum_type) = match column.enum_go_import.as_deref().and_then(parse_go_type)
        {
            Some((_, foreign_alias, foreign_type)) => (foreign_alias, foreign_type),
            None => (
                alias.to_string(),
                go_enum_type_name(&column.proto_type).to_string(),
            ),
        };
        let prefix = enum_common_prefix(&column.enum_values);
        // Dual-read tolerance: probe the full name first, then the short token
        // (prefix added back), so both stored forms decode.
        if column.has_presence {
            return format!(
                "\tif s, err := udbAsString(row[\"{key}\"]); err != nil {{\n{fail}\
                 \t}} else if row[\"{key}\"] != nil {{\n\
                 \t\tif v, ok := {enum_alias}.{enum_type}_value[s]; ok {{\n\
                 \t\t\te := {enum_alias}.{enum_type}(v)\n\t\t\tm.{field} = &e\n\
                 \t\t}} else if v, ok := {enum_alias}.{enum_type}_value[\"{prefix}\"+s]; ok {{\n\
                 \t\t\te := {enum_alias}.{enum_type}(v)\n\t\t\tm.{field} = &e\n\
                 \t\t}} else {{\n\t\t\terr := fmt.Errorf(\"unknown enum token %q\", s)\n{unknown}\t\t}}\n\t}}\n",
                fail = fail("\t\t"),
                unknown = fail("\t\t\t"),
            );
        }
        return format!(
            "\tif s, err := udbAsString(row[\"{key}\"]); err != nil {{\n{fail}\
             \t}} else if row[\"{key}\"] != nil {{\n\
             \t\tif v, ok := {enum_alias}.{enum_type}_value[s]; ok {{\n\
             \t\t\tm.{field} = {enum_alias}.{enum_type}(v)\n\
             \t\t}} else if v, ok := {enum_alias}.{enum_type}_value[\"{prefix}\"+s]; ok {{\n\
             \t\t\tm.{field} = {enum_alias}.{enum_type}(v)\n\
             \t\t}} else {{\n\t\t\terr := fmt.Errorf(\"unknown enum token %q\", s)\n{unknown}\t\t}}\n\t}}\n",
            fail = fail("\t\t"),
            unknown = fail("\t\t\t"),
        );
    }
    // #10: a JSON/JSONB textual column serializes the structured value back to
    // canonical JSON text rather than reading it as an opaque string (which for a
    // structured value would be its Go %v form, not JSON).
    if column.is_json || column.is_jsonb {
        // A message is decoded into a freshly allocated message of the field's
        // own type, resolved through protoreflect - so the generated file never
        // has to name that type or import its package.
        if let Some(go_map) = go_map_types(&column.proto_type)
            && is_map_json_column(column)
        {
            // Symmetric with the write arm: decode straight into the Go map.
            return format!(
                "\tif raw, ok := row[\"{key}\"]; ok && raw != nil {{\n\t\tencoded, err := udbAsJSONText(raw)\n\t\tif err != nil {{\n{fail}\t\t}}\n\t\tif encoded != \"\" && encoded != \"null\" {{\n\t\t\tvar decoded {go_map}\n\t\t\tif err := json.Unmarshal([]byte(encoded), &decoded); err != nil {{\n{fail2}\t\t\t}}\n\t\t\tm.{field} = decoded\n\t\t}}\n\t}}\n",
                fail = fail("\t\t\t"),
                fail2 = fail("\t\t\t\t"),
            );
        }
        if is_message_json_column(column) {
            return format!(
                "\tif raw, ok := row[\"{key}\"]; ok && raw != nil {{\n\t\tif err := udbDecodeJSONMessage(m, \"{key}\", raw); err != nil {{\n{fail}\t\t}}\n\t}}\n",
                fail = fail("\t\t\t"),
            );
        }
        let assign = if column.has_presence {
            format!("\t\tm.{field} = &encoded\n")
        } else {
            format!("\t\tm.{field} = encoded\n")
        };
        return format!(
            "\tif raw, ok := row[\"{key}\"]; ok && raw != nil {{\n\
             \t\tencoded, err := udbAsJSONText(raw)\n\
             \t\tif err != nil {{\n{fail}\t\t}}\n{assign}\t}}\n",
            fail = fail("\t\t\t"),
        );
    }
    let kind = go_scalar_kind(&column.proto_type);
    if matches!(kind, GoScalar::Unknown) {
        // Message-typed (or unresolved-enum) column: no scalar round-trip.
        return format!(
            "\tif err := udbclient.DecodeField(m, \"{key}\", row[\"{key}\"]); err != nil {{\n{fail}\t}}\n",
            fail = fail("\t\t"),
        );
    }
    // (coercer, cast-open, cast-close) for the value the coercer yields.
    let (coercer, cast_open, cast_close) = match kind {
        GoScalar::String => ("udbAsString", "", ""),
        GoScalar::Bool => ("udbAsBool", "", ""),
        GoScalar::Int32 => ("udbAsInt64", "int32(", ")"),
        GoScalar::Int64 => ("udbAsInt64", "", ""),
        GoScalar::Uint32 => ("udbAsUint64", "uint32(", ")"),
        GoScalar::Uint64 => ("udbAsUint64", "", ""),
        GoScalar::Float32 => ("udbAsFloat64", "float32(", ")"),
        GoScalar::Float64 => ("udbAsFloat64", "", ""),
        GoScalar::Bytes => ("udbAsBytes", "", ""),
        GoScalar::Unknown => unreachable!("Unknown handled above"),
    };
    // proto3 `optional` scalars are pointers: only assign when the row actually
    // carried the key, so an absent column stays nil rather than becoming a zero.
    // (`bytes` is already nilable and keeps the plain-slice form.)
    if column.has_presence && !matches!(kind, GoScalar::Bytes) {
        return format!(
            "\tif raw, ok := row[\"{key}\"]; ok && raw != nil {{\n\
             \t\tval, err := {coercer}(raw)\n\
             \t\tif err != nil {{\n{fail}\t\t}}\n\
             \t\tv := {cast_open}val{cast_close}\n\t\tm.{field} = &v\n\t}}\n",
            fail = fail("\t\t\t"),
        );
    }
    // Non-presence (and bytes): block-scoped coerce + assign, so a bad value fails
    // the row instead of decoding to a zero (#5).
    format!(
        "\t{{\n\
         \t\tval, err := {coercer}(row[\"{key}\"])\n\
         \t\tif err != nil {{\n{fail}\t\t}}\n\
         \t\tm.{field} = {cast_open}val{cast_close}\n\t}}\n",
        fail = fail("\t\t\t"),
    )
}

#[derive(Clone, Copy)]
enum GoScalar {
    String,
    Bool,
    Int32,
    Int64,
    Uint32,
    Uint64,
    Float32,
    Float64,
    Bytes,
    Unknown,
}

fn go_scalar_kind(proto_type: &str) -> GoScalar {
    match proto_type.trim_start_matches('.') {
        "string" => GoScalar::String,
        "bool" => GoScalar::Bool,
        "int32" | "sint32" | "sfixed32" => GoScalar::Int32,
        "int64" | "sint64" | "sfixed64" => GoScalar::Int64,
        // #12: unsigned/fixed proto scalars map to Go uint32/uint64 — folding them
        // into the signed kinds emitted `int32(...)`/`int64(...)`, which does not
        // compile against a `uint32`/`uint64` protobuf field.
        "uint32" | "fixed32" => GoScalar::Uint32,
        "uint64" | "fixed64" => GoScalar::Uint64,
        "float" => GoScalar::Float32,
        "double" => GoScalar::Float64,
        "bytes" => GoScalar::Bytes,
        _ => GoScalar::Unknown,
    }
}

/// Once-per-file safe `any` -> typed coercion helpers used by `…FromUDBRow`.
///
/// Every coercer returns `(T, error)` and FAILS CLOSED on a type mismatch instead
/// of returning a zero value: a bad row must fail the read, not silently decode to
/// a zero (#5). Numbers arrive as `json.Number` (the SDK's `decodeRecordJSON`
/// decodes with `UseNumber` to preserve integer precision), so the integer/float
/// coercers parse the exact digits and reject overflow / fractional / sign errors
/// (#9/#12). A `nil` (absent/NULL column) is NOT an error — it yields the zero
/// value with a nil error so an absent column leaves the field unset.
fn go_coercion_helpers(needs_time: bool, needs_json_message: bool) -> String {
    let mut out = String::new();
    // A protected column read without the PII scope holds this placeholder, which is no
    // value of the field, whatever the field's type.
    out.push_str(
        "func udbWithoutRedacted(row map[string]any, protected ...string) map[string]any {\n\tvar clean map[string]any\n\tfor _, column := range protected {\n\t\tif row[column] == \"***MASKED***\" {\n\t\t\tif clean == nil {\n\t\t\t\tclean = make(map[string]any, len(row))\n\t\t\t\tfor k, v := range row {\n\t\t\t\t\tclean[k] = v\n\t\t\t\t}\n\t\t\t}\n\t\t\tdelete(clean, column)\n\t\t}\n\t}\n\tif clean != nil {\n\t\treturn clean\n\t}\n\treturn row\n}\n\n",
    );
    out.push_str(
        "func udbAsString(v any) (string, error) {\n\tswitch s := v.(type) {\n\tcase nil:\n\t\treturn \"\", nil\n\tcase string:\n\t\treturn s, nil\n\t}\n\treturn \"\", fmt.Errorf(\"expected string, got %T\", v)\n}\n\n",
    );
    out.push_str(
        "func udbAsBool(v any) (bool, error) {\n\tswitch b := v.(type) {\n\tcase nil:\n\t\treturn false, nil\n\tcase bool:\n\t\treturn b, nil\n\t}\n\treturn false, fmt.Errorf(\"expected bool, got %T\", v)\n}\n\n",
    );
    // #9: json.Number.Int64 rejects a fractional or out-of-range value; the float64
    // arm (legacy/non-UseNumber sources) rejects a non-integral value and any value
    // outside int64 (int64(n) round-trips only when the value is representable).
    out.push_str(
        "func udbAsInt64(v any) (int64, error) {\n\tswitch n := v.(type) {\n\tcase nil:\n\t\treturn 0, nil\n\tcase int64:\n\t\treturn n, nil\n\tcase int32:\n\t\treturn int64(n), nil\n\tcase int:\n\t\treturn int64(n), nil\n\tcase json.Number:\n\t\ti, err := n.Int64()\n\t\tif err != nil {\n\t\t\treturn 0, fmt.Errorf(\"expected 64-bit integer, got %q: %w\", n.String(), err)\n\t\t}\n\t\treturn i, nil\n\tcase string:\n\t\ti, err := strconv.ParseInt(n, 10, 64)\n\t\tif err != nil {\n\t\t\treturn 0, fmt.Errorf(\"expected 64-bit integer, got %q: %w\", n, err)\n\t\t}\n\t\treturn i, nil\n\tcase float64:\n\t\tif i := int64(n); float64(i) == n {\n\t\t\treturn i, nil\n\t\t}\n\t\treturn 0, fmt.Errorf(\"expected integer, got non-integral or out-of-range %v\", n)\n\t}\n\treturn 0, fmt.Errorf(\"expected integer, got %T\", v)\n}\n\n",
    );
    // #12: unsigned coercer. json.Number is parsed with ParseUint so a negative or
    // overflowing value is rejected; the signed arms reject a negative source.
    out.push_str(
        "func udbAsUint64(v any) (uint64, error) {\n\tswitch n := v.(type) {\n\tcase nil:\n\t\treturn 0, nil\n\tcase uint64:\n\t\treturn n, nil\n\tcase uint32:\n\t\treturn uint64(n), nil\n\tcase uint:\n\t\treturn uint64(n), nil\n\tcase int64:\n\t\tif n < 0 {\n\t\t\treturn 0, fmt.Errorf(\"expected unsigned integer, got negative %d\", n)\n\t\t}\n\t\treturn uint64(n), nil\n\tcase int32:\n\t\tif n < 0 {\n\t\t\treturn 0, fmt.Errorf(\"expected unsigned integer, got negative %d\", n)\n\t\t}\n\t\treturn uint64(n), nil\n\tcase int:\n\t\tif n < 0 {\n\t\t\treturn 0, fmt.Errorf(\"expected unsigned integer, got negative %d\", n)\n\t\t}\n\t\treturn uint64(n), nil\n\tcase json.Number:\n\t\tu, err := strconv.ParseUint(n.String(), 10, 64)\n\t\tif err != nil {\n\t\t\treturn 0, fmt.Errorf(\"expected 64-bit unsigned integer, got %q: %w\", n.String(), err)\n\t\t}\n\t\treturn u, nil\n\tcase string:\n\t\tu, err := strconv.ParseUint(n, 10, 64)\n\t\tif err != nil {\n\t\t\treturn 0, fmt.Errorf(\"expected 64-bit unsigned integer, got %q: %w\", n, err)\n\t\t}\n\t\treturn u, nil\n\tcase float64:\n\t\tif n < 0 {\n\t\t\treturn 0, fmt.Errorf(\"expected unsigned integer, got negative %v\", n)\n\t\t}\n\t\tif u := uint64(n); float64(u) == n {\n\t\t\treturn u, nil\n\t\t}\n\t\treturn 0, fmt.Errorf(\"expected unsigned integer, got non-integral or out-of-range %v\", n)\n\t}\n\treturn 0, fmt.Errorf(\"expected unsigned integer, got %T\", v)\n}\n\n",
    );
    out.push_str(
        "func udbAsFloat64(v any) (float64, error) {\n\tswitch n := v.(type) {\n\tcase nil:\n\t\treturn 0, nil\n\tcase float64:\n\t\treturn n, nil\n\tcase float32:\n\t\treturn float64(n), nil\n\tcase int64:\n\t\treturn float64(n), nil\n\tcase int:\n\t\treturn float64(n), nil\n\tcase json.Number:\n\t\tf, err := n.Float64()\n\t\tif err != nil {\n\t\t\treturn 0, fmt.Errorf(\"expected number, got %q: %w\", n.String(), err)\n\t\t}\n\t\treturn f, nil\n\tcase string:\n\t\t// NaN, Infinity and a NUMERIC read as text.\n\t\tf, err := strconv.ParseFloat(n, 64)\n\t\tif err != nil {\n\t\t\treturn 0, fmt.Errorf(\"expected number, got %q: %w\", n, err)\n\t\t}\n\t\treturn f, nil\n\t}\n\treturn 0, fmt.Errorf(\"expected number, got %T\", v)\n}\n\n",
    );
    // #2: a bytes column round-trips through record_json as a base64 STRING
    // (json.Marshal encodes []byte that way), so decode it — the old `[]byte(s)`
    // returned the base64 text verbatim as the field value.
    out.push_str(
        "func udbAsBytes(v any) ([]byte, error) {\n\tswitch b := v.(type) {\n\tcase nil:\n\t\treturn nil, nil\n\tcase []byte:\n\t\treturn b, nil\n\tcase string:\n\t\tdecoded, err := base64.StdEncoding.DecodeString(b)\n\t\tif err != nil {\n\t\t\treturn nil, fmt.Errorf(\"expected base64-encoded bytes: %w\", err)\n\t\t}\n\t\treturn decoded, nil\n\t}\n\treturn nil, fmt.Errorf(\"expected bytes, got %T\", v)\n}\n\n",
    );
    // #10: a JSON/JSONB column comes back as a structured value (map/slice/number)
    // OR as JSON text; canonicalize either into JSON text for the string field.
    out.push_str(
        "func udbAsJSONText(v any) (string, error) {\n\tswitch s := v.(type) {\n\tcase nil:\n\t\treturn \"\", nil\n\tcase string:\n\t\tif c := udbFirstJSONByte(s); (c == 0x7b || c == 0x5b) && json.Valid([]byte(s)) {\n\t\t\treturn s, nil\n\t\t}\n\t}\n\tb, err := json.Marshal(v)\n\tif err != nil {\n\t\treturn \"\", fmt.Errorf(\"encode JSON value: %w\", err)\n\t}\n\treturn string(b), nil\n}\n\n",
    );
    // The broker reads a string as JSON text, so a JSON string goes as its text.
    out.push_str(
        "func udbFirstJSONByte(s string) byte {\n\tfor i := 0; i < len(s); i++ {\n\t\tswitch s[i] {\n\t\tcase ' ', '\\t', '\\n', '\\r':\n\t\t\tcontinue\n\t\t}\n\t\treturn s[i]\n\t}\n\treturn 0\n}\n\nfunc udbJSONColumn(s string) any {\n\tif udbFirstJSONByte(s) == '\"' {\n\t\treturn s\n\t}\n\treturn json.RawMessage(s)\n}\n\n",
    );
    // A protobuf message stored in a JSON/JSONB column is written by
    // `udbclient.EncodeField`. The decode side allocates the field's own message
    // via protoreflect, so this file never names that message's Go type, and uses
    // protojson.Unmarshal, which reads both stored shapes: the SDK codec's proto
    // names and enum numbers, and the camelCase names, enum symbols and omitted
    // defaults that rows written by earlier generated helpers still hold.
    if needs_json_message {
        out.push_str(
            "func udbDecodeJSONMessage(m proto.Message, field string, raw any) error {\n\tif raw == nil {\n\t\treturn nil\n\t}\n\tvar encoded string\n\tswitch s := raw.(type) {\n\tcase string:\n\t\tencoded = s\n\tcase []byte:\n\t\tencoded = string(s)\n\tdefault:\n\t\tb, err := json.Marshal(raw)\n\t\tif err != nil {\n\t\t\treturn fmt.Errorf(\"encode JSON value: %w\", err)\n\t\t}\n\t\tencoded = string(b)\n\t}\n\tif encoded == \"\" || encoded == \"null\" {\n\t\treturn nil\n\t}\n\trm := m.ProtoReflect()\n\tfd := rm.Descriptor().Fields().ByName(protoreflect.Name(field))\n\tif fd == nil || fd.Message() == nil || fd.IsList() || fd.IsMap() {\n\t\treturn fmt.Errorf(\"field %q is not a singular message field\", field)\n\t}\n\tmsg := rm.NewField(fd).Message()\n\tif err := protojson.Unmarshal([]byte(encoded), msg.Interface()); err != nil {\n\t\treturn fmt.Errorf(\"decode JSON message: %w\", err)\n\t}\n\trm.Set(fd, protoreflect.ValueOfMessage(msg))\n\treturn nil\n}\n\n",
        );
    }
    if needs_time {
        out.push_str(
            // The broker renders timestamps in more than one layout across column
            // types (offset form for TIMESTAMPTZ, space-separated for some
            // TIMESTAMP renderings, bare dates for DATE). Try the canonical form
            // first, then fall back through the observed set. A non-empty string
            // that matches NO layout is a decode error (fail closed), not a silent
            // zero; nil/empty means the column was absent/NULL (ok=false, no error).
            "func udbAsTime(v any) (time.Time, bool, error) {\n\tif v == nil {\n\t\treturn time.Time{}, false, nil\n\t}\n\ts, ok := v.(string)\n\tif !ok {\n\t\treturn time.Time{}, false, fmt.Errorf(\"expected timestamp string, got %T\", v)\n\t}\n\tif s == \"\" {\n\t\treturn time.Time{}, false, nil\n\t}\n\tfor _, layout := range []string{\n\t\ttime.RFC3339Nano,\n\t\ttime.RFC3339,\n\t\t\"2006-01-02T15:04:05\",\n\t\t\"2006-01-02 15:04:05.999999999Z07:00\",\n\t\t\"2006-01-02 15:04:05\",\n\t\t\"2006-01-02\",\n\t} {\n\t\tif t, err := time.Parse(layout, s); err == nil {\n\t\t\treturn t, true, nil\n\t\t}\n\t}\n\treturn time.Time{}, false, fmt.Errorf(\"unrecognized timestamp format %q\", s)\n}\n",
        );
    }
    out
}

/// Apply the `udb sdk generate` selectors to the full RPC manifest.
///
/// Order: validate `--service` names, then keep an RPC iff it satisfies every
/// active selector. With an all-default [`SdkSelector`] this returns a clone of
/// the input (identical to historical behavior).
///
/// `--include-deps`: the descriptor manifest exposes no explicit inter-service
/// dependency edges (services declare backend `requires_*`, not "service A
/// needs service B"), so a service's only derivable "dependency set" is itself.
/// We therefore treat `--include-deps` as an accepted, documented no-op rather
/// than fabricating an edge that proto does not assert. If proto later gains a
/// `depends_on_service` option, expand `selected_services` here.
///
/// `--strict-server-capabilities`: drop RPCs marked `internal_grpc_only` — a
/// generated client speaking the public/control-plane channel cannot reach the
/// loopback-only listener, so emitting a typed wrapper for it would be a
/// capability lie.
fn apply_selectors(
    manifest: &[RpcDescriptor],
    selector: &SdkSelector,
) -> Result<Vec<RpcDescriptor>, String> {
    // Validate --service against the known native/logical service IDs.
    if !selector.services.is_empty() {
        let known: BTreeSet<String> = manifest
            .iter()
            .flat_map(|rpc| {
                [
                    rpc.native_service_id.clone(),
                    rpc.logical_service_id.clone(),
                ]
            })
            .filter(|id| !id.is_empty())
            .collect();
        let unknown: Vec<&String> = selector
            .services
            .iter()
            .filter(|id| !known.contains(*id))
            .collect();
        if !unknown.is_empty() {
            let mut sorted: Vec<&String> = known.iter().collect();
            sorted.sort();
            return Err(format!(
                "unknown --service {:?}; known services: {}",
                unknown,
                sorted
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }

    let selected: Vec<RpcDescriptor> = manifest
        .iter()
        .filter(|rpc| selector_matches(rpc, selector))
        .cloned()
        .collect();
    Ok(selected)
}

fn selector_matches(rpc: &RpcDescriptor, selector: &SdkSelector) -> bool {
    if let Some(surface) = &selector.surface {
        if !rpc_matches_surface(rpc, surface) {
            return false;
        }
    }
    if !selector.services.is_empty()
        && !selector
            .services
            .iter()
            .any(|id| id == &rpc.native_service_id || id == &rpc.logical_service_id)
    {
        return false;
    }
    if selector.native_only && rpc.native_service_id.is_empty() {
        return false;
    }
    if selector.strict_server_capabilities && rpc.internal_grpc_only {
        return false;
    }
    true
}

/// Resolve the languages to generate. `all` → every subdir of `templates_root`;
/// otherwise just the requested one (validated to exist).
/// The template directory name for a language alias the CLI help advertises
/// (`ts` is `typescript`); the same aliases `udb sdk init` accepts. Any other
/// value is left unchanged so a custom template directory still resolves.
fn canonical_lang(lang: &str) -> &str {
    match lang.trim().to_ascii_lowercase().as_str() {
        "ts" | "typescript" | "node" | "javascript" => "typescript",
        "py" | "python" => "python",
        "go" | "golang" => "go",
        "java" | "jvm" => "java",
        "cs" | "c#" | "csharp" | "dotnet" => "csharp",
        "php" | "laravel" | "symfony" => "php",
        "rust" | "rs" | "cargo" => "rust",
        _ => lang,
    }
}

fn resolve_langs(templates_root: &Path, lang: &str) -> Result<Vec<String>, String> {
    let lang = canonical_lang(lang);
    if lang == "all" {
        let mut langs = Vec::new();
        let entries = std::fs::read_dir(templates_root).map_err(|e| e.to_string())?;
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                langs.push(entry.file_name().to_string_lossy().to_string());
            }
        }
        langs.sort();
        Ok(langs)
    } else if templates_root.join(lang).is_dir() {
        Ok(vec![lang.to_string()])
    } else {
        Ok(Vec::new())
    }
}

/// master-plan 10.6: the per-backend ORM capability tier, projected at SDK
/// generation time from [`udb::backend::BackendKind::orm_tier`] over the single
/// authoritative [`udb::backend::BackendKind::ALL`] variant enumeration. Emitted
/// as a `{ "<backend token>": "<orm tier>" }` object so it can be embedded as a
/// build-time constant the SDK ORM layer feature-gates on (GetCapabilities needs
/// admin_scope and is not reachable by an ORM client at runtime). DERIVED, never
/// a parallel `OrmTier` enum.
fn backend_orm_tiers_json() -> serde_json::Value {
    let map: serde_json::Map<String, serde_json::Value> = udb::backend::BackendKind::ALL
        .iter()
        .map(|kind| {
            (
                kind.as_str().to_string(),
                serde_json::Value::from(kind.orm_tier()),
            )
        })
        .collect();
    serde_json::Value::Object(map)
}

/// master-plan 10.4: the per-backend transaction honesty role, projected at SDK
/// generation time from [`udb::backend::BackendKind::role`]. This is the same
/// [`udb::backend::BackendRole`] source the runtime uses; SDK UnitOfWork helpers
/// embed it so they can fail closed before claiming a BeginTx transaction on a
/// projection-only backend.
fn backend_roles_json() -> serde_json::Value {
    let map: serde_json::Map<String, serde_json::Value> = udb::backend::BackendKind::ALL
        .iter()
        .map(|kind| {
            (
                kind.as_str().to_string(),
                serde_json::Value::from(kind.role().as_str()),
            )
        })
        .collect();
    serde_json::Value::Object(map)
}

fn backend_roles_java_literal() -> String {
    let entries = udb::backend::BackendKind::ALL
        .iter()
        .map(|kind| {
            format!(
                "Map.entry(\"{}\", \"{}\")",
                kind.as_str(),
                kind.role().as_str()
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("Map.ofEntries({entries})")
}

fn backend_orm_tiers_java_literal() -> String {
    let entries = udb::backend::BackendKind::ALL
        .iter()
        .map(|kind| format!("Map.entry(\"{}\", \"{}\")", kind.as_str(), kind.orm_tier()))
        .collect::<Vec<_>>()
        .join(", ");
    format!("Map.ofEntries({entries})")
}

fn json_string_literal(value: &serde_json::Value) -> String {
    serde_json::to_string(&value.to_string()).unwrap_or_else(|_| "\"{}\"".to_string())
}

/// Scalar substitutions common to every language.
fn base_scalars(manifest: &[RpcDescriptor], service_count: usize) -> Vec<(String, String)> {
    vec![
        (
            "UDB_VERSION".to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
        ),
        (
            "PROTOCOL_VERSION".to_string(),
            udb::runtime::native_catalog::protocol_version().to_string(),
        ),
        ("RPC_COUNT".to_string(), manifest.len().to_string()),
        ("SERVICE_COUNT".to_string(), service_count.to_string()),
        // master-plan 10.6: embed the per-backend ORM capability tier as a
        // build-time constant. `BackendKind::orm_tier()` DERIVES it from the
        // storage tier (`BackendTier`, the single tier source of truth) — there
        // is no parallel enum. We embed at generation time because the runtime
        // `GetCapabilities` RPC requires admin_scope, so an ORM client cannot
        // read the tier itself; the SDK feature-gates ORM capabilities (e.g.
        // eager `.include()` is only valid for `"relational"`) on this map.
        (
            "ORM_TIERS".to_string(),
            backend_orm_tiers_json().to_string(),
        ),
        (
            "ORM_TIERS_STRING".to_string(),
            json_string_literal(&backend_orm_tiers_json()),
        ),
        (
            "ORM_TIERS_JAVA".to_string(),
            backend_orm_tiers_java_literal(),
        ),
        (
            "BACKEND_ROLES".to_string(),
            backend_roles_json().to_string(),
        ),
        (
            "BACKEND_ROLES_STRING".to_string(),
            json_string_literal(&backend_roles_json()),
        ),
        (
            "BACKEND_ROLES_JAVA".to_string(),
            backend_roles_java_literal(),
        ),
        (
            "GENERATED_NOTE".to_string(),
            "Generated by `udb sdk generate` from the embedded proto descriptor set. \
             Edit the template under sdk-templates/<lang>/, not this file."
                .to_string(),
        ),
    ]
}

/// Walk one language's template dir, rendering/copying each file. Returns
/// `(rendered_count, copied_count)`.
fn render_language(
    tmpl_dir: &Path,
    out_dir: &Path,
    manifest: &[RpcDescriptor],
    entities: &[EntityDescriptor],
    scalars: &[(String, String)],
    output: &mut GenerationOutput,
) -> Result<(usize, usize), String> {
    let mut files: Vec<PathBuf> = Vec::new();
    collect_files(tmpl_dir, &mut files).map_err(|e| e.to_string())?;
    files.sort();

    let mut rendered = 0usize;
    let mut copied = 0usize;
    for src in &files {
        let rel = src.strip_prefix(tmpl_dir).map_err(|e| e.to_string())?;
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        if should_skip(&rel_str) {
            continue;
        }

        if rel_str.ends_with(".tmpl") {
            let raw =
                std::fs::read_to_string(src).map_err(|e| format!("read {}: {e}", src.display()))?;
            let body = render_text(&raw, manifest, entities, scalars);
            if let Some(token) = first_unresolved_template_token(&body) {
                return Err(format!(
                    "{} rendered unresolved template token {token}",
                    rel_str
                ));
            }
            let dest_rel = rel_str.trim_end_matches(".tmpl");
            let dest = out_dir.join(dest_rel);
            output.emit(&dest, body.as_bytes())?;
            rendered += 1;
        } else {
            let bytes = std::fs::read(src).map_err(|e| format!("read {}: {e}", src.display()))?;
            let dest = out_dir.join(&rel_str);
            output.emit(&dest, &bytes)?;
            copied += 1;
        }
    }
    Ok((rendered, copied))
}

/// Files the generator never emits into the SDK tree: per-lang config, dotfiles,
/// and template-dir documentation (`README.md`/`TEMPLATES.md` under
/// `sdk-templates/<lang>/` explain the template itself — emitting them would
/// clobber the SDK's own README).
fn should_skip(rel: &str) -> bool {
    let name = rel.rsplit('/').next().unwrap_or(rel);
    matches!(
        name,
        "sdkgen.yaml" | "sdkgen.toml" | "README.md" | "TEMPLATES.md"
    ) || name.starts_with('.')
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, out)?;
        } else {
            out.push(path);
        }
    }
    Ok(())
}

fn write_file(dest: &Path, contents: &[u8]) -> Result<(), String> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    }
    std::fs::write(dest, contents).map_err(|e| format!("write {}: {e}", dest.display()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutputMode {
    Write,
    Check,
}

/// Both template files and the canonical Go entity renderer emit here. Check
/// mode reads only the destinations generation owns; unrelated files are left
/// alone, and no destination directory is created for missing output.
struct GenerationOutput {
    mode: OutputMode,
    stale: BTreeSet<PathBuf>,
}

impl GenerationOutput {
    fn new(mode: OutputMode) -> Self {
        Self {
            mode,
            stale: BTreeSet::new(),
        }
    }

    fn emit(&mut self, dest: &Path, contents: &[u8]) -> Result<(), String> {
        if self.mode == OutputMode::Write {
            return write_file(dest, contents);
        }
        match std::fs::read(dest) {
            Ok(existing) if existing.as_slice() == contents => {
                // If multiple templates emit the same path, the final emission
                // wins, exactly as it does during ordinary generation.
                self.stale.remove(dest);
            }
            Ok(_) => {
                self.stale.insert(dest.to_path_buf());
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                self.stale.insert(dest.to_path_buf());
            }
            Err(err) => return Err(format!("read {}: {err}", dest.display())),
        }
        Ok(())
    }

    /// A generated file that should no longer exist.
    fn remove(&mut self, dest: &Path) -> Result<(), String> {
        if self.mode == OutputMode::Check {
            self.stale.insert(dest.to_path_buf());
            return Ok(());
        }
        std::fs::remove_file(dest).map_err(|e| format!("remove {}: {e}", dest.display()))
    }
}

// ── Rendering engine ────────────────────────────────────────────────────────

/// Render a template: expand per-RPC/per-service/per-entity blocks, apply
/// global non-entity defaults, then substitute scalar placeholders across the
/// whole result.
fn render_text(
    template: &str,
    manifest: &[RpcDescriptor],
    entities: &[EntityDescriptor],
    scalars: &[(String, String)],
) -> String {
    let expanded = expand_blocks(template, manifest, entities);
    let with_defaults = apply_global_template_defaults(&expanded);
    apply_scalars(&with_defaults, scalars)
}

fn apply_global_template_defaults(text: &str) -> String {
    const EMPTY_GLOBALS: [&str; 6] = [
        "{{ENTITY_TS_RELATION_ACCESSORS}}",
        "{{ENTITY_PY_RELATION_ACCESSORS}}",
        "{{ENTITY_GO_RELATION_ACCESSORS}}",
        "{{ENTITY_CSHARP_RELATION_ACCESSORS}}",
        "{{ENTITY_JAVA_RELATION_ACCESSORS}}",
        "{{ENTITY_PHP_RELATION_ACCESSORS}}",
    ];
    let mut out = text.to_string();
    for token in EMPTY_GLOBALS {
        out = out.replace(token, "");
    }
    out
}

fn first_unresolved_template_token(text: &str) -> Option<String> {
    let mut rest = text;
    while let Some(start) = rest.find("{{") {
        let after_start = &rest[start..];
        let Some(end) = after_start.find("}}") else {
            return Some(after_start.chars().take(48).collect());
        };
        let token = &after_start[..end + 2];
        // A nested Go string slice renders adjacent braces around quoted
        // elements (or an empty inner slice). Those are language syntax.
        // Continue inside skipped literals so a nested unknown placeholder is
        // still refused; template docs also mention the entity token family.
        let inner = after_start[2..end].trim();
        let quoted_or_empty_literal = inner.starts_with('"') || inner.is_empty();
        if token != "{{ENTITY_*}}" && !quoted_or_empty_literal {
            return Some(token.to_string());
        }
        rest = &after_start[2..];
    }
    None
}

const RPC_BEGIN: &str = "@@UDB_RPC_BEGIN";
const RPC_END: &str = "@@UDB_RPC_END";
const SVC_BEGIN: &str = "@@UDB_SERVICE_BEGIN";
const SVC_END: &str = "@@UDB_SERVICE_END";
const ENTITY_BEGIN: &str = "@@UDB_ENTITY_BEGIN";
const ENTITY_END: &str = "@@UDB_ENTITY_END";

/// Expand all template blocks: service blocks first (recursing into any RPC
/// blocks NESTED inside each service body, scoped to that service), then any
/// remaining top-level RPC blocks. Nesting matters because the idiomatic shape
/// is "one client class per service, one method per RPC" — i.e. an RPC block
/// inside a service block.
fn expand_blocks(text: &str, manifest: &[RpcDescriptor], entities: &[EntityDescriptor]) -> String {
    let after_services = expand_service_blocks(text, manifest);
    let after_entities = expand_entity_blocks(&after_services, entities);
    expand_rpc_blocks(&after_entities, manifest)
}

/// Expand `@@UDB_SERVICE_BEGIN…@@UDB_SERVICE_END` blocks once per service. Each
/// per-service body has its `{{SERVICE_*}}` placeholders substituted (so a nested
/// `service={{SERVICE_NAME}}` filter becomes concrete) and is then run through
/// [`expand_rpc_blocks`], so RPC blocks nested inside a service expand against
/// that one service. Lines outside service blocks (including top-level RPC
/// blocks) are copied verbatim for the later pass.
fn expand_service_blocks(text: &str, manifest: &[RpcDescriptor]) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < lines.len() {
        let line = lines[i];
        if let Some(filter) = marker_filter(line, SVC_BEGIN) {
            let (body, next) = collect_body(&lines, i + 1, SVC_END);
            for svc in services_of(manifest)
                .into_iter()
                .filter(|s| service_matches(s, &filter))
            {
                let with_service = substitute_service(&body, &svc, manifest);
                out.push_str(&expand_rpc_blocks(&with_service, manifest));
            }
            i = next;
        } else {
            out.push_str(line);
            out.push('\n');
            i += 1;
        }
    }
    out
}

/// Expand `@@UDB_RPC_BEGIN…@@UDB_RPC_END` blocks once per matching RPC.
fn expand_rpc_blocks(text: &str, manifest: &[RpcDescriptor]) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < lines.len() {
        let line = lines[i];
        if let Some(filter) = marker_filter(line, RPC_BEGIN) {
            let (body, next) = collect_body(&lines, i + 1, RPC_END);
            for rpc in manifest.iter().filter(|r| rpc_matches(r, &filter)) {
                out.push_str(&substitute_rpc(&body, rpc, manifest));
            }
            i = next;
        } else {
            out.push_str(line);
            out.push('\n');
            i += 1;
        }
    }
    out
}

/// Expand `@@UDB_ENTITY_BEGIN…@@UDB_ENTITY_END` blocks once per entity.
fn expand_entity_blocks(text: &str, entities: &[EntityDescriptor]) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < lines.len() {
        let line = lines[i];
        if line.contains(ENTITY_BEGIN) {
            let (body, next) = collect_body(&lines, i + 1, ENTITY_END);
            for entity in entities {
                out.push_str(&substitute_entity(&body, entity));
            }
            i = next;
        } else {
            out.push_str(line);
            out.push('\n');
            i += 1;
        }
    }
    out
}

/// If `line` contains `token`, return the remainder of the line after the token
/// (the optional filter), trimmed. Otherwise `None`.
fn marker_filter(line: &str, token: &str) -> Option<String> {
    line.find(token)
        .map(|idx| line[idx + token.len()..].trim().to_string())
}

/// Collect block-body lines starting at `start` until a line containing
/// `end_token`. Returns the body (each line newline-terminated) and the index
/// just past the end marker. If the end marker is absent, consumes to EOF.
fn collect_body(lines: &[&str], start: usize, end_token: &str) -> (String, usize) {
    let mut body = String::new();
    let mut i = start;
    while i < lines.len() {
        if lines[i].contains(end_token) {
            return (body, i + 1);
        }
        body.push_str(lines[i]);
        body.push('\n');
        i += 1;
    }
    (body, i)
}

/// Parse a `key=value` filter string into matchers. Supported keys: `service`,
/// `kind`, `surface` (`public`|`control_plane`|`peer`, matched against the
/// owning service's listener flags), `auth` (the RPC's `auth_mode`), and
/// `native_service` (the RPC's `native_service_id` or `logical_service_id`).
/// Unknown tokens are ignored.
struct BlockFilter {
    service: Option<String>,
    kind: Option<String>,
    surface: Option<String>,
    auth: Option<String>,
    native_service: Option<String>,
}

fn parse_filter(filter: &str) -> BlockFilter {
    let mut service = None;
    let mut kind = None;
    let mut surface = None;
    let mut auth = None;
    let mut native_service = None;
    for token in filter.split_whitespace() {
        if let Some(v) = token.strip_prefix("service=") {
            service = Some(v.to_string());
        } else if let Some(v) = token.strip_prefix("kind=") {
            kind = Some(v.to_string());
        } else if let Some(v) = token.strip_prefix("surface=") {
            surface = Some(v.to_string());
        } else if let Some(v) = token.strip_prefix("auth=") {
            auth = Some(v.to_string());
        } else if let Some(v) = token.strip_prefix("native_service=") {
            native_service = Some(v.to_string());
        }
    }
    BlockFilter {
        service,
        kind,
        surface,
        auth,
        native_service,
    }
}

/// Whether `rpc`'s owning service may bind the named listener surface
/// (`public`|`control_plane`|`peer`).
fn rpc_matches_surface(rpc: &RpcDescriptor, surface: &str) -> bool {
    match surface {
        "public" => rpc.public_listener_allowed,
        "control_plane" => rpc.control_plane_listener_allowed,
        "peer" => rpc.peer_listener_allowed,
        _ => false,
    }
}

fn rpc_matches(rpc: &RpcDescriptor, filter: &str) -> bool {
    let f = parse_filter(filter);
    if let Some(svc) = &f.service {
        if &rpc.service_name != svc && &rpc.service_full() != svc {
            return false;
        }
    }
    if let Some(kind) = &f.kind {
        if rpc.kind() != kind {
            return false;
        }
    }
    if let Some(surface) = &f.surface {
        if !rpc_matches_surface(rpc, surface) {
            return false;
        }
    }
    if let Some(auth) = &f.auth {
        if &rpc.auth_mode != auth {
            return false;
        }
    }
    if let Some(native) = &f.native_service {
        if &rpc.native_service_id != native && &rpc.logical_service_id != native {
            return false;
        }
    }
    true
}

#[derive(Clone)]
struct ServiceInfo {
    name: String,
    pkg: String,
}

impl ServiceInfo {
    fn full(&self) -> String {
        format!("{}.{}", self.pkg, self.name)
    }
}

fn services_of(manifest: &[RpcDescriptor]) -> Vec<ServiceInfo> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for rpc in manifest {
        let full = rpc.service_full();
        if seen.insert(full) {
            out.push(ServiceInfo {
                name: rpc.service_name.clone(),
                pkg: rpc.service_pkg.clone(),
            });
        }
    }
    out
}

fn service_matches(svc: &ServiceInfo, filter: &str) -> bool {
    let f = parse_filter(filter);
    match &f.service {
        Some(s) => &svc.name == s || &svc.full() == s,
        None => true,
    }
}

/// Where an RPC is served, for generated point-of-use docs.
fn rpc_listener_label(rpc: &RpcDescriptor) -> &'static str {
    if rpc.internal_grpc_only {
        "internal loopback only"
    } else if rpc.service_pkg.starts_with("udb.services.") {
        "data plane (UDB_GRPC_TARGET, default :50051)"
    } else if rpc.peer_listener_allowed && !rpc.control_plane_listener_allowed {
        "WebRTC peer listener (default :50071)"
    } else {
        "native control plane (UDB_AUTH_TARGET, default :50061)"
    }
}

/// A Go string-slice literal body: `"a", "b"`.
fn go_string_list(values: &[String]) -> String {
    values
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn substitute_rpc(body: &str, rpc: &RpcDescriptor, manifest: &[RpcDescriptor]) -> String {
    let alias_snake = rpc_alias_snake(rpc);
    let alias_camel = rpc_alias_camel(rpc);
    let alias_pascal = rpc_alias_pascal(rpc);
    let php_method_camel = php_rpc_method_camel(rpc, manifest, &alias_camel);
    let php_method_alias_entries =
        php_method_alias_entries(rpc, manifest, &alias_snake, &php_method_camel);
    let rest_operation_id = if rpc.rest_operation_id.trim().is_empty() {
        alias_camel.clone()
    } else {
        rpc.rest_operation_id.clone()
    };
    let pairs: [(&str, String); 34] = [
        ("{{RPC_NAME}}", rpc.method.clone()),
        ("{{RPC_WIRE_NAME}}", rpc.method.clone()),
        ("{{RPC_SNAKE}}", rpc.method_snake.clone()),
        ("{{RPC_ALIAS_SNAKE}}", alias_snake.clone()),
        ("{{RPC_ALIAS_CAMEL}}", alias_camel.clone()),
        ("{{RPC_ALIAS_PASCAL}}", alias_pascal.clone()),
        ("{{REST_OPERATION_ID}}", rest_operation_id.clone()),
        ("{{RPC_HTTP_METHOD}}", rpc.http_verb.clone()),
        ("{{RPC_HTTP_PATH}}", rpc.http_path.clone()),
        ("{{PHP_RPC_METHOD_CAMEL}}", php_method_camel),
        ("{{RPC_INPUT}}", rpc.input_short.clone()),
        ("{{RPC_INPUT_PKG}}", rpc.input_pkg.clone()),
        ("{{RPC_OUTPUT}}", rpc.output_short.clone()),
        ("{{RPC_OUTPUT_PKG}}", rpc.output_pkg.clone()),
        ("{{RPC_CLIENT_STREAMING}}", rpc.client_streaming.to_string()),
        ("{{RPC_SERVER_STREAMING}}", rpc.server_streaming.to_string()),
        ("{{RPC_KIND}}", rpc.kind().to_string()),
        ("{{RPC_PATH}}", rpc.grpc_path()),
        ("{{SERVICE_NAME}}", rpc.service_name.clone()),
        ("{{SERVICE_PKG}}", rpc.service_pkg.clone()),
        ("{{SERVICE_FULL}}", rpc.service_full()),
        ("{{RPC_CSRF_REQUIRED}}", rpc.csrf_required.to_string()),
        (
            "{{RPC_INTERNAL_GRPC_ONLY}}",
            rpc.internal_grpc_only.to_string(),
        ),
        (
            "{{RPC_PUBLIC_LISTENER}}",
            rpc.public_listener_allowed.to_string(),
        ),
        (
            "{{RPC_CONTROL_PLANE_LISTENER}}",
            rpc.control_plane_listener_allowed.to_string(),
        ),
        (
            "{{RPC_PEER_LISTENER}}",
            rpc.peer_listener_allowed.to_string(),
        ),
        ("{{RPC_READ_ONLY}}", rpc.read_only.to_string()),
        ("{{RPC_OPERATION_KIND}}", rpc.operation_kind.clone()),
        ("{{RPC_REPLAY_SAFE}}", rpc.replay_safe.to_string()),
        (
            "{{RPC_LISTENER_LABEL}}",
            rpc_listener_label(rpc).to_string(),
        ),
        ("{{RPC_AUTH_MODE}}", rpc.auth_mode.clone()),
        ("{{RPC_SCOPES_GO}}", go_string_list(&rpc.scopes)),
        (
            "{{RPC_CREDENTIAL_TYPES_GO}}",
            go_string_list(&rpc.credential_types),
        ),
        ("{{PHP_METHOD_ALIAS_ENTRIES}}", php_method_alias_entries),
    ];
    let mut text = body.to_string();
    for (key, value) in &pairs {
        text = text.replace(key, value);
    }
    text
}

fn rpc_alias_value(rpc: &RpcDescriptor) -> &str {
    if rpc.method_alias.trim().is_empty() {
        rpc.method.as_str()
    } else {
        rpc.method_alias.as_str()
    }
}

fn rpc_alias_snake(rpc: &RpcDescriptor) -> String {
    if rpc.method_alias_snake.trim().is_empty() {
        alias_snake_case(rpc_alias_value(rpc))
    } else {
        rpc.method_alias_snake.clone()
    }
}

fn rpc_alias_camel(rpc: &RpcDescriptor) -> String {
    if rpc.method_alias_camel.trim().is_empty() {
        alias_camel_case(rpc_alias_value(rpc))
    } else {
        rpc.method_alias_camel.clone()
    }
}

fn rpc_alias_pascal(rpc: &RpcDescriptor) -> String {
    if rpc.method_alias_pascal.trim().is_empty() {
        alias_pascal_case(rpc_alias_value(rpc))
    } else {
        rpc.method_alias_pascal.clone()
    }
}

fn same_rpc(left: &RpcDescriptor, right: &RpcDescriptor) -> bool {
    left.service_name == right.service_name
        && left.service_pkg == right.service_pkg
        && left.method == right.method
}

fn php_rpc_method_camel(
    rpc: &RpcDescriptor,
    manifest: &[RpcDescriptor],
    alias_camel: &str,
) -> String {
    let mut duplicate_count = 0usize;
    let mut facade_owner = false;
    for other in manifest
        .iter()
        .filter(|other| rpc_alias_camel(other) == alias_camel)
    {
        duplicate_count += 1;
        if other.service_name == "DataBroker" {
            facade_owner = same_rpc(other, rpc);
        }
    }
    if duplicate_count <= 1 || facade_owner {
        return alias_camel.to_string();
    }
    format!(
        "{}{}",
        alias_camel_case(&rpc.service_name),
        alias_pascal_case(&rpc.method)
    )
}

fn php_alias_owner_is_rpc(manifest: &[RpcDescriptor], alias: &str, rpc: &RpcDescriptor) -> bool {
    let mut best_key: Option<(u8, u8, usize)> = None;
    let mut best_is_rpc = false;
    for (idx, candidate) in manifest.iter().enumerate() {
        let candidate_alias_snake = rpc_alias_snake(candidate);
        let aliases = [
            candidate_alias_snake.as_str(),
            candidate.method_snake.as_str(),
        ];
        if !aliases
            .into_iter()
            .any(|candidate_alias| candidate_alias == alias)
        {
            continue;
        }
        let key = (
            if candidate.service_name == "DataBroker" {
                0
            } else {
                1
            },
            if candidate_alias_snake == alias { 0 } else { 1 },
            idx,
        );
        if match best_key {
            Some(best) => key < best,
            None => true,
        } {
            best_key = Some(key);
            best_is_rpc = same_rpc(candidate, rpc);
        }
    }
    best_is_rpc
}

fn php_method_alias_entries(
    rpc: &RpcDescriptor,
    manifest: &[RpcDescriptor],
    alias_snake: &str,
    php_method_camel: &str,
) -> String {
    let mut seen = BTreeSet::new();
    [alias_snake, rpc.method_snake.as_str()]
        .into_iter()
        .filter(|alias| !alias.trim().is_empty())
        .filter(|alias| seen.insert((*alias).to_string()))
        .filter(|alias| php_alias_owner_is_rpc(manifest, alias, rpc))
        .map(|alias| format!("        \"{alias}\" => \"{php_method_camel}\","))
        .collect::<Vec<_>>()
        .join("\n")
}

fn alias_words(value: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let chars: Vec<char> = value.trim().chars().collect();
    for (idx, ch) in chars.iter().copied().enumerate() {
        if !ch.is_ascii_alphanumeric() {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
            continue;
        }
        if !current.is_empty() {
            let prev = current.chars().last().unwrap_or_default();
            let next = chars.get(idx + 1).copied();
            let lower_to_upper = prev.is_ascii_lowercase() && ch.is_ascii_uppercase();
            let acronym_to_word = prev.is_ascii_uppercase()
                && ch.is_ascii_uppercase()
                && next.is_some_and(|n| n.is_ascii_lowercase());
            let alpha_digit = prev.is_ascii_alphabetic() && ch.is_ascii_digit();
            let digit_alpha = prev.is_ascii_digit() && ch.is_ascii_alphabetic();
            if lower_to_upper || acronym_to_word || alpha_digit || digit_alpha {
                words.push(std::mem::take(&mut current));
            }
        }
        current.push(ch);
    }
    if !current.is_empty() {
        words.push(current);
    }
    if words.is_empty() {
        vec![value.trim().to_string()]
    } else {
        words
    }
}

fn title_word(word: &str) -> String {
    let mut chars = word.chars();
    let Some(first) = chars.next() else {
        return String::new();
    };
    let mut out = String::new();
    out.push(first.to_ascii_uppercase());
    for ch in chars {
        out.push(ch.to_ascii_lowercase());
    }
    out
}

fn alias_snake_case(value: &str) -> String {
    alias_words(value)
        .into_iter()
        .map(|word| word.to_ascii_lowercase())
        .collect::<Vec<_>>()
        .join("_")
}

fn alias_pascal_case(value: &str) -> String {
    alias_words(value)
        .into_iter()
        .map(|word| title_word(&word))
        .collect::<String>()
}

fn alias_camel_case(value: &str) -> String {
    let words = alias_words(value);
    let mut out = String::new();
    for (idx, word) in words.iter().enumerate() {
        if idx == 0 {
            out.push_str(&word.to_ascii_lowercase());
        } else {
            out.push_str(&title_word(word));
        }
    }
    out
}

fn code_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

fn entity_relation_accessors_ts(entity: &EntityDescriptor) -> String {
    entity
        .relations
        .iter()
        .map(|rel| {
            format!(
                "  {}Relation(parent: Record<string, unknown>): Query {{\n    return this.relationQuery({}, parent);\n  }}",
                alias_camel_case(&rel.name),
                code_string(&rel.name)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn entity_relation_accessors_python(entity: &EntityDescriptor) -> String {
    entity
        .relations
        .iter()
        .map(|rel| {
            format!(
                "    def {}_relation(self, parent: Mapping[str, Any]) -> Query:\n        return self.relation_query({}, parent)",
                alias_snake_case(&rel.name),
                code_string(&rel.name)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn entity_relation_accessors_go(entity: &EntityDescriptor) -> String {
    entity
        .relations
        .iter()
        .map(|rel| {
            format!(
                "func (r *Repository) {}Relation(parent map[string]any) (*QueryBuilder, error) {{\n\treturn r.RelationQuery({}, parent)\n}}",
                alias_pascal_case(&rel.name),
                code_string(&rel.name)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn entity_relation_accessors_csharp(entity: &EntityDescriptor) -> String {
    entity
        .relations
        .iter()
        .map(|rel| {
            format!(
                "    public IrQuery {}Relation(IReadOnlyDictionary<string, object?> parent) =>\n        RelationQuery({}, parent);",
                alias_pascal_case(&rel.name),
                code_string(&rel.name)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn entity_relation_accessors_java(entity: &EntityDescriptor) -> String {
    entity
        .relations
        .iter()
        .map(|rel| {
            format!(
                "    public Query {}Relation(Map<String, Object> parent) {{\n      return relationQuery({}, parent);\n    }}",
                alias_camel_case(&rel.name),
                code_string(&rel.name)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn entity_relation_accessors_php(entity: &EntityDescriptor) -> String {
    entity
        .relations
        .iter()
        .map(|rel| {
            format!(
                "    public function {}Relation(array $parent): IrQuery\n    {{\n        return $this->relationQuery({}, $parent);\n    }}",
                alias_camel_case(&rel.name),
                code_string(&rel.name)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn substitute_entity(body: &str, entity: &EntityDescriptor) -> String {
    let unique_keys = entity
        .unique_keys
        .iter()
        .map(|key| {
            format!(
                "{{{}}}",
                key.iter()
                    .map(|field| code_string(field))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let primary_keys = entity
        .primary_keys
        .iter()
        .map(|key| format!("\"{key}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let json_fields = entity
        .json_field_names
        .iter()
        .map(|field| format!("\"{field}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let relations_json = serde_json::to_string(&entity.relations).unwrap_or_else(|_| "[]".into());
    let relations_json_string =
        serde_json::to_string(&relations_json).unwrap_or_else(|_| "\"[]\"".into());
    let java_string_list = |values: &[String]| {
        if values.is_empty() {
            "List.of()".to_string()
        } else {
            format!(
                "List.of({})",
                values
                    .iter()
                    .map(|value| code_string(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    };
    let java_relations = if entity.relations.is_empty() {
        "List.of()".to_string()
    } else {
        format!(
            "List.of({})",
            entity
                .relations
                .iter()
                .map(|rel| format!(
                    "new EntityRelationBinding({}, {}, {}, {}, {}, {}, {}, {})",
                    code_string(&rel.name),
                    code_string(&rel.kind),
                    java_string_list(&rel.local_fields),
                    code_string(&rel.target_message_type),
                    code_string(&rel.target_table),
                    java_string_list(&rel.target_fields),
                    code_string(&rel.on_delete),
                    code_string(&rel.on_update)
                ))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let short_name = if entity.short_name.trim().is_empty() {
        entity
            .message_type
            .rsplit('.')
            .next()
            .unwrap_or(&entity.message_type)
            .to_string()
    } else {
        entity.short_name.clone()
    };
    let lang = |keys: &[&str], fallback: &str| {
        keys.iter()
            .find_map(|key| entity.language_classes.get(*key))
            .map(|value| value.as_str())
            .filter(|value| !value.trim().is_empty())
            .unwrap_or(fallback)
            .to_string()
    };
    let py_import = entity
        .language_classes
        .get("py")
        .or_else(|| entity.language_classes.get("python"))
        .cloned()
        .unwrap_or_default();
    let pairs = [
        ("{{ENTITY_MESSAGE_TYPE}}", entity.message_type.clone()),
        ("{{ENTITY_SHORT_NAME}}", short_name.clone()),
        ("{{ENTITY_ALIAS_SNAKE}}", alias_snake_case(&short_name)),
        ("{{ENTITY_ALIAS_CAMEL}}", alias_camel_case(&short_name)),
        ("{{ENTITY_ALIAS_PASCAL}}", alias_pascal_case(&short_name)),
        ("{{ENTITY_TABLE}}", entity.table.clone()),
        ("{{ENTITY_PRIMARY_KEYS}}", primary_keys),
        ("{{ENTITY_UNIQUE_KEYS_GO}}", unique_keys),
        ("{{ENTITY_JSON_FIELDS}}", json_fields),
        ("{{ENTITY_RELATIONS_JSON}}", relations_json),
        ("{{ENTITY_RELATIONS_JSON_STRING}}", relations_json_string),
        ("{{ENTITY_JAVA_RELATIONS}}", java_relations),
        ("{{ENTITY_TENANT_FIELD}}", entity.tenant_field.clone()),
        ("{{ENTITY_PROJECT_FIELD}}", entity.project_field.clone()),
        (
            "{{ENTITY_SOFT_DELETE_FIELD}}",
            entity.soft_delete_field.clone(),
        ),
        ("{{ENTITY_VERSION_FIELD}}", entity.version_field.clone()),
        (
            "{{ENTITY_TS_TYPE}}",
            lang(&["ts", "typescript"], "Record<string, unknown>"),
        ),
        ("{{ENTITY_GO_TYPE}}", lang(&["go"], "map[string]any")),
        (
            "{{ENTITY_JAVA_TYPE}}",
            lang(&["java"], "Map<String, Object>"),
        ),
        (
            "{{ENTITY_CSHARP_TYPE}}",
            lang(&["csharp", "cs"], "IReadOnlyDictionary<string, object?>"),
        ),
        ("{{ENTITY_PHP_TYPE}}", lang(&["php"], "array")),
        ("{{ENTITY_PY_IMPORT}}", py_import),
        (
            "{{ENTITY_TS_RELATION_ACCESSORS}}",
            entity_relation_accessors_ts(entity),
        ),
        (
            "{{ENTITY_PY_RELATION_ACCESSORS}}",
            entity_relation_accessors_python(entity),
        ),
        (
            "{{ENTITY_GO_RELATION_ACCESSORS}}",
            entity_relation_accessors_go(entity),
        ),
        (
            "{{ENTITY_CSHARP_RELATION_ACCESSORS}}",
            entity_relation_accessors_csharp(entity),
        ),
        (
            "{{ENTITY_JAVA_RELATION_ACCESSORS}}",
            entity_relation_accessors_java(entity),
        ),
        (
            "{{ENTITY_PHP_RELATION_ACCESSORS}}",
            entity_relation_accessors_php(entity),
        ),
    ];
    let mut text = body.to_string();
    for (key, value) in &pairs {
        text = text.replace(key, value);
    }
    text
}

fn substitute_service(body: &str, svc: &ServiceInfo, manifest: &[RpcDescriptor]) -> String {
    let rpc_count = manifest
        .iter()
        .filter(|r| r.service_full() == svc.full())
        .count();
    let pairs: [(&str, String); 4] = [
        ("{{SERVICE_NAME}}", svc.name.clone()),
        ("{{SERVICE_PKG}}", svc.pkg.clone()),
        ("{{SERVICE_FULL}}", svc.full()),
        ("{{SERVICE_RPC_COUNT}}", rpc_count.to_string()),
    ];
    let mut text = body.to_string();
    for (key, value) in &pairs {
        text = text.replace(key, value);
    }
    text
}

fn apply_scalars(text: &str, scalars: &[(String, String)]) -> String {
    let mut out = text.to_string();
    for (key, value) in scalars {
        out = out.replace(&format!("{{{{{key}}}}}"), value);
    }
    out
}

/// Minimal guarded FSM with a step log, identical idiom to `proto_export::Fsm`.
struct Fsm {
    state: SdkGenState,
}

impl Fsm {
    fn new() -> Self {
        Self {
            state: SdkGenState::Start,
        }
    }

    fn go(&mut self, next: SdkGenState) -> Result<(), ()> {
        if self.state.is_terminal() {
            eprintln!(
                "sdk generate: cannot transition out of terminal state {}",
                self.state.as_str()
            );
            return Err(());
        }
        if !self.state.valid_transitions().contains(&next) {
            eprintln!(
                "sdk generate: illegal transition {} → {}",
                self.state.as_str(),
                next.as_str()
            );
            self.state = SdkGenState::Failed;
            return Err(());
        }
        self.state = next;
        println!("[{}]", next.as_str());
        Ok(())
    }

    fn note(&self, message: String) {
        println!("  {message}");
    }

    fn fail(&mut self, reason: String) -> i32 {
        self.state = SdkGenState::Failed;
        eprintln!("[{}] {reason}", SdkGenState::Failed.as_str());
        1
    }
}

#[cfg(test)]
mod tests {
    use super::{UDB_PACKAGE_VERSION, committed_generator_version};
    use std::path::Path;

    #[test]
    fn out_ending_in_the_language_directory_is_not_nested_again() {
        for out in ["gen/go", "gen/go/", "go"] {
            assert_eq!(
                super::language_out_dir(out, "go", true),
                Path::new(out),
                "{out}"
            );
        }
        for (out, lang, single) in [
            ("sdk", "go", true),
            ("gen/mongo", "go", true),
            ("gen/ts", "typescript", true),
            // `--lang all` always writes one directory per language.
            ("gen/go", "go", false),
        ] {
            assert_eq!(
                super::language_out_dir(out, lang, single),
                Path::new(out).join(lang),
                "{out} {lang}"
            );
        }
    }

    /// The header stamp is what tells an operator their generated file came from
    /// a superseded toolchain. A deployment ran generated code stamped udb 0.4.37
    /// against a 0.5.14 broker without anything saying so.
    #[test]
    fn generator_version_is_read_from_the_header() {
        let mut header = String::new();
        header.push_str("// Code generated by `udb sdk generate --project-proto`. DO NOT EDIT.\n");
        header.push_str("//\n");
        header.push_str("// udb 0.4.37 * project-proto manifest sha256: abc123\n");
        header.push_str("//\n");
        header.push_str("package udbgen\n");
        assert_eq!(
            committed_generator_version(&header).as_deref(),
            Some("0.4.37")
        );
        assert_ne!(
            committed_generator_version(&header).as_deref(),
            Some(UDB_PACKAGE_VERSION),
            "a 0.4.37 artifact must not compare equal to this CLI"
        );
    }

    #[test]
    fn a_file_without_a_stamp_is_not_mistaken_for_a_match() {
        assert_eq!(committed_generator_version("package udbgen\n"), None);
        // The stamp must come from the header, not from prose further down.
        let mut late = String::from("package udbgen\n");
        for _ in 0..20 {
            late.push_str("// filler\n");
        }
        late.push_str("// udb 9.9.9\n");
        assert_eq!(committed_generator_version(&late), None);
    }

    use super::*;
    use udb::runtime::sdk_manifest::EntityRelationDescriptor;

    fn column(field_name: &str, proto_type: &str) -> EntityColumnDescriptor {
        EntityColumnDescriptor {
            field_name: field_name.to_string(),
            column_name: field_name.to_string(),
            proto_type: proto_type.to_string(),
            sql_type: String::new(),
            not_null: true,
            is_array: false,
            has_presence: false,
            oneof_group: String::new(),
            enum_values: Vec::new(),
            enum_numbers: Vec::new(),
            check_values: Vec::new(),
            enum_cross_package: false,
            enum_go_import: None,
            predicate_go_import: None,
            is_json: false,
            is_jsonb: false,
            exclude_from_insert: false,
            exclude_from_update: false,
            generated: false,
            is_blind_index: false,
            is_pii: false,
            is_encrypted: false,
            declared_in_proto: true,
        }
    }

    fn ts_entity(
        short_name: &str,
        primary_keys: &[&str],
        columns: Vec<EntityColumnDescriptor>,
    ) -> EntityDescriptor {
        EntityDescriptor {
            message_type: format!("acme.v1.{short_name}"),
            short_name: short_name.to_string(),
            table: short_name.to_ascii_lowercase(),
            primary_keys: primary_keys.iter().map(|key| key.to_string()).collect(),
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: String::new(),
            project_field: String::new(),
            soft_delete_field: String::new(),
            version_field: String::new(),
            proto_package: "acme.v1".to_string(),
            language_classes: Default::default(),
            json_field_names: columns.iter().map(|c| c.field_name.clone()).collect(),
            relations: Vec::new(),
            columns,
        }
    }

    #[test]
    fn language_aliases_from_the_help_resolve_to_template_directories() {
        for (alias, dir) in [
            ("ts", "typescript"),
            ("TS", "typescript"),
            ("typescript", "typescript"),
            ("py", "python"),
            ("cs", "csharp"),
        ] {
            assert_eq!(canonical_lang(alias), dir);
        }
        assert_eq!(canonical_lang("all"), "all");
        assert_eq!(canonical_lang("my-custom-lang"), "my-custom-lang");
    }

    #[test]
    fn one_go_import_path_gets_one_alias_and_one_alias_one_path() {
        let entity = |name: &str, token: &str| {
            let mut entity = ts_entity(name, &["id"], vec![column("id", "string")]);
            entity
                .language_classes
                .insert("go".to_string(), format!("{token}.{name}"));
            entity
        };
        let settled = entities_with_settled_go_aliases(&[
            entity("A", "x.io/billing/v1;billingv1"),
            entity("B", "x.io/billing/v1;entityv1"),
            entity("C", "x.io/other/v1;billingv1"),
        ]);
        let token = |index: usize| settled[index].language_classes["go"].clone();
        assert_eq!(token(0), "x.io/billing/v1;billingv1.A");
        assert_eq!(token(1), "x.io/billing/v1;billingv1.B");
        assert_eq!(token(2), "x.io/other/v1;billingv12.C");
        let go = render_go_entities_file(
            &[
                entity("A", "x.io/billing/v1;billingv1"),
                entity("B", "x.io/billing/v1;entityv1"),
            ],
            "gen",
        )
        .expect("render Go");
        assert!(!go.contains("entityv1"), "{go}");
    }

    #[test]
    fn a_row_leaves_out_empty_json_text_only_where_proto_cannot_tell_it_from_unset() {
        let json_text = |name: &str| {
            let mut col = column(name, "string");
            col.is_jsonb = true;
            col.not_null = false;
            col
        };
        let mut required = json_text("required_doc");
        required.not_null = true;
        let mut present = json_text("present_doc");
        present.has_presence = true;
        let mut plain = column("note", "string");
        plain.not_null = false;
        let entity = || {
            ts_entity(
                "Doc",
                &["id"],
                vec![
                    column("id", "string"),
                    json_text("doc"),
                    required.clone(),
                    present.clone(),
                    plain.clone(),
                ],
            )
        };

        let ts = render_ts_entities_file(&[entity()]).expect("render TypeScript");
        assert!(ts.contains("  if (r[\"doc\"] === \"\") delete r[\"doc\"];\n"));
        let py = render_py_entities_file(&[entity()]).expect("render Python");
        assert!(py.contains("    if record.get(\"doc\") == \"\":\n        del record[\"doc\"]\n"));
        for name in ["required_doc", "present_doc", "note"] {
            assert!(
                !ts.contains(&format!("if (r[\"{name}\"] === \"\")")),
                "{name}"
            );
            assert!(!py.contains(&format!("record.get(\"{name}\")")), "{name}");
        }
        // The omission belongs to the row mapper, never to the fields a patch sends.
        let to_fields = ts
            .split("function DocToFields(")
            .nth(1)
            .and_then(|tail| tail.split("export function DocToUDBRecord").next())
            .expect("TypeScript fields mapper");
        assert!(!to_fields.contains("delete r["));
        let py_to_fields = py
            .split("def DocToFields(")
            .nth(1)
            .and_then(|tail| tail.split("def DocToUDBRecord").next())
            .expect("Python fields mapper");
        assert!(!py_to_fields.contains("del record["));
    }

    #[test]
    fn typescript_entities_are_typed_with_mappers_keys_columns_and_tables() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        let entities = entity_manifest_from_proto_dir(&fixture).expect("parse consumer metadata");
        let out = render_ts_entities_file(&entities).expect("render typed TypeScript");
        assert!(out.contains("export interface Metadata {"));
        assert!(out.contains("  id: string;\n"), "a key is required");
        assert!(
            out.contains("  nickname?: string | null;\n"),
            "an optional column can be absent, and null clears it"
        );
        assert!(
            out.contains("  exact: number | string;\n"),
            "a BIGINT keeps its digits"
        );
        assert!(out.contains("export type MetadataKey = Pick<Metadata, \"id\">;"));
        assert!(out.contains("export const MetadataFields = {"));
        assert!(
            out.contains("export const MetadataColumns: Readonly<Record<string, UDBColumn>> = {")
        );
        assert!(out.contains("export const MetadataWhere = {"));
        assert!(out.contains("export type MetadataByEmail = Pick<Metadata, \"email\">;"));
        assert!(out.contains("export function MetadataRepo(db: EntityHost)"));
        assert!(out.contains("export function MetadataToUDBRecord(row: Partial<Metadata>)"));
        assert!(out.contains("export function MetadataFromUDBRow(row: Record<string, unknown>)"));
        assert!(out.contains("export function MetadataTable(db: EntityHost)"));
        assert!(
            !out.contains("Record<string, unknown>>;"),
            "rows must not be untyped repositories"
        );
    }

    #[test]
    fn typescript_rows_use_json_names_and_leave_null_columns_out() {
        assert_eq!(ts_json_name("patient_name"), "patientName");
        assert_eq!(ts_json_name("a1_b2_c"), "a1B2C");
        assert_eq!(ts_json_name("id"), "id");

        let mut pii = column("national_id", "string");
        pii.sql_type = "TEXT".to_string();
        pii.is_pii = true;
        let mut id = column("record_id", "string");
        id.sql_type = "TEXT".to_string();
        let mut generated = column("row_hash", "string");
        generated.sql_type = "TEXT".to_string();
        generated.exclude_from_insert = true;
        let mut undeclared = column("tenant_shadow", "string");
        undeclared.sql_type = "TEXT".to_string();
        undeclared.declared_in_proto = false;
        let only = ts_entity(
            "Chart",
            &["record_id"],
            vec![id, pii, generated, undeclared],
        );
        let out = render_ts_entities_file(&[only]).expect("render");
        assert!(out.contains("  recordId: string;\n"));
        assert!(
            out.contains("  nationalId?: string | null;\n"),
            "a default read leaves PII out, so the type must not promise it"
        );
        assert!(out.contains(
            "  v = row[\"record_id\"];\n  if (v !== null && v !== undefined) m.recordId = v;\n"
        ));
        assert!(
            out.contains("  delete r[\"row_hash\"];\n"),
            "a column excluded from insert is not written"
        );
        assert!(
            !out.contains("tenantShadow"),
            "undeclared columns are omitted"
        );
    }

    #[test]
    fn typescript_generation_refuses_a_name_collision_and_skips_the_table_without_a_key() {
        let first = ts_entity("Session", &["id"], vec![column("id", "string")]);
        let collision = render_ts_entities_file(&[first.clone(), first])
            .expect_err("two entities cannot share generated names");
        assert!(collision.contains("Session"));

        let keyless = ts_entity("Rollup", &[], vec![column("total", "int32")]);
        let out = render_ts_entities_file(&[keyless]).expect("a keyless table still has a row");
        assert!(out.contains("export interface Rollup {"));
        assert!(out.contains("export function RollupFromUDBRow("));
        assert!(!out.contains("export function RollupTable("));
        // A keyless table is still listed and counted.
        assert!(out.contains("export function RollupRepo(db: EntityHost): TypedRepo<Rollup> {"));
        assert!(out.contains("import { UdbColumn, TypedRepo } from \"@udb_plus/sdk\";"));
        assert!(out.contains("  key: [],\n"));
    }

    #[test]
    fn typescript_names_the_table_and_requires_every_column_of_a_unique_key() {
        let mut code = column("code", "string");
        code.not_null = false;
        let mut entity = ts_entity("Coupon", &["id"], vec![column("id", "string"), code]);
        entity.unique_keys = vec![vec!["code".to_string()]];
        let out = render_ts_entities_file(&[entity]).expect("render");
        assert!(out.contains("export const CouponTableName = \"coupon\";"));
        assert!(out.contains("export const GeneratedManifestHash = \""));
        assert!(out.contains("export type CouponKey = Pick<Coupon, \"id\">;"));
        assert!(
            out.contains("export type CouponByCode = { [K in \"code\"]: NonNullable<Coupon[K]> };")
        );
    }

    #[test]
    fn go_and_typescript_repositories_count_and_name_their_table() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        let entities = entity_manifest_from_proto_dir(&fixture).expect("parse consumer metadata");
        let go = render_go_entities_file(&entities, "udbentities").expect("render Go");
        assert!(go.contains(
            "func (r MetadataRepo) Count(ctx context.Context, where map[string]any) (int64, error) {"
        ));
        assert!(go.contains("udbclient.PageOptions{Limit: 1, IncludeTotal: true}"));
        assert!(go.contains("const MetadataTableName = \"metadata\"\n"));
        let ts = render_ts_entities_file(&entities).expect("render TypeScript");
        assert!(ts.contains("export const MetadataTableName = \"metadata\";"));
        assert!(ts.contains("  uniqueKeys: [["));
    }

    #[test]
    fn typescript_text_enums_get_one_named_const_and_type() {
        let text_enum = |field: &str, proto_type: &str, values: &[&str]| {
            let mut col = column(field, proto_type);
            col.sql_type = "TEXT".to_string();
            col.enum_values = values.iter().map(|v| v.to_string()).collect();
            col
        };
        let status = |field: &str| {
            text_enum(
                field,
                ".acme.v1.TicketStatus",
                &[
                    "TICKET_STATUS_UNSPECIFIED",
                    "TICKET_STATUS_OPEN",
                    "TICKET_STATUS_2FA_PENDING",
                ],
            )
        };
        let mut level = column("level", "acme.v1.Level");
        level.sql_type = "INTEGER".to_string();
        level.enum_values = vec!["LEVEL_UNSPECIFIED".into(), "LEVEL_HIGH".into()];
        let mut prior = status("prior_status");
        prior.not_null = false;
        let ticket = ts_entity(
            "Ticket",
            &["id"],
            vec![column("id", "string"), status("status"), prior, level],
        );
        let audit = ts_entity(
            "TicketAudit",
            &["id"],
            vec![column("id", "string"), status("status")],
        );
        let out = render_ts_entities_file(&[ticket.clone(), audit.clone()]).expect("render");
        assert_eq!(
            out.matches("export const TicketStatus = {\n").count(),
            1,
            "one const per proto enum, however many columns use it:\n{out}"
        );
        assert!(out.contains(
            "export const TicketStatus = {\n  UNSPECIFIED: \"TICKET_STATUS_UNSPECIFIED\",\n  \
             OPEN: \"TICKET_STATUS_OPEN\",\n  \"2FA_PENDING\": \"TICKET_STATUS_2FA_PENDING\",\n\
             } as const;\n\
             export type TicketStatus = (typeof TicketStatus)[keyof typeof TicketStatus];\n"
        ));
        assert!(out.contains("  status: TicketStatus;\n"), "{out}");
        assert!(
            out.contains("  priorStatus?: TicketStatus | null;\n"),
            "{out}"
        );
        assert!(
            out.contains(
                "  status: new UdbColumn<TicketStatus>(\"status\", \"TICKET_STATUS_\"),\n"
            )
        );
        assert!(
            out.contains("  level: number;\n"),
            "an integer-stored enum without resolved numbers stays a number"
        );
        assert!(!out.contains("LevelNumber"), "{out}");
        assert!(
            !out.contains("\"TICKET_STATUS_OPEN\" | "),
            "no inline unions remain"
        );

        // Another package's enum with the same short name is refused, not renamed.
        let mut foreign = ts_entity(
            "Other",
            &["id"],
            vec![column("id", "string"), status("status")],
        );
        foreign.columns[1].proto_type = "acme.billing.v1.TicketStatus".to_string();
        let err = render_ts_entities_file(&[ticket.clone(), foreign]).expect_err("collision");
        assert!(
            err.contains("TicketStatus") && err.contains("acme.billing.v1"),
            "{err}"
        );

        // An enum named like a generated entity name is refused too.
        let clash = ts_entity(
            "Ticket",
            &["id"],
            vec![
                column("id", "string"),
                text_enum("kind", "acme.v1.TicketKey", &["TICKET_KEY_UNSPECIFIED"]),
            ],
        );
        let err = render_ts_entities_file(&[clash]).expect_err("clash with TicketKey");
        assert!(
            err.contains("TicketKey") && err.contains("acme.v1.Ticket"),
            "{err}"
        );
    }

    #[test]
    fn typescript_integer_enums_get_a_named_numeric_const_and_type() {
        let int_enum = |field: &str| {
            let mut col = column(field, ".acme.v1.Priority");
            col.sql_type = "INTEGER".to_string();
            col.enum_values = vec![
                "PRIORITY_UNSPECIFIED".into(),
                "PRIORITY_LOW".into(),
                "PRIORITY_2X".into(),
                "PRIORITY_URGENT".into(),
            ];
            col.enum_numbers = vec![0, 1, 2, -1];
            col
        };
        let mut previous = int_enum("previous_priority");
        previous.not_null = false;
        let mut text = column("label", "acme.v1.Priority");
        text.sql_type = "TEXT".to_string();
        text.enum_values = int_enum("x").enum_values;
        let task = ts_entity(
            "Task",
            &["id"],
            vec![column("id", "string"), int_enum("priority"), previous, text],
        );
        let audit = ts_entity(
            "TaskAudit",
            &["id"],
            vec![column("id", "string"), int_enum("priority")],
        );
        let out = render_ts_entities_file(&[task, audit]).expect("render");
        assert_eq!(
            out.matches("export const PriorityNumber = {\n").count(),
            1,
            "one numeric const per proto enum, however many columns use it:\n{out}"
        );
        assert!(
            out.contains(
                "export const PriorityNumber = {\n  UNSPECIFIED: 0,\n  LOW: 1,\n  \"2X\": 2,\n  \
                 URGENT: -1,\n} as const;\n\
                 export type PriorityNumber = (typeof PriorityNumber)[keyof typeof PriorityNumber];\n"
            ),
            "{out}"
        );
        // The string const stays, for the text column that stores the same enum.
        assert!(out.contains("export const Priority = {\n"), "{out}");
        assert!(out.contains("  label: Priority;\n"), "{out}");
        assert!(out.contains("  priority: PriorityNumber;\n"), "{out}");
        assert!(
            out.contains("  previousPriority?: PriorityNumber | null;\n"),
            "{out}"
        );
        assert!(
            out.contains("  priority: new UdbColumn<PriorityNumber>(\"priority\"),\n"),
            "{out}"
        );

        // A numeric type named like another proto enum is refused, not renamed.
        let mut named = column("kind", "acme.v1.PriorityNumber");
        named.sql_type = "TEXT".to_string();
        named.enum_values = vec!["PRIORITY_NUMBER_UNSPECIFIED".into()];
        let task = ts_entity(
            "Task",
            &["id"],
            vec![column("id", "string"), named, int_enum("priority")],
        );
        let err = render_ts_entities_file(&[task]).expect_err("collision");
        assert!(
            err.contains("PriorityNumber") && err.contains("acme.v1.Priority"),
            "{err}"
        );

        // A numeric type named like a generated entity name is refused.
        let mut clash = int_enum("kind");
        clash.proto_type = "acme.v1.Ticket".to_string();
        let mut numbered = ts_entity("TicketNumber", &["id"], vec![column("id", "string")]);
        numbered.message_type = "acme.v1.TicketNumber".to_string();
        let owner = ts_entity("Owner", &["id"], vec![column("id", "string"), clash]);
        let err = render_ts_entities_file(&[numbered, owner]).expect_err("clash");
        assert!(err.contains("TicketNumber"), "{err}");
    }

    #[test]
    fn python_entities_have_the_same_parts_as_go_and_typescript() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        let entities = entity_manifest_from_proto_dir(&fixture).expect("parse consumer metadata");
        let out = render_py_entities_file(&entities).expect("render typed Python");
        for part in [
            "class Metadata(_MetadataRequired, _MetadataOptional):",
            "MetadataKey = TypedDict(",
            "MetadataByEmail = TypedDict(",
            "MetadataFields = (",
            "MetadataTableName = \"metadata\"",
            "GeneratedManifestHash = \"",
            "unique_keys=((",
            "MetadataColumns: Mapping[str, UDBColumn] = {",
            "MetadataWhere = _MetadataWhere",
            "def MetadataToUDBRecord(",
            "def MetadataFromUDBRow(",
            "def MetadataTable(db: Any) -> Table[Metadata]:",
            "def MetadataRepo(db: Any) -> Repo[Metadata]:",
            "def AsyncMetadataTable(db: Any) -> AsyncTable[Metadata]:",
            "def AsyncMetadataRepo(db: Any) -> AsyncRepo[Metadata]:",
        ] {
            assert!(out.contains(part), "missing `{part}` in:\n{out}");
        }
        assert!(out.contains("\"id\": str,\n"), "a key is required");
        assert!(out.contains("\"nickname\": str | None,\n"));
    }

    #[test]
    fn python_generation_refuses_a_name_collision_and_skips_the_table_without_a_key() {
        let first = ts_entity("Session", &["id"], vec![column("id", "string")]);
        let collision = render_py_entities_file(&[first.clone(), first])
            .expect_err("two entities cannot share generated names");
        assert!(collision.contains("Session"));
        let keyless = ts_entity("Rollup", &[], vec![column("total", "int32")]);
        let out = render_py_entities_file(&[keyless]).expect("a keyless table still has a row");
        assert!(out.contains("def RollupFromUDBRow("));
        assert!(!out.contains("def RollupTable("));
        assert!(!out.contains("def AsyncRollupTable("));
        assert!(out.contains("def RollupRepo(db: Any) -> Repo[Rollup]:"));
        assert!(out.contains("def AsyncRollupRepo(db: Any) -> AsyncRepo[Rollup]:"));
    }

    #[test]
    fn generated_version_stamp_reads_from_every_language_header() {
        assert_eq!(
            committed_generator_version("# udb 1.2.3 · project-proto manifest sha256: x")
                .as_deref(),
            Some("1.2.3")
        );
        assert_eq!(
            committed_generator_version("// udb 1.2.3 · project-proto").as_deref(),
            Some("1.2.3")
        );
    }

    #[test]
    fn actual_consumer_producer_emits_unique_keys_predicates_and_registry_metadata() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        let entities =
            entity_manifest_from_proto_dir(&fixture).expect("parse real consumer metadata fixture");
        let out = render_go_entities_file(&entities, "udbentities")
            .expect("render actual typed consumer output");
        assert_eq!(
            out.matches("type MetadataByEmail struct").count(),
            1,
            "column and table declarations must deduplicate"
        );
        assert!(out.contains("type MetadataByRegionEmail struct"));
        assert!(out.contains("type MetadataByExact struct"));
        assert!(out.contains("type PartitionMetadataByLookupShard struct"));
        assert!(
            !out.contains("type MetadataByNickname struct"),
            "partial index cannot become an unconditional lookup"
        );
        assert!(
            !out.contains("type MetadataById struct"),
            "primary duplicate must be excluded"
        );
        assert!(
            out.contains("map[string]foreignpb.State"),
            "foreign enum map predicates must name their real Go type"
        );
        assert!(
            out.contains("map[string]*fixturepb.Details"),
            "message map predicates must name their real Go type"
        );
        let template = include_str!("../../sdk-templates/go/udbclient/generated_client.go.tmpl");
        let registry = render_text(template, &[], &entities, &base_scalars(&[], 0));
        assert!(registry.contains("UniqueKeys: [][]string{{\"email\"}, {\"exact\"}, {\"external\", \"region\"}, {\"region\", \"email\"}}"), "actual Go template must retain nested unique metadata");
        assert!(!registry.contains("{{ENTITY_UNIQUE_KEYS_GO}}"));
        assert_eq!(first_unresolved_template_token(&registry), None);
    }

    #[test]
    fn actual_udb_proto_producer_resolves_declared_foreign_message_predicates() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("proto");
        let entities =
            entity_manifest_from_proto_dir(&fixture).expect("parse actual UDB proto tree");
        let out = render_go_entities_file(&entities, "udbentities")
            .expect("the scaffold producer must resolve declared non-table messages");
        assert!(out.contains("github.com/udb-project/udb/gen/go/udb/core/common/v1"));
        assert!(out.contains("AuditInfo udbclient.Column[*commonv1.AuditInfo]"));
        assert_eq!(first_unresolved_template_token(&out), None);
    }

    #[test]
    fn actual_proto_producer_preserves_foreign_message_pointer_collection_types() {
        let fixture = std::env::temp_dir().join(format!(
            "udb-go-message-import-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&fixture).expect("create owned proto fixture");
        std::fs::write(
            fixture.join("payload.proto"),
            r#"syntax = "proto3";
package foreign.payload.v1;
option go_package = "example.com/actual/payload;payloadpb";
message Envelope {
  message payload3info { string label = 1; }
  message Payload3Info { string label = 1; }
}
"#,
        )
        .expect("write actual non-table declaration");
        std::fs::write(
            fixture.join("entity.proto"),
            r#"syntax = "proto3";
package consumer.entity.v1;
option go_package = "example.com/actual/entity;entitypb";
import "payload.proto";
message Stored {
  option (table) = { table_name: "stored" schema_name: "consumer" };
  string id = 1 [(column) = { sql_type: "TEXT" primary_key: true not_null: true }];
  foreign.payload.v1.Envelope.payload3info payload = 2 [(column) = { sql_type: "JSONB" }];
  repeated foreign.payload.v1.Envelope.payload3info history = 3 [(column) = { sql_type: "JSONB" }];
  map<string, foreign.payload.v1.Envelope.payload3info> by_name = 4 [(column) = { sql_type: "JSONB" }];
  foreign.payload.v1.Envelope.Payload3Info upper = 5 [(column) = { sql_type: "JSONB" }];
}
"#,
        )
        .expect("write entity using actual declaration");
        let entities =
            entity_manifest_from_proto_dir(&fixture).expect("parse actual pointer fixture");
        let out =
            render_go_entities_file(&entities, "consumer").expect("render pointer collections");
        std::fs::remove_dir_all(&fixture).expect("remove owned proto fixture");
        assert!(out.contains("Payload udbclient.Column[*payloadpb.EnvelopePayload3Info]"));
        assert!(out.contains("History udbclient.Column[[]*payloadpb.EnvelopePayload3Info]"));
        assert!(
            out.contains("ByName udbclient.Column[map[string]*payloadpb.EnvelopePayload3Info]")
        );
        assert!(out.contains("Upper udbclient.Column[*payloadpb.Envelope_Payload3Info]"));
        assert!(out.contains("payloadpb \"example.com/actual/payload\""));
    }

    #[test]
    fn unresolvable_enum_key_refuses_output_without_broken_string_method() {
        let mut state = column("state", "foreign.State");
        state.sql_type = "TEXT".into();
        state.enum_values = vec!["STATE_UNSPECIFIED".into(), "STATE_READY".into()];
        state.enum_cross_package = true;
        let mut entities = widget_entity(vec!["id".into()], vec![column("id", "string"), state]);
        entities[0].unique_keys = vec![vec!["state".into()]];
        let error = render_go_entities_file(&entities, "fixture")
            .expect_err("unresolved enum keys cannot safely name enum values");
        assert!(
            error.contains("key field")
                && error.contains("state")
                && error.contains("foreign.State")
                && error.contains("go_package")
        );
    }

    #[test]
    fn primary_key_alias_collision_refuses_arbitrary_first_field() {
        let mut first = column("lookup", "string");
        first.column_name = "other".into();
        let mut primary = column("actual", "string");
        primary.column_name = "lookup".into();
        let error = render_go_entities_file(
            &widget_entity(vec!["lookup".into()], vec![first, primary]),
            "fixture",
        )
        .expect_err("ambiguous primary alias must not select the first non-primary field");
        assert!(
            error.contains("key column")
                && error.contains("lookup")
                && error.contains("2 declared fields")
        );
    }

    #[test]
    fn actual_numeric_only_consumer_output_uses_codec_without_unused_strings_import() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        let entities: Vec<_> = entity_manifest_from_proto_dir(&fixture)
            .expect("parse actual consumer fixture")
            .into_iter()
            .filter(|entity| entity.short_name == "NumericMetadata")
            .collect();
        assert_eq!(entities.len(), 1);
        let out = render_go_entities_file(&entities, "udbentities")
            .expect("numeric enum-only entity must render");
        assert!(
            !out.contains("\"strings\""),
            "numeric-only output must not import unused strings"
        );
        assert!(
            out.contains("udbclient.EncodeField(m, \"state\")")
                && out.contains("udbclient.DecodeField(m, \"state\", row[\"state\"])")
        );
        assert!(out.contains("json.Number(strconv.FormatInt(int64(k.State), 10))"));
    }

    #[test]
    fn generated_unique_key_name_collision_refuses_output() {
        let mut entities = widget_entity(
            vec!["id".into()],
            vec![
                column("id", "string"),
                column("a", "string"),
                column("b", "string"),
                column("a_b", "string"),
            ],
        );
        entities[0].unique_keys = vec![vec!["a".into(), "b".into()], vec!["a_b".into()]];
        let error = render_go_entities_file(&entities, "fixture")
            .expect_err("colliding By structs must never be emitted");
        assert!(error.contains("generated key name") && error.contains("ambiguous"));
    }

    // proto3 `optional` renders as a Go pointer. Emitting a plain assignment
    // produced code that did not compile (`string` vs `*string`) for any consumer
    // proto using presence.
    #[test]
    fn presence_column_emits_pointer_aware_go() {
        let mut col = column("created_by", "string");
        col.has_presence = true;

        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("if m.CreatedBy != nil {"),
            "presence write must be nil-guarded, got: {write}"
        );

        let read = go_from_row_stmt(&col, "acmev1");
        assert!(
            read.contains("m.CreatedBy = &v"),
            "presence read must assign a pointer, got: {read}"
        );
        assert!(
            read.contains("ok && raw != nil"),
            "presence read must only assign when the row carried the key, got: {read}"
        );
    }

    // A nullable string without presence cannot express "unset" in Go, so writing
    // "" would replace SQL NULL — which unique indexes and CHECK constraints treat
    // very differently. The key must be omitted instead.
    #[test]
    fn nullable_string_without_presence_omits_empty_value() {
        let mut col = column("mobile_number", "string");
        col.not_null = false;
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("if v := m.GetMobileNumber(); v != \"\" {"),
            "nullable string must omit empty, got: {write}"
        );
    }

    // A NOT NULL string has no NULL to preserve, so it keeps the direct assignment.
    #[test]
    fn not_null_string_writes_directly() {
        let write = go_to_record_stmt(&column("user_id", "string"));
        assert_eq!(write, "\tr[\"user_id\"] = m.GetUserId()\n");
    }

    // Numeric zero is a legitimate value; only strings carry the ""/NULL ambiguity.
    #[test]
    fn nullable_numeric_still_writes_zero() {
        let mut col = column("login_attempts", "int32");
        col.not_null = false;
        let write = go_to_record_stmt(&col);
        assert_eq!(write, "\tr[\"login_attempts\"] = m.GetLoginAttempts()\n");
    }

    #[test]
    fn presence_enum_emits_pointer_aware_go() {
        let mut col = column("status", "acme.authn.entity.v1.UserStatus");
        col.has_presence = true;
        col.sql_type = "TEXT".into();
        col.enum_values = vec![
            "USER_STATUS_ACTIVE".to_string(),
            "USER_STATUS_SUSPENDED".to_string(),
        ];
        let read = go_from_row_stmt(&col, "authnv1");
        assert!(
            read.contains("e := authnv1.UserStatus(v)") && read.contains("m.Status = &e"),
            "presence enum read must assign a pointer, got: {read}"
        );
    }

    // THE SYMMETRY RULE (V19-1/V19-2): a column the inline arms cannot write
    // raw (a message, a repeated field) goes through the reflective field codec
    // on BOTH sides, never a raw getter: a raw enum write puts a JSON number into
    // a VARCHAR CHECK column; a raw message write puts a struct into a scalar
    // column.
    #[test]
    fn message_typed_column_uses_the_reflective_codec_on_both_sides() {
        let col = column("wallet_balance", "acme.common.v1.Money");
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("udbclient.EncodeField(m, \"wallet_balance\")"),
            "message-typed write must use the field codec, got: {write}"
        );
        assert!(
            !write.contains("m.GetWalletBalance()"),
            "message-typed column must never be written raw, got: {write}"
        );
        let read = go_from_row_stmt(&col, "acmev1");
        assert!(
            read.contains("udbclient.DecodeField(m, \"wallet_balance\", row[\"wallet_balance\"])"),
            "message-typed read must use the field codec, got: {read}"
        );
    }

    // `optional` on a message must not fall into the pointer-guarded raw write —
    // the Unknown check has to run before the presence arm.
    #[test]
    fn optional_message_typed_column_never_writes_raw() {
        let mut col = column("wallet_balance", "acme.common.v1.Money");
        col.has_presence = true;
        let write = go_to_record_stmt(&col);
        assert!(write.contains("udbclient.EncodeField"), "got: {write}");
        assert!(!write.contains("m.GetWalletBalance()"), "got: {write}");
    }

    // V19-4: `repeated string` hit the scalar-string paths and produced Go that
    // does not compile (`v != ""` on []string). G2: repeated fields round-trip
    // through the field codec (JSON array on write, array or literal on read).
    #[test]
    fn repeated_column_round_trips_through_the_field_codec() {
        let mut col = column("mfa_methods", "string");
        col.is_array = true;
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("udbclient.EncodeField(m, \"mfa_methods\")"),
            "repeated write must use the field codec, got: {write}"
        );
        assert!(!write.contains("m.GetMfaMethods()"), "got: {write}");
        let read = go_from_row_stmt(&col, "acmev1");
        assert!(
            read.contains("udbclient.DecodeField(m, \"mfa_methods\", row[\"mfa_methods\"])"),
            "repeated read must use the field codec, got: {read}"
        );
        assert!(!read.contains("udbAsString"), "got: {read}");
        assert!(!write.contains("TODO") && !read.contains("TODO"));
    }

    // G-13: a DATE column takes the date-only layout — RFC3339Nano fails a
    // strict DATE bind. TIMESTAMPTZ keeps the full form.
    #[test]
    fn date_column_writes_date_only_layout() {
        let mut col = column("date_of_birth", "google.protobuf.Timestamp");
        col.sql_type = "DATE".to_string();
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("Format(\"2006-01-02\")"),
            "DATE column must use the date-only layout, got: {write}"
        );
        assert!(!write.contains("RFC3339Nano"), "got: {write}");

        let mut tz = column("created_at", "google.protobuf.Timestamp");
        tz.sql_type = "TIMESTAMPTZ".to_string();
        let write = go_to_record_stmt(&tz);
        assert!(
            write.contains("time.RFC3339Nano"),
            "TIMESTAMPTZ keeps the full layout, got: {write}"
        );
    }

    // A resolved enum without declared CHECK values keeps the short-token write
    // (the common prefix trimmed); with declared values it writes the matching
    // list entry through udbclient.EnumText, which refuses a value outside the
    // list. The read takes the full name first and still accepts a short token.
    #[test]
    fn resolved_enum_writes_the_declared_form_and_reads_both_forms() {
        let mut col = column("status", "acme.order.v1.OrderStatus");
        col.sql_type = "TEXT".into();
        col.enum_values = vec![
            "ORDER_STATUS_ACTIVE".to_string(),
            "ORDER_STATUS_CLOSED".to_string(),
        ];
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("strings.TrimPrefix(m.GetStatus().String(), \"ORDER_STATUS_\")"),
            "without declared values the enum write trims to the short token, got: {write}"
        );
        col.check_values = col.enum_values.clone();
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains(
                "udbclient.EnumText(m.GetStatus().String(), \"ORDER_STATUS_\", \
                 []string{\"ORDER_STATUS_ACTIVE\", \"ORDER_STATUS_CLOSED\"})"
            ) && write.contains("r[\"status\"] = s")
                && write
                    .contains("return nil, fmt.Errorf(\"encode column %q: %w\", \"status\", err)")
                && !write.contains("TrimPrefix"),
            "with declared values the enum write stores the matching entry, got: {write}"
        );
        let read = go_from_row_stmt(&col, "orderv1");
        let full = read
            .find("orderv1.OrderStatus_value[s]")
            .expect("enum read must take the full name");
        let short = read
            .find("orderv1.OrderStatus_value[\"ORDER_STATUS_\"+s]")
            .expect("enum read must still rebuild a short token");
        assert!(full < short, "the full name is probed first, got: {read}");
    }

    // 0.6.0: an entity with no usable Go language class is a generation error
    // naming the entity, not an entity silently missing from the file.
    #[test]
    fn entity_without_a_go_language_class_fails_generation() {
        let entity = |classes: &[(&str, &str)]| EntityDescriptor {
            message_type: "acme.v1.Profile".to_string(),
            short_name: "Profile".to_string(),
            table: "profiles".to_string(),
            primary_keys: vec!["id".to_string()],
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: String::new(),
            project_field: String::new(),
            soft_delete_field: String::new(),
            version_field: String::new(),
            proto_package: "acme.v1".to_string(),
            language_classes: classes
                .iter()
                .map(|(lang, class)| (lang.to_string(), class.to_string()))
                .collect(),
            json_field_names: vec!["id".to_string()],
            relations: Vec::new(),
            columns: vec![column("id", "string")],
        };
        let missing = render_go_entities_file(&[entity(&[("ts", "Profile")])], "acmegen")
            .expect_err("a missing Go class must fail generation");
        assert!(
            missing.contains("acme.v1.Profile") && missing.contains("go_package"),
            "{missing}"
        );
        let unparseable =
            render_go_entities_file(&[entity(&[("go", "acmev1.Profile")])], "acmegen")
                .expect_err("an unparseable Go class must fail generation");
        assert!(
            unparseable.contains("acme.v1.Profile") && unparseable.contains("unparseable"),
            "{unparseable}"
        );
    }

    // V19-3: broker-injected audit columns have no getter on the consumer's
    // message — marshalling must cover only proto-declared fields, and the
    // import scan must agree (an unused `time` import fails `go build`).
    #[test]
    fn undeclared_columns_are_omitted_from_marshalling_and_imports() {
        let mut language_classes = std::collections::BTreeMap::new();
        language_classes.insert(
            "go".to_string(),
            "example.com/gen/acmev1;acmev1.Profile".to_string(),
        );
        let mut phantom = column("updated_at", "google.protobuf.Timestamp");
        phantom.declared_in_proto = false;
        let entities = vec![EntityDescriptor {
            message_type: "acme.v1.Profile".to_string(),
            short_name: "Profile".to_string(),
            table: "profiles".to_string(),
            primary_keys: vec!["id".to_string()],
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: String::new(),
            project_field: String::new(),
            soft_delete_field: String::new(),
            version_field: String::new(),
            proto_package: "acme.v1".to_string(),
            language_classes,
            json_field_names: vec!["id".to_string(), "updated_at".to_string()],
            relations: Vec::new(),
            columns: vec![column("id", "string"), phantom],
        }];
        let out = render_go_entities_file(&entities, "acmegen").expect("render");
        assert!(out.contains("m.GetId()"), "declared field must marshal");
        assert!(
            !out.contains("GetUpdatedAt"),
            "injected audit column must not invent a getter, got:\n{out}"
        );
        assert!(
            !out.contains("\"time\""),
            "no emitted timestamp code ⇒ no time import, got:\n{out}"
        );
    }

    // V23-1: `go_pascal` must reproduce protoc-gen-go's `GoCamelCase` EXACTLY, or
    // the emitted `m.<Field>` / `m.Get<Field>()` accessors don't exist on the
    // consumer's compiled message and the generated Go fails to compile. The old
    // split('_')+first-char approximation broke on letter/digit boundaries within
    // a segment. Each expected value below is verified against a REAL
    // protoc-gen-go getter present in this repo's committed `sdk/go/gen`.
    #[test]
    fn go_pascal_matches_protoc_gen_go_contract() {
        let cases = [
            // The reported regression: no underscore, a digit mid-word — the
            // letter AFTER the digit must capitalize. protoc-gen-go: GetProj4Text.
            ("proj4text", "Proj4Text"),
            // Ordinary snake_case (the cases the old code already handled).
            ("user_id", "UserId"),
            ("id", "Id"),
            ("created_by", "CreatedBy"),
            ("mobile_number", "MobileNumber"),
            // Digit boundaries cross-checked against sdk/go/gen getters:
            ("address_line1", "AddressLine1"), // GetAddressLine1
            ("checksum_sha256", "ChecksumSha256"), // GetChecksumSha256
            ("int64_values", "Int64Values"),   // GetInt64Values
            ("p99_execution_ms", "P99ExecutionMs"), // GetP99ExecutionMs
            ("p50_latency_ms", "P50LatencyMs"), // GetP50LatencyMs
            ("s3_configured", "S3Configured"), // GetS3Configured
            ("sha256", "Sha256"),              // GetSha256
            (
                "overall_p99_compliance_rate",
                "OverallP99ComplianceRate", // GetOverallP99ComplianceRate
            ),
        ];
        for (field, expected) in cases {
            let got = go_pascal(field);
            assert_eq!(
                got, expected,
                "go_pascal({field:?}) = {got:?}, want {expected:?} (protoc-gen-go contract)"
            );
            // The getter the emitter actually writes is `Get<Field>`.
            assert_eq!(format!("Get{got}"), format!("Get{expected}"));
        }
        // Guard the exact defect the bug report cited: never the old wrong form.
        assert_ne!(go_pascal("proj4text"), "Proj4text");
    }

    // V23-1 → 0.6.0: the typed repository `List` returned a page-length count
    // that callers misread as the match count. It now returns `page.HasMore`
    // (bool), and the digit-field accessors must use the correct names.
    #[test]
    fn typed_list_returns_has_more_and_names_digit_fields() {
        let mut language_classes = std::collections::BTreeMap::new();
        language_classes.insert(
            "go".to_string(),
            "example.com/gen/spatialv1;spatialv1.SpatialRefSys".to_string(),
        );
        let mut proj4 = column("proj4text", "string");
        proj4.not_null = true;
        let entities = vec![EntityDescriptor {
            message_type: "acme.spatial.v1.SpatialRefSys".to_string(),
            short_name: "SpatialRefSys".to_string(),
            table: "spatial_ref_sys".to_string(),
            primary_keys: vec!["srid".to_string()],
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: String::new(),
            project_field: String::new(),
            soft_delete_field: String::new(),
            version_field: String::new(),
            proto_package: "acme.spatial.v1".to_string(),
            language_classes,
            json_field_names: vec!["srid".to_string(), "proj4text".to_string()],
            relations: Vec::new(),
            columns: vec![column("srid", "int32"), proj4],
        }];
        let out = render_go_entities_file(&entities, "spatialgen").expect("render");

        // Page continuation: List returns HasMore, never a page-length count.
        assert!(
            out.contains("[]*spatialv1.SpatialRefSys, string, bool, error)"),
            "List must declare the bool hasMore return, got:\n{out}"
        );
        assert!(
            out.contains("return out, page.NextPageToken, page.HasMore, nil"),
            "List must return page.HasMore, got:\n{out}"
        );
        assert!(
            !out.contains("TotalCount"),
            "the removed page-length count must not survive, got:\n{out}"
        );

        // Field naming: the digit-boundary accessors must match protoc-gen-go.
        assert!(
            out.contains("m.GetProj4Text()") && out.contains("m.Proj4Text = "),
            "digit-field accessors must be Proj4Text, got:\n{out}"
        );
        assert!(
            !out.contains("Proj4text"),
            "the old wrong Proj4text form must not survive, got:\n{out}"
        );
    }

    /// One renderable `Widget` entity (go language class present) with the given
    /// primary keys and columns — the boilerplate every render-level emitter test
    /// otherwise repeats.
    fn widget_entity(
        primary_keys: Vec<String>,
        columns: Vec<EntityColumnDescriptor>,
    ) -> Vec<EntityDescriptor> {
        let mut language_classes = std::collections::BTreeMap::new();
        language_classes.insert(
            "go".to_string(),
            "example.com/gen/acmev1;acmev1.Widget".to_string(),
        );
        vec![EntityDescriptor {
            message_type: "acme.v1.Widget".to_string(),
            short_name: "Widget".to_string(),
            table: "widgets".to_string(),
            primary_keys,
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: String::new(),
            project_field: String::new(),
            soft_delete_field: String::new(),
            version_field: String::new(),
            proto_package: "acme.v1".to_string(),
            language_classes,
            json_field_names: Vec::new(),
            relations: Vec::new(),
            columns,
        }]
    }

    // #5: FromUDBRow returns (*T, error) and each scalar read propagates a decode
    // failure instead of zeroing the field. List surfaces it so a bad row fails the
    // whole page.
    #[test]
    fn read_path_fails_closed_on_decode_error() {
        let read = go_from_row_stmt(&column("user_id", "string"), "acmev1");
        assert!(
            read.contains("val, err := udbAsString(row[\"user_id\"])"),
            "read must coerce through the error channel, got: {read}"
        );
        assert!(
            read.contains("return nil, fmt.Errorf(\"decode column %q: %w\", \"user_id\", err)"),
            "read must propagate the decode error, got: {read}"
        );
        assert!(read.contains("m.UserId = val"), "got: {read}");

        let out = render_go_entities_file(
            &widget_entity(vec!["id".to_string()], vec![column("id", "string")]),
            "acmegen",
        )
        .expect("render");
        assert!(
            out.contains("func WidgetFromUDBRow(row map[string]any) (*acmev1.Widget, error) {"),
            "FromUDBRow must return (*T, error), got:\n{out}"
        );
        assert!(out.contains("\treturn m, nil\n"), "got:\n{out}");
        assert!(
            out.contains("item, err := WidgetFromUDBRow(row)")
                && out.contains("return nil, \"\", false, err"),
            "List must propagate a per-row decode error, got:\n{out}"
        );
    }

    // #12: unsigned/fixed proto scalars must decode through udbAsUint64 with the
    // right Go cast, not int32/int64 (which does not compile against a uint field).
    #[test]
    fn unsigned_scalars_use_uint_coercers() {
        assert!(matches!(go_scalar_kind("uint32"), GoScalar::Uint32));
        assert!(matches!(go_scalar_kind("fixed32"), GoScalar::Uint32));
        assert!(matches!(go_scalar_kind("uint64"), GoScalar::Uint64));
        assert!(matches!(go_scalar_kind("fixed64"), GoScalar::Uint64));

        let read32 = go_from_row_stmt(&column("port", "uint32"), "acmev1");
        assert!(
            read32.contains("val, err := udbAsUint64(row[\"port\"])")
                && read32.contains("m.Port = uint32(val)"),
            "uint32 read must widen through udbAsUint64, got: {read32}"
        );
        let read64 = go_from_row_stmt(&column("counter", "uint64"), "acmev1");
        assert!(
            read64.contains("val, err := udbAsUint64(row[\"counter\"])")
                && read64.contains("m.Counter = val"),
            "uint64 read must use udbAsUint64, got: {read64}"
        );
    }

    // #2: a bytes column round-trips as base64 in record_json, so the read must
    // base64-decode (the old code returned the base64 TEXT as the field bytes).
    #[test]
    fn bytes_column_base64_decodes_on_read() {
        let read = go_from_row_stmt(&column("blob", "bytes"), "acmev1");
        assert!(
            read.contains("val, err := udbAsBytes(row[\"blob\"])"),
            "bytes read must go through udbAsBytes, got: {read}"
        );
        let helpers = go_coercion_helpers(false, false);
        assert!(
            helpers.contains("base64.StdEncoding.DecodeString(b)"),
            "udbAsBytes must base64-decode, got: {helpers}"
        );
    }

    // #11: an optional (presence) bytes field is nilable in Go; nil means unset
    // (omit → NULL) while a present empty []byte{} is written. The old presence arm
    // excluded bytes, so an unset optional bytes was serialized as null.
    #[test]
    fn optional_bytes_presence_omits_unset() {
        let mut col = column("avatar", "bytes");
        col.has_presence = true;
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("if m.Avatar != nil {")
                && write.contains("r[\"avatar\"] = m.GetAvatar()"),
            "optional bytes must be nil-guarded, got: {write}"
        );
    }

    // #10: a JSON/JSONB column must EMBED the parsed JSON (json.RawMessage) so the
    // record is not double-encoded, and read back as canonical JSON text.
    #[test]
    fn json_column_avoids_double_encoding() {
        let mut col = column("metadata", "string");
        col.is_jsonb = true;
        let write = go_to_record_stmt(&col);
        assert!(
            write.contains("r[\"metadata\"] = udbJSONColumn(m.GetMetadata())"),
            "jsonb write must embed the document, got: {write}"
        );
        assert!(
            !write.contains("r[\"metadata\"] = m.GetMetadata()\n"),
            "jsonb write must NOT emit the double-encoding string form, got: {write}"
        );
        let read = go_from_row_stmt(&col, "acmev1");
        assert!(
            read.contains("encoded, err := udbAsJSONText(raw)")
                && read.contains("m.Metadata = encoded"),
            "jsonb read must canonicalize via udbAsJSONText, got: {read}"
        );

        // A nullable json column omits an empty value so the column stays NULL.
        let mut nullable = column("metadata", "string");
        nullable.is_json = true;
        nullable.not_null = false;
        let write = go_to_record_stmt(&nullable);
        assert!(
            write.contains("if v := m.GetMetadata(); v != \"\" {")
                && write.contains("r[\"metadata\"] = udbJSONColumn(v)"),
            "nullable json write must omit empty, got: {write}"
        );
    }

    // A protobuf MESSAGE stored in a JSON/JSONB column. The JSON arm assumed the
    // getter returns text, so it emitted `json.RawMessage(m.GetAuditInfo())` on a
    // `*commonv1.AuditInfo` and `m.AuditInfo = encoded` from a string — six type
    // errors per entity, and the generated package does not compile.
    #[test]
    fn message_typed_json_column_does_not_emit_uncompilable_go() {
        let mut col = column("audit_info", "acme.common.v1.AuditInfo");
        col.is_json = true;
        col.is_jsonb = true;

        let write = go_to_record_stmt(&col);
        assert!(
            !write.contains("json.RawMessage(m.GetAuditInfo())"),
            "a message getter is not convertible to json.RawMessage, got: {write}"
        );
        assert!(
            write.contains("v, ok, err := udbclient.EncodeField(m, \"audit_info\")")
                && write.contains("if m.AuditInfo != nil {"),
            "a message column must encode through the SDK field codec, got: {write}"
        );
        assert!(
            !write.contains("protojson"),
            "a second codec here disagrees with the typed table and fails CAS: {write}"
        );
        assert!(
            write.contains("encode column %q: %w"),
            "a marshal failure must fail the write, not drop the column: {write}"
        );

        let read = go_from_row_stmt(&col, "acmev1");
        assert!(
            !read.contains("m.AuditInfo = encoded"),
            "a string cannot be assigned to a message field, got: {read}"
        );
        assert!(
            read.contains("udbDecodeJSONMessage(m, \"audit_info\", raw)")
                && read.contains("decode column %q: %w"),
            "a message column must decode through protojson and fail closed: {read}"
        );
    }

    /// 0.5.18 shipped a generator that could not emit Go AT ALL for any proto set
    /// containing a message-in-JSON column: the helper block was written with
    /// `push_str` but carried `format!`-style `{{`/`}}` escapes, so the generated
    /// file literally contained `{{` and gofmt rejected it.
    ///
    /// The statement-level tests could not catch it because they only exercise
    /// `go_to_record_stmt`/`go_from_row_stmt`, and the scaffold compile job could
    /// not either, because its proto has no message-in-JSON column so the block was
    /// never emitted. Assert on the emitted helpers themselves, and assert the
    /// whole file parses as Go below.
    /// Found against a real consumer proto root that vendors UDB's own protos
    /// beside its own: two `MfaChallenge`, two `OTP`, two `Session`. The emitter
    /// names every helper from the SHORT name, so it produced a file with
    /// duplicate declarations - gofmt-clean and uncompilable.
    #[test]
    fn duplicate_short_names_are_refused_before_emitting() {
        let mk = |message: &str, pkg: &str| EntityDescriptor {
            message_type: format!("{pkg}.{message}"),
            short_name: message.to_string(),
            table: message.to_lowercase(),
            primary_keys: vec!["id".to_string()],
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: String::new(),
            project_field: String::new(),
            soft_delete_field: String::new(),
            version_field: String::new(),
            proto_package: pkg.to_string(),
            language_classes: std::collections::BTreeMap::new(),
            json_field_names: vec!["id".to_string()],
            relations: Vec::new(),
            columns: Vec::new(),
        };
        let err = validate_repository_entities(&[
            mk("MfaChallenge", "acme.authn.entity.v1"),
            mk("MfaChallenge", "udb.core.authn.entity.v1"),
        ])
        .expect_err("a short-name collision must be refused, not emitted");
        assert!(
            err.contains("MfaChallengeToUDBRecord"),
            "name the symbol: {err}"
        );
        assert!(
            err.contains("acme.authn.entity.v1.MfaChallenge"),
            "name both: {err}"
        );
        assert!(
            err.contains("udb.core.authn.entity.v1.MfaChallenge"),
            "name both: {err}"
        );
        // Distinct short names still pass.
        assert!(validate_repository_entities(&[mk("Trip", "acme.trip.entity.v1")]).is_ok());
    }

    #[test]
    fn json_message_helpers_emit_single_braces() {
        let helpers = go_coercion_helpers(false, true);
        assert!(
            helpers.contains("func udbDecodeJSONMessage("),
            "the message helpers must be emitted when requested"
        );
        assert!(
            !helpers.contains("protojson.Marshal"),
            "writes go through udbclient.EncodeField; a local encoder is a second codec"
        );
        assert!(
            !helpers.contains("{{") && !helpers.contains("}}"),
            "emitted Go must not contain doubled braces: push_str does NOT process \
             format! escapes, so a doubled brace reaches the file verbatim and gofmt \
             rejects it. Got:\n{helpers}"
        );
        // Balanced braces is the property gofmt was checking for us.
        assert_eq!(
            helpers.matches('{').count(),
            helpers.matches('}').count(),
            "emitted helper braces must balance"
        );
        // And it must not be emitted when no message-in-JSON column exists.
        let without = go_coercion_helpers(false, false);
        assert!(!without.contains("udbDecodeJSONMessage"));
    }

    // The message arm must not swallow the neighbouring cases: an enum column is
    // matched by the enum arm above it, and a plain string JSON column keeps the
    // json.RawMessage text form it has always had.
    #[test]
    fn json_message_arm_does_not_capture_enums_or_text() {
        let mut enum_col = column("status", "acme.v1.Status");
        enum_col.is_jsonb = true;
        enum_col.sql_type = "TEXT".into();
        enum_col.enum_values = vec!["STATUS_UNSPECIFIED".into(), "STATUS_OPEN".into()];
        assert!(
            !is_message_json_column(&enum_col),
            "an enum column must stay on the enum arm"
        );

        let mut text = column("metadata", "string");
        text.is_jsonb = true;
        assert!(!is_message_json_column(&text));
        assert!(
            go_to_record_stmt(&text).contains("udbJSONColumn(m.GetMetadata())"),
            "a string JSON column must keep the text form"
        );

        // A repeated message column belongs to the array arm (field codec).
        let mut repeated = column("tags", "acme.v1.Tag");
        repeated.is_jsonb = true;
        repeated.is_array = true;
        assert!(!is_message_json_column(&repeated));

        // A well-known timestamp in a JSON column stays on the timestamp arm.
        let mut ts = column("seen_at", ".google.protobuf.Timestamp");
        ts.is_jsonb = true;
        assert!(!is_message_json_column(&ts));
    }

    // #3 + V050-2: a cross-package enum is now QUALIFIED by importing its own Go
    // package (`enum_go_import`) and referencing the foreign type on the read path.
    // Without a `go_package` there is nothing to import, so it goes through the
    // reflective field codec instead.
    #[test]
    fn cross_package_enum_qualifies_when_go_package_known() {
        let mut region = column("region", "acme.geo.v1.Region");
        region.sql_type = "TEXT".into();
        region.enum_values = vec!["REGION_UNSPECIFIED".to_string(), "REGION_EAST".to_string()];
        region.enum_cross_package = true;
        region.enum_go_import = Some("github.com/acme/geo/v1;geov1.Region".to_string());
        region.not_null = true;

        let out = render_go_entities_file(
            &widget_entity(
                vec!["id".to_string()],
                vec![column("id", "string"), region.clone()],
            ),
            "acmegen",
        )
        .expect("a qualifiable NOT NULL cross-package enum must generate");
        assert!(
            out.contains("geov1 \"github.com/acme/geo/v1\""),
            "must import the foreign enum's Go package, got:\n{out}"
        );
        assert!(
            out.contains("strings.TrimPrefix(m.GetRegion().String()"),
            "write path must trim the enum prefix off the string form, got:\n{out}"
        );
        assert!(
            out.contains("geov1.Region_value[") && out.contains("geov1.Region(v)"),
            "read path must qualify the enum type with the foreign alias, got:\n{out}"
        );

        // No go_package to import: the type cannot be named, so the field goes
        // through the reflective codec — NOT NULL or not, generation succeeds.
        let mut unqualifiable = region.clone();
        unqualifiable.enum_go_import = None;
        for not_null in [true, false] {
            unqualifiable.not_null = not_null;
            let out = render_go_entities_file(
                &widget_entity(
                    vec!["id".to_string()],
                    vec![column("id", "string"), unqualifiable.clone()],
                ),
                "acmegen",
            )
            .expect("cross-package enum without go_package must generate");
            assert!(
                out.contains("udbclient.EncodeField(m, \"region\")")
                    && out.contains("udbclient.DecodeField(m, \"region\", row[\"region\"])"),
                "unqualifiable cross-package enum must use the field codec, got:
{out}"
            );
            assert!(
                out.contains("Region udbclient.Column[int32]"),
                "unresolvable foreign enum predicates must preserve numeric protobuf enum semantics"
            );
            assert!(
                !out.contains("TODO(udb-b3)"),
                "got:
{out}"
            );
        }
    }

    // G2: a message stored in a non-JSON column has no column value and fails
    // generation, naming the field.
    #[test]
    fn message_in_a_scalar_column_fails_generation() {
        let mut money = column("wallet_balance", "acme.common.v1.Money");
        money.sql_type = "NUMERIC(12,2)".to_string();
        money.declared_in_proto = true;
        let err = render_go_entities_file(
            &widget_entity(vec!["id".to_string()], vec![column("id", "string"), money]),
            "acmegen",
        )
        .expect_err("a message in a NUMERIC column must fail generation");
        assert!(
            err.contains("wallet_balance") && err.contains("JSON"),
            "got: {err}"
        );
    }

    #[test]
    fn foreign_message_predicate_without_import_refuses_field_named_output() {
        let mut payload = column("foreign_payload", "acme.foreign.v1.Payload");
        payload.sql_type = "JSONB".into();
        payload.is_jsonb = true;
        let error = render_go_entities_file(
            &widget_entity(vec!["id".into()], vec![column("id", "string"), payload]),
            "acmegen",
        )
        .expect_err("a foreign message cannot be silently typed as a local message");
        assert!(
            error.contains("predicate field")
                && error.contains("foreign_payload")
                && error.contains("no resolvable Go import")
        );
    }

    // #6: Get requires the FULL primary key, caps the read at 2 rows, and returns a
    // cardinality error on >1; FindFirst is the arbitrary-filter escape hatch.
    #[test]
    fn typed_get_requires_full_key_and_guards_cardinality() {
        let out = render_go_entities_file(
            &widget_entity(vec!["id".to_string()], vec![column("id", "string")]),
            "acmegen",
        )
        .expect("render");
        assert!(
            out.contains("for _, pk := range []string{\"id\"} {"),
            "Get must require every primary-key column, got:\n{out}"
        );
        assert!(
            out.contains("udbclient.PageOptions{Limit: 2}")
                && out.contains("primary key matched %d rows, expected at most 1"),
            "Get must LIMIT 2 and guard cardinality, got:\n{out}"
        );
        assert!(
            out.contains("func (r WidgetRepo) FindFirst(ctx context.Context, where map[string]any) (*acmev1.Widget, error) {")
                && out.contains("udbclient.PageOptions{Limit: 1}"),
            "FindFirst must exist for arbitrary-filter reads, got:\n{out}"
        );
    }

    // #7: guarded CAS writes must reject a nil/empty expected map BEFORE the RPC so
    // a guarded write can never silently degrade into an unconditional one.
    #[test]
    fn guarded_writes_reject_empty_expected() {
        let out = render_go_entities_file(
            &widget_entity(vec!["id".to_string()], vec![column("id", "string")]),
            "acmegen",
        )
        .expect("render");
        assert!(
            out.contains("func (r WidgetRepo) UpdateGuarded(")
                && out.contains("refusing to run an unconditional update"),
            "UpdateGuarded must reject empty expected, got:\n{out}"
        );
        assert!(
            out.contains("func (r WidgetRepo) DeleteGuarded(")
                && out.contains("refusing to run an unconditional delete"),
            "DeleteGuarded must reject empty expected, got:\n{out}"
        );
        assert_eq!(
            out.matches("if len(expected) == 0 {").count(),
            2,
            "both guarded writes must gate on an empty expected map, got:\n{out}"
        );
    }

    // #8: the emitted Go must be gofmt-canonical. The write path (and `sdk diff`)
    // run render output through gofmt before writing/comparing; assert that
    // pipeline succeeds and is a fixed point for a sample carrying the column-policy
    // table. Skipped when the Go toolchain (gofmt) is absent — an environment probe,
    // like the generated-client gate.
    #[test]
    fn emitted_column_policy_is_gofmt_clean() {
        let mut status = column("status", "acme.v1.WidgetStatus");
        status.sql_type = "TEXT".into();
        status.enum_values = vec![
            "WIDGET_STATUS_UNSPECIFIED".to_string(),
            "WIDGET_STATUS_ACTIVE".to_string(),
        ];
        let raw = render_go_entities_file(
            &widget_entity(vec!["id".to_string()], vec![column("id", "string"), status]),
            "acmegen",
        )
        .expect("render");
        // The sample must actually carry the column-policy table we canonicalize.
        assert!(raw.contains("type UDBColumn struct {"), "got:\n{raw}");
        assert!(
            raw.contains("var WidgetColumns = map[string]UDBColumn{"),
            "got:\n{raw}"
        );
        assert!(
            raw.contains("var WidgetColumn = struct {") && raw.contains("\tStatus: \"status\",\n"),
            "got:\n{raw}"
        );
        // gofmt accepts a file that declares a name twice; the compiler does not.
        let mut declared = std::collections::BTreeSet::new();
        for line in raw.lines() {
            if let Some(name) = ["var ", "type ", "func ", "const "]
                .iter()
                .find_map(|keyword| line.strip_prefix(keyword))
                .and_then(|rest| {
                    rest.split(|c: char| !c.is_alphanumeric() && c != '_')
                        .next()
                })
                .filter(|name| !name.is_empty())
            {
                assert!(declared.insert(name), "{name} is declared twice:\n{raw}");
            }
        }
        // Skip only when the toolchain is absent; when gofmt IS present a failure to
        // format is a REAL generator bug (invalid Go) and must fail the test, not be
        // swallowed as "unavailable".
        if !command_exists("gofmt") {
            eprintln!("skipping gofmt-clean assertion: gofmt not installed");
            return;
        }
        let formatted = gofmt_canonicalize(&raw).expect(
            "gofmt must accept and format the emitted Go (a rejection here is a generator bug)",
        );
        let twice = gofmt_canonicalize(&formatted).expect("gofmt is idempotent");
        assert_eq!(
            formatted, twice,
            "gofmt output must be a fixed point (clean)"
        );
        assert!(
            formatted.contains("type UDBColumn struct {"),
            "got:\n{formatted}"
        );
    }

    fn sample_manifest() -> Vec<RpcDescriptor> {
        vec![
            RpcDescriptor {
                service_name: "DataBroker".into(),
                service_pkg: "udb.services.v1".into(),
                method: "Select".into(),
                method_snake: "select".into(),
                method_alias: "select".into(),
                method_alias_snake: "select".into(),
                method_alias_camel: "select".into(),
                method_alias_pascal: "Select".into(),
                rest_operation_id: "select".into(),
                input_short: "SelectRequest".into(),
                input_pkg: "udb.entity.v1".into(),
                output_short: "RecordSet".into(),
                output_pkg: "udb.entity.v1".into(),
                http_verb: "post".into(),
                http_path: "/v1/data/select".into(),
                http_body: "*".into(),
                http_response_body: String::new(),
                client_streaming: false,
                server_streaming: false,
                native_service_id: String::new(),
                logical_service_id: String::new(),
                sdk_facade_name: String::new(),
                cli_scaffold_group: String::new(),
                auth_mode: String::new(),
                roles: Vec::new(),
                scopes: Vec::new(),
                policy_ref: String::new(),
                tenant_required: false,
                tenant_field: String::new(),
                project_field: String::new(),
                credential_types: Vec::new(),
                requires_postgres: false,
                requires_redis: false,
                requires_object_store: false,
                requires_kafka: false,
                requires_feature: String::new(),
                default_enabled: true,
                surface: "data_plane".to_string(),
                listener_kind: "public".to_string(),
                global_enablement_key: String::new(),
                service_enablement_key: String::new(),
                required_dependencies: Vec::new(),
                disabled_service_error_contract: String::new(),
                browser_safe: false,
                server_only: false,
                default_deadline_ms: 0,
                default_max_attempts: 0,
                csrf_required: false,
                internal_grpc_only: false,
                public_listener_allowed: true,
                control_plane_listener_allowed: false,
                peer_listener_allowed: false,
                operation_kind: "read_only".to_string(),
                read_only: true,
                // Idempotency-annotated RPC: renders replay-safe `true`.
                replay_safe: true,
            },
            RpcDescriptor {
                service_name: "DataBroker".into(),
                service_pkg: "udb.services.v1".into(),
                method: "SelectV2".into(),
                method_snake: "select_v2".into(),
                method_alias: "select_v2".into(),
                method_alias_snake: "select_v2".into(),
                method_alias_camel: "selectV2".into(),
                method_alias_pascal: "SelectV2".into(),
                rest_operation_id: "selectV2".into(),
                input_short: "SelectRequest".into(),
                input_pkg: "udb.entity.v1".into(),
                output_short: "RecordBatchV2".into(),
                output_pkg: "udb.entity.v1".into(),
                http_verb: String::new(),
                http_path: String::new(),
                http_body: String::new(),
                http_response_body: String::new(),
                client_streaming: false,
                server_streaming: true,
                native_service_id: String::new(),
                logical_service_id: String::new(),
                sdk_facade_name: String::new(),
                cli_scaffold_group: String::new(),
                auth_mode: String::new(),
                roles: Vec::new(),
                scopes: Vec::new(),
                policy_ref: String::new(),
                tenant_required: false,
                tenant_field: String::new(),
                project_field: String::new(),
                credential_types: Vec::new(),
                requires_postgres: false,
                requires_redis: false,
                requires_object_store: false,
                requires_kafka: false,
                requires_feature: String::new(),
                default_enabled: true,
                surface: "data_plane".to_string(),
                listener_kind: "public".to_string(),
                global_enablement_key: String::new(),
                service_enablement_key: String::new(),
                required_dependencies: Vec::new(),
                disabled_service_error_contract: String::new(),
                browser_safe: false,
                server_only: false,
                default_deadline_ms: 0,
                default_max_attempts: 0,
                csrf_required: false,
                internal_grpc_only: false,
                public_listener_allowed: true,
                control_plane_listener_allowed: false,
                peer_listener_allowed: false,
                operation_kind: "read_only".to_string(),
                read_only: true,
                replay_safe: false,
            },
        ]
    }

    // T-1: `udb sdk generate` must work from an installed binary with no
    // `sdk-templates/` on disk — the templates are embedded and extracted with a
    // deterministic layout (`<base>/<lang>/…`). This exercises the extraction the
    // FS-path tests never reach.
    #[test]
    fn embedded_templates_extract_with_language_layout() {
        let base =
            std::env::temp_dir().join(format!("udb-sdk-templates-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).expect("create test extract dir");
        extract_embedded_dir(&EMBEDDED_SDK_TEMPLATES, &base).expect("extract embedded templates");

        // A known template lands at <base>/<lang>/…, not nested under sdk-templates/.
        let go_tmpl = base.join("go/udbclient/generated_client.go.tmpl");
        assert!(
            go_tmpl.is_file(),
            "embedded Go client template missing at {}",
            go_tmpl.display()
        );
        // resolve_langs must see the language dirs directly under the extract root.
        let langs = resolve_langs(&base, "all").expect("resolve langs from embedded");
        assert!(
            langs.contains(&"go".to_string()),
            "go lang not found: {langs:?}"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn orm_tiers_are_embedded_at_build_time() {
        // master-plan 10.6: the ORM tier map is embedded as a build-time scalar
        // because GetCapabilities (runtime) requires admin_scope.
        let scalars = base_scalars(&sample_manifest(), 1);
        let orm = scalars
            .iter()
            .find(|(k, _)| k == "ORM_TIERS")
            .map(|(_, v)| v.clone())
            .expect("ORM_TIERS scalar must be embedded");
        let parsed: serde_json::Value =
            serde_json::from_str(&orm).expect("ORM_TIERS must be valid JSON");
        // Derived directly from BackendKind::orm_tier() — spot-check the tiers.
        assert_eq!(parsed["postgres"], "relational");
        assert_eq!(parsed["mongodb"], "document");
        assert_eq!(parsed["redis"], "kv");
        assert_eq!(parsed["qdrant"], "vector");
        assert_eq!(parsed["s3"], "blob");
        assert_eq!(parsed["neo4j"], "graph");
        // Every one of the 18 backend kinds is present.
        assert_eq!(
            parsed.as_object().map(|m| m.len()),
            Some(udb::backend::BackendKind::ALL.len())
        );
        let java = scalars
            .iter()
            .find(|(k, _)| k == "ORM_TIERS_JAVA")
            .map(|(_, v)| v.clone())
            .expect("ORM_TIERS_JAVA scalar must be embedded");
        assert!(java.contains("Map.entry(\"postgres\", \"relational\")"));
        assert!(java.contains("Map.entry(\"mongodb\", \"document\")"));
        let string_literal = scalars
            .iter()
            .find(|(k, _)| k == "ORM_TIERS_STRING")
            .map(|(_, v)| v.clone())
            .expect("ORM_TIERS_STRING scalar must be embedded");
        assert!(string_literal.contains("\\\"postgres\\\":\\\"relational\\\""));
    }

    #[test]
    fn backend_roles_are_embedded_at_build_time() {
        // master-plan 10.4: UnitOfWork transaction honesty comes from the same
        // BackendRole projection the runtime uses, embedded at generation time.
        let scalars = base_scalars(&sample_manifest(), 1);
        let roles = scalars
            .iter()
            .find(|(k, _)| k == "BACKEND_ROLES")
            .map(|(_, v)| v.clone())
            .expect("BACKEND_ROLES scalar must be embedded");
        let parsed: serde_json::Value =
            serde_json::from_str(&roles).expect("BACKEND_ROLES must be valid JSON");
        assert_eq!(parsed["postgres"], "canonical");
        assert_eq!(parsed["s3"], "projection");
        assert_eq!(
            parsed.as_object().map(|m| m.len()),
            Some(udb::backend::BackendKind::ALL.len())
        );
        let java = scalars
            .iter()
            .find(|(k, _)| k == "BACKEND_ROLES_JAVA")
            .map(|(_, v)| v.clone())
            .expect("BACKEND_ROLES_JAVA scalar must be embedded");
        assert!(java.contains("Map.entry(\"postgres\", \"canonical\")"));
        assert!(java.contains("Map.entry(\"s3\", \"projection\")"));
        let string_literal = scalars
            .iter()
            .find(|(k, _)| k == "BACKEND_ROLES_STRING")
            .map(|(_, v)| v.clone())
            .expect("BACKEND_ROLES_STRING scalar must be embedded");
        assert!(string_literal.contains("\\\"postgres\\\":\\\"canonical\\\""));
    }

    #[test]
    fn scalars_are_substituted() {
        let scalars = vec![
            ("UDB_VERSION".to_string(), "9.9.9".to_string()),
            ("LANG".to_string(), "python".to_string()),
        ];
        let out = render_text("v={{UDB_VERSION}} lang={{LANG}}", &[], &[], &scalars);
        assert_eq!(out.trim_end(), "v=9.9.9 lang=python");
    }

    #[test]
    fn global_relation_accessor_slots_render_empty_outside_entity_blocks() {
        let out = render_text(
            "before\n{{ENTITY_TS_RELATION_ACCESSORS}}\nafter\n",
            &[],
            &[],
            &[],
        );
        assert_eq!(out, "before\n\nafter\n");
        assert_eq!(first_unresolved_template_token(&out), None);
    }

    #[test]
    fn unresolved_template_tokens_are_reported_but_entity_family_docs_are_allowed() {
        assert_eq!(
            first_unresolved_template_token("ok {{ENTITY_*}} docs"),
            None
        );
        assert_eq!(
            first_unresolved_template_token("bad {{RPC_UNKNOWN}} token").as_deref(),
            Some("{{RPC_UNKNOWN}}")
        );
    }

    #[test]
    fn quoted_go_literals_preserve_unknown_and_dangling_token_refusal() {
        assert_eq!(
            first_unresolved_template_token(r#"[][]string{{"key"}, {"other"}}"#),
            None
        );
        assert_eq!(first_unresolved_template_token("[][]string{{}}"), None);
        assert_eq!(
            first_unresolved_template_token(r#"[][]string{{"key"}} {{RPC_UNKNOWN}}"#).as_deref(),
            Some("{{RPC_UNKNOWN}}")
        );
        assert_eq!(
            first_unresolved_template_token(r#"[][]string{{"{{RPC_UNKNOWN}}"}}"#).as_deref(),
            Some("{{RPC_UNKNOWN}}")
        );
        assert!(first_unresolved_template_token("dangling {{RPC_UNKNOWN").is_some());
    }

    #[test]
    fn per_rpc_block_expands_once_per_rpc() {
        let tmpl =
            "# @@UDB_RPC_BEGIN\ndef {{RPC_SNAKE}}(): path = \"{{RPC_PATH}}\"\n# @@UDB_RPC_END\n";
        let out = render_text(tmpl, &sample_manifest(), &[], &[]);
        assert!(out.contains("def select(): path = \"/udb.services.v1.DataBroker/Select\""));
        assert!(out.contains("def select_v2(): path = \"/udb.services.v1.DataBroker/SelectV2\""));
        // Marker lines must be gone.
        assert!(!out.contains("@@UDB_RPC"));
    }

    #[test]
    fn replay_safe_placeholder_reflects_idempotency_contract() {
        let tmpl = "# @@UDB_RPC_BEGIN\n{{RPC_NAME}}={{RPC_REPLAY_SAFE}}\n# @@UDB_RPC_END\n";
        let out = render_text(tmpl, &sample_manifest(), &[], &[]);
        // The idempotency-annotated RPC renders replay-safe `true`...
        assert!(
            out.contains("Select=true\n"),
            "idempotency-annotated RPC should render replay-safe true: {out}"
        );
        // ...while a non-idempotent RPC renders `false`.
        assert!(
            out.contains("SelectV2=false"),
            "non-idempotent RPC should render replay-safe false: {out}"
        );
    }

    #[test]
    fn alias_placeholders_are_acronym_safe_and_wire_name_stays_compatible() {
        let mut manifest = sample_manifest();
        manifest[0].method = "GetJWKS".to_string();
        manifest[0].method_snake = "get_j_w_k_s".to_string();
        manifest[0].method_alias = "get_jwks".to_string();
        manifest[0].method_alias_snake = "get_jwks".to_string();
        manifest[0].method_alias_camel = "getJwks".to_string();
        manifest[0].method_alias_pascal = "GetJwks".to_string();
        manifest[0].rest_operation_id = "authn.getJwks".to_string();
        let tmpl = "# @@UDB_RPC_BEGIN kind=unary\n\
                    {{RPC_NAME}} {{RPC_WIRE_NAME}} {{RPC_SNAKE}} \
                    {{RPC_ALIAS_SNAKE}} {{RPC_ALIAS_CAMEL}} {{RPC_ALIAS_PASCAL}} \
                    {{REST_OPERATION_ID}}\n\
                    # @@UDB_RPC_END\n";
        let out = render_text(tmpl, &manifest, &[], &[]);
        assert!(out.contains("GetJWKS GetJWKS get_j_w_k_s get_jwks getJwks GetJwks authn.getJwks"));
    }

    #[test]
    fn php_method_alias_entries_do_not_duplicate_identical_wire_and_alias_names() {
        let manifest = sample_manifest();
        let tmpl = "# @@UDB_RPC_BEGIN kind=unary\n{{PHP_METHOD_ALIAS_ENTRIES}}\n# @@UDB_RPC_END\n";
        let out = render_text(tmpl, &manifest[..1], &[], &[]);
        assert_eq!(
            out.lines()
                .filter(|line| line.contains("\"select\" => \"select\","))
                .count(),
            1
        );
    }

    #[test]
    fn php_method_alias_entries_keep_distinct_wire_and_alias_names() {
        let mut manifest = sample_manifest();
        manifest[0].method = "GetJWKS".to_string();
        manifest[0].method_snake = "get_j_w_k_s".to_string();
        manifest[0].method_alias = "get_jwks".to_string();
        manifest[0].method_alias_snake = "get_jwks".to_string();
        manifest[0].method_alias_camel = "getJwks".to_string();
        let tmpl = "# @@UDB_RPC_BEGIN kind=unary\n{{PHP_METHOD_ALIAS_ENTRIES}}\n# @@UDB_RPC_END\n";
        let out = render_text(tmpl, &manifest[..1], &[], &[]);
        assert!(out.contains("\"get_jwks\" => \"getJwks\","));
        assert!(out.contains("\"get_j_w_k_s\" => \"getJwks\","));
    }

    #[test]
    fn php_rpc_wrappers_disambiguate_alias_collisions() {
        let mut manifest = sample_manifest();
        manifest.truncate(1);
        manifest[0].method = "CacheDelete".to_string();
        manifest[0].method_snake = "cache_delete".to_string();
        manifest[0].method_alias = "cache_delete".to_string();
        manifest[0].method_alias_snake = "cache_delete".to_string();
        manifest[0].method_alias_camel = "cacheDelete".to_string();
        manifest[0].method_alias_pascal = "CacheDelete".to_string();

        let mut cache_delete = manifest[0].clone();
        cache_delete.service_name = "CacheService".to_string();
        cache_delete.service_pkg = "udb.core.cache.services.v1".to_string();
        cache_delete.method = "Delete".to_string();
        cache_delete.method_snake = "delete".to_string();
        cache_delete.method_alias = "cache_delete".to_string();
        cache_delete.method_alias_snake = "cache_delete".to_string();
        cache_delete.method_alias_camel = "cacheDelete".to_string();
        cache_delete.method_alias_pascal = "CacheDelete".to_string();
        manifest.push(cache_delete);

        let tmpl = r#"
// @@UDB_RPC_BEGIN kind=unary
{{PHP_METHOD_ALIAS_ENTRIES}}
public function {{PHP_RPC_METHOD_CAMEL}}(): void {}
// @@UDB_RPC_END
"#;
        let out = render_text(tmpl, &manifest, &[], &[]);
        assert_eq!(
            out.lines()
                .filter(|line| line.contains("\"cache_delete\" =>"))
                .count(),
            1,
            "{out}"
        );
        assert!(
            out.contains("\"cache_delete\" => \"cacheDelete\","),
            "{out}"
        );
        assert_eq!(out.matches("public function cacheDelete()").count(), 1);
        assert!(out.contains("public function cacheServiceDelete()"));
    }

    #[test]
    fn sdk_manifest_json_exposes_template_token_fields() {
        let manifest = sample_manifest();
        let rpc = &manifest[0];
        let value = rpc_to_json(rpc);
        assert_eq!(
            value.get("operation_kind").and_then(|v| v.as_str()),
            Some("read_only")
        );
        assert_eq!(value.get("read_only").and_then(|v| v.as_bool()), Some(true));
        assert_eq!(
            value.get("method_alias_camel").and_then(|v| v.as_str()),
            Some("select")
        );
        assert_eq!(
            value.get("rest_operation_id").and_then(|v| v.as_str()),
            Some("select")
        );
        assert_eq!(
            value.get("http_path").and_then(|v| v.as_str()),
            Some("/v1/data/select")
        );
    }

    #[test]
    fn rpc_block_kind_filter_selects_streaming_only() {
        let tmpl = "// @@UDB_RPC_BEGIN kind=server_streaming\n{{RPC_NAME}}\n// @@UDB_RPC_END\n";
        let out = render_text(tmpl, &sample_manifest(), &[], &[]);
        assert!(out.contains("SelectV2"));
        assert!(!out.contains("Select\n") || out.contains("SelectV2"));
        // Only the streaming RPC should survive.
        assert_eq!(out.matches("SelectV2").count(), 1);
        assert!(!out.lines().any(|l| l.trim() == "Select"));
    }

    #[test]
    fn service_block_expands_per_service_with_count() {
        let tmpl = "// @@UDB_SERVICE_BEGIN\n{{SERVICE_FULL}} has {{SERVICE_RPC_COUNT}}\n// @@UDB_SERVICE_END\n";
        let out = render_text(tmpl, &sample_manifest(), &[], &[]);
        assert!(out.contains("udb.services.v1.DataBroker has 2"));
    }

    #[test]
    fn entity_block_substitutes_canonical_placeholders() {
        let mut language_classes = std::collections::BTreeMap::new();
        language_classes.insert("go".to_string(), "entityv1.Policy".to_string());
        language_classes.insert("ts".to_string(), "Policy".to_string());
        language_classes.insert("python".to_string(), "udb.entity.v1.Policy".to_string());
        let entities = vec![EntityDescriptor {
            message_type: "udb.entity.v1.Policy".to_string(),
            short_name: "Policy".to_string(),
            table: "policies".to_string(),
            primary_keys: vec!["id".to_string(), "tenant_id".to_string()],
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: "tenant_id".to_string(),
            project_field: "project_id".to_string(),
            soft_delete_field: "deleted_at".to_string(),
            version_field: "version".to_string(),
            proto_package: "udb.entity.v1".to_string(),
            language_classes,
            json_field_names: vec!["id".to_string(), "tenant_id".to_string()],
            relations: vec![EntityRelationDescriptor {
                name: "tenant".to_string(),
                kind: "belongs_to".to_string(),
                local_fields: vec!["tenant_id".to_string()],
                target_message_type: "udb.entity.v1.Tenant".to_string(),
                target_table: "udb.tenants".to_string(),
                target_fields: vec!["id".to_string()],
                on_delete: "cascade".to_string(),
                on_update: String::new(),
            }],
            columns: Vec::new(),
        }];
        let tmpl = "// @@UDB_ENTITY_BEGIN\n\
                    {{ENTITY_MESSAGE_TYPE}} {{ENTITY_TABLE}} []string{ {{ENTITY_PRIMARY_KEYS}} } \
                    fields=[{{ENTITY_JSON_FIELDS}}] aliases={{ENTITY_ALIAS_SNAKE}}/{{ENTITY_ALIAS_CAMEL}}/{{ENTITY_ALIAS_PASCAL}} \
                    relations={{ENTITY_RELATIONS_JSON}} java_relations={{ENTITY_JAVA_RELATIONS}} \
                    {{ENTITY_TENANT_FIELD}} {{ENTITY_PROJECT_FIELD}} {{ENTITY_SOFT_DELETE_FIELD}} {{ENTITY_VERSION_FIELD}} \
                    {{ENTITY_GO_TYPE}} {{ENTITY_TS_TYPE}} {{ENTITY_PY_IMPORT}}\n\
                    ts={{ENTITY_TS_RELATION_ACCESSORS}}\n\
                    py={{ENTITY_PY_RELATION_ACCESSORS}}\n\
                    go={{ENTITY_GO_RELATION_ACCESSORS}}\n\
                    cs={{ENTITY_CSHARP_RELATION_ACCESSORS}}\n\
                    java={{ENTITY_JAVA_RELATION_ACCESSORS}}\n\
                    php={{ENTITY_PHP_RELATION_ACCESSORS}}\n\
                    // @@UDB_ENTITY_END\n";
        let out = render_text(tmpl, &[], &entities, &[]);
        assert!(out.contains("udb.entity.v1.Policy policies []string{ \"id\", \"tenant_id\" }"));
        assert!(out.contains("fields=[\"id\", \"tenant_id\"] aliases=policy/policy/Policy"));
        assert!(out.contains(
            "relations=[{\"name\":\"tenant\",\"kind\":\"belongs_to\",\"local_fields\":[\"tenant_id\"],\"target_message_type\":\"udb.entity.v1.Tenant\""
        ));
        assert!(out.contains(
            "java_relations=List.of(new EntityRelationBinding(\"tenant\", \"belongs_to\", List.of(\"tenant_id\"), \"udb.entity.v1.Tenant\""
        ));
        assert!(out.contains("tenant_id project_id deleted_at version"));
        assert!(out.contains("entityv1.Policy Policy udb.entity.v1.Policy"));
        assert!(out.contains("tenantRelation(parent: Record<string, unknown>): Query"));
        assert!(out.contains("def tenant_relation(self, parent: Mapping[str, Any]) -> Query"));
        assert!(out.contains("func (r *Repository) TenantRelation(parent map[string]any)"));
        assert!(out.contains(
            "public IrQuery TenantRelation(IReadOnlyDictionary<string, object?> parent)"
        ));
        assert!(out.contains("public Query tenantRelation(Map<String, Object> parent)"));
        assert!(out.contains("public function tenantRelation(array $parent): IrQuery"));
        assert!(!out.contains("@@UDB_ENTITY"));
    }

    fn sample_entities() -> Vec<EntityDescriptor> {
        let entity = |message: &str, pkg: &str, table: &str| EntityDescriptor {
            message_type: format!("{pkg}.{message}"),
            short_name: message.to_string(),
            table: table.to_string(),
            primary_keys: vec!["id".to_string()],
            unique_keys: Vec::new(),
            unique_key_errors: Vec::new(),
            tenant_field: "tenant_id".to_string(),
            project_field: String::new(),
            soft_delete_field: String::new(),
            version_field: String::new(),
            proto_package: pkg.to_string(),
            language_classes: std::collections::BTreeMap::new(),
            json_field_names: vec!["id".to_string()],
            relations: Vec::new(),
            columns: Vec::new(),
        };
        vec![
            entity("User", "myapp.v1", "users"),
            entity("Invoice", "myapp.v1", "invoices"),
        ]
    }

    // master-plan 10.5: the `udb orm scaffold` entry point reuses `generate`;
    // the only ORM-specific behavior is the optional per-entity scoping. These
    // assert the arg → generator-params mapping at that boundary.
    #[test]
    fn select_entities_none_returns_full_manifest_unchanged() {
        let entities = sample_entities();
        let out = select_entities(entities.clone(), None).expect("None is identity");
        assert_eq!(out, entities);
        // An empty/whitespace `--entity` is treated as "no filter", not "no match".
        let out_blank = select_entities(entities.clone(), Some("  ")).expect("blank is identity");
        assert_eq!(out_blank, entities);
    }

    #[test]
    fn select_entities_matches_short_name_and_fqn() {
        let by_short = select_entities(sample_entities(), Some("User")).expect("short-name match");
        assert_eq!(by_short.len(), 1);
        assert_eq!(by_short[0].message_type, "myapp.v1.User");

        let by_fqn =
            select_entities(sample_entities(), Some("myapp.v1.Invoice")).expect("fqn match");
        assert_eq!(by_fqn.len(), 1);
        assert_eq!(by_fqn[0].message_type, "myapp.v1.Invoice");
    }

    #[test]
    fn select_entities_unknown_entity_errors_and_stops() {
        let err = select_entities(sample_entities(), Some("Nope")).unwrap_err();
        assert!(err.contains("matched no annotated entity"), "got: {err}");
    }

    #[test]
    fn repository_entities_without_primary_key_error_and_stop() {
        let mut entities = sample_entities();
        entities[0].primary_keys.clear();
        let err = validate_repository_entities(&entities).unwrap_err();
        assert!(err.contains("has no descriptor primary key"), "got: {err}");
        assert!(err.contains("myapp.v1.User"), "got: {err}");
    }

    #[test]
    fn nested_rpc_block_inside_service_block_expands_per_service() {
        // The idiomatic shape: one class per service, one method per (filtered) RPC.
        let tmpl = "# @@UDB_SERVICE_BEGIN\n\
                    class {{SERVICE_NAME}}Client:  # {{SERVICE_RPC_COUNT}} rpcs\n\
                    # @@UDB_RPC_BEGIN service={{SERVICE_NAME}} kind=unary\n\
                    \x20\x20\x20\x20def {{RPC_SNAKE}}(self): pass  # {{SERVICE_NAME}}\n\
                    # @@UDB_RPC_END\n\
                    # @@UDB_SERVICE_END\n";
        let out = render_text(tmpl, &sample_manifest(), &[], &[]);
        // DataBroker class with both RPCs counted, but only the unary one emitted.
        assert!(
            out.contains("class DataBrokerClient:  # 2 rpcs"),
            "got:\n{out}"
        );
        assert!(out.contains("def select(self): pass  # DataBroker"));
        assert!(!out.contains("def select_v2"));
        // No markers survive after nested expansion.
        assert!(!out.contains("@@UDB_RPC"));
        assert!(!out.contains("@@UDB_SERVICE"));
    }

    #[test]
    fn skip_rules_hide_config_docs_and_dotfiles() {
        assert!(should_skip("sdkgen.yaml"));
        assert!(should_skip("README.md"));
        assert!(should_skip("TEMPLATES.md"));
        assert!(should_skip("sub/.gitkeep"));
        assert!(!should_skip("udb_client/client.py.tmpl"));
        assert!(!should_skip("src/GeneratedClient.cs"));
    }

    #[test]
    fn surface_filter_selects_public_listener_rpcs() {
        let tmpl = "// @@UDB_RPC_BEGIN surface=public\n{{RPC_NAME}}\n// @@UDB_RPC_END\n";
        let out = render_text(tmpl, &sample_manifest(), &[], &[]);
        // Both sample RPCs allow the public listener.
        assert!(out.contains("Select"));
        assert!(out.contains("SelectV2"));

        let tmpl_cp = "// @@UDB_RPC_BEGIN surface=control_plane\n{{RPC_NAME}}\n// @@UDB_RPC_END\n";
        let out_cp = render_text(tmpl_cp, &sample_manifest(), &[], &[]);
        // Neither sample RPC allows the control-plane listener.
        assert!(!out_cp.lines().any(|l| l.trim() == "Select"));
        assert!(!out_cp.contains("SelectV2"));
    }

    #[test]
    fn apply_selectors_default_is_identity() {
        let manifest = sample_manifest();
        let out = apply_selectors(&manifest, &SdkSelector::default()).expect("default ok");
        assert_eq!(out.len(), manifest.len());
    }

    #[test]
    fn apply_selectors_surface_public_keeps_all_and_control_plane_drops_all() {
        let manifest = sample_manifest();
        let public = apply_selectors(
            &manifest,
            &SdkSelector {
                surface: Some("public".to_string()),
                ..Default::default()
            },
        )
        .expect("public ok");
        assert_eq!(public.len(), manifest.len());

        let cp = apply_selectors(
            &manifest,
            &SdkSelector {
                surface: Some("control_plane".to_string()),
                ..Default::default()
            },
        )
        .expect("cp ok");
        assert!(cp.is_empty());
    }

    #[test]
    fn apply_selectors_unknown_service_errors_with_known_list() {
        let manifest = sample_manifest();
        let err = apply_selectors(
            &manifest,
            &SdkSelector {
                services: vec!["does_not_exist".to_string()],
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("unknown --service"));
    }

    #[test]
    fn sdk_preflight_bootstrap_uses_package_version_source() {
        let version = env!("CARGO_PKG_VERSION");
        assert_eq!(
            preflight_language("typescript").bootstrap,
            format!("npm i @udb_plus/sdk@{version}")
        );
        assert_eq!(
            preflight_language("python").bootstrap,
            format!("python -m pip install udb-client=={version}")
        );
        assert_eq!(
            preflight_language("go").bootstrap,
            format!("go get github.com/fahara02/udb/sdk/go@v{version}")
        );
        assert_eq!(
            preflight_language("csharp").bootstrap,
            format!("dotnet add package Udb.Client --version {version}")
        );
        assert_eq!(
            preflight_language("php").bootstrap,
            format!("composer require fahara02/udb-laravel:^{version}")
        );
    }

    #[test]
    fn apply_selectors_native_only_drops_public_broker_rpcs() {
        // The sample manifest's RPCs have empty native_service_id.
        let manifest = sample_manifest();
        let out = apply_selectors(
            &manifest,
            &SdkSelector {
                native_only: true,
                ..Default::default()
            },
        )
        .expect("native-only ok");
        assert!(out.is_empty());
    }

    #[test]
    fn entities_only_requires_project_proto_and_a_generated_language() {
        let selector = |project_proto: Option<&str>| SdkSelector {
            project_proto: project_proto.map(str::to_string),
            entities_only: true,
            ..Default::default()
        };
        for lang in ["go", "typescript", "ts", "python", "py"] {
            assert!(validate_entities_only(&selector(Some("proto")), lang).is_ok());
        }
        for lang in ["all", "java", "rust"] {
            let err = validate_entities_only(&selector(Some("proto")), lang).unwrap_err();
            assert!(err.contains("--lang go, ts or python"), "{err}");
        }
        let err = validate_entities_only(&selector(None), "go").unwrap_err();
        assert!(err.contains("--project-proto"), "{err}");
        // The flag off leaves every other invocation alone.
        assert!(validate_entities_only(&SdkSelector::default(), "all").is_ok());
    }

    #[test]
    fn entities_only_writes_one_file_for_typescript_and_python() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        for (lang, dir, file) in [
            ("ts", "typescript", "udb_entities_gen.ts"),
            ("py", "python", "udb_entities_gen.py"),
        ] {
            let root = std::env::temp_dir().join(format!(
                "udb-entities-only-{}-{}",
                std::process::id(),
                uuid::Uuid::new_v4()
            ));
            let selector = SdkSelector {
                project_proto: Some(fixture.to_string_lossy().into_owned()),
                entities_only: true,
                ..Default::default()
            };
            let out = root.to_string_lossy().into_owned();
            let status = generate(
                lang,
                "sdk-templates",
                &out,
                &selector,
                None,
                OutputMode::Write,
            );
            assert_eq!(status, 0, "{lang}");
            let written: Vec<String> = std::fs::read_dir(root.join(dir))
                .expect("the language directory")
                .map(|entry| {
                    entry
                        .expect("entry")
                        .file_name()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
            let _ = std::fs::remove_dir_all(&root);
            assert_eq!(written, vec![file.to_string()], "{lang}");
        }
    }

    /// Consumers vendored only `udb_entities_gen.go` and deleted the rest, because
    /// the templated `udbclient/` and `cmd/` beside it do not compile standalone.
    #[test]
    fn entities_only_writes_the_entities_file_and_nothing_else() {
        if ProcessCommand::new("gofmt").arg("-h").output().is_err() {
            eprintln!("gofmt is unavailable; the entities file cannot be canonicalized");
            return;
        }
        let root = std::env::temp_dir().join(format!(
            "udb-entities-only-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        let selector = SdkSelector {
            project_proto: Some(fixture.to_string_lossy().into_owned()),
            entities_only: true,
            ..Default::default()
        };
        let out = root.to_string_lossy().into_owned();
        let status = generate(
            "go",
            "sdk-templates",
            &out,
            &selector,
            None,
            OutputMode::Write,
        );
        let written: Vec<String> = std::fs::read_dir(root.join("go"))
            .map(|entries| {
                entries
                    .flatten()
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        let _ = std::fs::remove_dir_all(&root);
        assert_eq!(status, 0, "generate must succeed");
        assert_eq!(written, vec!["udb_entities_gen.go".to_string()]);
    }

    #[test]
    fn per_package_files_are_stable_and_scoped_to_their_package() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/consumer_protos");
        let entities = entity_manifest_from_proto_dir(&fixture).expect("entities");
        let mut reversed = entities.clone();
        reversed.reverse();
        assert_eq!(
            entity_groups(&entities).expect("groups"),
            entity_groups(&reversed).expect("groups")
        );

        let root = std::env::temp_dir().join(format!("udb-per-package-{}", uuid::Uuid::new_v4()));
        let out = root.to_string_lossy().into_owned();
        let mut selector = SdkSelector {
            project_proto: Some(fixture.to_string_lossy().into_owned()),
            per_package: true,
            ..Default::default()
        };
        let run = |selector: &SdkSelector, mode: OutputMode| {
            generate("ts", "sdk-templates", &out, selector, None, mode)
        };
        assert_eq!(run(&selector, OutputMode::Write), 0);
        assert_eq!(run(&selector, OutputMode::Check), 0);
        let dir = root.join("typescript");
        let written = existing_group_files(&dir, "typescript");
        let groups = entity_groups(&entities).expect("groups");
        assert_eq!(
            written.keys().collect::<Vec<_>>(),
            groups.keys().collect::<Vec<_>>()
        );

        // A file of a package that no longer exists is removed; a hand-written one is not.
        let gone = dir.join(group_file_name("gone.v1", "typescript"));
        std::fs::write(
            &gone,
            format!("// {GENERATED_BY}\n// {GROUP_MARKER}gone.v1\n"),
        )
        .expect("write");
        let mine = dir.join("udb_entities_mine_gen.ts");
        std::fs::write(&mine, "export {};\n").expect("write");
        assert_ne!(run(&selector, OutputMode::Check), 0);
        assert_eq!(run(&selector, OutputMode::Write), 0);
        assert!(!gone.exists());
        assert!(mine.exists());

        selector.only = vec!["no.such.v1".to_string()];
        assert_ne!(run(&selector, OutputMode::Write), 0);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn group_marker_is_read_only_under_udbs_own_header() {
        let ours = format!("# {GENERATED_BY}\n# {GROUP_MARKER}a.v1\n");
        assert_eq!(group_of_generated_file(&ours).as_deref(), Some("a.v1"));
        assert_eq!(group_of_generated_file("# UDB group: a.v1\n"), None);
    }

    #[test]
    fn only_requires_per_package() {
        let selector = SdkSelector {
            only: vec!["a.v1".to_string()],
            ..Default::default()
        };
        let err = validate_entities_only(&selector, "go").unwrap_err();
        assert!(err.contains("--per-package"), "{err}");
    }

    #[test]
    fn fsm_rejects_illegal_transition() {
        let mut fsm = Fsm::new();
        // Start may not jump straight to Render.
        assert!(fsm.go(SdkGenState::Render).is_err());
        assert_eq!(fsm.state, SdkGenState::Failed);
        assert!(SdkGenState::Failed.is_terminal());
    }
}
