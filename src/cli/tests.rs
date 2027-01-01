use super::*;

#[test]
fn plan_sign_and_seal_are_commands_and_plain_plan_is_unchanged() {
    let args = [
        "plan",
        "sign",
        "--plan",
        "p.json",
        "--approver",
        "dba",
        "--reason",
        "ok",
        "--out",
        "s.json",
    ]
    .map(str::to_string);
    assert!(matches!(
        parse_args(&args).0,
        Command::PlanSign { plan, approver, reason, out, .. }
            if plan == "p.json" && approver == "dba" && reason == "ok" && out == "s.json"
    ));
    let args = [
        "plan",
        "seal",
        "--plan",
        "p.json",
        "--signature",
        "a.json",
        "--signature",
        "b.json",
        "--out",
        "o.json",
    ]
    .map(str::to_string);
    assert!(matches!(
        parse_args(&args).0,
        Command::PlanSeal { signatures, .. } if signatures == ["a.json", "b.json"]
    ));
    let args = ["plan", "--prior", "m.json"].map(str::to_string);
    assert!(matches!(parse_args(&args).0, Command::Plan));
}

#[test]
fn verify_live_reaches_the_verify_command() {
    let args = ["verify", "--live", "--dsn", "postgres://x"].map(str::to_string);
    let (command, proto_root, _, _) = parse_args(&args);
    assert!(matches!(command, Command::Verify { live: true, .. }));
    assert_ne!(proto_root, "--live");
}

/// A boolean flag missing from the positional filter is read as the proto folder, and
/// the command dies with `cannot read --flag`.
#[test]
fn no_boolean_flag_is_read_as_the_proto_root() {
    let flags: std::collections::BTreeSet<&str> = include_str!("args.rs")
        .split("has_flag(\"")
        .skip(1)
        .filter_map(|tail| tail.split('"').next())
        .collect();
    assert!(flags.contains("--live"));
    for flag in flags {
        let args = ["verify", flag].map(str::to_string);
        let (_, proto_root, _, _) = parse_args(&args);
        assert_ne!(proto_root, flag);
    }
}

/// A value flag missing from `VALUE_FLAGS` hands its value to the proto root, so a
/// password or reason can reach an error message as a folder name.
#[test]
fn no_flag_value_is_read_as_the_proto_root() {
    let flags: std::collections::BTreeSet<&str> = include_str!("args.rs")
        .split("flag_value(\"")
        .skip(1)
        .filter_map(|tail| tail.split('"').next())
        .collect();
    assert!(flags.contains("--password"));
    // `--proto` is the one flag whose value IS the proto root.
    for flag in flags.into_iter().filter(|flag| *flag != "--proto") {
        let args = ["verify", flag, "the-value"].map(str::to_string);
        let (_, proto_root, _, _) = parse_args(&args);
        assert_ne!(proto_root, "the-value", "{flag}");
    }
}

#[test]
fn parse_args_reads_auth_user_erase() {
    let args = [
        "auth",
        "user",
        "erase",
        "--user",
        "u-1",
        "--confirm",
        "u-1",
        "--reason",
        "asked",
    ]
    .map(str::to_string);
    let (command, _, _, _) = parse_args(&args);
    let Command::Auth(AuthCommand::UserErase {
        user_id,
        confirm,
        reason,
        delete_files,
    }) = command
    else {
        panic!("expected udb auth user erase")
    };
    assert_eq!(
        (user_id.as_str(), confirm.as_str(), reason.as_str()),
        ("u-1", "u-1", "asked")
    );
    assert!(!delete_files);
}

#[test]
fn parse_args_reads_auth_user_status_commands() {
    for action in ["disable", "enable", "deactivate"] {
        let args = [
            "auth",
            "user",
            action,
            "--user",
            "u-1",
            "--reason",
            "left the clinic",
        ]
        .map(str::to_string);
        let (command, proto_root, _, _) = parse_args(&args);
        let Command::Auth(AuthCommand::UserStatus {
            user_id,
            action: parsed,
            reason,
        }) = command
        else {
            panic!("expected udb auth user {action}")
        };
        assert_eq!(
            (user_id.as_str(), parsed.as_str(), reason.as_str()),
            ("u-1", action, "left the clinic")
        );
        assert_ne!(proto_root, "u-1");
    }
}

/// `--proto <dir>` names the proto root for every command that reads one, not
/// only `udb up`, and wins over a positional root.
#[test]
fn proto_flag_is_the_proto_root_for_plan_drift_and_manifest_export() {
    for command in ["plan", "drift", "manifest-export"] {
        let args = [command, "--proto", "app-proto"].map(str::to_string);
        let (parsed, proto_root, _, _) = parse_args(&args);
        assert_eq!(proto_root, "app-proto", "{command}");
        assert!(!matches!(parsed, Command::InvalidUsage { .. }), "{command}");
        let both = [command, "other-proto", "--proto", "app-proto"].map(str::to_string);
        assert_eq!(parse_args(&both).1, "app-proto", "{command}");
        let positional = [command, "other-proto"].map(str::to_string);
        assert_eq!(parse_args(&positional).1, "other-proto", "{command}");
    }
}

#[test]
fn parse_args_recognizes_dev_embedded() {
    let args = vec![
        "dev".to_string(),
        "up".to_string(),
        "--embedded".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Dev {
            action: DevAction::Up,
            embedded: true,
            ..
        }
    ));
}

#[test]
fn reviewed_catalog_cli_requires_exact_native_base_and_explicit_review_workflow() {
    let args = [
        "catalog",
        "transition",
        "plan",
        "--project",
        "owned",
        "--manifest",
        "candidate.json",
        "--expected-active-catalog-id",
        "active-id",
        "--expected-active-manifest-integrity-sha256",
        "outer-hash",
        "--out",
        "new-plan.json",
        "--idempotency-key",
        "plan-once",
    ]
    .map(str::to_string);
    let (command, proto_root, _, _) = parse_args(&args);
    let Command::CatalogTransition(command) = command else {
        panic!("authenticated transition was not parsed")
    };
    assert_eq!(command.action, catalog_transition::TransitionAction::Plan);
    assert_eq!(
        command.expected_active_catalog_id.as_deref(),
        Some("active-id")
    );
    assert_eq!(
        command.expected_active_manifest_integrity_sha256.as_deref(),
        Some("outer-hash")
    );
    assert_eq!(command.manifest.as_deref(), Some("candidate.json"));
    assert_eq!(
        proto_root, "proto",
        "review inputs must not become a proto directory"
    );
    for omitted in [
        "--expected-active-catalog-id",
        "--expected-active-manifest-integrity-sha256",
        "--idempotency-key",
    ] {
        let mut missing = args.to_vec();
        let index = missing
            .iter()
            .position(|argument| argument == omitted)
            .unwrap();
        missing.drain(index..index + 2);
        let (command, _, _, _) = parse_args(&missing);
        assert!(matches!(command, Command::InvalidUsage { message } if message.contains(omitted)));
    }
}

#[test]
fn reviewed_catalog_cli_discovers_active_authority_before_planning() {
    let args = ["catalog", "transition", "status", "--project", "owned"].map(str::to_string);
    let Command::CatalogTransition(discovery) = parse_args(&args).0 else {
        panic!("ACTIVE discovery must parse");
    };
    assert_eq!(
        discovery.action,
        catalog_transition::TransitionAction::Status
    );
    assert!(discovery.run_id.is_none());
    let args = [
        "catalog",
        "transition",
        "status",
        "--project",
        "owned",
        "--run-id",
        "native-run",
    ]
    .map(str::to_string);
    let Command::CatalogTransition(status) = parse_args(&args).0 else {
        panic!("durable run status must parse");
    };
    assert_eq!(status.run_id.as_deref(), Some("native-run"));
}

#[test]
fn reviewed_catalog_cli_refuses_unchecked_receipts_and_ambiguous_arguments() {
    for values in [
        vec![
            "catalog",
            "transition",
            "approve",
            "--project",
            "owned",
            "--receipt",
            "filesystem.json",
        ],
        vec![
            "catalog",
            "transition",
            "status",
            "--project",
            "owned",
            "--run-id",
            "run",
            "--project",
            "foreign",
        ],
        vec![
            "catalog",
            "transition",
            "status",
            "--project",
            "owned",
            "--run-id",
            "run",
            "--timeout-secs",
            "0",
        ],
        vec!["catalog", "transition", "unknown"],
    ] {
        let args = values.into_iter().map(str::to_string).collect::<Vec<_>>();
        assert!(matches!(parse_args(&args).0, Command::InvalidUsage { .. }));
    }
    // No reviewed reference is introduced into the existing direct-PG path.
    let args = ["catalog", "stage", "--project", "owned"].map(str::to_string);
    assert!(
        matches!(parse_args(&args).0, Command::CatalogStage { project, .. } if project == "owned")
    );
}

#[test]
fn parse_args_reads_catalog_stage_idempotency_key() {
    let args = ["catalog", "stage", "--project", "owned"].map(str::to_string);
    assert!(matches!(
        parse_args(&args).0,
        Command::CatalogStage {
            idempotency_key: None,
            ..
        }
    ));
    let args = [
        "catalog",
        "stage",
        "--project",
        "owned",
        "--idempotency-key",
        "release-42",
    ]
    .map(str::to_string);
    assert!(matches!(
        parse_args(&args).0,
        Command::CatalogStage { project, idempotency_key: Some(key), .. }
            if project == "owned" && key == "release-42"
    ));
}

#[test]
fn parse_args_reads_every_udb_up_flag() {
    let args: Vec<String> = [
        "up",
        "-f",
        "deploy/udb.yaml",
        "--project",
        "notes",
        "--tenant",
        "7d0f5bb4-0000-4000-8000-000000000001",
        "--dsn",
        "postgres://localhost/udb",
        "--proto",
        "app-proto",
        "--approve",
        "run-1",
        "--dry-run",
        "--yes",
        "--allow-transfer",
        "--json",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let Command::Ops(OpsCommand::Up(options)) = parse_args(&args).0 else {
        panic!("expected udb up")
    };
    assert_eq!(
        options,
        up::UpOptions {
            file: "deploy/udb.yaml".into(),
            project: "notes".into(),
            tenant: "7d0f5bb4-0000-4000-8000-000000000001".into(),
            dsn: "postgres://localhost/udb".into(),
            proto: "app-proto".into(),
            approve: "run-1".into(),
            dry_run: true,
            yes: true,
            allow_transfer: true,
            policy_removals: Vec::new(),
            allow_binding_removal: false,
            overwrite_seed: false,
            accept_restore_only: false,
            json: true,
        }
    );

    // Bare `udb up`: nothing given, udb.yaml is used when it exists.
    let Command::Ops(OpsCommand::Up(options)) = parse_args(&["up".to_string()]).0 else {
        panic!("expected udb up")
    };
    assert_eq!(options, up::UpOptions::default());
}

#[test]
fn parse_args_keeps_code_check_identity_values_out_of_the_proto_root() {
    let args: Vec<String> = [
        "check",
        "--code",
        "./...",
        "--identities",
        "identities.yaml",
        "--identity",
        "billing",
        "--purpose",
        "invoicing",
        "--policies",
        "policies.yaml",
        "app-proto",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let (command, root, _, _) = parse_args(&args);
    let Command::Check {
        identities,
        identity,
        purpose,
        code,
        ..
    } = command
    else {
        panic!("expected check")
    };
    assert_eq!(identities, "identities.yaml");
    assert_eq!(identity, "billing");
    assert_eq!(purpose, "invoicing");
    assert_eq!(code, "./...");
    assert_eq!(root, "app-proto");
}

#[test]
fn parse_args_recognizes_doctor_without_proto_root() {
    let args = vec!["doctor".to_string()];
    let (command, proto_root, namespace, serve_addr) = parse_args(&args);

    assert!(matches!(command, Command::Doctor { .. }));
    assert_eq!(proto_root, "proto");
    assert_eq!(namespace, "");
    assert_eq!(serve_addr, "0.0.0.0:50051");
}

#[test]
fn crypto_provider_is_installed_for_tls_serving() {
    // Regression: rustls 0.23 panics ("Could not automatically
    // determine the process-level CryptoProvider") when building any ServerConfig
    // while both aws-lc-rs and ring are linked and no provider is installed —
    // making mandatory-TLS production mode unbootable. install_default_crypto_provider()
    // must select one up front.
    install_default_crypto_provider();
    assert!(
        rustls::crypto::CryptoProvider::get_default().is_some(),
        "a default CryptoProvider must be installed before any TLS config is built"
    );
    // Building a ServerConfig must not panic now that a provider is selected.
    let _ = rustls::ServerConfig::builder().with_no_client_auth();
}

#[test]
fn parse_args_recognizes_health_check() {
    let args = vec!["health-check".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::HealthCheck));
}

#[test]
fn parse_args_recognizes_doctor_human() {
    let args = vec!["doctor".to_string(), "--human".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Doctor {
            output_mode: DoctorOutputMode::Human,
            ..
        }
    ));
}

#[test]
fn parse_args_recognizes_doctor_probe() {
    let args = vec!["doctor".to_string(), "--probe".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Doctor {
            with_probes: true,
            ..
        }
    ));
}

#[test]
fn parse_args_recognizes_doctor_enterprise() {
    let args = vec!["doctor".to_string(), "--enterprise".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Doctor {
            enterprise: true,
            ..
        }
    ));
}

#[test]
fn doctor_checks_the_database_it_is_given() {
    let args = ["doctor", "--dsn", "postgres://elsewhere/db"].map(str::to_string);
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Doctor { dsn, .. } if dsn == "postgres://elsewhere/db"
    ));
}

#[test]
fn parse_args_recognizes_doctor_fix() {
    let args = vec!["doctor".to_string(), "--fix".to_string()];
    let (command, proto_root, _, _) = parse_args(&args);
    assert!(matches!(command, Command::Doctor { fix: true, .. }));
    // `--fix` must be consumed as a flag, never leak into the positional proto root.
    assert_ne!(proto_root, "--fix");
}

#[test]
fn parse_args_recognizes_init_project() {
    let args = vec!["init-project".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::InitProject));
}

#[test]
fn parse_args_recognizes_init_plan_flags() {
    let args = vec![
        "init".to_string(),
        "--json-plan".to_string(),
        "--profile".to_string(),
        "dev".to_string(),
        "--framework".to_string(),
        "laravel".to_string(),
        "--backend".to_string(),
        "postgres,redis".to_string(),
        "--native-service".to_string(),
        "authn".to_string(),
        "--feature".to_string(),
        "vector".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Init(InitArgs {
            json_plan: true,
            ref profile,
            ref framework,
            ref backends,
            ref native_services,
            ref features,
            ..
        }) if profile.as_deref() == Some("dev")
            && framework.as_deref() == Some("laravel")
            && backends == &["postgres".to_string(), "redis".to_string()]
            && native_services == &["authn".to_string()]
            && features == &["vector".to_string()]
    ));
}

#[test]
fn parse_args_recognizes_init_revert_and_force() {
    let args = vec![
        "init".to_string(),
        "--revert".to_string(),
        "--force".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Init(InitArgs {
            revert: true,
            force: true,
            ..
        })
    ));
}

#[test]
fn parse_args_recognizes_sdk_init_language() {
    let args = vec![
        "sdk".to_string(),
        "init".to_string(),
        "--lang".to_string(),
        "php".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Sdk {
            action: SdkAction::Init,
            ref lang,
            ..
        } if lang == "php"
    ));
}

#[test]
fn parse_args_orm_scaffold_defaults_lang_all_no_entity() {
    // master-plan 10.5: `udb orm scaffold` — lang defaults to `all`, entity optional.
    let args = vec!["orm".to_string(), "scaffold".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Orm {
            action: OrmAction::Scaffold,
            ref lang,
            entity: None,
            ..
        } if lang == "all"
    ));
}

#[test]
fn parse_args_orm_scaffold_lang_required_value_and_optional_entity() {
    let args = vec![
        "orm".to_string(),
        "scaffold".to_string(),
        "--lang".to_string(),
        "typescript".to_string(),
        "--entity".to_string(),
        "myapp.v1.User".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Orm {
            action: OrmAction::Scaffold,
            ref lang,
            entity: Some(ref entity),
            ..
        } if lang == "typescript" && entity == "myapp.v1.User"
    ));
}

#[test]
fn parse_args_orm_unknown_action_is_invalid_usage() {
    let args = vec!["orm".to_string(), "frobnicate".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::InvalidUsage { .. }));
}

#[test]
fn parse_args_recognizes_dbops_sync_alias() {
    let args = vec![
        "dbops".to_string(),
        "sync".to_string(),
        "--force-bootstrap".to_string(),
        "--backend".to_string(),
        "all".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::SyncMigrations {
            force_bootstrap: true,
            backend: Some(ref backend),
        } if backend == "all"
    ));
}

#[test]
fn parse_args_recognizes_dev_defaults() {
    let args = vec!["dev".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Dev {
            action: DevAction::Up,
            service: None,
            confirmed: false,
            embedded: false,
        }
    ));
}

#[test]
fn parse_args_recognizes_dev_logs_service() {
    let args = vec![
        "dev".to_string(),
        "logs".to_string(),
        "postgres".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Dev {
            action: DevAction::Logs,
            service: Some(service),
            ..
        } if service == "postgres"
    ));
}

#[test]
fn parse_args_recognizes_dev_reset_confirmation() {
    let args = vec!["dev".to_string(), "reset".to_string(), "--yes".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Dev {
            action: DevAction::Reset,
            confirmed: true,
            ..
        }
    ));
}

#[test]
fn parse_args_unknown_top_level_command_is_invalid_usage() {
    let args = vec!["sevre".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::InvalidUsage { ref message }
            if message.contains("unknown command 'sevre'")
                && message.contains("catalog")
                && message.contains("serve")
    ));
}

#[test]
fn parse_args_unknown_dev_action_is_invalid_usage() {
    let args = vec!["dev".to_string(), "rest".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::InvalidUsage { ref message }
            if message.contains("unknown dev action 'rest'")
                && message.contains("up/start")
                && message.contains("smoke/test")
    ));
}

#[test]
fn parse_args_unknown_sdk_and_native_actions_are_invalid_usage() {
    let (command, _, _, _) = parse_args(&["sdk".to_string(), "wat".to_string()]);
    assert!(matches!(
        command,
        Command::InvalidUsage { ref message }
            if message.contains("unknown sdk action 'wat'")
                && message.contains("generate")
                && message.contains("manifest")
    ));

    let (command, _, _, _) = parse_args(&["native".to_string(), "potato".to_string()]);
    assert!(matches!(
        command,
        Command::InvalidUsage { ref message }
            if message.contains("unknown native action 'potato'")
                && message.contains("manifest")
                && message.contains("generate/gen")
    ));
}

#[test]
fn parse_args_unknown_command_suggests_nearest_match() {
    // A near-miss top-level command appends a "did you mean …?" hint while still
    // listing the known commands (so discoverability is preserved).
    let (command, _, _, _) = parse_args(&["sevre".to_string()]);
    assert!(matches!(
        command,
        Command::InvalidUsage { ref message }
            if message.contains("unknown command 'sevre'")
                && message.contains("did you mean 'serve'?")
                && message.contains("known:")
    ));

    // A near-miss dev action suggests the closest action keyword.
    let (command, _, _, _) = parse_args(&["dev".to_string(), "rest".to_string()]);
    assert!(matches!(
        command,
        Command::InvalidUsage { ref message }
            if message.contains("unknown dev action 'rest'")
                && message.contains("did you mean 'reset'?")
    ));
}

#[test]
fn parse_args_unknown_command_with_no_close_match_omits_suggestion() {
    // A token with no near match must NOT fabricate a misleading suggestion.
    let (command, _, _, _) = parse_args(&["zzzzzzzz".to_string()]);
    assert!(matches!(
        command,
        Command::InvalidUsage { ref message }
            if message.contains("unknown command 'zzzzzzzz'")
                && !message.contains("did you mean")
    ));
}

#[test]
fn project_file_lookup_walks_current_dir_parents() {
    let root = std::env::temp_dir().join(format!("udb-cli-project-file-{}", uuid::Uuid::new_v4()));
    let nested = root.join("apps").join("demo");
    std::fs::create_dir_all(&nested).expect("create nested temp dir");
    let compose = root.join("docker-compose.playground.yml");
    std::fs::write(&compose, "services: {}\n").expect("write compose marker");

    let found = find_existing_relative_path_from(
        nested,
        &[std::path::PathBuf::from("docker-compose.playground.yml")],
    )
    .expect("project file should be found in parent");

    assert_eq!(found, compose);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn parse_args_recognizes_admin_verify_audit_limit() {
    let args = vec![
        "admin".to_string(),
        "verify-audit".to_string(),
        "--limit".to_string(),
        "250".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::AdminVerifyAudit { limit: 250 }));
}

#[test]
fn parse_args_recognizes_manifest_export() {
    let args = vec!["manifest-export".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::ManifestExport));
}

#[test]
fn parse_args_native_generate_lang_is_optional() {
    let (command, _, _, _) = parse_args(&["native".to_string(), "generate".to_string()]);
    assert!(matches!(
        command,
        Command::Native {
            action: NativeAction::Generate,
            lang: None,
            ..
        }
    ));

    let (command, _, _, _) = parse_args(&[
        "native".to_string(),
        "generate".to_string(),
        "--lang".to_string(),
        "typescript".to_string(),
    ]);
    assert!(matches!(
        command,
        Command::Native {
            action: NativeAction::Generate,
            lang: Some(ref lang),
            ..
        } if lang == "typescript"
    ));
}

#[test]
fn parse_args_recognizes_native_commands() {
    let (command, _, _, _) = parse_args(&["native".to_string()]);
    assert!(matches!(
        command,
        Command::Native {
            action: NativeAction::Manifest,
            ..
        }
    ));

    let (command, _, _, _) = parse_args(&["native".to_string(), "list".to_string()]);
    assert!(matches!(
        command,
        Command::Native {
            action: NativeAction::List,
            ..
        }
    ));

    let (command, _, _, _) = parse_args(&["native".to_string(), "lint".to_string()]);
    assert!(matches!(
        command,
        Command::Native {
            action: NativeAction::Lint,
            ..
        }
    ));
}

#[test]
fn parse_args_recognizes_native_lifecycle_and_app_init() {
    let (command, _, _, _) = parse_args(&[
        "native".to_string(),
        "add".to_string(),
        "auth".to_string(),
        "storage".to_string(),
        "--out".to_string(),
        "build".to_string(),
    ]);
    assert!(matches!(
        command,
        Command::Native {
            action: NativeAction::Add,
            ref services,
            ref out_dir,
            ..
        } if services == &["auth".to_string(), "storage".to_string()] && out_dir == "build"
    ));

    let (command, _, _, _) = parse_args(&[
        "app".to_string(),
        "init".to_string(),
        "--lang".to_string(),
        "python".to_string(),
        "--services".to_string(),
        "authn,authz".to_string(),
        "--out".to_string(),
        "app".to_string(),
    ]);
    assert!(matches!(
        command,
        Command::AppInit {
            ref lang,
            ref services,
            ref out_dir,
            ..
        } if lang == "python"
            && services == &["authn".to_string(), "authz".to_string()]
            && out_dir == "app"
    ));
}

#[test]
fn parse_args_recognizes_proto_export_fmt() {
    let args = vec![
        "proto".to_string(),
        "export".to_string(),
        "--out".to_string(),
        "vendor/proto".to_string(),
        "--fmt".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::ProtoExport {
            out_dir,
            manage_buf_yaml: true,
            format_proto: true,
            // No `--yes` here: rewriting an existing, commented buf.yaml must
            // require explicit consent, so the default has to be false.
            confirmed: false,
        } if out_dir == "vendor/proto"
    ));
}

/// `--yes` is the consent to REWRITE an existing buf.yaml, dropping the comments
/// a YAML round-trip cannot preserve. Pin the wiring: without the flag the export
/// must refuse rather than quietly flatten a file the project owns.
#[test]
fn parse_args_proto_export_yes_grants_buf_yaml_consent() {
    let args = vec![
        "proto".to_string(),
        "export".to_string(),
        "--out".to_string(),
        "vendor/proto".to_string(),
        "--yes".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::ProtoExport {
            confirmed: true,
            manage_buf_yaml: true,
            ..
        }
    ));
}

#[test]
fn parse_args_recognizes_proto_fmt_check() {
    let args = vec![
        "proto".to_string(),
        "fmt".to_string(),
        "vendor/proto".to_string(),
        "--check".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::ProtoFmt {
            root,
            check: true,
        } if root == "vendor/proto"
    ));
}

#[test]
fn parse_args_recognizes_policy_lint() {
    let args = vec!["policy-lint".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::PolicyLint));
}

#[test]
fn parse_args_recognizes_auth_commands() {
    let args = vec![
        "auth".to_string(),
        "api-key".to_string(),
        "create".to_string(),
        "--owner".to_string(),
        "svc.search".to_string(),
        "--scope".to_string(),
        "catalog:read".to_string(),
        "--scope".to_string(),
        "catalog:write".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::ApiKeyCreate {
            owner_id,
            scopes,
            ..
        }) if owner_id == "svc.search" && scopes.len() == 2
    ));
}

#[test]
fn serve_setting_flags_become_environment_and_never_the_proto_root() {
    let args: Vec<String> = [
        "serve",
        "--cleanup-retention",
        "access_decision_audits=90d,usage_events=keep",
        "--delegated-allow-audit-window=15m",
        "proto",
    ]
    .iter()
    .map(|s| (*s).to_string())
    .collect();
    let (command, proto_root, _, _) = parse_args(&args);
    assert!(matches!(command, Command::Serve));
    assert_eq!(proto_root, "proto");
    assert_eq!(
        setting_flag_values(&args),
        vec![
            (
                "UDB_CLEANUP_RETENTION",
                "access_decision_audits=90d,usage_events=keep".to_string()
            ),
            ("UDB_AUTHZ_DELEGATED_ALLOW_AUDIT_WINDOW", "15m".to_string()),
        ]
    );
    // Every setting flag takes a value, so none is mistaken for a positional.
    for (flag, _) in SETTING_FLAGS {
        assert!(VALUE_FLAGS.contains(flag), "{flag} must be a value flag");
    }
}

#[test]
fn parse_args_recognizes_cleanup() {
    let show: Vec<String> = vec!["cleanup".into(), "show".into()];
    assert!(matches!(
        parse_args(&show).0,
        Command::Cleanup(CleanupCommand::Show)
    ));
    let run: Vec<String> = vec![
        "cleanup".into(),
        "run".into(),
        "--dsn".into(),
        "postgres://x".into(),
    ];
    assert!(matches!(
        parse_args(&run).0,
        Command::Cleanup(CleanupCommand::Run { dsn: Some(dsn), reclaim: None }) if dsn == "postgres://x"
    ));
    let full: Vec<String> = vec![
        "cleanup".into(),
        "run".into(),
        "--reclaim".into(),
        "full".into(),
    ];
    assert!(matches!(
        parse_args(&full).0,
        Command::Cleanup(CleanupCommand::Run { dsn: None, reclaim: Some(mode) }) if mode == "full"
    ));
    let partition: Vec<String> = vec![
        "cleanup".into(),
        "partition-audit-log".into(),
        "--dsn".into(),
        "postgres://x".into(),
    ];
    assert!(matches!(
        parse_args(&partition).0,
        Command::Cleanup(CleanupCommand::PartitionAuditLog { dsn: Some(dsn) }) if dsn == "postgres://x"
    ));
    let bad: Vec<String> = vec!["cleanup".into(), "prune".into()];
    assert!(matches!(parse_args(&bad).0, Command::InvalidUsage { .. }));
}

#[test]
fn parse_args_recognizes_api_key_update() {
    let args: Vec<String> = [
        "auth",
        "api-key",
        "update",
        "--key-id",
        "6f1d3c1e-0000-4000-8000-000000000001",
        "--scope",
        "udb:read",
        "--scope",
        "udb:authn:get-user",
    ]
    .iter()
    .map(|s| (*s).to_string())
    .collect();
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::ApiKeyUpdate { key_id, scopes })
            if key_id == "6f1d3c1e-0000-4000-8000-000000000001"
                && scopes == ["udb:read", "udb:authn:get-user"]
    ));
}

#[test]
fn parse_args_recognizes_offline_platform_admin_bootstrap() {
    let args = vec![
        "auth".to_string(),
        "bootstrap".to_string(),
        "user".to_string(),
        "--username".to_string(),
        "platform-ci".to_string(),
        "--platform-admin".to_string(),
    ];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::Bootstrap {
            username,
            platform_admin: true,
            ..
        }) if username == "platform-ci"
    ));
}

#[test]
fn parse_args_recognizes_signing_key_commands() {
    let parse = |line: &str| parse_args(&argv(line)).0;
    assert!(matches!(
        parse("auth signing-key list"),
        Command::Auth(AuthCommand::SigningKeyList)
    ));
    assert!(matches!(
        parse("auth signing-key rotate --reason yearly"),
        Command::Auth(AuthCommand::SigningKeyRotate { grace_seconds: Some(0), reason })
            if reason == "yearly"
    ));
    // A typo must not silently become the default grace period.
    for bad in ["1h", "0", "-5"] {
        assert!(matches!(
            parse(&format!(
                "auth signing-key rotate --reason yearly --grace-seconds {bad}"
            )),
            Command::Auth(AuthCommand::SigningKeyRotate {
                grace_seconds: None,
                ..
            })
        ));
    }
    assert!(matches!(
        parse("auth signing-key retire --key-id k1 --reason done"),
        Command::Auth(AuthCommand::SigningKeyRetire { key_id, .. }) if key_id == "k1"
    ));
}

fn argv(line: &str) -> Vec<String> {
    line.split_whitespace().map(ToString::to_string).collect()
}

#[test]
fn parse_args_recognizes_service_account_create_and_activate() {
    let (command, _, _, _) = parse_args(&argv(
        "auth service-account create --tenant t1 --username svc.billing --email svc@acme.test \
         --password-env SVC_PASSWORD --project p1 --reason provisioning",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::ServiceAccountCreate {
            tenant_id,
            username,
            email,
            password_env,
            password_file,
            project_id,
            reason,
        }) if tenant_id == "t1"
            && username == "svc.billing"
            && email == "svc@acme.test"
            && password_env == "SVC_PASSWORD"
            && password_file.is_empty()
            && project_id == "p1"
            && reason == "provisioning"
    ));

    let (command, _, _, _) = parse_args(&argv(
        "auth service-account activate --tenant t1 --user 5f0c --reason rollout",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::ServiceAccountActivate { tenant_id, user_id, reason })
            if tenant_id == "t1" && user_id == "5f0c" && reason == "rollout"
    ));
}

/// `udb auth login` takes the password from a file only and every other input
/// from flags; `--out`, `--tenant`, `--project` and `--addr` are optional.
#[test]
fn parse_args_recognizes_auth_login() {
    let (command, _, _, _) = parse_args(&argv(
        "auth login --username svc.billing --password-file /run/secrets/pw --tenant acme --project p1 --out /run/udb/token --addr 127.0.0.1:50061",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::Login { username, password_file, tenant, project, out, addr })
            if username == "svc.billing"
                && password_file == "/run/secrets/pw"
                && tenant == "acme"
                && project == "p1"
                && out == "/run/udb/token"
                && addr == "127.0.0.1:50061"
    ));

    let (command, _, _, _) = parse_args(&argv("auth login --username u --password-file pw"));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::Login { username, password_file, tenant, project, out, addr })
            if username == "u" && password_file == "pw" && tenant.is_empty()
                && project.is_empty() && out.is_empty() && addr.is_empty()
    ));
}

#[test]
fn parse_args_recognizes_auth_membership_commands() {
    let (command, _, _, _) = parse_args(&argv(
        "auth membership create --all-children --user svc-1 --home-tenant home-t --project p1 --scope udb:read --scope community:items:write --reason onboarding --expires-in-days 90 --replace",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::MembershipCreate {
            target_tenant_id, all_children, user_id, home_tenant_id, project_id,
            scopes, reason, expires_in_days, replace,
        }) if target_tenant_id.is_empty() && all_children && user_id == "svc-1"
            && home_tenant_id == "home-t" && project_id == "p1"
            && scopes == ["udb:read", "community:items:write"]
            && reason == "onboarding" && expires_in_days == 90 && replace
    ));

    let (command, _, _, _) = parse_args(&argv(
        "auth membership create --target-tenant child-t --user svc-1 --home-tenant home-t --scope udb:read --reason r",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::MembershipCreate {
            target_tenant_id, all_children, expires_in_days, replace, ..
        }) if target_tenant_id == "child-t" && !all_children && expires_in_days == 365 && !replace
    ));

    let (command, _, _, _) = parse_args(&argv("auth membership list --target-tenant child-t"));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::MembershipList { target_tenant_id }) if target_tenant_id == "child-t"
    ));

    let (command, _, _, _) = parse_args(&argv(
        "auth membership revoke --target-tenant child-t --membership m-1 --reason gone",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::MembershipRevoke { target_tenant_id, membership_id, reason })
            if target_tenant_id == "child-t" && membership_id == "m-1" && reason == "gone"
    ));
}

/// The role-binding command operators run after applying role-gated policy; it
/// used to name flags no parser accepted.
#[test]
fn parse_args_role_bind_with_principal_is_a_role_binding() {
    let (command, _, _, _) = parse_args(&argv(
        "auth role bind --principal 5f0c-sa --role svc_billing --tenant 0000-t --project p1",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleBindingPut {
            principal,
            role,
            tenant,
            project,
            expires_at_unix: 0,
        }) if principal == "5f0c-sa" && role == "svc_billing" && tenant == "0000-t" && project == "p1"
    ));
}

#[test]
fn parse_args_role_bind_with_user_keeps_the_assign_role_form() {
    let (command, _, _, _) = parse_args(&argv("auth role bind --user u1 --role 7a1e-role-uuid"));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleBind { user_id, role_id, .. })
            if user_id == "u1" && role_id == "7a1e-role-uuid"
    ));
}

#[test]
fn parse_args_recognizes_role_unbind_create_list_and_assignments() {
    let (command, _, _, _) = parse_args(&argv(
        "auth role unbind --principal sa --role app_rw --tenant t",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleUnbind { principal, role, tenant, .. })
            if principal == "sa" && role == "app_rw" && tenant == "t"
    ));
    let (command, _, _, _) = parse_args(&argv(
        "auth role create --code svc_billing --tenant t --name Billing",
    ));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleCreate { code, name, tenant, .. })
            if code == "svc_billing" && name == "Billing" && tenant == "t"
    ));
    let (command, _, _, _) = parse_args(&argv("auth role list --all"));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleList {
            include_inactive: true,
            ..
        })
    ));
    let (command, _, _, _) = parse_args(&argv("auth role assignments --user u1"));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleAssignments { user_id, .. }) if user_id == "u1"
    ));
    let (command, _, _, _) = parse_args(&argv("auth role revoke --user u1 --role r1"));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleRevoke { user_id, role_id, assignment_id, .. })
            if user_id == "u1" && role_id == "r1" && assignment_id.is_empty()
    ));
    let (command, _, _, _) = parse_args(&argv("auth role revoke --assignment a1 --reason left"));
    assert!(matches!(
        command,
        Command::Auth(AuthCommand::RoleRevoke { assignment_id, reason, .. })
            if assignment_id == "a1" && reason == "left"
    ));
}

#[test]
fn parse_args_recognizes_auth_policy_lint() {
    let args = vec!["auth".to_string(), "policy".to_string(), "lint".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::Auth(AuthCommand::PolicyLint)));
}

#[test]
fn parse_args_recognizes_field_mask_preview() {
    let args = vec!["field-mask-preview".to_string()];
    let (command, _, _, _) = parse_args(&args);
    assert!(matches!(command, Command::FieldMaskPreview));
}

#[test]
fn lint_policy_entity_coverage_flags_an_entity_no_rule_reaches() {
    use udb::{AuthzEffect, AuthzPolicy, lint_policy_entity_coverage};
    let covering = AuthzPolicy {
        effect: AuthzEffect::Allow,
        enabled: true,
        resource: "acme.crm.entity.v1.Contact".to_string(),
        ..AuthzPolicy::default()
    };
    let entities = vec![
        (
            "acme.crm.entity.v1.Contact".to_string(),
            "crm.contacts".to_string(),
        ),
        (
            "acme.crm.entity.v1.TripRoutePlan".to_string(),
            "location.trip_route_plans".to_string(),
        ),
    ];
    let findings = lint_policy_entity_coverage(std::slice::from_ref(&covering), &entities);
    assert_eq!(findings.len(), 1, "only the uncovered entity is reported");
    assert_eq!(findings[0].category, "entity_without_policy");
    assert!(findings[0].message.contains("TripRoutePlan"));

    // A wildcard resource covers everything — no findings.
    let wildcard = AuthzPolicy {
        effect: AuthzEffect::Allow,
        enabled: true,
        resource: "*".to_string(),
        ..AuthzPolicy::default()
    };
    assert!(lint_policy_entity_coverage(&[wildcard], &entities).is_empty());

    // A disabled policy covers nothing, but an empty enabled set defers to the
    // deny_by_default finding rather than reporting every entity.
    let disabled = AuthzPolicy {
        effect: AuthzEffect::Allow,
        enabled: false,
        resource: "acme.crm.entity.v1.Contact".to_string(),
        ..AuthzPolicy::default()
    };
    assert!(lint_policy_entity_coverage(&[disabled], &entities).is_empty());
}

#[test]
fn policy_coverage_follows_patterns_service_roles_and_topics() {
    use udb::{
        AuthzEffect, AuthzPolicy, lint_policy_entity_coverage, lint_policy_service_role_coverage,
        lint_policy_topic_coverage,
    };
    let rule = |role: &str, action: &str, resource: &str| AuthzPolicy {
        role: role.into(),
        action: action.into(),
        resource: resource.into(),
        ..AuthzPolicy::default()
    };
    let entities = vec![
        ("acme.v1.Note".to_string(), "acme.notes".to_string()),
        ("acme.v1.Bill".to_string(), "acme.bills".to_string()),
    ];
    // A pattern covers; a DENY does not.
    assert!(
        lint_policy_entity_coverage(&[rule("app", "Select", "acme.v1.*")], &entities).is_empty()
    );
    let deny = AuthzPolicy {
        effect: AuthzEffect::Deny,
        ..rule("app", "Select", "*")
    };
    assert_eq!(lint_policy_entity_coverage(&[deny], &entities).len(), 2);

    let rules = [
        rule("doctor", "*", "acme.v1.Note"),
        rule("svc_billing", "*", "acme.v1.Bill"),
        rule("svc_billing", "EnqueueOutboxEvent", "acme.note.changed.v1"),
        rule("app", "PublishCDC", "acme.bill.*"),
    ];
    let service = ["svc_billing".to_string()];
    let findings = lint_policy_service_role_coverage(&rules, &entities, &service);
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(findings[0].category, "entity_without_service_policy");
    assert!(findings[0].message.contains("acme.v1.Note"));
    assert!(lint_policy_service_role_coverage(&rules, &entities, &[]).is_empty());

    let findings = lint_policy_topic_coverage(
        &rules,
        &["acme.note.changed.v1".to_string()],
        &["acme.bill.cdc.v1".to_string(), String::new()],
    );
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert!(
        findings[0]
            .message
            .contains("PublishCDC on event topic acme.note.changed.v1")
    );
}

#[test]
fn event_topics_are_read_from_sources_without_comments() {
    let source = r#"
        // outbox_topic: "acme.commented.v1"
        /* outbox_topic: "acme.blocked.v1" */
        option (udb.core.common.v1.event_contract) = {
            event_type: "see // outbox_topic: 'x'"
            outbox_topic: "acme.note.changed.v1" // the topic
        };
    "#;
    assert_eq!(event_topics_in(source), vec!["acme.note.changed.v1"]);
}

#[test]
fn lint_policies_empty_set_returns_deny_by_default_warning() {
    use udb::lint_policies;
    let findings = lint_policies(&[]);
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0].category, "deny_by_default");
}

#[test]
fn lint_policies_detects_broad_wildcard_deny() {
    use udb::{AuthzEffect, AuthzPolicy, lint_policies};
    let policies = vec![AuthzPolicy {
        effect: AuthzEffect::Deny,
        subject: "svc-a".to_string(),
        tenant: "*".to_string(),
        purpose: "read".to_string(),
        resource: "User".to_string(),
        action: "Select".to_string(),
        required_scopes: vec!["udb:read".to_string()],
        ..Default::default()
    }];
    let findings = lint_policies(&policies);
    assert!(findings.iter().any(|f| f.category == "broad_wildcard"));
}

#[test]
fn lint_policies_detects_shadowed_allow() {
    use udb::{AuthzEffect, AuthzPolicy, lint_policies};
    let p = AuthzPolicy {
        effect: AuthzEffect::Allow,
        subject: "svc-a".to_string(),
        tenant: "t1".to_string(),
        purpose: "read".to_string(),
        resource: "User".to_string(),
        action: "Select".to_string(),
        required_scopes: vec!["udb:read".to_string()],
        ..Default::default()
    };
    let policies = vec![p.clone(), p];
    let findings = lint_policies(&policies);
    assert!(findings.iter().any(|f| f.category == "shadowed_policy"));
}

#[test]
fn policy_lint_loader_rejects_malformed_policy_file() {
    let root = std::env::temp_dir().join(format!("udb-cli-policy-lint-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).expect("create temp dir");
    let path = root.join("policy.json");
    std::fs::write(&path, "[{").expect("write malformed policy");

    let error = load_authz_policies_from_file(path.to_str().expect("utf-8 temp path"))
        .expect_err("malformed policy file should fail");
    assert!(error.contains("failed to parse authorization policy file"));

    let (result, exit_code) = build_policy_lint_cli_result(Err(error));
    assert_eq!(exit_code, 1);
    assert!(!result.passed);
    assert_eq!(result.policy_count, 0);
    assert!(result.error.is_some());

    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn baseline_native_service_protos_have_endpoint_security_and_authz_metadata() {
    let mut checked = 0usize;
    let mut failures = Vec::new();
    for file in native_service_proto_files() {
        let text = std::fs::read_to_string(&file).expect("service proto should be readable");
        for (method, block) in rpc_blocks(&text) {
            checked += 1;
            let Some(security) = option_block(&block, "endpoint_security") else {
                failures.push(format!(
                    "{}:{method} missing endpoint_security",
                    file.display()
                ));
                continue;
            };
            let is_public = security.contains("mode: AUTH_MODE_PUBLIC");
            let has_authz = security.contains("scopes:")
                || security.contains("roles:")
                || security.contains("policy_ref:");
            if !is_public && !has_authz {
                failures.push(format!(
                    "{}:{method} non-public endpoint_security has no scopes/roles/policy_ref",
                    file.display()
                ));
            }
            if is_public && security.contains("tenant_required: true") {
                failures.push(format!(
                    "{}:{method} public RPC must not require tenant without an explicit allowlist",
                    file.display()
                ));
            }
        }
    }
    assert!(
        checked >= 119,
        "expected the native auth/control-plane service inventory to cover at least 119 RPCs, checked {checked}"
    );
    assert!(
        failures.is_empty(),
        "native endpoint_security baseline failures:\n{}",
        failures.join("\n")
    );
}

#[test]
fn baseline_generated_authn_authz_inventory_docs_are_present() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let rpc = std::fs::read_to_string(root.join("docs/generated/authn-authz-rpc-inventory.md"))
        .expect("RPC inventory doc must be generated for Phase E");
    // Counts pin the CURRENT generator output (`node
    // scripts/generate-authn-authz-inventory.mjs`); regenerate the docs and
    // update these together when the RPC/field surface grows.
    assert!(rpc.contains("- Native RPCs inventoried: 367"));
    assert!(rpc.contains("- RPCs without endpoint_security: 0"));
    assert!(rpc.contains("- WebRTC SignalingService.Signal endpoint security: present"));

    let fields =
        std::fs::read_to_string(root.join("docs/generated/authn-authz-sensitive-fields.md"))
            .expect("sensitive field inventory doc must be generated for Phase E");
    assert!(fields.contains("- Sensitive-looking or annotated fields inventoried: 358"));
    assert!(fields.contains("password_hash"));
    assert!(fields.contains("session_token_hash"));
    assert!(fields.contains("plain_key"));
    assert!(
        !fields.contains("MISSING explicit redaction annotation"),
        "every sensitive field row must be classified and tied to a baseline redaction rule"
    );
}

#[test]
fn baseline_cli_redacts_auth_secret_output_keys() {
    let mut value = serde_json::json!({
        "access_token": "access",
        "refresh_token": "refresh",
        "session_token": "session",
        "csrf_token": "csrf",
        "key_hash": "hash",
        "password_hash": "password",
        "encrypted_private_material": "private-key",
        "client_secret": "client-secret",
        "totp_secret": "totp",
        "totp_qr_uri": "otpauth://secret",
        "otp_id": "otp",
        "mfa_otp_id": "mfa",
        "operation_id": "operation",
        "nested": {
            "api_key": "nested-api-key",
            "plain_key": "nested-plain-key"
        },
        "reveal": {
            "secret_revealed": true,
            "plain_key": "one-time-secret",
            "api_key": "one-time-api-key",
            "key_hash": "still-secret"
        }
    });
    redact_sensitive_json(&mut value);

    for key in [
        "access_token",
        "refresh_token",
        "session_token",
        "csrf_token",
        "key_hash",
        "password_hash",
        "encrypted_private_material",
        "client_secret",
        "totp_secret",
        "totp_qr_uri",
        "otp_id",
        "mfa_otp_id",
        "operation_id",
    ] {
        assert_eq!(value[key], "[REDACTED]", "{key} should be redacted");
    }
    assert_eq!(value["nested"]["api_key"], "[REDACTED]");
    assert_eq!(value["nested"]["plain_key"], "[REDACTED]");
    assert_eq!(value["reveal"]["plain_key"], "one-time-secret");
    assert_eq!(value["reveal"]["api_key"], "one-time-api-key");
    assert_eq!(value["reveal"]["key_hash"], "[REDACTED]");
}

#[test]
fn cli_redaction_covers_descriptor_sensitive_output_fields() {
    let manifest = udb::runtime::descriptor_manifest::descriptor_contract_manifest_static();
    let mut map = serde_json::Map::new();
    for field in manifest.messages.iter().flat_map(|message| &message.fields) {
        let scalar = &field.scalar_security;
        let column = field.db_column_security.as_ref();
        if scalar.sensitive
            || scalar.encrypted_security
            || scalar.log_redacted
            || column.is_some_and(|security| {
                matches!(security.output_view, 1 | 6)
                    || matches!(security.redaction_strategy, 3 | 4)
            })
        {
            map.insert(
                field.name.clone(),
                serde_json::Value::String("secret".into()),
            );
        }
    }
    assert!(
        !map.is_empty(),
        "descriptor must expose sensitive output fields for redaction coverage"
    );

    let mut value = serde_json::Value::Object(map);
    redact_sensitive_json(&mut value);
    let object = value.as_object().expect("redacted object");
    for (key, value) in object {
        assert_eq!(
            value, "[REDACTED]",
            "descriptor-sensitive CLI field {key} should be redacted"
        );
    }
}

#[test]
fn generated_native_contract_json_matches_embedded_descriptor() {
    let manifest = udb::runtime::descriptor_manifest::descriptor_contract_manifest_static();
    let rendered = native_manifest_json(manifest);
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let committed: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(root.join("docs/generated/udb-native-contract.json"))
            .expect("generated native contract JSON should be readable"),
    )
    .expect("generated native contract JSON should parse");

    assert_eq!(
        committed, rendered,
        "docs/generated/udb-native-contract.json is stale; run `udb native manifest` (the JSON it prints is this file's content) and commit the descriptor-derived output"
    );

    for rpc in rendered["services"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|service| service["rpcs"].as_array().into_iter().flatten())
    {
        assert!(
            rpc.get("operation_kind").is_some(),
            "contract JSON RPC node missing operation_kind: {rpc:#}"
        );
        assert!(
            rpc.get("read_only").is_some(),
            "contract JSON RPC node missing read_only: {rpc:#}"
        );
        assert!(
            rpc.get("rest_operation_id").is_some(),
            "contract JSON RPC node missing rest_operation_id: {rpc:#}"
        );
    }
}

#[test]
fn native_contract_lint_does_not_require_data_broker_endpoint_security() {
    let manifest = udb::runtime::descriptor_manifest::descriptor_contract_manifest_static();
    let findings = native_contract_findings(manifest);
    let data_broker_endpoint_errors: Vec<&serde_json::Value> = findings
        .iter()
        .filter(|finding| {
            finding.get("severity").and_then(|value| value.as_str()) == Some("error")
                && finding.get("kind").and_then(|value| value.as_str())
                    == Some("endpoint_security_missing")
                && finding
                    .get("rpc")
                    .and_then(|value| value.as_str())
                    .is_some_and(|rpc| rpc.starts_with("/udb.services.v1.DataBroker/"))
        })
        .collect();

    assert!(
        data_broker_endpoint_errors.is_empty(),
        "native lint must not require endpoint_security on the public DataBroker facade: {data_broker_endpoint_errors:#?}"
    );
}

#[test]
fn generated_native_docs_match_embedded_descriptor() {
    let manifest = udb::runtime::descriptor_manifest::descriptor_contract_manifest_static();
    let rendered = native_docs_markdown(manifest);
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let committed = std::fs::read_to_string(root.join("docs/generated/native-services.md"))
        .expect("generated native-service docs should be readable")
        .replace("\r\n", "\n");

    assert_eq!(
        committed, rendered,
        "docs/generated/native-services.md is stale; run `udb native docs` and commit the descriptor-derived output"
    );
}

/// Render the README "Current Surface" generated block straight from the
/// embedded descriptor. This is the single source of truth for the
/// hand-prone "N services, N RPCs" surface counts: the data-plane DataBroker
/// RPC total, the native-control-plane service + RPC totals, and the
/// per-service RPC breakdown. Kept byte-identical to the block fenced by the
/// `<!-- BEGIN/END GENERATED:services -->` markers in `README.md` so the table
/// can never silently drift from the descriptor.
fn readme_services_block(
    manifest: &udb::runtime::descriptor_manifest::DescriptorContractManifest,
) -> String {
    // Data plane: every RPC on the public DataBroker facade.
    let data_plane_rpcs = manifest
        .services
        .iter()
        .find(|service| service.full_name() == "udb.services.v1.DataBroker")
        .map(|service| service.methods.len())
        .expect("descriptor must expose the udb.services.v1.DataBroker facade");

    // Native control plane: services carrying native_service options, keyed by
    // canonical service id (the same id used by the generated docs/registry).
    let mut native: Vec<(String, usize)> = manifest
        .services
        .iter()
        .filter_map(|service| {
            service.native_service.as_ref().map(|n| {
                (
                    udb::runtime::service::native_registry::canonical_service_id(&n.service_id),
                    service.methods.len(),
                )
            })
        })
        .collect();
    native.sort_by(|a, b| a.0.cmp(&b.0));
    let native_service_count = native.len();
    let native_rpc_count: usize = native.iter().map(|(_, count)| count).sum();

    let mut out = String::new();
    out.push_str("| Area | Surface |\n");
    out.push_str("|---|---|\n");
    out.push_str(&format!(
        "| Data plane | {data_plane_rpcs} `DataBroker` RPCs |\n"
    ));
    out.push_str(&format!(
        "| Native control plane | {native_service_count} services, {native_rpc_count} RPCs |\n"
    ));
    out.push('\n');
    out.push_str("Per-service RPC counts (native control plane):\n");
    out.push('\n');
    out.push_str("| Service | RPCs |\n");
    out.push_str("|---|---|\n");
    for (id, count) in &native {
        out.push_str(&format!("| `{id}` | {count} |\n"));
    }
    out
}

#[test]
fn readme_services_block_matches_embedded_descriptor() {
    let manifest = udb::runtime::descriptor_manifest::descriptor_contract_manifest_static();
    let rendered = readme_services_block(manifest);

    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let readme = std::fs::read_to_string(root.join("README.md"))
        .expect("README.md should be readable")
        .replace("\r\n", "\n");

    const BEGIN: &str = "<!-- BEGIN GENERATED:services -->";
    const END: &str = "<!-- END GENERATED:services -->";
    let begin = readme
        .find(BEGIN)
        .expect("README.md must contain the <!-- BEGIN GENERATED:services --> marker");
    let end = readme
        .find(END)
        .expect("README.md must contain the <!-- END GENERATED:services --> marker");
    assert!(
        begin < end,
        "README.md BEGIN GENERATED:services marker must precede END"
    );
    // Block is the text strictly between the marker lines: drop the newline that
    // follows BEGIN and the newline that precedes END so the comparison is on
    // the rendered rows alone.
    let block = readme[begin + BEGIN.len()..end]
        .trim_matches('\n')
        .to_string();

    assert_eq!(
        block,
        rendered.trim_end_matches('\n'),
        "README.md `Current Surface` generated block is stale; run `udb native docs` and replace the text between the <!-- BEGIN/END GENERATED:services --> markers with the descriptor-derived output"
    );
}

#[test]
fn descriptor_native_services_reach_registry_health_sdk_and_docs() {
    let manifest = udb::runtime::descriptor_manifest::descriptor_contract_manifest_static();
    let descriptor_ids: std::collections::BTreeSet<String> = manifest
        .services
        .iter()
        .filter_map(|service| service.native_service.as_ref())
        .map(|native| {
            udb::runtime::service::native_registry::canonical_service_id(&native.service_id)
        })
        .collect();
    assert!(
        !descriptor_ids.is_empty(),
        "descriptor must expose native services for propagation checks"
    );

    let registry_ids: std::collections::BTreeSet<String> =
        udb::runtime::service::native_registry::native_service_registry()
            .into_iter()
            .map(|entry| entry.service_id)
            .collect();
    let health_ids: std::collections::BTreeSet<String> =
        udb::runtime::service::native_registry::resolved_native_service_statuses(
            &udb::runtime::config::UdbConfig::default(),
        )
        .into_iter()
        .map(|status| status.service_id)
        .collect();
    let sdk_ids: std::collections::BTreeSet<String> = udb::runtime::sdk_manifest::rpc_manifest()
        .into_iter()
        .filter_map(|rpc| {
            (!rpc.native_service_id.trim().is_empty()).then_some(rpc.native_service_id)
        })
        .collect();

    let docs = native_docs_markdown(&manifest);
    let generated_json = native_manifest_json(&manifest);
    let json_ids: std::collections::BTreeSet<String> = generated_json["services"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|service| service.get("native_service"))
        .filter_map(|native| native.get("service_id").and_then(|id| id.as_str()))
        .map(udb::runtime::service::native_registry::canonical_service_id)
        .collect();

    assert_eq!(
        registry_ids, descriptor_ids,
        "registry drifted from descriptor"
    );
    assert_eq!(
        health_ids, descriptor_ids,
        "health/status drifted from descriptor"
    );
    assert_eq!(
        json_ids, descriptor_ids,
        "contract JSON drifted from descriptor"
    );
    assert!(
        descriptor_ids.is_subset(&sdk_ids),
        "SDK manifest must include every descriptor-native service id; missing: {:?}",
        descriptor_ids.difference(&sdk_ids).collect::<Vec<_>>()
    );
    for service_id in descriptor_ids {
        assert!(
            docs.contains(&format!("| `{service_id}` |")),
            "generated native docs must include descriptor-native service `{service_id}`"
        );
    }
}

#[test]
fn public_capability_wire_contract_does_not_advertise_backend_rls() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let admin_proto = std::fs::read_to_string(root.join("proto/udb/entity/v1/admin.proto"))
        .expect("admin proto should be readable");
    let start = admin_proto
        .find("message BackendCapabilityDescriptor")
        .expect("BackendCapabilityDescriptor must exist");
    let block = &admin_proto[start
        ..admin_proto[start..]
            .find("\n}")
            .map(|idx| start + idx)
            .expect("BackendCapabilityDescriptor block must close")];

    assert!(
        !block.to_ascii_lowercase().contains("rls"),
        "public capability/SDK wire descriptor must not expose a broad supports_rls claim; native table RLS is descriptor/table security, not a backend-wide promise"
    );

    let public_matrix = serde_json::to_string(&udb::backend::capability_matrix())
        .expect("backend capability matrix should serialize");
    assert!(
        !public_matrix.to_ascii_lowercase().contains("supports_rls"),
        "doctor/health capability matrix must not serialize a broad supports_rls claim"
    );
}

#[test]
fn compat_matrix_entries_round_trip_through_parser_option_kind() {
    let matrix = build_compat_matrix();
    assert!(
        !matrix.is_empty(),
        "compat-matrix should document parser-backed options"
    );

    for entry in matrix {
        assert!(
            !entry.option_name.starts_with("db."),
            "compat-matrix must not advertise unrecognized db.* option `{}`",
            entry.option_name
        );
        let parsed = udb::parser::parser_option_kind_name(entry.option_name, "");
        assert_eq!(
            parsed,
            Some(entry.option_kind),
            "compat-matrix option `{}` should resolve through parser option_kind",
            entry.option_name
        );
        assert!(
            !entry.accepted_keys.is_empty(),
            "compat-matrix option `{}` should document accepted parser keys",
            entry.option_name
        );
    }
}

#[test]
fn baseline_authn_proto_hash_algorithm_comments_match_runtime_contract() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let user = std::fs::read_to_string(root.join("proto/udb/core/authn/entity/v1/user.proto"))
        .expect("user proto should be readable");
    let session =
        std::fs::read_to_string(root.join("proto/udb/core/authn/entity/v1/session.proto"))
            .expect("session proto should be readable");

    assert!(user.contains("Argon2id PHC"));
    assert!(user.contains("hashing_algorithm: \"argon2id\""));
    assert!(
        !user.to_ascii_lowercase().contains("bcrypt"),
        "authn proto docs must not drift back to bcrypt terminology"
    );
    assert!(session.contains("Keyed HMAC"));
    assert!(session.contains("hashing_algorithm: \"hmac-sha256\""));
}

fn native_service_proto_files() -> Vec<std::path::PathBuf> {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("proto/udb/core");
    let mut out = Vec::new();
    collect_service_proto_files(&root, &mut out);
    out.sort();
    out
}

fn collect_service_proto_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("proto directory should be readable") {
        let entry = entry.expect("proto directory entry should be readable");
        let path = entry.path();
        if path.is_dir() {
            collect_service_proto_files(&path, out);
        } else if path.file_name().and_then(|name| name.to_str()) == Some("_service.proto")
            || path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with("_service.proto"))
        {
            out.push(path);
        }
    }
}

fn rpc_blocks(text: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut search_at = 0usize;
    while let Some(relative) = text[search_at..].find("rpc ") {
        let rpc_at = search_at + relative;
        if !is_token_boundary(text, rpc_at) {
            search_at = rpc_at + 4;
            continue;
        }
        let name_start = rpc_at + 4;
        let name_end = text[name_start..]
            .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
            .map(|idx| name_start + idx)
            .unwrap_or(text.len());
        let Some(open_rel) = text[name_end..].find('{') else {
            break;
        };
        let open = name_end + open_rel;
        let Some(close) = matching_brace(text, open) else {
            break;
        };
        out.push((
            text[name_start..name_end].to_string(),
            text[open + 1..close].to_string(),
        ));
        search_at = close + 1;
    }
    out
}

fn option_block(block: &str, option_name: &str) -> Option<String> {
    let needle = format!("option (udb.core.common.v1.{option_name})");
    let start = block.find(&needle)?;
    let open = block[start..].find('{').map(|idx| start + idx)?;
    let close = matching_brace(block, open)?;
    Some(block[open + 1..close].to_string())
}

fn matching_brace(text: &str, open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (idx, ch) in text.char_indices().skip_while(|(idx, _)| *idx < open) {
        if ch == '{' {
            depth += 1;
        } else if ch == '}' {
            depth = depth.checked_sub(1)?;
            if depth == 0 {
                return Some(idx);
            }
        }
    }
    None
}

fn is_token_boundary(text: &str, at: usize) -> bool {
    text[..at]
        .chars()
        .last()
        .is_none_or(|ch| !(ch.is_ascii_alphanumeric() || ch == '_'))
}

#[test]
fn broken_pipe_panic_messages_map_to_clean_exit() {
    // std's `println!` / `print!` panic with these messages when the downstream
    // reader closed the pipe early (`udb … | head`). Both platform spellings
    // must be recognized so `install_broken_pipe_panic_hook` exits cleanly (0)
    // instead of dumping a backtrace. Reverting the detector to miss either
    // spelling fails this test.
    assert!(super::is_broken_pipe_panic_message(
        "failed printing to stdout: Broken pipe (os error 32)" // Unix EPIPE
    ));
    assert!(super::is_broken_pipe_panic_message(
        "failed printing to stdout: The pipe is being closed. (os error 109)" // Windows
    ));
    assert!(super::is_broken_pipe_panic_message("Broken pipe"));
    // Unrelated panics must NOT be swallowed as a clean exit — they still get
    // the normal (previous) panic hook and a non-zero exit.
    assert!(!super::is_broken_pipe_panic_message(
        "index out of bounds: the len is 3 but the index is 5"
    ));
    assert!(!super::is_broken_pipe_panic_message(
        "called `Option::unwrap()` on a `None` value"
    ));
}

#[test]
fn parse_args_reads_catalog_show_plan() {
    let args = ["catalog", "show-plan", "--run", "run-1"].map(str::to_string);
    assert!(matches!(
        parse_args(&args).0,
        Command::CatalogShowPlan { run, dsn: None } if run == "run-1"
    ));
}

#[test]
fn parse_args_reads_catalog_diff() {
    let args = [
        "catalog",
        "diff",
        "--project",
        "owned",
        "--catalog-id",
        "cat-2",
        "--against",
        "cat-1",
        "--json",
    ]
    .map(str::to_string);
    let (command, proto_root, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::CatalogDiff { project, catalog_id, against: Some(against), json: true, dsn: None }
            if project == "owned" && catalog_id == "cat-2" && against == "cat-1"
    ));
    assert!(!["cat-1", "cat-2", "--json"].contains(&proto_root.as_str()));
    let args = ["catalog", "diff", "--project", "owned"].map(str::to_string);
    assert!(matches!(
        parse_args(&args).0,
        Command::CatalogDiff {
            against: None,
            json: false,
            ..
        }
    ));
}

#[test]
fn catalog_diff_text_names_operations_counts_and_the_activation_answer() {
    let diff = serde_json::json!({
        "project": "shop",
        "catalog": {"catalog_id": "cat-2", "version": "1.1.0", "status": "STAGED"},
        "against": {"catalog_id": "cat-1", "version": "1.0.0", "status": "ACTIVE"},
        "operation_counts": {
            "total": 1, "add": 0, "drop": 1, "alter": 0, "safe_auto": 0,
            "requires_review": 0, "blocked": 1, "data_destructive": 1
        },
        "operations": [{
            "action": "drop", "kind": "DropColumn", "schema": "shop", "table": "orders",
            "column": "status", "object_name": "", "safety": "Blocked",
            "reason": "column left the protos", "blocked_reason": "needs allow_drop"
        }],
        "activation": {
            "compatibility_level": "backward", "accepted": false, "reason": "1 op is blocked"
        }
    });
    let text = render_catalog_diff(&diff);
    for line in [
        "cat-2 (1.1.0, STAGED) compared with cat-1 (1.0.0, ACTIVE)",
        "  drop    DropColumn shop.orders.status [Blocked] needs allow_drop",
        "1 operation(s): 0 add, 1 drop, 0 alter; 0 safe, 0 need review, 1 blocked, 1 can lose data",
        "activation: refused at compatibility level 'backward': 1 op is blocked",
    ] {
        assert!(text.lines().any(|found| found == line), "{line}\n{text}");
    }

    let mut first = diff;
    first["against"] = serde_json::Value::Null;
    first["activation"]["accepted"] = true.into();
    let text = render_catalog_diff(&first);
    assert!(
        text.contains("project 'shop' has no ACTIVE catalog"),
        "{text}"
    );
    assert!(
        text.ends_with("activation: accepted at compatibility level 'backward'"),
        "{text}"
    );
}

#[test]
fn upgrade_can_start_reads_its_flags_and_its_proto_root() {
    let args = [
        "upgrade",
        "can-start",
        "schemas",
        "acme.v1",
        "--dsn",
        "postgres://u@h/db",
        "--json",
    ]
    .map(str::to_string);
    let (command, proto_root, namespace, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::UpgradeCanStart { dsn, json: true } if dsn == "postgres://u@h/db"
    ));
    assert_eq!(proto_root, "schemas");
    assert_eq!(namespace, "acme.v1");
    let args = ["upgrade", "can-start", "--proto", "p"].map(str::to_string);
    let (command, proto_root, _, _) = parse_args(&args);
    assert!(matches!(
        command,
        Command::UpgradeCanStart { json: false, .. }
    ));
    assert_eq!(proto_root, "p");
}

#[test]
fn db_backup_drill_and_check_isolation_read_their_flags() {
    let args = [
        "db",
        "backup-drill",
        "--dsn",
        "postgres://a@h/live",
        "--target-server",
        "postgres://a@h/postgres",
        "--database",
        "drill_1",
        "--json",
    ]
    .map(str::to_string);
    let Command::Ops(OpsCommand::DbBackupDrill {
        options,
        json: true,
    }) = parse_args(&args).0
    else {
        panic!("backup-drill");
    };
    assert_eq!(options.source_dsn, "postgres://a@h/live");
    assert_eq!(options.target_server_dsn, "postgres://a@h/postgres");
    assert_eq!(options.database, "drill_1");

    let args = [
        "db",
        "check-isolation",
        "--tenant-b",
        "t-2",
        "--project-b",
        "p-2",
        "--blind-max-mb",
        "0",
    ]
    .map(str::to_string);
    let Command::Ops(OpsCommand::DbCheckIsolation {
        options,
        json: false,
        ..
    }) = parse_args(&args).0
    else {
        panic!("check-isolation");
    };
    assert_eq!(options.tenant_b, "t-2");
    assert_eq!(options.project_b, "p-2");
    assert_eq!(options.blind_max_mb, 0);

    for bad in ["lots", "-3"] {
        let args = ["db", "check-isolation", "--blind-max-mb", bad].map(str::to_string);
        let Command::Ops(OpsCommand::DbCheckIsolation { options, .. }) = parse_args(&args).0 else {
            panic!("check-isolation");
        };
        assert_eq!(options.blind_max_mb, -1, "{bad} is refused when it runs");
    }
}

#[test]
fn a_backup_drill_compares_rows_and_checksums_of_both_sides() {
    use udb::migration::backup_drill::{BackupDrillReport, TableSum, compare_tables};
    let sum = |table: &str, rows: i64, checksum: &str| TableSum {
        table: table.to_string(),
        rows,
        checksum: checksum.to_string(),
    };
    let source = [
        sum("a.same", 2, "1:2"),
        sum("a.changed", 2, "1:2"),
        sum("a.lost", 1, "3:4"),
    ];
    let restored = [
        sum("a.same", 2, "1:2"),
        sum("a.changed", 2, "9:9"),
        sum("a.extra", 0, "0:0"),
    ];
    let checks = compare_tables(&source, &restored);
    let differing: Vec<&str> = checks
        .iter()
        .filter(|check| !check.matches)
        .map(|check| check.table.as_str())
        .collect();
    assert_eq!(differing, ["a.changed", "a.extra", "a.lost"]);
    let text = BackupDrillReport {
        tables: checks,
        ..BackupDrillReport::default()
    }
    .render_text();
    assert!(
        text.contains("DIFFERS a.lost: 1 row(s) in the source, - restored"),
        "{text}"
    );
    assert!(
        text.contains("backup drill FAILED: 4 table(s) compared, 3 differ"),
        "{text}"
    );
}

#[test]
fn an_isolation_check_refuses_an_unfiltered_role_and_exits_by_its_findings() {
    use udb::migration::tenant_isolation::{IsolationLeak, IsolationReport, role_refusal};
    for (superuser, bypass) in [(true, false), (false, true)] {
        let refusal = role_refusal("r", superuser, bypass, false).expect("refused");
        assert!(refusal.contains("no row security"), "{refusal}");
    }
    assert!(role_refusal("r", false, false, true).is_some());
    assert!(role_refusal("r", false, false, false).is_none());

    let mut report = IsolationReport::default();
    assert_eq!(report.exit_code(), 2, "nothing checked is not a pass");
    report.checked.push("app.ok".to_string());
    assert_eq!(report.exit_code(), 0);
    report.leaks.push(IsolationLeak {
        table: "app.open".to_string(),
        operations: vec!["read".to_string()],
        why: "x".to_string(),
    });
    assert_eq!(report.exit_code(), 1);
    assert!(
        report
            .render_text()
            .contains("LEAK app.open: another tenant can read its rows")
    );
}

#[test]
fn the_start_check_text_says_what_would_refuse() {
    use udb::runtime::service::{PendingStartChange, StartCheck};
    let mut check = StartCheck {
        starts: true,
        ..StartCheck::default()
    };
    let text = upgrade_cli::render_start_check(&check);
    assert!(text.contains("would start on this database"), "{text}");
    check.starts = false;
    check.ledger_version = Some("999.0.0".to_string());
    check.pending.push(PendingStartChange {
        kind: "DropColumn".to_string(),
        object: "app.t.c".to_string(),
        safety: "Blocked".to_string(),
        reason: "needs allow_drop".to_string(),
    });
    check.reasons.push("blocked".to_string());
    let text = upgrade_cli::render_start_check(&check);
    for line in [
        "  [Blocked] DropColumn app.t.c: needs allow_drop",
        "refused: blocked",
    ] {
        assert!(text.lines().any(|found| found == line), "{line}\n{text}");
    }
    assert!(text.contains("999.0.0 is newer than this"), "{text}");
    assert!(text.contains("would NOT start"), "{text}");
}
