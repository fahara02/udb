//! EraseUser and the SCIM delete on a real database: what is gone, what stays,
//! and who is refused. The proof of "gone" reads every native table as text, so
//! a store the erasure forgets fails the test by name.

use super::support::*;
use crate::proto::udb::core::authn::entity::v1 as authn_entity_pb;
use crate::proto::udb::core::authn::services::v1 as authn_pb;
use crate::proto::udb::core::authn::services::v1::authn_service_server::AuthnService;
use crate::proto::udb::core::storage::services::v1 as storage_pb;
use crate::proto::udb::core::storage::services::v1::storage_service_server::StorageService;
use crate::runtime::authz::{AuthzSnapshot, RoleBinding};
use crate::runtime::service::method_security::{
    VerifiedClaimContext, scope_claim_context_for_test, test_claim_context,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use tonic::{Code, Request, Status};
use uuid::Uuid;

const PASSWORD: &str = "CorrectHorse1!";
const PROJECT: &str = "billing";
/// Event history and audit keep what was published until their retention ends.
const HISTORY: &[&str] = &["udb_system.outbox_events", "udb_system.auth_audit_log"];

fn admin(user_id: &str, tenant: &str) -> VerifiedClaimContext {
    test_claim_context(
        user_id,
        tenant,
        PROJECT,
        &["udb:admin", "udb:*", "udb:authn:admin"],
        &["organization_owner"],
    )
}

fn erase(user_id: &str) -> authn_pb::EraseUserRequest {
    authn_pb::EraseUserRequest {
        user_id: user_id.to_string(),
        confirm_user_id: user_id.to_string(),
        reason: "asked to be removed".to_string(),
        ..Default::default()
    }
}

async fn erase_as(
    svc: &super::super::AuthnServiceImpl,
    caller: &VerifiedClaimContext,
    request: authn_pb::EraseUserRequest,
) -> Result<authn_pb::EraseUserResponse, Status> {
    scope_claim_context_for_test(caller.clone(), svc.erase_user(Request::new(request)))
        .await
        .map(|response| response.into_inner())
}

/// Insert one row, filling every required column that `values` leaves out.
async fn insert(pool: &sqlx::PgPool, relation: &str, values: &[(&str, &str)]) {
    let (schema, table) = relation.split_once('.').expect("schema.table");
    // A column with a list of allowed values takes the first of them.
    let columns: Vec<(String, String, i32, Option<String>)> = sqlx::query_as(
        r"SELECT column_name::text, data_type::text, COALESCE(character_maximum_length, 36)::int,
                (SELECT substring(pg_get_constraintdef(c.oid) FROM 'ARRAY\[''([^'']+)''')
                 FROM pg_constraint c JOIN pg_attribute a
                   ON a.attrelid = c.conrelid AND c.conkey = ARRAY[a.attnum]
                 WHERE c.contype = 'c' AND a.attname = column_name
                   AND c.conrelid = format('%I.%I', table_schema, table_name)::regclass
                 LIMIT 1)
         FROM information_schema.columns
         WHERE table_schema = $1 AND table_name = $2
           AND is_nullable = 'NO' AND column_default IS NULL",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(pool)
    .await
    .expect("read required columns");
    let mut row: BTreeMap<String, String> = columns
        .into_iter()
        .map(|(name, kind, length, allowed)| {
            let text = match allowed {
                Some(value) => format!("'{value}'"),
                None => format!("left(gen_random_uuid()::text, {length})"),
            };
            let value = match kind.as_str() {
                "uuid" => "gen_random_uuid()",
                "jsonb" | "json" => "'{}'",
                "boolean" => "false",
                "inet" => "'10.0.0.1'",
                "timestamp with time zone" => "now() + interval '1 hour'",
                "bytea" => "''",
                "integer" | "bigint" | "smallint" => "1",
                _ => text.as_str(),
            };
            (name, value.to_string())
        })
        .collect();
    for (name, value) in values {
        row.insert(name.to_string(), format!("'{}'", value.replace('\'', "''")));
    }
    let sql = format!(
        "INSERT INTO {relation} ({}) VALUES ({})",
        row.keys().cloned().collect::<Vec<_>>().join(", "),
        row.values().cloned().collect::<Vec<_>>().join(", "),
    );
    sqlx::raw_sql(&sql)
        .execute(pool)
        .await
        .unwrap_or_else(|err| panic!("insert into {relation}: {err}\n{sql}"));
}

/// Native tables with a row that contains `text` anywhere.
async fn tables_with(pool: &sqlx::PgPool, text: &str) -> Vec<String> {
    let tables: Vec<String> = sqlx::query_scalar(
        // A partition's rows are read through its table.
        "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname LIKE 'udb\\_%' AND c.relkind IN ('r', 'p') AND NOT c.relispartition \
         ORDER BY 1",
    )
    .fetch_all(pool)
    .await
    .expect("list native tables");
    let mut found = Vec::new();
    for table in tables {
        let hit: bool = sqlx::query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {table} t WHERE t::text ILIKE $1)"
        ))
        .bind(format!("%{text}%"))
        .fetch_one(pool)
        .await
        .unwrap_or_else(|err| panic!("scan {table}: {err}"));
        if hit && !HISTORY.contains(&table.as_str()) {
            found.push(table);
        }
    }
    found
}

fn rows(response: &authn_pb::EraseUserResponse, store: &str) -> i64 {
    response
        .stores
        .iter()
        .find(|entry| entry.store == store)
        .unwrap_or_else(|| panic!("no {store} in {:?}", response.stores))
        .rows
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn an_erased_person_is_in_no_native_table_and_their_id_stays_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;
    let tenant = seed_default_tenant(&pool).await;
    let broker = native_broker_service().await;
    let (svc, _, _) = broker.build_auth_services();
    let storage = broker.build_storage_service();
    let setup = authn_service(pool.clone());
    let boss = create_verified_user_in(&setup, "boss", PASSWORD, &tenant, PROJECT).await;
    let alice = create_verified_user_in(&setup, "alice", PASSWORD, &tenant, PROJECT).await;
    let bystander = create_verified_user_in(&setup, "bystander", PASSWORD, &tenant, PROJECT).await;
    let id = alice.user_id.as_str();
    let marker = alice.username.trim_start_matches("alice_").to_string();
    let phone = "+8801712345678";
    sqlx::query("UPDATE udb_authn.users SET phone = $1, full_name = $2 WHERE user_id = $3::uuid")
        .bind(phone)
        .bind(format!("Alice {marker}"))
        .bind(id)
        .execute(&pool)
        .await
        .expect("give the account a phone");
    let session = setup
        .login(Request::new(authn_pb::LoginRequest {
            username: alice.email.clone(),
            password: PASSWORD.to_string(),
            ..Default::default()
        }))
        .await
        .expect("sign in")
        .into_inner();

    let t = ("tenant_id", tenant.as_str());
    let role = Uuid::new_v4().to_string();
    let provider = Uuid::new_v4().to_string();
    let notification = Uuid::new_v4().to_string();
    insert(&pool, "udb_authz.roles", &[("role_id", &role), t]).await;
    insert(
        &pool,
        "udb_authz.user_roles",
        &[("user_id", id), ("role_id", &role), t],
    )
    .await;
    // A rule that names the person goes; one for a role called like them stays.
    for (subject, action) in [
        (id, "read"),
        (alice.email.as_str(), "write"),
        ("alice", "delete"),
    ] {
        insert(
            &pool,
            "udb_authz.policy_rules",
            &[
                ("subject", subject),
                ("action", action),
                ("effect", "ALLOW"),
                t,
            ],
        )
        .await;
    }
    insert(
        &pool,
        "udb_authz.policy_tuples",
        &[
            ("subject", &format!("user:{id}")),
            ("tuple_kind", "policy"),
            t,
        ],
    )
    .await;
    insert(
        &pool,
        "udb_idp.identity_providers",
        &[("provider_id", &provider), t],
    )
    .await;
    insert(
        &pool,
        "udb_idp.external_identities",
        &[
            ("provider_id", &provider),
            ("user_id", id),
            ("email", &alice.email),
            t,
        ],
    )
    .await;
    insert(
        &pool,
        "udb_authn.api_keys",
        &[("owner_id", id), ("name", &format!("key of {marker}")), t],
    )
    .await;
    insert(
        &pool,
        "udb_notification.notifications",
        &[
            ("notification_id", &notification),
            ("recipient_id", id),
            ("message", &format!("Dear {marker}")),
            t,
        ],
    )
    .await;
    insert(
        &pool,
        "udb_notification.notification_delivery_attempts",
        &[
            ("notification_id", &notification),
            ("last_error", &format!("no mailbox {marker}")),
            t,
        ],
    )
    .await;
    // One log names the account, one only the address.
    insert(
        &pool,
        "udb_notification.notification_logs",
        &[("recipient_id", id), ("recipient_address", phone), t],
    )
    .await;
    insert(
        &pool,
        "udb_notification.notification_logs",
        &[("recipient_address", &alice.email), t],
    )
    .await;
    // The same phone, but somebody else's message.
    insert(
        &pool,
        "udb_notification.notification_logs",
        &[
            ("recipient_id", &bystander.user_id),
            ("recipient_address", phone),
            ("rendered_body", "for the bystander"),
            t,
        ],
    )
    .await;
    insert(
        &pool,
        "udb_notification.notification_preferences",
        &[("user_id", id), t],
    )
    .await;
    insert(
        &pool,
        "udb_authn.invitations",
        &[
            ("address", &alice.email),
            ("full_name", &format!("Alice {marker}")),
            ("status", "PENDING"),
            t,
        ],
    )
    .await;
    // The person uploads like any caller: the file must be theirs without saying so.
    let person = test_claim_context(id, &tenant, PROJECT, &["udb:storage:register-upload"], &[]);
    for (owner, name) in [
        (person, "scan.pdf"),
        (admin(&bystander.user_id, &tenant), "other.pdf"),
    ] {
        scope_claim_context_for_test(
            owner,
            storage.register_upload(Request::new(storage_pb::RegisterUploadRequest {
                tenant_id: tenant.clone(),
                project_id: PROJECT.to_string(),
                filename: name.to_string(),
                size_bytes: 1,
                ..Default::default()
            })),
        )
        .await
        .expect("register an upload");
    }

    let caller = admin(&boss.user_id, &tenant);
    // A dry run counts and changes nothing.
    let planned = erase_as(
        &svc,
        &caller,
        authn_pb::EraseUserRequest {
            user_id: id.to_string(),
            dry_run: true,
            ..Default::default()
        },
    )
    .await
    .expect("dry run");
    assert!(planned.dry_run && !planned.already_erased);
    assert_eq!(rows(&planned, "policy_rules"), 2, "{:?}", planned.stores);
    assert_eq!(rows(&planned, "notification_logs"), 2);
    assert_eq!(rows(&planned, "files"), 1);
    assert!(
        tables_with(&pool, &marker)
            .await
            .contains(&"udb_authn.users".to_string()),
        "a dry run leaves the account"
    );
    // Without the repeated id nothing happens.
    let refused = erase_as(
        &svc,
        &caller,
        authn_pb::EraseUserRequest {
            confirm_user_id: String::new(),
            ..erase(id)
        },
    )
    .await
    .expect_err("an unconfirmed erasure");
    assert_eq!(refused.code(), Code::InvalidArgument);

    let done = erase_as(&svc, &caller, erase(id)).await.expect("erase");
    for store in &planned.stores {
        assert_eq!(rows(&done, &store.store), store.rows, "{}", store.store);
    }
    assert_eq!(
        tables_with(&pool, &marker).await,
        Vec::<String>::new(),
        "tables that still name the person"
    );
    let by_phone: Vec<String> = tables_with(&pool, phone).await;
    assert_eq!(by_phone, vec!["udb_notification.notification_logs"]);
    // The id stays on the account and on the kept file, and nowhere else.
    let mut by_id = tables_with(&pool, id).await;
    by_id.retain(|table| table != "udb_authn.users" && table != "udb_storage.files");
    assert_eq!(by_id, Vec::<String>::new(), "tables that still hold the id");
    assert!(
        done.remaining.iter().any(|line| line.starts_with("files:")),
        "{:?}",
        done.remaining
    );
    let role_rule: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM udb_authz.policy_rules WHERE subject = 'alice'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(role_rule, 1, "a role named like the person keeps its rule");

    // The person is signed out and cannot come back.
    let state = setup
        .validate_token(Request::new(authn_pb::ValidateTokenRequest {
            token: session.session_id.clone(),
            token_type: authn_entity_pb::TokenType::Session as i32,
        }))
        .await;
    assert!(
        !matches!(state, Ok(ref reply) if reply.get_ref().valid),
        "the session must end"
    );
    for name in [alice.email.clone(), alice.username.clone()] {
        setup
            .login(Request::new(authn_pb::LoginRequest {
                username: name,
                password: PASSWORD.to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("an erased person signs in");
    }
    let revived = scope_claim_context_for_test(
        caller.clone(),
        svc.change_user_status(Request::new(authn_pb::ChangeUserStatusRequest {
            user_id: id.to_string(),
            new_status: authn_entity_pb::UserStatus::Active as i32,
            ..Default::default()
        })),
    )
    .await
    .expect_err("an erased account is not reactivated");
    assert_eq!(revived.code(), Code::NotFound);

    // One event, recorded with who did it and without personal data.
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT payload::text FROM udb_system.outbox_events \
         WHERE topic = 'udb.authn.user.erased.v1'",
    )
    .fetch_all(&pool)
    .await
    .expect("read the erasure event");
    assert_eq!(events.len(), 1);
    assert!(events[0].contains(&boss.user_id) && events[0].contains("asked to be removed"));
    assert!(!events[0].contains(&marker) && !events[0].contains(phone));

    // Repeating it is safe, says so, and records nothing new.
    for _ in 0..2 {
        let again = erase_as(&svc, &caller, erase(id)).await.expect("repeat");
        assert!(again.already_erased);
        assert_eq!(rows(&again, "sessions"), 0);
    }
    let events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM udb_system.outbox_events WHERE topic = 'udb.authn.user.erased.v1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(events, 1);

    // Asked again with delete_files, their file goes and nobody else's does.
    let files = async || -> Vec<String> {
        sqlx::query_scalar(
            "SELECT filename FROM udb_storage.files WHERE deleted_at IS NULL ORDER BY filename",
        )
        .fetch_all(&pool)
        .await
        .expect("read the files")
    };
    assert_eq!(files().await, ["other.pdf", "scan.pdf"]);
    let with_files = authn_pb::EraseUserRequest {
        delete_files: true,
        ..erase(id)
    };
    let deleted = erase_as(&svc, &caller, with_files)
        .await
        .expect("erase with the files");
    assert_eq!(rows(&deleted, "files"), 1);
    assert_eq!(files().await, ["other.pdf"]);

    // Somebody whose account was only deleted before can still be erased.
    let gone = create_verified_user_in(&setup, "gone", PASSWORD, &tenant, PROJECT).await;
    let gone_marker = gone.username.trim_start_matches("gone_").to_string();
    sqlx::query("UPDATE udb_authn.users SET deleted_at = now() WHERE user_id = $1::uuid")
        .bind(&gone.user_id)
        .execute(&pool)
        .await
        .expect("delete the account the old way");
    assert!(!tables_with(&pool, &gone_marker).await.is_empty());
    let erased = erase_as(&svc, &caller, erase(&gone.user_id))
        .await
        .expect("erase a deleted account");
    assert!(!erased.already_erased);
    assert_eq!(tables_with(&pool, &gone_marker).await, Vec::<String>::new());

    // The username and email are free, and nobody else was touched.
    setup
        .create_user(Request::new(authn_pb::CreateUserRequest {
            username: alice.username.clone(),
            email: alice.email.clone(),
            password: PASSWORD.to_string(),
            tenant_id: tenant.clone(),
            full_name: "Another Alice".to_string(),
            project_id: PROJECT.to_string(),
            ..Default::default()
        }))
        .await
        .expect("the names are free again");
    setup
        .login(Request::new(authn_pb::LoginRequest {
            username: bystander.email.clone(),
            password: PASSWORD.to_string(),
            ..Default::default()
        }))
        .await
        .expect("another person of the tenant still signs in");
    cleanup_native_auth_db(&pool).await;
}

#[tokio::test]
#[ignore = "requires live Postgres"]
async fn erasure_refuses_the_last_admin_a_service_account_and_a_foreign_admin_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;
    let setup = authn_service(pool.clone());
    let first = create_verified_user_in(&setup, "first", PASSWORD, "acme", PROJECT).await;
    let second = create_verified_user_in(&setup, "second", PASSWORD, "acme", PROJECT).await;
    let foreign = create_verified_user_in(&setup, "foreign", PASSWORD, "globex", PROJECT).await;
    let (robot, _) =
        create_service_account_with_grant(&setup, "robot", PASSWORD, &["udb:read"]).await;
    let owner_of = |user_id: &str| RoleBinding {
        subject: user_id.to_string(),
        role: "organization_owner".to_string(),
        tenant: "acme".to_string(),
        project: String::new(),
    };
    let svc = authn_service(pool.clone()).with_authz_snapshot(Some(Arc::new(
        arc_swap::ArcSwap::from_pointee(AuthzSnapshot {
            role_bindings: vec![owner_of(&first.user_id), owner_of(&second.user_id)],
            default_allow: true,
            ..Default::default()
        }),
    )));

    let outsider = erase_as(
        &svc,
        &admin(&foreign.user_id, "globex"),
        erase(&first.user_id),
    )
    .await
    .expect_err("an admin of another tenant");
    assert_eq!(outsider.code(), Code::PermissionDenied);
    let caller = admin(&first.user_id, "acme");
    let service = erase_as(&svc, &caller, erase(&robot.user_id))
        .await
        .expect_err("a service account");
    assert_eq!(service.code(), Code::FailedPrecondition);
    // A grant to block people is not a grant to erase them.
    let blocker = test_claim_context(
        &first.user_id,
        "acme",
        PROJECT,
        &["udb:authn:change-user-status"],
        &[],
    );
    let scoped = erase_as(&svc, &blocker, erase(&second.user_id))
        .await
        .expect_err("a caller without the erase scope");
    assert_eq!(scoped.code(), Code::PermissionDenied);

    // With two admins one may go; then the other is the last. Tried more than
    // once: a refusal must not have changed anything.
    erase_as(&svc, &caller, erase(&second.user_id))
        .await
        .expect("one of two admins");
    for _ in 0..2 {
        let last = erase_as(&svc, &caller, erase(&first.user_id))
            .await
            .expect_err("the last admin");
        assert_eq!(last.code(), Code::FailedPrecondition);
        assert!(last.message().contains("last active admin"), "{last}");
    }
    setup
        .login(Request::new(authn_pb::LoginRequest {
            username: first.email.clone(),
            password: PASSWORD.to_string(),
            ..Default::default()
        }))
        .await
        .expect("the refused admin still signs in");
    cleanup_native_auth_db(&pool).await;
}

/// The event and the change are one: no event, no erasure.
#[tokio::test]
#[ignore = "requires live Postgres"]
async fn an_erasure_without_its_audit_record_does_not_happen_live() {
    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    let user = create_verified_user(&authn_service(pool.clone()), "kept", PASSWORD).await;
    let svc = authn_service_with_failing_sink(pool.clone());
    erase_as(
        &svc,
        &admin(&Uuid::new_v4().to_string(), "acme"),
        erase(&user.user_id),
    )
    .await
    .expect_err("the event could not be written");
    authn_service(pool.clone())
        .login(Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: PASSWORD.to_string(),
            ..Default::default()
        }))
        .await
        .expect("the account is untouched");
    cleanup_native_auth_db(&pool).await;
}

/// A directory delete ends sessions kept in Redis, removes the account and
/// records who did it.
#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires live Postgres and Redis"]
async fn a_scim_delete_ends_redis_sessions_and_is_recorded_live() {
    use super::super::IdentityProviderServiceImpl;
    use super::super::events::OutboxAuthEventSink;
    use crate::proto::udb::core::idp::services::v1 as idp_pb;
    use crate::proto::udb::core::idp::services::v1::identity_provider_service_server::IdentityProviderService;
    use crate::runtime::authn::{
        AuthnConfig, PostgresApiKeyStore, PostgresUserStore, RedisSessionStore, SessionStore,
    };

    let _guard = live_auth_db_lock().lock().await;
    let pool = live_pg_pool().await;
    migrate_native_auth_db(&pool).await;
    ensure_outbox_table(&pool).await;
    let redis = std::env::var("UDB_LIVE_AUTH_REDIS_URL")
        .or_else(|_| std::env::var("UDB_INTEGRATION_REDIS_URL"))
        .unwrap_or_else(|_| "redis://127.0.0.1:56379".to_string());
    let sessions: Arc<dyn SessionStore> = Arc::new(
        RedisSessionStore::from_url(&redis, &format!("udb:erase:{}", Uuid::new_v4()), 120)
            .expect("redis session store"),
    );
    let config = AuthnConfig {
        session_enabled: true,
        session_hash_secret: "live-auth-test-secret".to_string(),
        otp_cooldown_secs: 0,
        session_backend: "redis".to_string(),
        ..AuthnConfig::default()
    };
    let authn = super::super::AuthnServiceImpl::with_stores(
        config,
        crate::runtime::security::SecurityConfig::current(),
        sessions.clone(),
        Arc::new(PostgresApiKeyStore::new(pool.clone(), "")),
        Arc::new(PostgresUserStore::new(pool.clone(), "")),
    );
    let user = create_verified_user(&authn, "directory", PASSWORD).await;
    let marker = user.username.trim_start_matches("directory_").to_string();
    let login = authn
        .login(Request::new(authn_pb::LoginRequest {
            username: user.email.clone(),
            password: PASSWORD.to_string(),
            ..Default::default()
        }))
        .await
        .expect("sign in")
        .into_inner();
    let provider = Uuid::new_v4().to_string();
    let identity = Uuid::new_v4().to_string();
    insert(
        &pool,
        "udb_idp.identity_providers",
        &[("provider_id", &provider), ("tenant_id", "acme")],
    )
    .await;
    insert(
        &pool,
        "udb_idp.external_identities",
        &[
            ("external_identity_id", &identity),
            ("provider_id", &provider),
            ("user_id", &user.user_id),
            ("subject", &user.email),
            ("email", &user.email),
            ("tenant_id", "acme"),
        ],
    )
    .await;
    let idp = IdentityProviderServiceImpl::new()
        .with_postgres(Some(pool.clone()))
        .with_sessions(Some(sessions))
        .with_event_sink(Arc::new(OutboxAuthEventSink::new(
            pool.clone(),
            "udb_system.outbox_events".to_string(),
        )));
    let caller = admin(&Uuid::new_v4().to_string(), "acme");
    let reply = scope_claim_context_for_test(
        caller.clone(),
        idp.scim_delete_user(Request::new(idp_pb::ScimDeleteUserRequest {
            tenant_id: "acme".to_string(),
            provider_id: provider.clone(),
            scim_user_id: identity.clone(),
            ..Default::default()
        })),
    )
    .await
    .expect("directory delete")
    .into_inner();
    assert!(reply.deactivated);

    let state = authn
        .validate_token(Request::new(authn_pb::ValidateTokenRequest {
            token: login.session_id,
            token_type: authn_entity_pb::TokenType::Session as i32,
        }))
        .await;
    assert!(
        !matches!(state, Ok(ref reply) if reply.get_ref().valid),
        "a session kept in Redis outlived the delete"
    );
    assert_eq!(tables_with(&pool, &marker).await, Vec::<String>::new());
    assert_eq!(
        tables_with(&pool, &user.user_id).await,
        Vec::<String>::new()
    );
    let event: String = sqlx::query_scalar(
        "SELECT payload::text FROM udb_system.outbox_events \
         WHERE topic = 'udb.idp.scim.user.deactivated.v1'",
    )
    .fetch_one(&pool)
    .await
    .expect("one directory delete event");
    assert!(
        event.contains(&caller.subject) && event.contains("scim_delete"),
        "{event}"
    );
    cleanup_native_auth_db(&pool).await;
}
