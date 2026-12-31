//! Env-gated live-Postgres tests for the CDC delivery state machine.
//!
//! In-memory doubles are forbidden — these tests drive the REAL serving-path
//! functions (`indoubt_recovery::reset_indoubt_publishing_row`,
//! `CdcEngine::route_to_dlq`, `CdcEngine::run_journal_retention_sweep`)
//! against a live Postgres, following the repo's env-gated live-test pattern
//! (see `runtime::authn::tests`). They are `#[ignore]`d so the default
//! `cargo test` needs no database; run them with:
//!
//! ```text
//! UDB_LIVE_CDC_TESTS=1 cargo test --lib cdc::live_tests -- --ignored --nocapture
//! ```
//!
//! or point at a specific database with `UDB_LIVE_CDC_PG_DSN=postgres://…`.

use super::*;
#[cfg(feature = "kafka")]
use futures::StreamExt;

const LIVE_GATE_HINT: &str = "skipping: set UDB_LIVE_CDC_TESTS=1 (or UDB_LIVE_CDC_PG_DSN=postgres://…) to run live CDC tests";

fn live_pg_dsn() -> Option<String> {
    std::env::var("UDB_LIVE_CDC_PG_DSN")
        .or_else(|_| std::env::var("UDB_LIVE_NATIVE_PG_DSN"))
        .or_else(|_| std::env::var("UDB_INTEGRATION_PG_DSN"))
        .ok()
        .or_else(|| {
            std::env::var("UDB_LIVE_CDC_TESTS")
                .ok()
                .filter(|v| matches!(v.as_str(), "1" | "true" | "yes"))
                .map(|_| "postgres://udb:udb@localhost:55432/udb".to_string())
        })
}

/// Serialize the live CDC tests — they share the `udb_system` catalog tables.
fn live_cdc_db_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// Connect to the live Postgres and bootstrap the REAL UDB system catalog
/// (outbox, journal, DLQ, …) with the production DDL, or `None` when no live
/// DB is configured.
async fn live_cdc_pool() -> Option<PgPool> {
    let dsn = live_pg_dsn()?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(std::time::Duration::from_secs(10))
        .connect(&dsn)
        .await
        .unwrap_or_else(|err| panic!("connect live CDC postgres at {dsn}: {err}"));
    crate::runtime::system::ensure_system_catalog(&pool)
        .await
        .expect("ensure live UDB system catalog");
    Some(pool)
}

async fn insert_outbox_publishing_row(
    pool: &PgPool,
    event_id: Uuid,
    producer_epoch: i64,
    kafka_offset: Option<i64>,
) {
    sqlx::query(
        "INSERT INTO udb_system.outbox_events \
         (event_id, topic, partition_key, payload, delivery_state, publishing_started_at, producer_epoch, kafka_offset) \
         VALUES ($1, 'udb.cdc.live.indoubt.v1', 'live-test', '{}'::JSONB, 'publishing', NOW(), $2, $3)",
    )
    .bind(event_id)
    .bind(producer_epoch)
    .bind(kafka_offset)
    .execute(pool)
    .await
    .expect("insert publishing outbox row");
}

async fn outbox_delivery_state(pool: &PgPool, event_id: Uuid) -> String {
    sqlx::query_scalar("SELECT delivery_state FROM udb_system.outbox_events WHERE event_id = $1")
        .bind(event_id)
        .fetch_one(pool)
        .await
        .expect("read outbox delivery_state")
}

async fn delete_outbox_rows(pool: &PgPool, event_ids: &[Uuid]) {
    sqlx::query("DELETE FROM udb_system.outbox_events WHERE event_id = ANY($1)")
        .bind(event_ids)
        .execute(pool)
        .await
        .expect("clean up live outbox rows");
}

/// FIX-9C: the real per-event in-doubt reset — the exact function
/// `CdcEngine::reset_timed_out_publishing_row` calls when a delivery-timeout
/// drops an in-flight publish future — moves a `publishing` row back to
/// `pending` (no recorded offset), finalizes a commit-confirmed row as
/// `acked` (offset recorded), and never touches a row owned by a different
/// producer epoch. The periodic sweep (`reset_indoubt_publishing_rows`) then
/// recovers the prior-epoch row with matching semantics.
#[tokio::test]
#[ignore = "requires live Postgres: UDB_LIVE_CDC_TESTS=1 cargo test --lib cdc::live_tests -- --ignored --nocapture"]
async fn live_indoubt_reset_returns_publishing_row_to_pending() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let outbox_relation = CdcConfig::default().outbox_relation();
    let current_epoch = 7_i64;

    let dropped_id = Uuid::new_v4(); // in-flight future dropped, no offset
    let committed_id = Uuid::new_v4(); // commit confirmed before the drop
    let prior_epoch_id = Uuid::new_v4(); // owned by an older producer epoch
    insert_outbox_publishing_row(&pool, dropped_id, current_epoch, None).await;
    insert_outbox_publishing_row(&pool, committed_id, current_epoch, Some(42)).await;
    insert_outbox_publishing_row(&pool, prior_epoch_id, current_epoch - 1, None).await;

    // The publish-unproven row transitions publishing -> pending.
    let outcome = super::indoubt_recovery::reset_indoubt_publishing_row(
        &pool,
        &outbox_relation,
        dropped_id,
        current_epoch,
    )
    .await
    .expect("per-event in-doubt reset");
    assert_eq!(outcome, super::indoubt_recovery::IndoubtRowOutcome::Pending);
    assert_eq!(outbox_delivery_state(&pool, dropped_id).await, "pending");
    let started_at: Option<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT publishing_started_at FROM udb_system.outbox_events WHERE event_id = $1",
    )
    .bind(dropped_id)
    .fetch_one(&pool)
    .await
    .expect("read publishing_started_at");
    assert!(
        started_at.is_none(),
        "pending reset must clear publishing_started_at"
    );

    // A recorded kafka_offset is commit proof: finalize as acked, never
    // re-publish (would duplicate).
    let outcome = super::indoubt_recovery::reset_indoubt_publishing_row(
        &pool,
        &outbox_relation,
        committed_id,
        current_epoch,
    )
    .await
    .expect("per-event in-doubt ack");
    assert_eq!(outcome, super::indoubt_recovery::IndoubtRowOutcome::Acked);
    assert_eq!(outbox_delivery_state(&pool, committed_id).await, "acked");

    // A row stamped with a different producer epoch is not this caller's to
    // reset — the epoch-aware sweep owns it.
    let outcome = super::indoubt_recovery::reset_indoubt_publishing_row(
        &pool,
        &outbox_relation,
        prior_epoch_id,
        current_epoch,
    )
    .await
    .expect("per-event reset of foreign-epoch row");
    assert_eq!(
        outcome,
        super::indoubt_recovery::IndoubtRowOutcome::Untouched
    );
    assert_eq!(
        outbox_delivery_state(&pool, prior_epoch_id).await,
        "publishing"
    );

    // …and the startup/periodic sweep recovers it with the same
    // ack-vs-pending decision (no offset recorded -> pending).
    let swept = super::indoubt_recovery::reset_indoubt_publishing_rows(
        &pool,
        &outbox_relation,
        current_epoch,
        300,
        None,
    )
    .await
    .expect("epoch sweep");
    assert!(swept >= 1, "sweep should reset the prior-epoch row");
    assert_eq!(
        outbox_delivery_state(&pool, prior_epoch_id).await,
        "pending"
    );

    delete_outbox_rows(&pool, &[dropped_id, committed_id, prior_epoch_id]).await;
}

/// Build a CdcEngine for live tests. The broker address is unroutable on
/// purpose: rdkafka connects lazily and the paths under test fail (or
/// finish) before any Kafka I/O is needed.
fn live_engine(pool: PgPool, dsn: String, config: CdcConfig) -> CdcEngine {
    let metrics: std::sync::Arc<dyn MetricsRecorder> =
        std::sync::Arc::new(crate::metrics::NoopMetrics);
    #[cfg(feature = "redis")]
    {
        CdcEngine::new(pool, None, "127.0.0.1:1", dsn, metrics, config)
            .expect("build live CDC engine")
    }
    #[cfg(not(feature = "redis"))]
    {
        CdcEngine::new(pool, "127.0.0.1:1", dsn, metrics, config).expect("build live CDC engine")
    }
}

/// A stopping broker lets go of the delivery lock, so the next one delivers at once
/// instead of waiting until the lock is stale.
#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_a_stopped_tailer_hands_its_lock_over_at_once() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if crate::runtime::service::live_tests::support::live_lane_active() {
            panic!("the lock hand-over proof requires the CI Postgres DSN");
        }
        return;
    };
    let config = CdcConfig {
        journal_only: true,
        poll_interval_ms: 25,
        // A lock of its own: another tailer of this database is not disturbed.
        advisory_lock_key: i64::from(Uuid::new_v4().as_fields().0),
        ..CdcConfig::default()
    };
    let holder = async || {
        sqlx::query_scalar::<_, String>(&format!(
            "SELECT holder_host FROM {} \
             WHERE lock_key = $1 AND acquired_at > NOW() - INTERVAL '30 seconds'",
            config.lock_log_relation()
        ))
        .bind(config.advisory_lock_key)
        .fetch_optional(&pool)
        .await
        .expect("read the delivery lock")
    };
    for round in 0..3 {
        let engine = Arc::new(live_engine(
            pool.clone(),
            live_pg_dsn().unwrap(),
            config.clone(),
        ));
        let running = tokio::spawn({
            let engine = engine.clone();
            async move { engine.run_advisory_lock_loop().await }
        });
        // Far less than the 30 seconds after which a lock counts as stale.
        tokio::time::timeout(Duration::from_secs(10), async {
            while holder().await.is_none() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("round {round}: the next tailer takes the lock at once"));
        engine.stop_tailer().await;
        assert_eq!(holder().await, None, "round {round}: the lock is free");
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .expect("the lock loop ends")
            .expect("without a panic");
    }
    sqlx::query(&format!(
        "DELETE FROM {} WHERE lock_key = $1",
        config.lock_log_relation()
    ))
    .bind(config.advisory_lock_key)
    .execute(&pool)
    .await
    .expect("remove the test's lock");
}

/// Embedded delivery uses the real relay and durable replay journal without a
/// Kafka producer. A journal failure cannot broadcast or discard the outbox row.
#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_embedded_outbox_waits_for_durable_journal_before_delivery() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if crate::runtime::service::live_tests::support::live_lane_active() {
            panic!("embedded CDC proof requires the CI Postgres DSN");
        }
        return;
    };
    let config = CdcConfig {
        journal_only: true,
        // Retention is measured from published_at, which the journal keeps
        // immutable; a 1s TTL lets the acked row age for real.
        idempotency_ttl_secs: 1,
        poll_interval_ms: 25,
        ..CdcConfig::default()
    };
    let topic = format!("udb.cdc.live.embedded.{}.v1", Uuid::new_v4().simple());
    let policy = crate::runtime::system::SystemCatalogConfig::current().topic_policy_relation();
    sqlx::query(&format!(
        "INSERT INTO {policy} (topic, owning_project, owning_service, schema_uri, enabled) \
         VALUES ($1, 'default', 'embedded-cdc-live', '', TRUE)"
    ))
    .bind(&topic)
    .execute(&pool)
    .await
    .expect("allow embedded topic");
    let engine = Arc::new(live_engine(
        pool.clone(),
        live_pg_dsn().unwrap(),
        config.clone(),
    ));
    #[cfg(feature = "kafka")]
    assert!(
        engine.kafka_producer.is_none(),
        "embedded delivery constructs no Kafka producer"
    );
    engine.load_topic_policies().await.expect("load policies");
    let mut subscriber = engine.subscribe();
    let event_id = Uuid::new_v4();
    let payload = serde_json::json!({
        "event_id": event_id.to_string(), "event_type": topic,
        "correlation_id": event_id.to_string(), "document_id": "row-1",
        "tenant_id": "tenant-a", "project_id": "default",
        "timestamp": Utc::now().to_rfc3339(), "envelope_version": EVENT_ENVELOPE_VERSION,
        "payload": {"id": "row-1", "tenant_id": "tenant-a"}
    });
    let outbox = config.outbox_relation();
    let seq: i64 = sqlx::query_scalar(&format!(
        "INSERT INTO {outbox} (event_id, topic, partition_key, payload) \
         VALUES ($1, $2, 'row-1', $3) RETURNING event_seq"
    ))
    .bind(event_id)
    .bind(&topic)
    .bind(&payload)
    .fetch_one(&pool)
    .await
    .expect("enqueue outbox");
    let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
    let constraint = format!("embedded_journal_{}", event_id.simple());
    sqlx::query(&format!(
        "ALTER TABLE {journal} ADD CONSTRAINT {constraint} CHECK (event_id <> '{event_id}'::UUID)"
    ))
    .execute(&pool)
    .await
    .expect("force journal refusal");
    engine
        .process_journal_outbox_event(
            event_id,
            topic.clone(),
            "row-1".into(),
            payload,
            Utc::now(),
            seq,
        )
        .await;
    assert_eq!(outbox_delivery_state(&pool, event_id).await, "pending");
    assert!(matches!(
        subscriber.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    sqlx::query(&format!(
        "ALTER TABLE {journal} DROP CONSTRAINT {constraint}"
    ))
    .execute(&pool)
    .await
    .expect("restore journal");

    let tailer = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.tail_outbox().await })
    };
    let delivery = tokio::time::timeout(Duration::from_secs(10), subscriber.recv())
        .await
        .expect("embedded relay delivered within budget")
        .expect("event delivered");
    assert_eq!(delivery.event_id, event_id.to_string());
    let (stored, partition, offset): (serde_json::Value, Option<i32>, Option<i64>) =
        sqlx::query_as(&format!(
            "SELECT payload, kafka_partition, kafka_offset FROM {journal} WHERE event_id = $1"
        ))
        .bind(event_id)
        .fetch_one(&pool)
        .await
        .expect("delivery is already durably replayable");
    assert_eq!(stored["payload"]["id"], "row-1");
    assert_eq!(
        (partition, offset),
        (None, None),
        "journal delivery claims no Kafka ack"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let remaining: bool = sqlx::query_scalar(&format!(
                "SELECT EXISTS(SELECT 1 FROM {outbox} WHERE event_id = $1)"
            ))
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            if !remaining {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("outbox ack after durable delivery");
    tailer.abort();
    let _ = tailer.await;
    let state: String = sqlx::query_scalar(&format!(
        "SELECT delivery_state FROM {journal} WHERE event_id = $1"
    ))
    .bind(event_id)
    .fetch_one(&pool)
    .await
    .expect("read terminal journal state");
    assert_eq!(state, "acked", "journal-only rows participate in retention");
    // published_at is immutable (journal trigger), so wait past the age. The
    // sweep is scoped to this topic so other tests' rows are never touched.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let retention = JournalRetention {
        global_secs: Some(1),
        overrides: Vec::new(),
        only_topics: Some(topic.clone()),
    };
    let retained = |pool: PgPool, id: Uuid| {
        let journal = journal.clone();
        async move {
            sqlx::query_scalar::<_, bool>(&format!(
                "SELECT EXISTS(SELECT 1 FROM {journal} WHERE event_id = $1)"
            ))
            .bind(id)
            .fetch_one(&pool)
            .await
            .expect("check journal retention")
        }
    };
    engine
        .run_journal_retention_sweep_with(&retention)
        .await
        .expect("scoped retention sweep");
    assert!(
        retained(pool.clone(), event_id).await,
        "a topic's newest row stays as its resume point"
    );
    let newer = Uuid::new_v4();
    sqlx::query(&format!(
        "INSERT INTO {journal} (event_id, topic, partition_key, payload) VALUES ($1, $2, 'row-2', '{{}}'::JSONB)"
    ))
    .bind(newer)
    .bind(&topic)
    .execute(&pool)
    .await
    .expect("newer row on the topic");
    engine
        .run_journal_retention_sweep_with(&retention)
        .await
        .expect("scoped retention sweep");
    assert!(
        !retained(pool.clone(), event_id).await,
        "acknowledged journal-only delivery can be pruned"
    );
    assert!(retained(pool.clone(), newer).await);
    sqlx::query(&format!("DELETE FROM {journal} WHERE event_id = ANY($1)"))
        .bind([event_id, newer].as_slice())
        .execute(&pool)
        .await
        .expect("clean journal");
    sqlx::query(&format!("DELETE FROM {policy} WHERE topic = $1"))
        .bind(topic)
        .execute(&pool)
        .await
        .expect("clean topic policy");
}

/// Item 25: `route_to_dlq`'s failure path. When the durable Postgres DLQ
/// insert fails, the event must NOT be acked away — `route_to_dlq` returns
/// `false` and resets the outbox row to `pending` so the next poll retries
/// it after the operator fixes the DLQ. This calls the real
/// `CdcEngine::route_to_dlq`, forcing the insert failure by hiding the DLQ
/// table for the duration of the call.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires live Postgres: UDB_LIVE_CDC_TESTS=1 cargo test --lib cdc::live_tests -- --ignored --nocapture"]
async fn live_route_to_dlq_insert_failure_resets_row_to_pending() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let dsn = live_pg_dsn().expect("live dsn present when pool connected");
    // StateMachine mode so delivery_state transitions are tracked (the
    // 'pending' reset under test is a state-machine write).
    let config = CdcConfig {
        exactly_once_mode: CdcExactlyOnceMode::StateMachine,
        ..CdcConfig::default()
    };
    let engine = live_engine(pool.clone(), dsn, config);

    let event_id = Uuid::new_v4();
    insert_outbox_publishing_row(&pool, event_id, 0, None).await;

    // Force the durable DLQ insert to fail by renaming the table away for
    // the duration of the call (clean any leftover from an aborted run
    // first; `ensure_system_catalog` above recreated the canonical table).
    sqlx::query("DROP TABLE IF EXISTS udb_system.udb_cdc_dlq_events_hidden_live_test")
        .execute(&pool)
        .await
        .expect("drop leftover hidden DLQ table");
    sqlx::query(
        "ALTER TABLE udb_system.udb_cdc_dlq_events RENAME TO udb_cdc_dlq_events_hidden_live_test",
    )
    .execute(&pool)
    .await
    .expect("hide DLQ table");

    let routed = engine
        .route_to_dlq(
            event_id,
            serde_json::json!({
                "event_id": event_id.to_string(),
                "event_type": "udb.cdc.live.dlq.v1",
                "tenant_id": "live-test",
            }),
            "LiveTestForcedFailure",
            "live test: DLQ table hidden to force the insert failure",
        )
        .await;

    // Restore the table before asserting so a failed assert can't leave the
    // shared catalog broken for the next test.
    sqlx::query(
        "ALTER TABLE udb_system.udb_cdc_dlq_events_hidden_live_test RENAME TO udb_cdc_dlq_events",
    )
    .execute(&pool)
    .await
    .expect("restore DLQ table");

    assert!(
        !routed,
        "route_to_dlq must report failure when the durable DLQ insert fails"
    );
    assert_eq!(
        outbox_delivery_state(&pool, event_id).await,
        "pending",
        "a DLQ-routing failure must return the row to 'pending' for retry"
    );

    delete_outbox_rows(&pool, &[event_id]).await;
}

/// Insert one published journal row aged `age_secs` and return its id and
/// committed position.
async fn insert_aged_journal_row(
    pool: &PgPool,
    topic: &str,
    state: &str,
    age_secs: f64,
) -> (Uuid, i64) {
    let event_id = Uuid::new_v4();
    let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
    let position: i64 = sqlx::query_scalar(&format!(
        "INSERT INTO {journal} \
         (event_id, topic, partition_key, payload, published_at, delivery_state) \
         VALUES ($1, $2, 'live-test', $3::JSONB, NOW() - make_interval(secs => $4), $5) \
         RETURNING journal_position"
    ))
    .bind(event_id)
    .bind(topic)
    .bind(
        serde_json::json!({"tenant_id": "tenant-a", "project_id": "default", "payload": {}})
            .to_string(),
    )
    .bind(age_secs)
    .bind(state)
    .fetch_one(pool)
    .await
    .expect("insert live journal row");
    (event_id, position)
}

async fn journal_row_exists(pool: &PgPool, event_id: Uuid) -> bool {
    let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
    sqlx::query_scalar(&format!(
        "SELECT EXISTS(SELECT 1 FROM {journal} WHERE event_id = $1)"
    ))
    .bind(event_id)
    .fetch_one(pool)
    .await
    .expect("check live journal row")
}

/// Retention against a live journal. Published and acked rows past the age
/// are pruned; dead-lettered rows and each topic's newest row stay. A topic
/// override prunes sooner, but never past the position of a named consumer that
/// is still acknowledging, and the durable head never moves backward. Every pass
/// is scoped to this test's topics so concurrent tests' rows are untouched.
#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_journal_retention_keeps_topic_heads_dlq_and_consumer_floor() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if crate::runtime::service::live_tests::support::live_lane_active() {
            panic!("journal retention proof requires the CI Postgres DSN");
        }
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let engine = live_engine(pool.clone(), live_pg_dsn().unwrap(), CdcConfig::default());
    let catalog = crate::runtime::system::SystemCatalogConfig::current();
    let run = Uuid::new_v4().simple().to_string();
    let scope = format!("udb.cdc.live.retention.{run}.*");
    let events_topic = format!("udb.cdc.live.retention.{run}.events.v1");
    let quiet_topic = format!("udb.cdc.live.retention.{run}.quiet.v1");
    let lock_topic = format!("udb.cdc.live.retention.{run}.lock.acquired.v1");
    const DAY: f64 = 86_400.0;
    const HOUR: f64 = 3_600.0;

    let (quiet_only, _) =
        insert_aged_journal_row(&pool, &quiet_topic, "published", 8.0 * DAY).await;
    let (old_published, _) =
        insert_aged_journal_row(&pool, &events_topic, "published", 8.0 * DAY).await;
    let (old_acked, _) = insert_aged_journal_row(&pool, &events_topic, "acked", 8.0 * DAY).await;
    let (old_dlq, _) = insert_aged_journal_row(&pool, &events_topic, "dlq", 8.0 * DAY).await;
    let (recent, _) = insert_aged_journal_row(&pool, &events_topic, "published", DAY).await;
    let (lock_ancient, _) =
        insert_aged_journal_row(&pool, &lock_topic, "published", 8.0 * DAY).await;
    let (lock_old, lock_old_position) =
        insert_aged_journal_row(&pool, &lock_topic, "published", 2.0 * HOUR).await;
    let (lock_recent, _) = insert_aged_journal_row(&pool, &lock_topic, "published", 600.0).await;
    let (lock_newest, _) = insert_aged_journal_row(&pool, &lock_topic, "published", 0.0).await;

    // A named consumer of the lock topic that has not yet acked past the 2h row.
    let cursors = catalog.cdc_consumer_cursors_relation();
    let tenant = format!("retention-{run}");
    sqlx::query(&format!(
        "INSERT INTO {cursors} (tenant_id, project_id, consumer_name, topic_pattern, last_event_id, owner_identity, last_published_at, last_journal_position, acked_at) \
         VALUES ($1, 'default', 'retention-floor', $2, $3, 'user:retention-test', 'epoch', $4, NOW())"
    ))
    .bind(&tenant)
    .bind(&lock_topic)
    .bind(Uuid::nil())
    .bind(lock_old_position - 1)
    .execute(&pool)
    .await
    .expect("named consumer below the 2h lock row");

    let head_before = super::journal::head(&pool, &catalog).await.expect("head");
    let retention = JournalRetention {
        global_secs: Some(7 * 86_400),
        overrides: vec![(lock_topic.clone(), 3_600)],
        only_topics: Some(scope.clone()),
    };
    engine
        .run_journal_retention_sweep_with(&retention)
        .await
        .expect("retention sweep");

    assert!(
        !journal_row_exists(&pool, old_published).await,
        "8d published row is pruned"
    );
    assert!(
        !journal_row_exists(&pool, old_acked).await,
        "8d acked row is pruned"
    );
    assert!(
        journal_row_exists(&pool, old_dlq).await,
        "dead-lettered rows survive retention"
    );
    assert!(
        journal_row_exists(&pool, recent).await,
        "a row inside retention survives"
    );
    assert!(
        journal_row_exists(&pool, quiet_only).await,
        "a topic's newest row survives as its resume point"
    );
    assert!(
        !journal_row_exists(&pool, lock_ancient).await,
        "global retention applies whatever the consumer floor"
    );
    assert!(
        journal_row_exists(&pool, lock_old).await,
        "the override never prunes past a live named consumer"
    );
    assert!(
        journal_row_exists(&pool, lock_recent).await,
        "inside the override age"
    );
    assert!(journal_row_exists(&pool, lock_newest).await);

    sqlx::query(&format!("DELETE FROM {cursors} WHERE tenant_id = $1"))
        .bind(&tenant)
        .execute(&pool)
        .await
        .expect("remove the named consumer");
    engine
        .run_journal_retention_sweep_with(&retention)
        .await
        .expect("retention sweep");
    assert!(
        !journal_row_exists(&pool, lock_old).await,
        "without a consumer behind it the 2h lock row passes the 1h override"
    );
    assert!(journal_row_exists(&pool, lock_recent).await);
    assert!(journal_row_exists(&pool, lock_newest).await);
    let head_after = super::journal::head(&pool, &catalog).await.expect("head");
    assert!(
        head_after >= head_before,
        "retention never moves the durable head"
    );

    let journal = catalog.cdc_journal_relation();
    sqlx::query(&format!("DELETE FROM {journal} WHERE event_id = ANY($1)"))
        .bind(
            [
                quiet_only,
                old_published,
                old_acked,
                old_dlq,
                recent,
                lock_ancient,
                lock_old,
                lock_recent,
                lock_newest,
            ]
            .as_slice(),
        )
        .execute(&pool)
        .await
        .expect("clean up live journal rows");
}

/// A subscriber of a quiet topic on a busy journal reads only its topic's rows:
/// from cursor 0 the poll returns the two quiet rows, not the noise between
/// them, ends at the committed head, and the planner serves the pattern from
/// the topic index.
#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_quiet_topic_poll_reads_only_its_topic_rows() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if crate::runtime::service::live_tests::support::live_lane_active() {
            panic!("quiet topic proof requires the CI Postgres DSN");
        }
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let catalog = crate::runtime::system::SystemCatalogConfig::current_arc();
    let journal = catalog.cdc_journal_relation();
    let run = Uuid::new_v4().simple().to_string();
    let noise_topic = format!("udb.cdc.live.noise.{run}.v1");
    let quiet_pattern = format!("udb.cdc.live.quiet.{run}.*");
    let quiet_topic = format!("udb.cdc.live.quiet.{run}.orders.v1");

    let (first, _) = insert_aged_journal_row(&pool, &quiet_topic, "published", 0.0).await;
    sqlx::query(&format!(
        "INSERT INTO {journal} (event_id, topic, partition_key, payload) \
         SELECT gen_random_uuid(), $1, 'noise', '{{}}'::JSONB FROM generate_series(1, 5000)"
    ))
    .bind(&noise_topic)
    .execute(&pool)
    .await
    .expect("busy journal noise");
    let (second, _) = insert_aged_journal_row(&pool, &quiet_topic, "published", 0.0).await;

    let tail = super::engine_tail::JournalTail::new(catalog.clone(), &quiet_pattern, 1_000);
    let snapshot = TopicPolicySnapshot {
        policies: Vec::new(),
        generation: 0,
        loaded_at_unix: 0,
        available: true,
    };
    let mut cursor = 0i64;
    let mut seen = std::collections::HashSet::new();
    let mut order = std::collections::VecDeque::new();
    let outcome = super::engine_tail::cdc_journal_poll(
        &pool,
        &tail,
        &mut cursor,
        &WildMatch::new(&quiet_pattern),
        "",
        "",
        true,
        &snapshot,
        &mut seen,
        &mut order,
        1_024,
    )
    .await
    .expect("quiet topic poll");
    assert_eq!(outcome.scanned, 2, "only the quiet topic's rows are read");
    let ids: Vec<_> = outcome
        .envelopes
        .iter()
        .map(|e| e.event_id.clone())
        .collect();
    assert_eq!(ids, vec![first.to_string(), second.to_string()]);
    let reached = outcome.reached.expect("a short page reaches the head");
    assert_eq!(cursor, reached);
    assert!(reached >= outcome.envelopes[1].journal_position);

    sqlx::query(&format!("ANALYZE {journal}"))
        .execute(&pool)
        .await
        .expect("analyze journal");
    let explain_sql = format!("EXPLAIN {}", tail.sql);
    let mut explain = sqlx::query_scalar::<_, String>(&explain_sql)
        .bind(0i64)
        .bind(reached);
    for value in &tail.binds {
        explain = explain.bind(value);
    }
    let plan = explain
        .fetch_all(&pool)
        .await
        .expect("explain tail")
        .join("\n");
    assert!(
        plan.contains("udb_cdc_topic_"),
        "the quiet-topic poll must use a topic index:\n{plan}"
    );

    sqlx::query(&format!("DELETE FROM {journal} WHERE topic = ANY($1)"))
        .bind([noise_topic, quiet_topic].as_slice())
        .execute(&pool)
        .await
        .expect("clean up live journal rows");
}

async fn open_progress_stream(
    engine: &CdcEngine,
    topic: &str,
    since_event_id: Option<String>,
) -> Pin<Box<dyn tokio_stream::Stream<Item = Result<CdcEnvelope, tonic::Status>> + Send>> {
    engine
        .stream_cdc_with_cursor(
            vec!["udb:admin".to_string(), "udb:cdc:read".to_string()],
            topic.to_string(),
            since_event_id,
            Some("tenant-a".to_string()),
            Some("default".to_string()),
            None,
            CdcStreamOptions {
                progress_markers: true,
            },
        )
        .await
        .expect("open progress stream")
}

async fn next_progress_item(
    stream: &mut Pin<
        Box<dyn tokio_stream::Stream<Item = Result<CdcEnvelope, tonic::Status>> + Send>,
    >,
) -> CdcEnvelope {
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio_stream::StreamExt::next(stream),
    )
    .await
    .expect("stream item within five seconds")
    .expect("stream stays open")
    .expect("stream item is ok")
}

/// A progress marker reports the committed head after replay, and its token
/// resumes a later stream even after the rows around it were deleted.
#[tokio::test]
#[ignore = "requires live Postgres; CI runs every ignored lib test"]
async fn live_progress_marker_reports_head_and_resumes_after_retention() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if crate::runtime::service::live_tests::support::live_lane_active() {
            panic!("progress marker proof requires the CI Postgres DSN");
        }
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let catalog = crate::runtime::system::SystemCatalogConfig::current();
    let topic = format!("udb.cdc.live.progress.{}.v1", Uuid::new_v4().simple());
    let policy = catalog.topic_policy_relation();
    sqlx::query(&format!(
        "INSERT INTO {policy} (topic, owning_project, owning_service, schema_uri, enabled) \
         VALUES ($1, 'default', 'progress-cdc-live', '', TRUE)"
    ))
    .bind(&topic)
    .execute(&pool)
    .await
    .expect("allow progress topic");
    let engine = live_engine(pool.clone(), live_pg_dsn().unwrap(), CdcConfig::default());
    engine.load_topic_policies().await.expect("load policies");

    let (before, before_position) = insert_aged_journal_row(&pool, &topic, "published", 0.0).await;
    let head_before = super::journal::head(&pool, &catalog).await.expect("head");
    let mut stream = open_progress_stream(&engine, &topic, None).await;
    let marker = next_progress_item(&mut stream).await;
    drop(stream);
    let head_after = super::journal::head(&pool, &catalog).await.expect("head");
    assert!(
        marker.progress_only,
        "a fresh stream reports where replay ended"
    );
    assert_eq!(marker.topic, super::journal::PROGRESS_TOPIC);
    assert!(
        (head_before..=head_after).contains(&marker.journal_position),
        "the marker carries the committed head: {} not in {head_before}..={head_after}",
        marker.journal_position
    );
    assert!(marker.journal_position >= before_position);
    let token = Uuid::parse_str(&marker.event_id).expect("marker id is a UUID");
    assert_eq!(
        super::journal::decode_progress_token(&token),
        Some(marker.journal_position)
    );

    // Retention removed this topic's rows; the token needs no row to resume.
    let journal = catalog.cdc_journal_relation();
    sqlx::query(&format!("DELETE FROM {journal} WHERE topic = $1"))
        .bind(&topic)
        .execute(&pool)
        .await
        .expect("simulate retention");
    assert!(!journal_row_exists(&pool, before).await);
    let mut resumed = open_progress_stream(&engine, &topic, Some(marker.event_id.clone())).await;
    let (after, _) = insert_aged_journal_row(&pool, &topic, "published", 0.0).await;
    let delivered = loop {
        let item = next_progress_item(&mut resumed).await;
        if !item.progress_only {
            break item;
        }
        assert!(item.journal_position >= marker.journal_position);
    };
    assert_eq!(delivered.event_id, after.to_string());
    assert!(delivered.journal_position > marker.journal_position);
    drop(resumed);

    sqlx::query(&format!("DELETE FROM {journal} WHERE topic = $1"))
        .bind(&topic)
        .execute(&pool)
        .await
        .expect("clean up live journal rows");
    sqlx::query(&format!("DELETE FROM {policy} WHERE topic = $1"))
        .bind(&topic)
        .execute(&pool)
        .await
        .expect("clean topic policy");
}

/// The cross-replica LiveQuery tail: `journal_head_event_id` anchors a new
/// subscriber at the journal head, and `journal_scan_for_scope` then returns
/// only the subscriber's tenant's LATER events while advancing the cursor past
/// every scanned row (foreign-tenant rows included), so a busy shared topic
/// never pins the cursor.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires live Postgres: UDB_LIVE_CDC_TESTS=1 cargo test --lib cdc::live_tests -- --ignored --nocapture"]
async fn live_journal_tail_anchors_at_head_and_scopes_by_tenant() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let dsn = live_pg_dsn().expect("live dsn present when pool connected");
    let engine = live_engine(pool.clone(), dsn, CdcConfig::default());
    let topic = format!("udb.cdc.live.tail.{}.v1", Uuid::new_v4().simple());

    async fn journal(pool: &PgPool, topic: &str, tenant: &str, age_secs: f64) -> Uuid {
        let event_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO udb_system.udb_cdc_event_journal \
             (event_id, topic, partition_key, payload, published_at, delivery_state) \
             VALUES ($1, $2, 'live-test', $3::JSONB, \
                     NOW() - make_interval(secs => $4), 'published')",
        )
        .bind(event_id)
        .bind(topic)
        .bind(
            serde_json::json!({"tenant_id": tenant, "project_id": "default", "payload": {}})
                .to_string(),
        )
        .bind(age_secs)
        .execute(pool)
        .await
        .expect("insert live journal row");
        event_id
    }

    // History from before the subscription.
    let before = journal(&pool, &topic, "tenant-a", 60.0).await;
    let head = engine
        .journal_head_event_id(&topic)
        .await
        .expect("journal head readable")
        .expect("topic has a head");
    assert_eq!(head, before.to_string());

    // After subscribing: one foreign-tenant event, then the subscriber's own.
    let foreign = journal(&pool, &topic, "tenant-b", 30.0).await;
    let own = journal(&pool, &topic, "tenant-a", 10.0).await;

    let (events, last_scanned) = engine
        .journal_scan_for_scope(&topic, "tenant-a", "default", &head, 100)
        .await;
    let ids: Vec<_> = events.iter().map(|e| e.event_id.clone()).collect();
    assert_eq!(
        ids,
        vec![own.to_string()],
        "only tenant-a's post-head event"
    );
    assert_eq!(last_scanned, Some(own.to_string()));

    // Polling again from the advanced cursor yields nothing new.
    let (again, unchanged) = engine
        .journal_scan_for_scope(&topic, "tenant-a", "default", &own.to_string(), 100)
        .await;
    assert!(again.is_empty());
    assert_eq!(unchanged, None);

    sqlx::query("DELETE FROM udb_system.udb_cdc_event_journal WHERE event_id = ANY($1)")
        .bind([before, foreign, own].as_slice())
        .execute(&pool)
        .await
        .expect("clean up live journal rows");
}

/// Brokers for the live tail test: CI's live lane exports
/// `UDB_INTEGRATION_KAFKA_BROKERS`.
#[cfg(feature = "kafka")]
fn live_kafka_brokers() -> String {
    std::env::var("UDB_INTEGRATION_KAFKA_BROKERS")
        .or_else(|_| std::env::var("UDB_KAFKA_BROKERS"))
        .unwrap_or_else(|_| "localhost:59192".to_string())
}

/// Create `topic` (1 partition, RF 1) so the produce does not depend on broker
/// auto-creation.
#[cfg(feature = "kafka")]
async fn ensure_live_kafka_topic(brokers: &str, topic: &str) {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;

    let admin: AdminClient<DefaultClientContext> = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap_or_else(|err| panic!("create Kafka admin client for {brokers}: {err}"));
    match admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
    {
        Ok(results) => {
            for result in results {
                if let Err((name, code)) = result
                    && !format!("{code:?}").contains("TopicAlreadyExists")
                {
                    panic!("create Kafka topic {name} failed: {code:?}");
                }
            }
        }
        Err(err) => panic!("create Kafka topic {topic} request failed: {err}"),
    }
}

/// Records every UPDATE of one outbox row, so a test can count the row versions
/// its delivery leaves behind. The relation is dropped by `finish`.
struct OutboxUpdateLog {
    name: String,
}

impl OutboxUpdateLog {
    async fn start(pool: &PgPool, event_id: Uuid) -> Self {
        let name = format!("live_outbox_updates_{}", event_id.simple());
        for sql in [
            format!("CREATE TABLE udb_system.{name} (seq BIGSERIAL, state TEXT NOT NULL)"),
            format!(
                "CREATE FUNCTION udb_system.{name}() RETURNS TRIGGER LANGUAGE plpgsql AS \
                 'BEGIN INSERT INTO udb_system.{name} (state) VALUES (NEW.delivery_state); RETURN NEW; END;'"
            ),
            format!(
                "CREATE TRIGGER {name} AFTER UPDATE ON udb_system.outbox_events FOR EACH ROW \
                 WHEN (OLD.event_id = '{event_id}'::UUID) EXECUTE FUNCTION udb_system.{name}()"
            ),
        ] {
            sqlx::query(&sql)
                .execute(pool)
                .await
                .unwrap_or_else(|err| panic!("record outbox updates: {err}"));
        }
        Self { name }
    }

    async fn finish(self, pool: &PgPool) -> Vec<String> {
        let name = self.name;
        let states =
            sqlx::query_scalar(&format!("SELECT state FROM udb_system.{name} ORDER BY seq"))
                .fetch_all(pool)
                .await
                .expect("read recorded outbox updates");
        for sql in [
            format!("DROP TRIGGER {name} ON udb_system.outbox_events"),
            format!("DROP FUNCTION udb_system.{name}()"),
            format!("DROP TABLE udb_system.{name}"),
        ] {
            sqlx::query(&sql)
                .execute(pool)
                .await
                .expect("drop the outbox update log");
        }
        states
    }
}

/// Each state update of an outbox row leaves a dead row. Journal-only delivery
/// makes none, also when it finishes a row whose journal entry an interrupted
/// attempt already wrote; tracked Kafka delivery makes one after the publish.
/// The row is still deleted and the journal still acknowledged every time.
#[tokio::test]
#[ignore = "requires live Postgres: UDB_LIVE_CDC_TESTS=1 cargo test --lib cdc::live_tests -- --ignored --nocapture"]
async fn live_outbox_delivery_makes_only_the_updates_recovery_needs() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if crate::runtime::service::live_tests::support::live_lane_active() {
            panic!("the outbox update proof requires the CI Postgres DSN");
        }
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let dsn = live_pg_dsn().expect("live dsn present when pool connected");
    let catalog = crate::runtime::system::SystemCatalogConfig::current();
    let journal = catalog.cdc_journal_relation();
    let policy = catalog.topic_policy_relation();
    let topic = format!("udb.cdc.live.updates.{}.v1", Uuid::new_v4().simple());
    sqlx::query(&format!(
        "INSERT INTO {policy} (topic, owning_project, owning_service, schema_uri, enabled) \
         VALUES ($1, 'default', 'outbox-updates-live', '', TRUE)"
    ))
    .bind(&topic)
    .execute(&pool)
    .await
    .expect("allow the topic");

    let enqueue = || {
        let (pool, topic) = (pool.clone(), topic.clone());
        async move {
            let event_id = Uuid::new_v4();
            let payload = serde_json::json!({
                "event_id": event_id.to_string(), "event_type": topic,
                "correlation_id": event_id.to_string(), "document_id": "row-1",
                "tenant_id": "tenant-a", "project_id": "default",
                "timestamp": Utc::now().to_rfc3339(), "envelope_version": EVENT_ENVELOPE_VERSION,
                "payload": {"id": "row-1", "tenant_id": "tenant-a"}
            });
            let seq: i64 = sqlx::query_scalar(
                "INSERT INTO udb_system.outbox_events (event_id, topic, partition_key, payload) \
                 VALUES ($1, $2, 'row-1', $3) RETURNING event_seq",
            )
            .bind(event_id)
            .bind(&topic)
            .bind(&payload)
            .fetch_one(&pool)
            .await
            .expect("enqueue outbox row");
            (event_id, payload, seq)
        }
    };
    // (rows left in the outbox, journal state, recorded Kafka offset)
    let outcome = |event_id: Uuid| {
        let (pool, journal) = (pool.clone(), journal.clone());
        async move {
            let left: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM udb_system.outbox_events WHERE event_id = $1",
            )
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .expect("count outbox rows");
            let (state, offset): (String, Option<i64>) = sqlx::query_as(&format!(
                "SELECT delivery_state, kafka_offset FROM {journal} WHERE event_id = $1"
            ))
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .expect("read the journal row");
            (left, state, offset)
        }
    };

    let embedded = live_engine(
        pool.clone(),
        dsn.clone(),
        CdcConfig {
            journal_only: true,
            ..CdcConfig::default()
        },
    );
    embedded.load_topic_policies().await.expect("load policies");
    let mut event_ids = Vec::new();
    for interrupted in [false, true] {
        let (event_id, payload, seq) = enqueue().await;
        event_ids.push(event_id);
        if interrupted {
            // The process stopped between the journal commit and the ack.
            embedded
                .publish_to_journal(event_id, &topic, "row-1", &payload.to_string(), None, None)
                .await
                .expect("journal the event");
        }
        let updates = OutboxUpdateLog::start(&pool, event_id).await;
        embedded
            .process_journal_outbox_event(
                event_id,
                topic.clone(),
                "row-1".into(),
                payload,
                Utc::now(),
                seq,
            )
            .await;
        let updates = updates.finish(&pool).await;
        assert!(updates.is_empty(), "interrupted={interrupted}: {updates:?}");
        assert_eq!(
            outcome(event_id).await,
            (0, "acked".to_string(), None),
            "interrupted={interrupted}"
        );
    }

    // The part of tracked Kafka delivery after the broker confirmed the
    // publish. It needs no Kafka connection.
    #[cfg(feature = "kafka")]
    {
        let tracked = live_engine(
            pool.clone(),
            dsn,
            CdcConfig {
                exactly_once_mode: CdcExactlyOnceMode::StateMachine,
                ..CdcConfig::default()
            },
        );
        let (event_id, payload, seq) = enqueue().await;
        event_ids.push(event_id);
        let updates = OutboxUpdateLog::start(&pool, event_id).await;
        tracked
            .finish_published_event(
                event_id,
                &topic,
                "row-1",
                &payload.to_string(),
                Utc::now(),
                seq,
                0,
                5,
            )
            .await;
        assert_eq!(updates.finish(&pool).await, ["published"]);
        assert_eq!(
            outcome(event_id).await,
            (0, "acked".to_string(), Some(5)),
            "the Kafka offset stays in the journal"
        );
    }

    sqlx::query(&format!("DELETE FROM {journal} WHERE event_id = ANY($1)"))
        .bind(&event_ids)
        .execute(&pool)
        .await
        .expect("clean up journal rows");
    sqlx::query(&format!("DELETE FROM {policy} WHERE topic = $1"))
        .bind(&topic)
        .execute(&pool)
        .await
        .expect("clean up the topic policy");
}

/// The bootstrap gives a new and an existing outbox the earlier vacuum without
/// rewriting the table or waiting for a writer, and leaves a value an operator
/// set, for either half of the vacuum threshold, as it is.
#[tokio::test]
#[ignore = "requires live Postgres: UDB_LIVE_CDC_TESTS=1 cargo test --lib cdc::live_tests -- --ignored --nocapture"]
async fn live_outbox_autovacuum_is_set_without_rewrite_and_keeps_operator_values() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if crate::runtime::service::live_tests::support::live_lane_active() {
            panic!("the outbox autovacuum proof requires the CI Postgres DSN");
        }
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    const OURS: &str = "autovacuum_vacuum_scale_factor=0.01";
    let options = |relation: String| {
        let pool = pool.clone();
        async move {
            let options: Option<Vec<String>> = sqlx::query_scalar(
                "SELECT reloptions FROM pg_class WHERE oid = to_regclass($1)::OID",
            )
            .bind(relation)
            .fetch_one(&pool)
            .await
            .expect("read storage parameters");
            options.unwrap_or_default()
        }
    };
    assert!(
        options(CdcConfig::default().outbox_relation())
            .await
            .iter()
            .any(|option| option == OURS),
        "the real bootstrap sets the parameter"
    );

    let schema = format!("outbox_vacuum_{}", Uuid::new_v4().simple());
    let config = crate::runtime::system::SystemCatalogConfig::with_schema(&schema);
    let relation = config.cdc.outbox_relation();
    let create = format!("CREATE TABLE IF NOT EXISTS {relation} (");
    let create = config
        .system_catalog_ddl()
        .into_iter()
        .find(|sql| sql.starts_with(&create))
        .expect("outbox DDL");
    for sql in [format!("CREATE SCHEMA {}", qi(&schema)), create] {
        sqlx::query(&sql)
            .execute(&pool)
            .await
            .expect("create an outbox from before the setting");
    }
    let statement = crate::runtime::system::outbox_autovacuum_statement(&relation);
    let file_node = || {
        let (pool, relation) = (pool.clone(), relation.clone());
        async move {
            sqlx::query_scalar::<_, i64>("SELECT pg_relation_filenode(to_regclass($1))::BIGINT")
                .bind(relation)
                .fetch_one(&pool)
                .await
                .expect("read the table file")
        }
    };
    let before = file_node().await;

    // An open writer does not hold the setting up.
    let mut writer = pool.begin().await.expect("begin writer");
    sqlx::query(&format!(
        "INSERT INTO {relation} (event_id, topic, payload) VALUES ($1, 'udb.live.v1', '{{}}')"
    ))
    .bind(Uuid::new_v4())
    .execute(&mut *writer)
    .await
    .expect("write to the outbox");
    let mut bootstrap = pool.begin().await.expect("begin bootstrap");
    sqlx::query("SET LOCAL lock_timeout = '3s'")
        .execute(&mut *bootstrap)
        .await
        .expect("bound the lock wait");
    sqlx::query(&statement)
        .execute(&mut *bootstrap)
        .await
        .expect("set the parameter beside an open writer");
    // Nor does the uncommitted setting hold the writer up.
    sqlx::query("SET LOCAL lock_timeout = '3s'")
        .execute(&mut *writer)
        .await
        .expect("bound the writer's lock wait");
    sqlx::query(&format!("DELETE FROM {relation}"))
        .execute(&mut *writer)
        .await
        .expect("write beside the uncommitted setting");
    writer.commit().await.expect("commit writer");
    bootstrap.commit().await.expect("commit bootstrap");
    assert_eq!(options(relation.clone()).await, [OURS]);

    // (what an operator does, what the next two starts leave)
    for (change, expected) in [
        (
            "SET (autovacuum_vacuum_scale_factor = 0.3)",
            "autovacuum_vacuum_scale_factor=0.3",
        ),
        (
            "SET (autovacuum_vacuum_threshold = 7)",
            "autovacuum_vacuum_threshold=7",
        ),
        ("SET (fillfactor = 100)", OURS),
    ] {
        for sql in [
            format!(
                "ALTER TABLE {relation} RESET (autovacuum_vacuum_scale_factor, autovacuum_vacuum_threshold)"
            ),
            format!("ALTER TABLE {relation} {change}"),
        ] {
            sqlx::query(&sql)
                .execute(&pool)
                .await
                .expect("operator change");
        }
        for _ in 0..2 {
            sqlx::query(&statement)
                .execute(&pool)
                .await
                .expect("a later start");
        }
        let vacuum: Vec<String> = options(relation.clone())
            .await
            .into_iter()
            .filter(|option| option.starts_with("autovacuum_"))
            .collect();
        assert_eq!(vacuum, [expected], "after {change}");
    }
    assert_eq!(file_node().await, before, "no table rewrite");

    sqlx::query(&format!("DROP SCHEMA {} CASCADE", qi(&schema)))
        .execute(&pool)
        .await
        .expect("drop the test schema");
}

/// D14: the production tail loop itself — `CdcEngine::tail_outbox`, the relay
/// the leader runs — drains a PENDING outbox row to Kafka, journals it (the
/// replay / cross-replica LiveQuery source) and acks the outbox row. Until
/// this test only the per-event helpers were exercised, never the loop.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires live Postgres + Kafka (CI live lane: UDB_INTEGRATION_PG_DSN + UDB_INTEGRATION_KAFKA_BROKERS) -- --ignored"]
async fn live_tail_outbox_publishes_journals_and_acks_a_pending_row() {
    let _guard = live_cdc_db_lock().lock().await;
    let Some(pool) = live_cdc_pool().await else {
        if std::env::var("UDB_LIVE_AUTH_TESTS").is_ok_and(|v| v.trim() == "1") {
            panic!(
                "UDB_LIVE_AUTH_TESTS=1 but no live CDC Postgres DSN is set \
                 (UDB_LIVE_CDC_PG_DSN / UDB_LIVE_NATIVE_PG_DSN / UDB_INTEGRATION_PG_DSN)"
            );
        }
        eprintln!("{LIVE_GATE_HINT}");
        return;
    };
    let dsn = live_pg_dsn().expect("live dsn present when pool connected");
    let brokers = live_kafka_brokers();
    let topic = format!("udb.cdc.live.tail.{}.v1", Uuid::new_v4().simple());
    ensure_live_kafka_topic(&brokers, &topic).await;

    // The tail only publishes topics the active topic policy allows once any
    // policy exists (other live tests leave some behind), so allow this one.
    let policy_relation =
        crate::runtime::system::SystemCatalogConfig::current().topic_policy_relation();
    sqlx::query(&format!(
        "INSERT INTO {policy_relation} (topic, owning_project, owning_service, schema_uri, enabled) \
         VALUES ($1, 'default', 'cdc-live-tail', '', TRUE) \
         ON CONFLICT (topic) DO UPDATE SET enabled = TRUE, updated_at = NOW()"
    ))
    .bind(&topic)
    .execute(&pool)
    .await
    .expect("allow the live tail topic");

    let config = CdcConfig::default();
    let outbox = config.outbox_relation();
    let metrics: std::sync::Arc<dyn MetricsRecorder> =
        std::sync::Arc::new(crate::metrics::NoopMetrics);
    #[cfg(feature = "redis")]
    let engine = CdcEngine::new(pool.clone(), None, &brokers, dsn, metrics, config)
        .expect("build live CDC engine against real Kafka");
    #[cfg(not(feature = "redis"))]
    let engine = CdcEngine::new(pool.clone(), &brokers, dsn, metrics, config)
        .expect("build live CDC engine against real Kafka");
    engine
        .load_topic_policies()
        .await
        .expect("load live topic policies");
    let engine = std::sync::Arc::new(engine);

    let event_id = Uuid::new_v4();
    let payload = serde_json::json!({
        "event_id": event_id.to_string(),
        "event_type": topic,
        "envelope_version": 2,
        "correlation_id": format!("cdc-tail:{event_id}"),
        "document_id": "row-1",
        "tenant_id": "tenant-a",
        "project_id": "default",
        "timestamp": Utc::now().to_rfc3339(),
        "payload": {"id": "row-1", "tenant_id": "tenant-a"}
    });
    sqlx::query(&format!(
        "INSERT INTO {outbox} (event_id, topic, partition_key, payload, created_at) \
         VALUES ($1, $2, 'row-1', $3::JSONB, NOW())"
    ))
    .bind(event_id)
    .bind(&topic)
    .bind(payload.to_string())
    .execute(&pool)
    .await
    .expect("insert pending outbox row");

    let tailer = {
        let engine = engine.clone();
        tokio::spawn(async move {
            if let Err(err) = engine.tail_outbox().await {
                eprintln!("tail_outbox exited: {err}");
            }
        })
    };

    let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let (journal_state, outbox_state) = loop {
        let journal_state: Option<String> = sqlx::query_scalar(&format!(
            "SELECT delivery_state FROM {journal} WHERE event_id = $1"
        ))
        .bind(event_id)
        .fetch_optional(&pool)
        .await
        .expect("read journal row");
        let outbox_state: Option<String> = sqlx::query_scalar(&format!(
            "SELECT delivery_state FROM {outbox} WHERE event_id = $1"
        ))
        .bind(event_id)
        .fetch_optional(&pool)
        .await
        .expect("read outbox row");
        let acked = outbox_state
            .as_deref()
            .is_none_or(|state| matches!(state, "published" | "acked"));
        if (journal_state.is_some() && acked) || std::time::Instant::now() >= deadline {
            break (journal_state, outbox_state);
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    tailer.abort();

    let dlq: Option<String> = sqlx::query_scalar(
        "SELECT error_message FROM udb_system.udb_cdc_dlq_events WHERE event_id = $1",
    )
    .bind(event_id)
    .fetch_optional(&pool)
    .await
    .unwrap_or(None);
    assert_eq!(dlq, None, "the tail routed the event to the DLQ");
    assert!(
        matches!(journal_state.as_deref(), Some("published" | "acked")),
        "tail_outbox must journal the published event, got journal {journal_state:?} \
         (outbox state: {outbox_state:?})"
    );
    assert!(
        outbox_state
            .as_deref()
            .is_none_or(|state| matches!(state, "published" | "acked")),
        "tail_outbox must ack the outbox row after publishing, got {outbox_state:?}"
    );

    let _ = sqlx::query(&format!("DELETE FROM {outbox} WHERE event_id = $1"))
        .bind(event_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query(&format!("DELETE FROM {journal} WHERE event_id = $1"))
        .bind(event_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query(&format!("DELETE FROM {policy_relation} WHERE topic = $1"))
        .bind(&topic)
        .execute(&pool)
        .await;
}

mod journal_prefix_controls {
    use super::*;
    use crate::runtime::system::SystemCatalogConfig;
    use sqlx::Executor as _;

    async fn legacy_catalog(pool: &PgPool) -> SystemCatalogConfig {
        let schema = format!("prefix_{}$udb_prefix$'\"", Uuid::new_v4().simple());
        let mut config = SystemCatalogConfig::with_schema(&schema);
        config.cdc_journal_table = "journal$udb_allocate$'\".history".into();
        sqlx::query(&format!("CREATE SCHEMA {}", qi(&schema)))
            .execute(pool)
            .await
            .unwrap();
        for relation in [
            config.cdc_journal_relation(),
            config.cdc_consumer_cursors_relation(),
        ] {
            let create = format!("CREATE TABLE IF NOT EXISTS {relation} (");
            let statements = config.system_catalog_ddl();
            let sql = statements
                .iter()
                .find(|stmt| stmt.starts_with(&create))
                .expect("canonical legacy table DDL");
            pool.execute(sql.as_str()).await.unwrap();
        }
        config
    }
    async fn migrate(pool: &PgPool, config: &SystemCatalogConfig) -> Result<(), sqlx::Error> {
        let mut tx = pool.begin().await?;
        for statement in super::super::journal::schema_statements(config) {
            tx.execute(statement.as_str()).await?;
        }
        tx.commit().await
    }
    async fn remove(pool: &PgPool, config: &SystemCatalogConfig) {
        pool.execute(format!("DROP SCHEMA {} CASCADE", qi(&config.cdc.system_schema)).as_str())
            .await
            .unwrap();
    }
    async fn publish(
        pool: &PgPool,
        config: &SystemCatalogConfig,
        id: Uuid,
    ) -> super::super::journal::JournalEntry {
        let mut tx = pool.begin().await.unwrap();
        let entry = super::super::journal::insert(
            &mut tx,
            config,
            id,
            "udb.prefix.control",
            "fixture",
            "{\"tenant_id\":\"prefix-control\",\"project_id\":\"default\"}",
            None,
            None,
            0,
            "",
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        entry
    }

    #[tokio::test]
    #[ignore = "requires live Postgres; runs in native CI"]
    async fn live_journal_prefix_backfills_quoted_catalog_and_preserves_retry_retention() {
        let _guard = live_cdc_db_lock().lock().await;
        let pool = live_cdc_pool()
            .await
            .expect("live PostgreSQL fixture is mandatory");
        let config = legacy_catalog(&pool).await;
        let journal = config.cdc_journal_relation();
        let cursors = config.cdc_consumer_cursors_relation();
        // Missing retained IDs must exercise both sides of the UUID tie-break.
        let before = Uuid::from_u128(1);
        let a = Uuid::from_u128(2);
        let b = Uuid::from_u128(3);
        let missing = Uuid::from_u128(4);
        for (id, second) in [(b, 2i32), (a, 1)] {
            sqlx::query(&format!("INSERT INTO {journal} (event_id,topic,payload,published_at) VALUES ($1,'udb.prefix.control','{{}}','2026-01-01'::TIMESTAMPTZ + make_interval(secs=>$2::DOUBLE PRECISION))"))
                .bind(id).bind(f64::from(second)).execute(&pool).await.unwrap();
        }
        for (name, id, second, owner) in [
            ("retained", b, 2i32, "user:canonical-ci"),
            ("pruned", missing, 1, "user:canonical-ci"),
            ("pruned-before", before, 1, "user:canonical-ci"),
            ("legacy", a, 1, ""),
        ] {
            sqlx::query(&format!("INSERT INTO {cursors} (tenant_id,project_id,consumer_name,topic_pattern,last_event_id,owner_identity,last_published_at) VALUES ('prefix-control','default',$1,'udb.prefix.control',$2,$3,'2026-01-01'::TIMESTAMPTZ + make_interval(secs=>$4::DOUBLE PRECISION))"))
                .bind(name).bind(id).bind(owner).bind(f64::from(second)).execute(&pool).await.unwrap();
        }
        migrate(&pool, &config)
            .await
            .expect("canonical quoted legacy migration");
        let positions: Vec<(Uuid, i64)> = sqlx::query_as(&format!(
            "SELECT event_id,journal_position FROM {journal} ORDER BY journal_position"
        ))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            positions,
            vec![(a, 1), (b, 2)],
            "legacy backfill preserves stable prior time/UUID order"
        );
        let owner_positions: Vec<(String,i64,String)> = sqlx::query_as(&format!("SELECT consumer_name,last_journal_position,owner_identity FROM {cursors} ORDER BY consumer_name"))
            .fetch_all(&pool).await.unwrap();
        assert_eq!(
            owner_positions,
            vec![
                ("legacy".into(), 1, "".into()),
                ("pruned".into(), 1, "user:canonical-ci".into()),
                ("pruned-before".into(), 0, "user:canonical-ci".into()),
                ("retained".into(), 2, "user:canonical-ci".into())
            ]
        );
        let original: DateTime<Utc> = sqlx::query_scalar(&format!(
            "SELECT published_at FROM {journal} WHERE event_id=$1"
        ))
        .bind(a)
        .fetch_one(&pool)
        .await
        .unwrap();
        let retried = publish(&pool, &config, a).await;
        assert_eq!(
            retried.position, 1,
            "retry UUID must retain immutable publication position"
        );
        assert_eq!(
            retried.envelope.published_at, original,
            "retry must retain the actual original timestamp"
        );
        let invalid = sqlx::query(&format!(
            "UPDATE {journal} SET journal_position=journal_position+100 WHERE event_id=$1"
        ))
        .bind(a)
        .execute(&pool)
        .await;
        assert!(
            invalid.is_err(),
            "database rejects moving a retained event behind/above a durable cursor"
        );
        let id = Uuid::new_v4();
        let mut tx = pool.begin().await.unwrap();
        let rolled = super::super::journal::insert(
            &mut tx,
            &config,
            id,
            "udb.prefix.control",
            "fixture",
            "{}",
            None,
            None,
            0,
            "",
        )
        .await
        .unwrap();
        tx.rollback().await.unwrap();
        let absent: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE event_id=$1"))
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            absent, 0,
            "rolled back publication is never retained evidence"
        );
        let committed = publish(&pool, &config, id).await;
        assert_eq!(
            committed.position, rolled.position,
            "transactional head rolls back with the unpublished row"
        );
        let head = super::super::journal::head(&pool, &config).await.unwrap();
        pool.execute(format!("DELETE FROM {journal}").as_str())
            .await
            .unwrap();
        pool.execute(format!("DELETE FROM {cursors}").as_str())
            .await
            .unwrap();
        migrate(&pool, &config).await.unwrap();
        assert_eq!(
            super::super::journal::head(&pool, &config).await.unwrap(),
            head,
            "empty retention must preserve the durable head"
        );
        assert!(publish(&pool, &config, Uuid::new_v4()).await.position > head);
        remove(&pool, &config).await;
    }

    #[tokio::test]
    #[ignore = "requires live Postgres; runs in native CI"]
    async fn live_journal_prefix_refuses_wrong_storage_and_missing_modern_head() {
        let _guard = live_cdc_db_lock().lock().await;
        let pool = live_cdc_pool()
            .await
            .expect("live PostgreSQL fixture is mandatory");
        for case in [
            "journal-type",
            "cursor-type",
            "head-type",
            "head-key",
            "head-negative",
            "head-behind",
            "position-index",
        ] {
            let config = legacy_catalog(&pool).await;
            let journal = config.cdc_journal_relation();
            let cursors = config.cdc_consumer_cursors_relation();
            let heads = format!(
                "{}.{}",
                qi(&config.cdc.system_schema),
                qi("udb_cdc_journal_heads")
            );
            match case {
                "journal-type" => {
                    pool.execute(
                        format!("ALTER TABLE {journal} ADD COLUMN journal_position INTEGER")
                            .as_str(),
                    )
                    .await
                    .unwrap();
                }
                "cursor-type" => {
                    pool.execute(
                        format!("ALTER TABLE {cursors} ADD COLUMN last_journal_position NUMERIC")
                            .as_str(),
                    )
                    .await
                    .unwrap();
                }
                "head-type" => {
                    pool.execute(format!("CREATE TABLE {heads} (journal_schema TEXT NOT NULL,journal_table TEXT NOT NULL,last_position INTEGER NOT NULL,PRIMARY KEY(journal_schema,journal_table))").as_str()).await.unwrap();
                }
                "head-key" => {
                    pool.execute(format!("CREATE TABLE {heads} (journal_schema TEXT NOT NULL,journal_table TEXT NOT NULL,last_position BIGINT NOT NULL)").as_str()).await.unwrap();
                }
                "head-negative" => {
                    sqlx::query(&format!("CREATE TABLE {heads} (journal_schema TEXT NOT NULL,journal_table TEXT NOT NULL,last_position BIGINT NOT NULL,PRIMARY KEY(journal_schema,journal_table))"))
                        .execute(&pool).await.unwrap();
                    sqlx::query(&format!("INSERT INTO {heads} (journal_schema,journal_table,last_position) VALUES ($1,$2,-1)"))
                        .bind(&config.cdc.system_schema).bind(&config.cdc_journal_table).execute(&pool).await.unwrap();
                }
                "head-behind" => {
                    sqlx::query(&format!("CREATE TABLE {heads} (journal_schema TEXT NOT NULL,journal_table TEXT NOT NULL,last_position BIGINT NOT NULL,PRIMARY KEY(journal_schema,journal_table))"))
                        .execute(&pool).await.unwrap();
                    sqlx::query(&format!("INSERT INTO {heads} (journal_schema,journal_table,last_position) VALUES ($1,$2,0)"))
                        .bind(&config.cdc.system_schema).bind(&config.cdc_journal_table).execute(&pool).await.unwrap();
                    pool.execute(
                        format!("ALTER TABLE {journal} ADD COLUMN journal_position BIGINT")
                            .as_str(),
                    )
                    .await
                    .unwrap();
                    sqlx::query(&format!("INSERT INTO {journal} (event_id,topic,payload,journal_position) VALUES ($1,'udb.prefix.control','{{}}',1)"))
                        .bind(Uuid::new_v4()).execute(&pool).await.unwrap();
                }
                "position-index" => {
                    let suffix = format!("{:016x}", fnv1a_64(journal.as_bytes()));
                    pool.execute(
                        format!(
                            "CREATE INDEX {} ON {journal} (topic)",
                            qi(&format!("udb_cdc_position_{suffix}"))
                        )
                        .as_str(),
                    )
                    .await
                    .unwrap();
                }
                _ => unreachable!(),
            }
            assert!(
                migrate(&pool, &config).await.is_err(),
                "{case}: bootstrap must reject invalid durable position authority"
            );
            remove(&pool, &config).await;
        }
        for case in [
            "journal-ascii",
            "journal-unicode",
            "schema-ascii",
            "schema-unicode",
        ] {
            let mut config = legacy_catalog(&pool).await;
            // PostgreSQL truncates identifiers by bytes, including quoted UTF-8 names.
            let suffix = if case.ends_with("unicode") {
                "界".repeat(20)
            } else {
                "j".repeat(48)
            };
            let long_name = format!("{}_{}", Uuid::new_v4().simple(), suffix);
            if case.starts_with("schema") {
                let old = qi(&config.cdc.system_schema);
                pool.execute(format!("ALTER SCHEMA {old} RENAME TO {}", qi(&long_name)).as_str())
                    .await
                    .unwrap();
                config.cdc.system_schema = long_name;
            } else {
                let old = config.cdc_journal_relation();
                pool.execute(format!("ALTER TABLE {old} RENAME TO {}", qi(&long_name)).as_str())
                    .await
                    .unwrap();
                config.cdc_journal_table = long_name;
            }
            assert!(
                migrate(&pool, &config).await.is_err(),
                "{case}: truncated configured identifiers must be rejected before claiming head authority"
            );
            remove(&pool, &config).await;
        }
        for entire_table in [false, true] {
            let config = legacy_catalog(&pool).await;
            migrate(&pool, &config).await.unwrap();
            let id = Uuid::new_v4();
            publish(&pool, &config, id).await;
            pool.execute(format!("DELETE FROM {}", config.cdc_journal_relation()).as_str())
                .await
                .unwrap();
            let heads = format!(
                "{}.{}",
                qi(&config.cdc.system_schema),
                qi("udb_cdc_journal_heads")
            );
            let sql = if entire_table {
                format!("DROP TABLE {heads}")
            } else {
                format!("DELETE FROM {heads}")
            };
            pool.execute(sql.as_str()).await.unwrap();
            assert!(
                migrate(&pool, &config).await.is_err(),
                "even empty journal/no cursor must refuse a lost modern durable head"
            );
            remove(&pool, &config).await;
        }
    }

    #[tokio::test]
    #[ignore = "requires live Postgres; runs in native CI"]
    async fn live_journal_prefix_concurrent_producers_expose_only_committed_prefixes() {
        let _guard = live_cdc_db_lock().lock().await;
        let pool = live_cdc_pool()
            .await
            .expect("live PostgreSQL fixture is mandatory");
        let config = legacy_catalog(&pool).await;
        migrate(&pool, &config).await.unwrap();
        for producers in [1usize, 4, 22] {
            let before = super::super::journal::head(&pool, &config).await.unwrap();
            let started = std::time::Instant::now();
            let mut tasks = tokio::task::JoinSet::new();
            for producer in 0..producers {
                let pool = pool.clone();
                let config = config.clone();
                tasks.spawn(async move {
                    let mut positions = Vec::new();
                    for _ in (producer..96).step_by(producers) {
                        let publication_started = std::time::Instant::now();
                        let item = publish(&pool, &config, Uuid::new_v4()).await;
                        positions.push((item.position, publication_started.elapsed().as_micros()));
                    }
                    positions
                });
            }
            let mut samples = 0usize;
            let mut positions = Vec::new();
            let mut publication_us = Vec::new();
            while !tasks.is_empty() {
                let journal = config.cdc_journal_relation();
                let (count,max):(i64,i64)=sqlx::query_as(&format!("SELECT COUNT(*),COALESCE(MAX(journal_position),$1) FROM {journal} WHERE journal_position>$1"))
                    .bind(before).fetch_one(&pool).await.unwrap();
                assert_eq!(
                    max - before,
                    count,
                    "visible publication positions must form a committed prefix"
                );
                samples += 1;
                while let Some(result) = tasks.try_join_next() {
                    for (position, elapsed_us) in result.unwrap() {
                        positions.push(position);
                        publication_us.push(elapsed_us);
                    }
                }
                tokio::task::yield_now().await;
            }
            positions.sort_unstable();
            positions.dedup();
            assert_eq!(
                positions.len(),
                96,
                "all actual producer publications retained once"
            );
            assert_eq!(positions[0], before + 1);
            assert_eq!(positions[95], before + 96);
            publication_us.sort_unstable();
            let journal = config.cdc_journal_relation();
            let drain_started = std::time::Instant::now();
            let drained: Vec<i64> = sqlx::query_scalar(&format!("SELECT journal_position FROM {journal} WHERE journal_position>$1 ORDER BY journal_position"))
                .bind(before).fetch_all(&pool).await.unwrap();
            assert_eq!(
                drained, positions,
                "durable reader drains the same committed prefix"
            );
            eprintln!(
                "cdc-prefix-load producers={producers} publications=96 prefix_samples={samples} elapsed_ms={} publish_p50_us={} publish_p95_us={} publish_max_us={} drain_us={}",
                started.elapsed().as_millis(),
                publication_us[47],
                publication_us[91],
                publication_us[95],
                drain_started.elapsed().as_micros()
            );
        }
        remove(&pool, &config).await;
    }
}

/// Uses the actual PostgreSQL CdcSource adapter and real Kafka delivery. The
/// wrapper changes only its stable slot label to isolate this fixture.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires live Postgres + Kafka; runs in native CI"]
async fn live_generic_source_durable_failure_never_advances_a_later_offset() {
    use super::source::{CdcEvent, CdcSource, PostgresCdcSource};
    use crate::generation::sql::ql;
    struct IsolatedSource {
        label: String,
        postgres: Arc<dyn CdcSource>,
    }
    #[async_trait::async_trait]
    impl CdcSource for IsolatedSource {
        fn backend_label(&self) -> &str {
            &self.label
        }
        async fn open(
            &self,
            after: &str,
        ) -> Result<Pin<Box<dyn futures::Stream<Item = Result<CdcEvent, String>> + Send>>, String>
        {
            self.postgres.open(after).await
        }
        async fn health(&self) -> Result<(), String> {
            self.postgres.health().await
        }
        async fn acknowledge(&self, event: &CdcEvent) -> Result<(), String> {
            self.postgres.acknowledge(event).await
        }
    }
    let _guard = live_cdc_db_lock().lock().await;
    let pool = live_cdc_pool()
        .await
        .expect("live PostgreSQL fixture is mandatory");
    let dsn = live_pg_dsn().unwrap();
    let brokers = live_kafka_brokers();
    let catalog = crate::runtime::system::SystemCatalogConfig::current();
    for failure in ["journal", "offset"] {
        let suffix = Uuid::new_v4().simple().to_string();
        let label = format!("prefix_{suffix}");
        let slot = format!("cdc_source:{label}");
        let topic = format!("udb.cdc.{label}.rows");
        ensure_live_kafka_topic(&brokers, &topic).await;
        let source_relation = format!(
            "{}.{}",
            qi(&catalog.cdc.system_schema),
            qi(&format!("prefix_source_{suffix}"))
        );
        sqlx::query(&format!("CREATE TABLE {source_relation} (event_seq BIGSERIAL PRIMARY KEY,topic TEXT NOT NULL,payload JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"))
            .execute(&pool).await.unwrap();
        for row in [1, 2] {
            let payload = serde_json::json!({"id":format!("row-{row}"),"tenant_id":"prefix-source-ci","project_id":"default"});
            sqlx::query(&format!(
                "INSERT INTO {source_relation} (topic,payload) VALUES ('rows',$1)"
            ))
            .bind(payload)
            .execute(&pool)
            .await
            .unwrap();
        }
        let factory = PostgresCdcSource {
            dsn: dsn.clone(),
            publication: source_relation.clone(),
            slot: slot.clone(),
        };
        let prepared = factory.prepare().await.unwrap().unwrap();
        let mut probe = prepared.open("").await.unwrap();
        let first_event = tokio::time::timeout(Duration::from_secs(3), probe.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let first_offset = first_event.source_offset;
        drop(probe);
        let config = CdcConfig {
            valid_topics: vec![topic.clone()],
            ..CdcConfig::default()
        };
        let offsets = config.offsets_relation();
        let journal = catalog.cdc_journal_relation();
        let constraint = format!("prefix_fail_{suffix}");
        let failed_relation = if failure == "journal" {
            &journal
        } else {
            &offsets
        };
        let predicate = if failure == "journal" {
            format!(
                "topic <> {} OR payload->>'source_offset' IS DISTINCT FROM {}",
                ql(&topic),
                ql(&first_offset)
            )
        } else {
            format!(
                "slot_name <> {} OR last_offset IS DISTINCT FROM {}",
                ql(&slot),
                ql(&first_offset)
            )
        };
        sqlx::query(&format!(
            "ALTER TABLE {failed_relation} ADD CONSTRAINT {} CHECK ({predicate})",
            qi(&constraint)
        ))
        .execute(&pool)
        .await
        .unwrap();
        let metrics: Arc<dyn MetricsRecorder> = Arc::new(crate::metrics::NoopMetrics);
        #[cfg(feature = "redis")]
        let engine =
            CdcEngine::new(pool.clone(), None, &brokers, dsn.clone(), metrics, config).unwrap();
        #[cfg(not(feature = "redis"))]
        let engine = CdcEngine::new(pool.clone(), &brokers, dsn.clone(), metrics, config).unwrap();
        let source = Arc::new(IsolatedSource {
            label,
            postgres: prepared,
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            engine.tail_source(source),
        )
        .await;
        let persisted: Option<String> = sqlx::query_scalar(&format!(
            "SELECT last_offset FROM {offsets} WHERE slot_name=$1"
        ))
        .bind(&slot)
        .fetch_optional(&pool)
        .await
        .unwrap();
        let retained: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE {failed_relation} DROP CONSTRAINT {}",
            qi(&constraint)
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("DELETE FROM {offsets} WHERE slot_name=$1"))
            .bind(&slot)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("DELETE FROM {journal} WHERE topic=$1"))
            .bind(&topic)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE {source_relation}"))
            .execute(&pool)
            .await
            .unwrap();
        let error = result
            .expect("durable failure must abort the actual source tail")
            .expect_err("actual canonical persistence must fail");
        assert!(
            error.contains("source durable journal/offset commit failed"),
            "must reach actual durable failure after Kafka acknowledgement: {error}"
        );
        assert_eq!(
            persisted, None,
            "no later source offset may pass failed durable publication"
        );
        assert_eq!(
            retained, 0,
            "journal and source offset must roll back together on either failure"
        );
    }
}

// BEGIN CDC_SOURCE_CI_REPRO
// Transplant this unchanged into the baseline module: only existing APIs are
// referenced, and enrollment is warmed before intentionally holding a producer.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires actual PostgreSQL; native CI runs ignored live tests"]
async fn live_postgres_source_late_commit_is_not_lost_after_scalar_cursor() {
    use super::source::{CdcSource, PostgresCdcSource};
    use futures::StreamExt;
    let _guard = live_cdc_db_lock().lock().await;
    let pool = live_cdc_pool()
        .await
        .expect("real PostgreSQL source fixture");
    let config = crate::runtime::system::SystemCatalogConfig::current();
    let relation = format!(
        "{}.{}",
        qi(&config.cdc.system_schema),
        qi(&format!("source_late_{}", Uuid::new_v4().simple()))
    );
    sqlx::query(&format!("CREATE TABLE {relation}(event_seq BIGSERIAL PRIMARY KEY,topic TEXT NOT NULL,payload JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"))
        .execute(&pool).await.unwrap();
    let insert = format!("INSERT INTO {relation}(topic,payload) VALUES ('rows',$1)");
    let image = |id: &str| serde_json::json!({"id":id,"tenant_id":"source-prefix-ci","project_id":"default"});
    sqlx::query(&insert)
        .bind(image("anchor"))
        .execute(&pool)
        .await
        .unwrap();
    let factory = PostgresCdcSource {
        dsn: live_pg_dsn().unwrap(),
        publication: relation.clone(),
        slot: format!("source-late-{}", Uuid::new_v4()),
    };
    let mut warm = factory.open("").await.unwrap();
    let anchor = tokio::time::timeout(Duration::from_secs(3), warm.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(anchor.after.as_ref().unwrap()["id"], "anchor");
    drop(warm);
    let mut held = pool.begin().await.unwrap();
    sqlx::query(&insert)
        .bind(image("late-a"))
        .execute(&mut *held)
        .await
        .unwrap();
    sqlx::query(&insert)
        .bind(image("committed-b"))
        .execute(&pool)
        .await
        .unwrap();
    let mut stream = factory.open("1").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let event = stream.next().await.unwrap().unwrap();
            if event.after.as_ref().unwrap()["id"] == "committed-b" {
                break;
            }
        }
    })
    .await
    .expect("actually observe B before committing held A");
    held.commit().await.unwrap();
    let late = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let event = stream.next().await.unwrap().unwrap();
            if event.after.as_ref().unwrap()["id"] == "late-a" {
                break;
            }
        }
    })
    .await
    .is_ok();
    drop(stream);
    let retained: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {relation} WHERE payload->>'id'='late-a'"
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(&format!("DROP TABLE {relation}"))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(retained, 1, "late A is actual committed source evidence");
    assert!(
        late,
        "g6-source: late committed source event must not disappear behind a persisted scalar offset"
    );
}
// END CDC_SOURCE_CI_REPRO

#[cfg(feature = "kafka")]
mod source_capture_controls {
    use super::*;
    use crate::runtime::cdc::source::{CdcEvent, CdcSource, PostgresCdcSource};
    use sqlx::{ConnectOptions, postgres::PgConnectOptions};
    use std::str::FromStr;

    struct SourceDatabase {
        admin: PgPool,
        pool: PgPool,
        dsn: String,
        database: String,
        relation: String,
        topic: String,
    }
    impl SourceDatabase {
        async fn new() -> Self {
            let admin = live_cdc_pool()
                .await
                .expect("destination PostgreSQL fixture required");
            let database = format!("udb_source_{}", Uuid::new_v4().simple());
            sqlx::query(&format!("CREATE DATABASE {}", qi(&database)))
                .execute(&admin)
                .await
                .expect("CI owns a separate source database");
            let options = PgConnectOptions::from_str(&live_pg_dsn().unwrap())
                .unwrap()
                .database(&database);
            let dsn = options.to_url_lossy().to_string();
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(26)
                .acquire_timeout(Duration::from_secs(10))
                .connect_with(options)
                .await
                .expect("separate source database connection");
            let relation = format!(
                "{}.{}",
                qi("public"),
                qi(&format!("events_{}", Uuid::new_v4().simple()))
            );
            sqlx::query(&format!("CREATE TABLE {relation}(event_seq BIGSERIAL PRIMARY KEY,topic TEXT NOT NULL,payload JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"))
                .execute(&pool).await.unwrap();
            Self {
                admin,
                pool,
                dsn,
                database,
                relation,
                topic: format!("src_{}", Uuid::new_v4().simple()),
            }
        }
        fn factory(&self, slot: &str) -> PostgresCdcSource {
            PostgresCdcSource {
                dsn: self.dsn.clone(),
                publication: self.relation.clone(),
                slot: slot.into(),
            }
        }
        async fn prepared(&self, slot: &str) -> Arc<dyn CdcSource> {
            self.factory(slot).prepare().await.unwrap().unwrap()
        }
        async fn insert(&self, id: &str) {
            sqlx::query(&format!(
                "INSERT INTO {}(topic,payload) VALUES ($1,$2)",
                self.relation
            ))
            .bind(&self.topic)
            .bind(
                serde_json::json!({"id":id,"tenant_id":"source-capture-ci","project_id":"default"}),
            )
            .execute(&self.pool)
            .await
            .unwrap();
        }
        fn authority(&self, name: &str) -> String {
            format!(
                "{}.{}",
                qi(&crate::runtime::system::SystemCatalogConfig::current()
                    .cdc
                    .system_schema),
                qi(name)
            )
        }
        async fn close(self) {
            self.pool.close().await;
            sqlx::query(&format!("DROP DATABASE {} WITH(FORCE)", qi(&self.database)))
                .execute(&self.admin)
                .await
                .expect("remove owned source database and remaining source pool connections");
        }
    }
    async fn next(source: &Arc<dyn CdcSource>) -> CdcEvent {
        let mut stream = source.open("").await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    #[ignore = "requires actual separate PostgreSQL databases; native CI"]
    async fn live_source_capture_survives_delete_rollback_and_two_slot_restart() {
        let _guard = live_cdc_db_lock().lock().await;
        let f = SourceDatabase::new().await;
        f.insert("backfill").await;
        let a = f.prepared("a").await;
        let b = f.prepared("b").await;
        let factory = f.factory("a");
        assert!(
            factory
                .bind_destination("test")
                .await
                .unwrap_err()
                .contains("prepare")
        );
        assert_ne!(a.offset_namespace(), b.offset_namespace());
        let original = next(&a).await;
        assert!(
            factory
                .acknowledge(&original)
                .await
                .unwrap_err()
                .contains("prepare")
        );
        assert_eq!(original.after.as_ref().unwrap()["id"], "backfill");
        assert!(
            b.acknowledge(&original)
                .await
                .unwrap_err()
                .contains("consumer")
        );
        sqlx::query(&format!("DELETE FROM {}", f.relation))
            .execute(&f.pool)
            .await
            .unwrap();
        a.acknowledge(&original).await.unwrap();
        a.acknowledge(&original).await.unwrap();
        let b_event = next(&b).await;
        assert_eq!(b_event.after, original.after);
        b.acknowledge(&b_event).await.unwrap();
        let mut rollback = f.pool.begin().await.unwrap();
        sqlx::query(&format!("INSERT INTO {}(topic,payload) VALUES ($1,$2)",f.relation))
            .bind(&f.topic).bind(serde_json::json!({"id":"rolled-back","tenant_id":"source-capture-ci","project_id":"default"}))
            .execute(&mut *rollback).await.unwrap();
        rollback.rollback().await.unwrap();
        let capture = f.authority(super::super::postgres_source::CAPTURE);
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {capture}"))
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(
            count, 1,
            "producer rollback must not leave a captured event"
        );
        f.insert("after-delete").await;
        let restarted = f.prepared("a").await;
        let event = next(&restarted).await;
        assert_eq!(event.after.as_ref().unwrap()["id"], "after-delete");
        restarted.acknowledge(&event).await.unwrap();
        let mut forged = event.clone();
        forged.after.as_mut().unwrap()["id"] = serde_json::json!("forged");
        assert!(
            restarted
                .acknowledge(&forged)
                .await
                .unwrap_err()
                .contains("immutable captured image")
        );
        let mut caught_up = restarted.open(&event.source_offset).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(650), caught_up.next())
                .await
                .is_err()
        );
        drop(caught_up);
        drop(a);
        drop(b);
        drop(restarted);
        f.close().await;
    }

    #[tokio::test]
    #[ignore = "requires real source role privileges and PostgreSQL; native CI"]
    async fn live_source_capture_role_and_generation_authority_fail_closed() {
        let _guard = live_cdc_db_lock().lock().await;
        let f = SourceDatabase::new().await;
        let source = f.prepared("authority").await;
        let role = format!("source_writer_{}", Uuid::new_v4().simple());
        let password = Uuid::new_v4().to_string();
        sqlx::query(&format!(
            "CREATE ROLE {} LOGIN PASSWORD {}",
            qi(&role),
            crate::generation::sql::ql(&password)
        ))
        .execute(&f.admin)
        .await
        .unwrap();
        sqlx::query(&format!(
            "GRANT CONNECT ON DATABASE {} TO {}",
            qi(&f.database),
            qi(&role)
        ))
        .execute(&f.admin)
        .await
        .unwrap();
        sqlx::query(&format!("GRANT USAGE ON SCHEMA public TO {}", qi(&role)))
            .execute(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!("GRANT INSERT ON {} TO {}", f.relation, qi(&role)))
            .execute(&f.pool)
            .await
            .unwrap();
        let sequence: String = sqlx::query_scalar("SELECT pg_get_serial_sequence($1,'event_seq')")
            .bind(&f.relation)
            .fetch_one(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "GRANT USAGE ON SEQUENCE {sequence} TO {}",
            qi(&role)
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        let writer = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(
                PgConnectOptions::from_str(&f.dsn)
                    .unwrap()
                    .username(&role)
                    .password(&password),
            )
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO {}(topic,payload) VALUES ($1,$2)",f.relation))
            .bind(&f.topic).bind(serde_json::json!({"id":"ordinary-write","tenant_id":"source-capture-ci","project_id":"default"}))
            .execute(&writer).await.expect("ordinary producer fires protected capture without queue grants");
        let event = next(&source).await;
        let schema = crate::runtime::system::SystemCatalogConfig::current()
            .cdc
            .system_schema;
        sqlx::query(&format!(
            "GRANT USAGE ON SCHEMA {} TO {}",
            qi(&schema),
            qi(&role)
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        let capture = f.authority(super::super::postgres_source::CAPTURE);
        let receipts = f.authority(super::super::postgres_source::RECEIPTS);
        for statement in [
            format!("DELETE FROM {capture}"),
            format!(
                "INSERT INTO {receipts}(generation,slot,capture_id) VALUES (gen_random_uuid(),'authority',gen_random_uuid())"
            ),
        ] {
            let error = sqlx::query(&statement).execute(&writer).await.unwrap_err();
            assert_eq!(error.as_database_error().unwrap().code().unwrap(), "42501");
        }
        sqlx::query(&format!("GRANT INSERT ON {capture} TO {}", qi(&role)))
            .execute(&f.pool)
            .await
            .unwrap();
        assert!(
            source
                .health()
                .await
                .unwrap_err()
                .contains("untrusted storage privilege")
        );
        sqlx::query(&format!("REVOKE INSERT ON {capture} FROM {}", qi(&role)))
            .execute(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "GRANT INSERT(generation,slot,capture_id) ON {receipts} TO {}",
            qi(&role)
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        assert!(
            source
                .health()
                .await
                .unwrap_err()
                .contains("untrusted column privilege")
        );
        sqlx::query(&format!(
            "REVOKE INSERT(generation,slot,capture_id) ON {receipts} FROM {}",
            qi(&role)
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        let refused = sqlx::query(&format!("TRUNCATE {capture},{receipts}"))
            .execute(&f.pool)
            .await
            .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("durable authority is immutable")
        );
        let retained: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {capture}"))
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(
            retained, 1,
            "TRUNCATE cannot silently erase captured authority"
        );
        source.acknowledge(&event).await.unwrap();
        sqlx::query(&format!("DROP TABLE {}", f.relation))
            .execute(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE {}(event_seq BIGSERIAL PRIMARY KEY,topic TEXT NOT NULL,payload JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())",f.relation)).execute(&f.pool).await.unwrap();
        assert!(
            f.factory("authority")
                .prepare()
                .await
                .err()
                .unwrap()
                .contains("registered generation")
        );
        writer.close().await;
        drop(source);
        f.close().await;
        sqlx::query(&format!("DROP ROLE {}", qi(&role)))
            .execute(&live_cdc_pool().await.unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires actual malformed source catalogs and quoted identifiers; native CI"]
    async fn live_source_catalog_shape_trigger_and_positive_position_authority_are_enforced() {
        let _guard = live_cdc_db_lock().lock().await;
        let mut f = SourceDatabase::new().await;
        sqlx::query(&format!("DROP TABLE {}", f.relation))
            .execute(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "ALTER DATABASE {} SET standard_conforming_strings=off",
            qi(&f.database)
        ))
        .execute(&f.admin)
        .await
        .unwrap();
        let schema = "source$udb_allocate$'\"\\namespace";
        let table = "events$udb_prefix$'\"\\table";
        sqlx::query(&format!("CREATE SCHEMA {}", qi(schema)))
            .execute(&f.pool)
            .await
            .unwrap();
        f.relation = format!("{}.{}", qi(schema), qi(table));
        sqlx::query(&format!("CREATE TABLE {}(event_seq BIGSERIAL PRIMARY KEY,topic TEXT NOT NULL,payload JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())",f.relation))
            .execute(&f.pool).await.unwrap();
        let source = f.prepared("quoted").await;
        f.insert("quoted-authority").await;
        let event = next(&source).await;
        source.acknowledge(&event).await.unwrap();
        let capture = f.authority(super::super::postgres_source::CAPTURE);
        let (trigger,function):(String,String)=sqlx::query_as("SELECT t.tgname::TEXT,p.oid::regprocedure::TEXT FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid WHERE t.tgrelid=$1::regclass AND t.tgtype=27")
            .bind(&capture).fetch_one(&f.pool).await.unwrap();
        sqlx::query(&format!("DROP TRIGGER {} ON {capture}", qi(&trigger)))
            .execute(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TRIGGER {} BEFORE UPDATE OR DELETE ON {capture} FOR EACH ROW WHEN(FALSE) EXECUTE FUNCTION {function}",qi(&trigger)))
            .execute(&f.pool).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE {capture} ENABLE ALWAYS TRIGGER {}",
            qi(&trigger)
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        assert!(
            source
                .health()
                .await
                .unwrap_err()
                .contains("immutable trigger authority")
        );
        sqlx::query(&format!("DROP TRIGGER {} ON {capture}", qi(&trigger)))
            .execute(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TRIGGER {} BEFORE UPDATE OR DELETE ON {capture} FOR EACH ROW EXECUTE FUNCTION {function}",qi(&trigger)))
            .execute(&f.pool).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE {capture} ENABLE ALWAYS TRIGGER {}",
            qi(&trigger)
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE {capture} ALTER COLUMN source_event_seq TYPE INTEGER"
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        assert!(
            source
                .health()
                .await
                .unwrap_err()
                .contains("storage type mismatch")
        );
        sqlx::query(&format!(
            "ALTER TABLE {capture} ALTER COLUMN source_event_seq TYPE BIGINT"
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        let receipts = f.authority(super::super::postgres_source::RECEIPTS);
        let consumers = f.authority(super::super::postgres_source::CONSUMERS);
        let key:String=sqlx::query_scalar("SELECT conname::TEXT FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND confrelid=$2::regclass AND contype='f'")
            .bind(&receipts).bind(&consumers).fetch_one(&f.pool).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE {receipts} DROP CONSTRAINT {}",
            qi(&key)
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        assert!(
            source
                .health()
                .await
                .unwrap_err()
                .contains("foreign identity authority")
        );
        sqlx::query(&format!("ALTER TABLE {receipts} ADD FOREIGN KEY(generation,slot) REFERENCES {consumers}(generation,slot)"))
            .execute(&f.pool).await.unwrap();
        source.health().await.unwrap();
        let pending_index = f.authority("udb_cdc_source_pending_order");
        sqlx::query(&format!("DROP INDEX {pending_index}"))
            .execute(&f.pool)
            .await
            .unwrap();
        assert!(
            source
                .health()
                .await
                .unwrap_err()
                .contains("pending scan index authority")
        );
        sqlx::query(&format!(
            "CREATE INDEX udb_cdc_source_pending_order ON {capture}(generation,capture_order)"
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        source.health().await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE {capture} DROP CONSTRAINT udb_cdc_source_capture_positive"
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        let registry = f.authority(super::super::postgres_source::REGISTRY);
        let generation: Uuid = sqlx::query_scalar(&format!("SELECT generation FROM {registry}"))
            .fetch_one(&f.pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO {capture}(generation,capture_id,capture_order,source_event_seq,topic,payload,created_at) VALUES ($1,$2,0,0,'bad','{{}}',NOW())"))
            .bind(generation).bind(Uuid::new_v4()).execute(&f.pool).await.unwrap();
        let invalid: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {capture} WHERE capture_order=0"
        ))
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(invalid, 1, "real incompatible durable row is present");
        assert!(
            source
                .health()
                .await
                .unwrap_err()
                .contains("positive capture order authority")
        );
        drop(source);
        f.close().await;
    }

    #[tokio::test]
    #[ignore = "requires real PostgreSQL capture load; native CI"]
    async fn live_source_capture_bounded_cycles_handle_more_than_one_page_and_load() {
        let _guard = live_cdc_db_lock().lock().await;
        let f = SourceDatabase::new().await;
        let source = f.prepared("load").await;
        for producers in [1_usize, 4, 22] {
            let started = tokio::time::Instant::now();
            let mut tasks = tokio::task::JoinSet::new();
            for producer in 0..producers {
                let pool = f.pool.clone();
                let relation = f.relation.clone();
                let topic = f.topic.clone();
                tasks.spawn(async move {
                    let mut timings=Vec::new();
                    for row in 0..96 {
                        let began=tokio::time::Instant::now();
                        sqlx::query(&format!("INSERT INTO {relation}(topic,payload) VALUES ($1,$2)"))
                            .bind(&topic).bind(serde_json::json!({"id":format!("{producers}-{producer}-{row}"),"tenant_id":"source-capture-ci","project_id":"default"}))
                            .execute(&pool).await.unwrap();
                        timings.push(began.elapsed().as_micros());
                    }
                    timings
                });
            }
            let mut insertion = Vec::new();
            while let Some(result) = tasks.join_next().await {
                insertion.extend(result.unwrap());
            }
            insertion.sort_unstable();
            let mut stream = source.open("").await.unwrap();
            let drain = tokio::time::Instant::now();
            let mut receipts = Vec::new();
            let mut ids = std::collections::HashSet::new();
            for _ in 0..producers * 96 {
                let event = tokio::time::timeout(Duration::from_secs(10), stream.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(
                    ids.insert(event.source_offset.clone()),
                    "durably receipted captures cannot duplicate within a scan cycle"
                );
                let began = tokio::time::Instant::now();
                source.acknowledge(&event).await.unwrap();
                receipts.push(began.elapsed().as_micros());
            }
            drop(stream);
            receipts.sort_unstable();
            eprintln!(
                "g6-source-load producers={producers} count={} insert-p50-us={} insert-p95-us={} insert-max-us={} receipt-p50-us={} receipt-p95-us={} receipt-max-us={} drain-ms={} total-ms={}",
                producers * 96,
                insertion[insertion.len() / 2],
                insertion[insertion.len() * 95 / 100],
                insertion.last().unwrap(),
                receipts[receipts.len() / 2],
                receipts[receipts.len() * 95 / 100],
                receipts.last().unwrap(),
                drain.elapsed().as_millis(),
                started.elapsed().as_millis()
            );
            let mut quiet = source.open("").await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(650), quiet.next())
                    .await
                    .is_err()
            );
            drop(quiet);
        }
        drop(source);
        f.close().await;
    }

    fn engine(f: &SourceDatabase, brokers: &str, config: CdcConfig) -> Arc<CdcEngine> {
        engine_on(f.admin.clone(), live_pg_dsn().unwrap(), brokers, config)
    }
    fn engine_on(pool: PgPool, dsn: String, brokers: &str, config: CdcConfig) -> Arc<CdcEngine> {
        let metrics: Arc<dyn MetricsRecorder> = Arc::new(crate::metrics::NoopMetrics);
        #[cfg(feature = "redis")]
        let engine = CdcEngine::new(pool, None, brokers, dsn, metrics, config).unwrap();
        #[cfg(not(feature = "redis"))]
        let engine = CdcEngine::new(pool, brokers, dsn, metrics, config).unwrap();
        Arc::new(engine)
    }
    async fn receipt_count(f: &SourceDatabase) -> i64 {
        sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {}",
            f.authority(super::super::postgres_source::RECEIPTS)
        ))
        .fetch_one(&f.pool)
        .await
        .unwrap()
    }
    async fn wait_receipts(f: &SourceDatabase, count: i64) {
        tokio::time::timeout(Duration::from_secs(15), async {
            while receipt_count(f).await < count {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("actual source terminal receipts must appear");
    }
    async fn clear_destination(f: &SourceDatabase, topic: &str) {
        let config = crate::runtime::system::SystemCatalogConfig::current();
        sqlx::query(&format!(
            "DELETE FROM {} WHERE topic=$1",
            config.cdc_journal_relation()
        ))
        .bind(topic)
        .execute(&f.admin)
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires actual held source transaction, destination PostgreSQL and Kafka; native CI"]
    async fn live_source_late_commit_survives_actual_b_ack_delete_and_engine_restart() {
        let _guard = live_cdc_db_lock().lock().await;
        let f = SourceDatabase::new().await;
        let source = f.prepared("restart").await;
        let topic = format!("udb.cdc.postgres.{}", f.topic);
        let brokers = live_kafka_brokers();
        ensure_live_kafka_topic(&brokers, &topic).await;
        let runtime = engine(
            &f,
            &brokers,
            CdcConfig {
                valid_topics: vec![topic.clone()],
                ..CdcConfig::default()
            },
        );
        let mut held = f.pool.begin().await.unwrap();
        sqlx::query(&format!("INSERT INTO {}(topic,payload) VALUES ($1,$2)",f.relation))
            .bind(&f.topic).bind(serde_json::json!({"id":"late-a","tenant_id":"source-capture-ci","project_id":"default"}))
            .execute(&mut *held).await.unwrap();
        f.insert("committed-b").await;
        let before = {
            let runtime = runtime.clone();
            let source = source.clone();
            tokio::spawn(async move { runtime.tail_source(source).await })
        };
        wait_receipts(&f, 1).await;
        let offsets = runtime.config.offsets_relation();
        let last: String = sqlx::query_scalar(&format!(
            "SELECT last_offset FROM {offsets} WHERE slot_name=$1"
        ))
        .bind(format!("cdc_source:{}", source.offset_namespace()))
        .fetch_one(&f.admin)
        .await
        .unwrap();
        assert!(
            last.starts_with("capture-v1:"),
            "B is actually durably published and acknowledged before A commits"
        );
        before.abort();
        let _ = before.await;
        sqlx::query(&format!(
            "DELETE FROM {} WHERE payload->>'id'='committed-b'",
            f.relation
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        held.commit().await.unwrap();
        let resumed = {
            let runtime = runtime.clone();
            let source = source.clone();
            tokio::spawn(async move { runtime.tail_source(source).await })
        };
        wait_receipts(&f, 2).await;
        resumed.abort();
        let _ = resumed.await;
        let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
        let ids: Vec<String> = sqlx::query_scalar(&format!(
            "SELECT payload->'after'->>'id' FROM {journal} WHERE topic=$1 ORDER BY journal_position"
        ))
        .bind(&topic)
        .fetch_all(&f.admin)
        .await
        .unwrap();
        assert_eq!(
            ids,
            vec!["committed-b", "late-a"],
            "source receipts must recover late A after actual B publication/deletion and restart"
        );
        clear_destination(&f, &topic).await;
        drop(source);
        drop(runtime);
        f.close().await;
    }

    #[tokio::test]
    #[ignore = "requires actual source/destination PostgreSQL and Kafka; native CI"]
    async fn live_source_ack_failure_and_cancellation_stop_before_later_publication() {
        let _guard = live_cdc_db_lock().lock().await;
        let f = SourceDatabase::new().await;
        let source = f.prepared("engine").await;
        sqlx::query(&format!("INSERT INTO {}(topic,payload) VALUES ($1,$2)",f.relation))
            .bind(&f.topic).bind(serde_json::json!({"id":"first","tenant_id":"source-capture-ci","project_id":"default","password":"private-ci-image"}))
            .execute(&f.pool).await.unwrap();
        f.insert("second").await;
        let topic = format!("udb.cdc.postgres.{}", f.topic);
        let brokers = live_kafka_brokers();
        ensure_live_kafka_topic(&brokers, &topic).await;
        let config = CdcConfig {
            valid_topics: vec![topic.clone()],
            source_sensitive_fields: vec!["password".into()],
            ..CdcConfig::default()
        };
        let runtime = engine(&f, &brokers, config);
        let receipts = f.authority(super::super::postgres_source::RECEIPTS);
        sqlx::query(&format!(
            "ALTER TABLE {receipts} ADD CONSTRAINT reject_source_receipt CHECK(slot<>'engine')"
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        let error =
            tokio::time::timeout(Duration::from_secs(20), runtime.tail_source(source.clone()))
                .await
                .unwrap()
                .unwrap_err();
        assert!(
            error.contains("reject_source_receipt"),
            "must reach actual source ACK failure after destination commit: {error}"
        );
        assert_eq!(receipt_count(&f).await, 0);
        let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
        let published: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&f.admin)
                .await
                .unwrap();
        assert_eq!(
            published, 1,
            "failed source ACK must stop before publishing the second event"
        );
        let image: serde_json::Value =
            sqlx::query_scalar(&format!("SELECT payload FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&f.admin)
                .await
                .unwrap();
        assert_ne!(
            image["after"]["password"], "private-ci-image",
            "external publication must retain real redaction"
        );
        sqlx::query(&format!(
            "ALTER TABLE {receipts} DROP CONSTRAINT reject_source_receipt"
        ))
        .execute(&f.pool)
        .await
        .unwrap();
        // A real capture-row lock holds the receipt FK check after destination
        // publication, without blocking the earlier consumer destination claim.
        // Cancellation must roll back ACK and release its serving pool capacity.
        let capture = f.authority(super::super::postgres_source::CAPTURE);
        let mut held = f.pool.begin().await.unwrap();
        let blocker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *held)
            .await
            .unwrap();
        sqlx::query(&format!(
            "SELECT capture_id FROM {capture} ORDER BY capture_order LIMIT 1 FOR UPDATE"
        ))
        .fetch_one(&mut *held)
        .await
        .unwrap();
        let task = {
            let runtime = runtime.clone();
            let source = source.clone();
            tokio::spawn(async move { runtime.tail_source(source).await })
        };
        tokio::time::timeout(Duration::from_secs(5),async {
            loop {
                let blocked:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=$1 AND application_name='udb-cdc-source-capture' AND $2=ANY(pg_blocking_pids(pid)))")
                    .bind(&f.database).bind(blocker).fetch_one(&f.pool).await.unwrap();
                if blocked {break;} tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("observe actual source receipt blocked behind owned row lock");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        held.commit().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5),async {
            loop {
                let active:i64=sqlx::query_scalar("SELECT COUNT(*) FROM pg_stat_activity WHERE datname=$1 AND application_name='udb-cdc-source-capture' AND state='active'")
                    .bind(&f.database).fetch_one(&f.pool).await.unwrap();
                if active==0 {break;} tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("cancelled source attempt must release active database work");
        assert_eq!(
            receipt_count(&f).await,
            0,
            "cancelled transaction cannot acknowledge the event"
        );
        let resumed = {
            let runtime = runtime.clone();
            let source = source.clone();
            tokio::spawn(async move { runtime.tail_source(source).await })
        };
        wait_receipts(&f, 2).await;
        resumed.abort();
        let _ = resumed.await;
        let published: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&f.admin)
                .await
                .unwrap();
        assert_eq!(
            published, 2,
            "immutable capture IDs must deduplicate destination journal retries"
        );
        clear_destination(&f, &topic).await;
        drop(source);
        drop(runtime);
        f.close().await;
    }

    #[tokio::test]
    #[ignore = "requires actual separate source databases and Kafka; native CI"]
    async fn live_source_database_identity_and_destination_generation_binding_are_durable() {
        let _guard = live_cdc_db_lock().lock().await;
        let first = SourceDatabase::new().await;
        let mut second = SourceDatabase::new().await;
        second.topic = first.topic.clone();
        sqlx::query(&format!("DROP TABLE {}", second.relation))
            .execute(&second.pool)
            .await
            .unwrap();
        second.relation = first.relation.clone();
        sqlx::query(&format!("CREATE TABLE {}(event_seq BIGSERIAL PRIMARY KEY,topic TEXT NOT NULL,payload JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())",second.relation))
            .execute(&second.pool).await.unwrap();
        let a = first.prepared("same-slot").await;
        let b = second.prepared("same-slot").await;
        first.insert("same-original-tuple").await;
        second.insert("same-original-tuple").await;
        assert_ne!(a.offset_namespace(), b.offset_namespace());
        assert_ne!(a.enrollment_binding(), b.enrollment_binding());
        let topic = format!("udb.cdc.postgres.{}", first.topic);
        let brokers = live_kafka_brokers();
        ensure_live_kafka_topic(&brokers, &topic).await;
        let runtime = engine(
            &first,
            &brokers,
            CdcConfig {
                valid_topics: vec![topic.clone()],
                ..CdcConfig::default()
            },
        );
        for (f, source) in [(&first, a.clone()), (&second, b.clone())] {
            let task = {
                let runtime = runtime.clone();
                tokio::spawn(async move { runtime.tail_source(source).await })
            };
            wait_receipts(f, 1).await;
            task.abort();
            let _ = task.await;
        }
        let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
        let count: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&first.admin)
                .await
                .unwrap();
        assert_eq!(
            count, 2,
            "different source databases cannot collide on backend/topic/sequence tuples"
        );
        let schema = crate::runtime::system::SystemCatalogConfig::current()
            .cdc
            .system_schema;
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", qi(&schema)))
            .execute(&first.pool)
            .await
            .unwrap();
        assert!(
            first
                .factory("same-slot")
                .prepare()
                .await
                .err()
                .unwrap()
                .contains("capture catalog was removed")
        );
        // Destroy even the independent source marker and recreate the same
        // original relation. The destination still refuses the new generation.
        sqlx::query(&format!("DROP TABLE {}", first.relation))
            .execute(&first.pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE {}(event_seq BIGSERIAL PRIMARY KEY,topic TEXT NOT NULL,payload JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())",first.relation))
            .execute(&first.pool).await.unwrap();
        let reset = first.prepared("same-slot").await;
        first.insert("reset-row").await;
        let error = runtime.tail_source(reset.clone()).await.unwrap_err();
        assert!(
            error.contains("durable destination binding"),
            "must refuse publishing after source authority reset: {error}"
        );
        assert_eq!(receipt_count(&first).await, 0);
        let count_after: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&first.admin)
                .await
                .unwrap();
        assert_eq!(count_after, 2);
        clear_destination(&first, &topic).await;
        drop(a);
        drop(b);
        drop(reset);
        drop(runtime);
        first.close().await;
        second.close().await;
    }

    #[tokio::test]
    #[ignore = "requires actual source and two destination databases plus Kafka; native CI"]
    async fn live_source_destination_claim_refuses_competition_standalone_receipts_and_reset() {
        let _guard = live_cdc_db_lock().lock().await;
        let f = SourceDatabase::new().await;
        let d1 = SourceDatabase::new().await;
        let d2 = SourceDatabase::new().await;
        for destination in [&d1, &d2] {
            crate::runtime::system::ensure_system_catalog(&destination.pool)
                .await
                .unwrap();
        }
        let a = f.prepared("bound").await;
        let b = f.prepared("bound").await;
        let stale = f.prepared("bound").await;
        f.insert("before-binding").await;
        let original = next(&stale).await;
        let brokers = live_kafka_brokers();
        let topic = format!("udb.cdc.postgres.{}", f.topic);
        ensure_live_kafka_topic(&brokers, &topic).await;
        let config = CdcConfig {
            valid_topics: vec![topic.clone()],
            ..CdcConfig::default()
        };
        let first = engine_on(d1.pool.clone(), d1.dsn.clone(), &brokers, config.clone());
        let second = engine_on(d2.pool.clone(), d2.dsn.clone(), &brokers, config.clone());
        let (one, two) = tokio::join!(
            first.bind_source_destination(a.as_ref()),
            second.bind_source_destination(b.as_ref())
        );
        assert_ne!(
            one.is_ok(),
            two.is_ok(),
            "exactly one actual destination may atomically own a source generation and slot"
        );
        let (winner, source, target, loser, losing_source, losing_target) = if one.is_ok() {
            assert!(
                two.unwrap_err()
                    .starts_with("CDC_SOURCE_DESTINATION_REFUSED:")
            );
            (first, a, &d1, second, b, &d2)
        } else {
            assert!(
                one.unwrap_err()
                    .starts_with("CDC_SOURCE_DESTINATION_REFUSED:")
            );
            (second, b, &d2, first, a, &d1)
        };
        let claims = f.authority(super::super::postgres_source::DESTINATIONS);
        let owned: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {claims} WHERE slot='bound'"))
                .fetch_one(&f.pool)
                .await
                .unwrap();
        assert_eq!(owned, 1, "competing claims cannot fork receipt authority");
        assert!(
            stale
                .acknowledge(&original)
                .await
                .unwrap_err()
                .starts_with("CDC_SOURCE_DESTINATION_REFUSED:"),
            "a previously prepared standalone adapter cannot forge bound completion"
        );
        assert_eq!(receipt_count(&f).await, 0);
        assert!(
            loser
                .tail_source(losing_source.clone())
                .await
                .unwrap_err()
                .starts_with("CDC_SOURCE_DESTINATION_REFUSED:")
        );
        let task = {
            let runtime = winner.clone();
            let source = source.clone();
            tokio::spawn(async move { runtime.tail_source(source).await })
        };
        wait_receipts(&f, 1).await;
        task.abort();
        let _ = task.await;
        let journal = crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
        let winner_rows: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&target.pool)
                .await
                .unwrap();
        let loser_rows: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                .bind(&topic)
                .fetch_one(&losing_target.pool)
                .await
                .unwrap();
        assert_eq!(winner_rows, 1);
        assert_eq!(
            loser_rows, 0,
            "refused destination must publish no source event"
        );
        // Re-open both actual databases through fresh adapter/engine pools. The
        // immutable destination installation and consumer claim must survive.
        let restarted_source = f.prepared("bound").await;
        let reopened = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&target.dsn)
            .await
            .unwrap();
        let restarted = engine_on(reopened.clone(), target.dsn.clone(), &brokers, config);
        restarted
            .bind_source_destination(restarted_source.as_ref())
            .await
            .unwrap();
        let mut quiet = restarted_source.open("").await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), quiet.next())
                .await
                .is_err(),
            "committed bound receipts survive reconnection"
        );
        drop(quiet);
        f.insert("after-restart").await;
        let task = {
            let runtime = restarted.clone();
            let source = restarted_source.clone();
            tokio::spawn(async move { runtime.tail_source(source).await })
        };
        wait_receipts(&f, 2).await;
        task.abort();
        let _ = task.await;
        let standalone = f.prepared("standalone").await;
        let event = next(&standalone).await;
        standalone.acknowledge(&event).await.unwrap();
        let refused = restarted
            .bind_source_destination(standalone.as_ref())
            .await
            .unwrap_err();
        assert!(
            refused.contains("standalone receipts"),
            "first broker claim cannot reinterpret previous standalone completion: {refused}"
        );
        let standalone_claims: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {claims} WHERE slot='standalone'"
        ))
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(standalone_claims, 0);
        let before = receipt_count(&f).await;
        // A new destination catalog installation at the same database/name
        // cannot silently reuse another installation's completed source queue.
        let offsets = CdcConfig::default().offsets_relation();
        sqlx::query(&format!("DROP TABLE {offsets}"))
            .execute(&target.pool)
            .await
            .unwrap();
        crate::runtime::system::ensure_system_catalog(&target.pool)
            .await
            .unwrap();
        let refused = restarted
            .bind_source_destination(restarted_source.as_ref())
            .await
            .unwrap_err();
        assert!(
            refused.starts_with("CDC_SOURCE_DESTINATION_REFUSED:"),
            "destination reset must require a new consumer slot: {refused}"
        );
        assert_eq!(
            receipt_count(&f).await,
            before,
            "destination refusal cannot clear immutable receipts"
        );
        drop(stale);
        drop(source);
        drop(losing_source);
        drop(standalone);
        drop(restarted_source);
        drop(winner);
        drop(loser);
        drop(restarted);
        reopened.close().await;
        f.close().await;
        d1.close().await;
        d2.close().await;
    }

    #[tokio::test]
    #[ignore = "requires actual PostgreSQL/Kafka quarantine outcomes; native CI"]
    async fn live_source_failed_quarantine_never_receipts_or_skips_the_event() {
        let _guard = live_cdc_db_lock().lock().await;
        for mode in ["identity-db", "topic-db", "identity-kafka"] {
            let f = SourceDatabase::new().await;
            let source = f.prepared("quarantine").await;
            let identity = mode.starts_with("identity");
            sqlx::query(&format!("INSERT INTO {}(topic,payload) VALUES ($1,$2)",f.relation))
                .bind(&f.topic).bind(serde_json::json!({"id":"first","tenant_id":if identity {""} else {"source-capture-ci"},"project_id":"default"}))
                .execute(&f.pool).await.unwrap();
            f.insert("later").await;
            let topic = format!("udb.cdc.postgres.{}", f.topic);
            let brokers = live_kafka_brokers();
            ensure_live_kafka_topic(&brokers, &topic).await;
            let dlq_topic = format!("udb.cdc.source.dlq.{}", Uuid::new_v4().simple());
            ensure_live_kafka_topic(&brokers, &dlq_topic).await;
            let config = CdcConfig {
                valid_topics: if identity {
                    vec![topic.clone()]
                } else {
                    vec!["denied.source.v1".into()]
                },
                dlq_topic,
                ..CdcConfig::default()
            };
            let runtime = engine(
                &f,
                if mode.ends_with("kafka") {
                    "127.0.0.1:1"
                } else {
                    &brokers
                },
                config,
            );
            let dlq = crate::runtime::system::SystemCatalogConfig::current().dlq_relation();
            let constraint = format!("source_quarantine_{}", Uuid::new_v4().simple());
            if mode.ends_with("db") {
                sqlx::query(&format!("ALTER TABLE {dlq} ADD CONSTRAINT {} CHECK(payload->'failed_event'->>'source' IS DISTINCT FROM {})",qi(&constraint),crate::generation::sql::ql(&f.topic)))
                    .execute(&f.admin).await.unwrap();
            }
            let error =
                tokio::time::timeout(Duration::from_secs(45), runtime.tail_source(source.clone()))
                    .await
                    .unwrap()
                    .unwrap_err();
            assert!(
                error.contains("quarantine was not durably completed"),
                "must observe failed actual quarantine: {error}"
            );
            assert_eq!(receipt_count(&f).await, 0);
            let journal =
                crate::runtime::system::SystemCatalogConfig::current().cdc_journal_relation();
            let count: i64 =
                sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                    .bind(&topic)
                    .fetch_one(&f.admin)
                    .await
                    .unwrap();
            assert_eq!(
                count, 0,
                "later event cannot publish past failed quarantine"
            );
            if mode.ends_with("db") {
                sqlx::query(&format!(
                    "ALTER TABLE {dlq} DROP CONSTRAINT {}",
                    qi(&constraint)
                ))
                .execute(&f.admin)
                .await
                .unwrap();
            }
            let recovery = engine(&f, &brokers, runtime.config.clone());
            let recovered = {
                let recovery = recovery.clone();
                let source = source.clone();
                tokio::spawn(async move { recovery.tail_source(source).await })
            };
            wait_receipts(&f, 2).await;
            recovered.abort();
            let _ = recovered.await;
            let quarantined: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {dlq} WHERE payload->'failed_event'->>'source'=$1"
            ))
            .bind(&f.topic)
            .fetch_one(&f.admin)
            .await
            .unwrap();
            assert_eq!(quarantined, if identity { 1 } else { 2 });
            let later: i64 =
                sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {journal} WHERE topic=$1"))
                    .bind(&topic)
                    .fetch_one(&f.admin)
                    .await
                    .unwrap();
            assert_eq!(
                later,
                if identity { 1 } else { 0 },
                "only confirmed quarantine permits later processing"
            );
            clear_destination(&f, &topic).await;
            sqlx::query(&format!(
                "DELETE FROM {dlq} WHERE payload->'failed_event'->>'source'=$1"
            ))
            .bind(&f.topic)
            .execute(&f.admin)
            .await
            .unwrap();
            drop(source);
            drop(runtime);
            drop(recovery);
            f.close().await;
        }
    }
}
