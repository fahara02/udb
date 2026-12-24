//! Consumer groups against PostgreSQL, through the served credential path: two
//! members sharing a stream, a member that disappears, redelivery, a broker
//! restart, order per key, the dead-letter path and tenant isolation.
use super::*;
use crate::proto::{
    CdcEventFailure, ClaimCdcEventsRequest, ClaimCdcEventsResponse, SettleCdcEventsRequest,
};
use crate::runtime::cdc::consumer_group::{ClaimOptions, GroupKey};
use std::collections::{BTreeMap, BTreeSet};

/// `(partition key, position, delivery)` of each claimed event.
type Seen = Vec<(String, i64, u32)>;

async fn seed_key(f: &Fixture, tenant: &str, key: &str) -> i64 {
    let id = Uuid::new_v4();
    let payload = serde_json::json!({
        "event_id": id, "event_type": f.topic, "tenant_id": tenant, "project_id": "default",
    });
    let journal = SystemCatalogConfig::current().cdc_journal_relation();
    sqlx::query_scalar(&format!(
        "INSERT INTO {journal} (event_id, topic, partition_key, payload, published_at) \
         VALUES ($1, $2, $3, $4, NOW()) RETURNING journal_position"
    ))
    .bind(id)
    .bind(&f.topic)
    .bind(key)
    .bind(payload)
    .fetch_one(&f.pool)
    .await
    .expect("seed a retained event with a key")
}

fn claim(f: &Fixture, member: &str) -> ClaimCdcEventsRequest {
    ClaimCdcEventsRequest {
        group_name: "workers".into(),
        member_name: member.into(),
        topic_pattern: f.topic.clone(),
        start: crate::proto::CdcConsumerStart::Earliest as i32,
        max_events: 1_000,
        ..Default::default()
    }
}

fn settle(f: &Fixture, lease_id: &str, acked: &[i64]) -> SettleCdcEventsRequest {
    SettleCdcEventsRequest {
        group_name: "workers".into(),
        topic_pattern: f.topic.clone(),
        lease_id: lease_id.into(),
        acked_positions: acked.to_vec(),
        ..Default::default()
    }
}

fn seen(response: &ClaimCdcEventsResponse) -> Seen {
    response
        .events
        .iter()
        .map(|claimed| {
            let event = claimed.event.as_ref().expect("claimed envelope");
            (
                event.partition_key.clone(),
                event.journal_position,
                claimed.delivery_attempt,
            )
        })
        .collect()
}

fn positions(seen: &Seen) -> Vec<i64> {
    seen.iter().map(|(_, position, _)| *position).collect()
}

async fn claimed(f: &Fixture, request_body: ClaimCdcEventsRequest) -> ClaimCdcEventsResponse {
    f.client
        .clone()
        .claim_cdc_events(request(request_body, &f.tokens[0]))
        .await
        .expect("claim as the group's owner")
        .into_inner()
}

async fn settled(
    f: &Fixture,
    request_body: SettleCdcEventsRequest,
) -> crate::proto::SettleCdcEventsResponse {
    f.client
        .clone()
        .settle_cdc_events(request(request_body, &f.tokens[0]))
        .await
        .expect("settle as the group's owner")
        .into_inner()
}

/// End every running lease and retry delay of the fixture's groups now.
async fn end_waits(f: &Fixture) {
    let slots = SystemCatalogConfig::current().cdc_consumer_group_slots_relation();
    sqlx::query(&format!(
        "UPDATE {slots} SET available_at = NOW() - INTERVAL '1 second' WHERE tenant_id = $1"
    ))
    .bind(&f.tenant)
    .execute(&f.pool)
    .await
    .expect("end leases");
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_group_members_share_events_and_keep_order_per_key() {
    let _guard = super::super::support::live_native_service_db_lock()
        .lock()
        .await;
    let f = fixture().await;
    let mut expected: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for key in 0..12 {
        for _ in 0..4 {
            let key = format!("row-{key}");
            let position = seed_key(&f, &f.tenant, &key).await;
            expected.entry(key).or_default().push(position);
        }
    }

    // Both members hold events at once, and never the same key.
    let first = claimed(
        &f,
        ClaimCdcEventsRequest {
            max_events: 8,
            ..claim(&f, "a")
        },
    )
    .await;
    let second = claimed(&f, claim(&f, "b")).await;
    let keys = |response: &ClaimCdcEventsResponse| -> BTreeSet<String> {
        seen(response).into_iter().map(|(key, _, _)| key).collect()
    };
    assert_eq!(first.events.len(), 8);
    assert!(!second.events.is_empty(), "the second member gets a share");
    assert!(
        keys(&first).is_disjoint(&keys(&second)),
        "a key is with one member at a time"
    );
    assert_ne!(first.lease_id, second.lease_id);

    let mut delivered: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    let mut open = vec![first, second];
    while let Some(response) = open.pop() {
        for (key, position, attempt) in seen(&response) {
            assert_eq!(attempt, 1, "a settled event is not delivered twice");
            delivered.entry(key).or_default().push(position);
        }
        let result = settled(
            &f,
            settle(&f, &response.lease_id, &positions(&seen(&response))),
        )
        .await;
        assert!(result.rejected_positions.is_empty() && !result.lease_held);
        if open.is_empty() {
            let more = claimed(&f, claim(&f, "a")).await;
            if !more.events.is_empty() {
                open.push(more);
            }
        }
    }
    assert_eq!(delivered, expected, "every event once, in order per key");

    // The group reports its position with the named consumers.
    let (_, owner) = cursor(&f, "group/workers").await;
    assert_eq!(owner, format!("user:{}", f.users[0]));
    f.close().await;
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_group_replaces_a_lost_member_when_its_lease_ends() {
    let _guard = super::super::support::live_native_service_db_lock()
        .lock()
        .await;
    let f = fixture().await;
    let one = seed_key(&f, &f.tenant, "row").await;
    let two = seed_key(&f, &f.tenant, "row").await;
    let lost = claimed(
        &f,
        ClaimCdcEventsRequest {
            lease_seconds: 2,
            ..claim(&f, "lost")
        },
    )
    .await;
    assert_eq!(positions(&seen(&lost)), [one, two]);
    let three = seed_key(&f, &f.tenant, "row").await;
    assert!(
        claimed(&f, claim(&f, "next")).await.events.is_empty(),
        "the key stays with the lease holder, its newer event included"
    );
    // One waiting call spans the end of the lease.
    let taken = claimed(
        &f,
        ClaimCdcEventsRequest {
            wait_ms: 5_000,
            ..claim(&f, "next")
        },
    )
    .await;
    assert_eq!(
        seen(&taken),
        [
            ("row".to_string(), one, 2),
            ("row".to_string(), two, 2),
            ("row".to_string(), three, 1)
        ]
    );
    let late = settled(&f, settle(&f, &lost.lease_id, &[one])).await;
    assert_eq!(late.rejected_positions, [one], "the lost member is told");
    assert!(!late.lease_held);
    let done = settled(&f, settle(&f, &taken.lease_id, &[one, two, three])).await;
    assert!(done.rejected_positions.is_empty());
    f.close().await;
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_group_continues_after_a_restart_with_only_unsettled_events() {
    let _guard = super::super::support::live_native_service_db_lock()
        .lock()
        .await;
    let f = fixture().await;
    let mut all = Vec::new();
    for key in ["a", "a", "b", "b"] {
        all.push(seed_key(&f, &f.tenant, key).await);
    }
    let before = claimed(&f, claim(&f, "m")).await;
    assert_eq!(positions(&seen(&before)), all);
    // Out of order within one lease: only what is acknowledged is settled.
    let part = settled(&f, settle(&f, &before.lease_id, &[all[1], all[2]])).await;
    assert!(part.lease_held);

    // A second broker process with its own engine; nothing is kept in memory.
    let mut restarted = f.service.clone();
    restarted.cdc_engine = Some(f.remote.clone());
    end_waits(&f).await;
    let after = restarted
        .claim_cdc_events(request(claim(&f, "m2"), &f.tokens[0]))
        .await
        .expect("claim after the restart")
        .into_inner();
    assert_eq!(
        seen(&after),
        [("a".to_string(), all[0], 2), ("b".to_string(), all[3], 2)]
    );
    // A graceful stop gives events back at once and charges no attempt.
    let mut release = settle(&f, &after.lease_id, &[all[0]]);
    release.release = true;
    assert!(!settled(&f, release).await.lease_held);
    let rest = claimed(&f, claim(&f, "m3")).await;
    assert_eq!(seen(&rest), [("b".to_string(), all[3], 2)]);
    settled(&f, settle(&f, &rest.lease_id, &[all[3]])).await;
    assert!(claimed(&f, claim(&f, "m3")).await.events.is_empty());
    f.close().await;
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_group_dead_letters_failing_events_and_keeps_the_key_moving() {
    let _guard = super::super::support::live_native_service_db_lock()
        .lock()
        .await;
    let f = fixture().await;
    let poison = seed_key(&f, &f.tenant, "row").await;
    let crash = seed_key(&f, &f.tenant, "row").await;
    let good = seed_key(&f, &f.tenant, "row").await;
    let limited = || ClaimCdcEventsRequest {
        max_delivery_attempts: 2,
        ..claim(&f, "m")
    };
    let fail = |lease: &str, position: i64| SettleCdcEventsRequest {
        failures: vec![CdcEventFailure {
            journal_position: position,
            reason: "handler rejected fixture".into(),
        }],
        ..settle(&f, lease, &[])
    };

    let first = claimed(&f, limited()).await;
    assert_eq!(positions(&seen(&first)), [poison, crash, good]);
    let failed = settled(&f, fail(&first.lease_id, poison)).await;
    assert_eq!((failed.dead_lettered_events, failed.lease_held), (0, false));
    assert!(
        claimed(&f, limited()).await.events.is_empty(),
        "a failed event is delivered again after a delay"
    );
    end_waits(&f).await;
    let second = claimed(&f, limited()).await;
    assert_eq!(seen(&second), [("row".to_string(), poison, 2)], "alone");
    let failed = settled(&f, fail(&second.lease_id, poison)).await;
    assert_eq!(failed.dead_lettered_events, 1);

    // A member that keeps dying on one event reaches the same dead-letter path.
    let third = claimed(&f, limited()).await;
    assert_eq!(positions(&seen(&third)), [crash, good]);
    end_waits(&f).await;
    let fourth = claimed(&f, limited()).await;
    assert_eq!(seen(&fourth), [("row".to_string(), crash, 2)], "alone");
    end_waits(&f).await;
    let fifth = claimed(&f, limited()).await;
    assert_eq!(fifth.dead_lettered_events, 1);
    assert_eq!(seen(&fifth), [("row".to_string(), good, 2)]);
    settled(&f, settle(&f, &fifth.lease_id, &[good])).await;

    let config = SystemCatalogConfig::current();
    let dlq = config.dlq_relation();
    let rows: Vec<(i64, String, String, serde_json::Value)> = sqlx::query_as(&format!(
        "SELECT j.journal_position, d.status, d.error_message, d.payload FROM {dlq} d \
         JOIN {} j ON j.event_id = d.event_id WHERE d.tenant_id = $1 ORDER BY j.journal_position",
        config.cdc_journal_relation()
    ))
    .bind(&f.tenant)
    .fetch_all(&f.pool)
    .await
    .expect("read dead letters");
    assert_eq!(rows.len(), 2);
    assert_eq!((rows[0].0, rows[1].0), (poison, crash));
    assert!(rows.iter().all(|row| row.1 == "QUARANTINED"));
    assert_eq!(rows[0].2, "handler rejected fixture");
    assert!(rows[1].2.contains("lease ended"));
    let failure = rows[0].3["consumer_failures"]
        .as_object()
        .and_then(|failures| failures.values().next())
        .expect("consumer failure record");
    assert_eq!(failure["consumer_name"], "group/workers");
    assert_eq!(failure["attempts"], 2);
    sqlx::query(&format!("DELETE FROM {dlq} WHERE tenant_id = $1"))
        .bind(&f.tenant)
        .execute(&f.pool)
        .await
        .expect("clean DLQ fixture");
    f.close().await;
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_group_is_bound_to_its_tenant_owner_and_topic() {
    let _guard = super::super::support::live_native_service_db_lock()
        .lock()
        .await;
    let f = fixture().await;
    seed_key(&f, "foreign-tenant", "row").await;
    let mine = seed_key(&f, &f.tenant, "row").await;
    let held = claimed(&f, claim(&f, "m")).await;
    assert_eq!(
        positions(&seen(&held)),
        [mine],
        "another tenant's event on the same topic and key is not delivered"
    );

    // Another verified user of the tenant can neither join nor settle.
    let mut client = f.client.clone();
    let join = client
        .claim_cdc_events(request(claim(&f, "m"), &f.tokens[1]))
        .await
        .expect_err("another principal's group");
    assert_eq!(join.code(), Code::PermissionDenied);
    let steal = client
        .settle_cdc_events(request(settle(&f, &held.lease_id, &[mine]), &f.tokens[1]))
        .await
        .expect_err("another principal's lease");
    assert_eq!(steal.code(), Code::PermissionDenied);

    // The topic authorization of a subscription applies unchanged.
    let mut other_topic = claim(&f, "m");
    other_topic.topic_pattern = "udb.cdc.foreign.v1".into();
    let refused = client
        .claim_cdc_events(request(other_topic, &f.tokens[0]))
        .await
        .expect_err("a topic without a grant");
    assert_eq!(refused.code(), Code::PermissionDenied);

    // Below the RPC, the topic policy still binds the group to its tenant.
    let foreign = GroupKey {
        tenant_id: Uuid::new_v4().to_string(),
        project_id: "default".into(),
        group: "workers".into(),
        topic_pattern: f.topic.clone(),
        owner: format!("user:{}", f.users[0]),
    };
    let options = ClaimOptions {
        member: "m".into(),
        max_events: 10,
        lease_seconds: 30,
        max_attempts: 5,
        wait: Duration::ZERO,
    };
    let denied = f
        .engine
        .claim_group_events(&foreign, &["udb:cdc:read".to_string()], true, &options)
        .await
        .expect_err("a tenant the topic policy does not allow");
    assert_eq!(denied.code(), Code::PermissionDenied);

    settled(&f, settle(&f, &held.lease_id, &[mine])).await;
    f.close().await;
}

#[tokio::test]
#[ignore = "requires real PostgreSQL; CI runs all ignored native lib tests"]
async fn live_cdc_group_takes_over_a_single_consumers_position() {
    let _guard = super::super::support::live_native_service_db_lock()
        .lock()
        .await;
    let f = fixture().await;
    let handled = seed(&f, &f.topic, &f.tenant, "default", 1).await;
    f.client
        .clone()
        .ack_cdc_events(request(
            acknowledgment("workers", &f.topic, handled),
            &f.tokens[0],
        ))
        .await
        .expect("single consumer acknowledges");
    let next_event = seed_key(&f, &f.tenant, "row").await;
    let latest = ClaimCdcEventsRequest {
        start: crate::proto::CdcConsumerStart::Latest as i32,
        ..claim(&f, "m")
    };
    let response = claimed(&f, latest).await;
    assert_eq!(positions(&seen(&response)), [next_event]);
    // The single consumer keeps its own position.
    assert_eq!(cursor(&f, "workers").await.0, handled);
    settled(&f, settle(&f, &response.lease_id, &[next_event])).await;
    // A group with neither a position nor `start` begins at the head.
    let mut fresh = claim(&f, "m");
    fresh.group_name = "fresh".into();
    fresh.start = 0;
    assert!(claimed(&f, fresh).await.events.is_empty());
    f.close().await;
}
