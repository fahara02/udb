//! Consumer groups: several members of one service share a change stream.
//!
//! The journal is the queue, and a group is a named consumer whose position is
//! split into [`GROUP_SLOTS`] slots. An event belongs to the slot its partition
//! key hashes to, and a claim leases whole slots, so one key is only ever with
//! one member and arrives in journal order. A slot row holds the position it has
//! read through and the events delivered but not settled, so there is no row and
//! no statement per event, and nothing to rebalance: a slot is free again when
//! its events are settled or its lease ends.
//!
//! The group's own row lives with the named consumers' positions. That gives it
//! the same owner rule, lag report and journal-retention hold, and its row lock
//! serializes the group's claims. Settlements lock only their own slots.
//!
//! [`plan_claim`] and [`plan_settle`] decide; the database code around them only
//! reads state, writes the decision and dead-letters.
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;
use wildmatch::WildMatch;

use super::engine_tail::{
    cdc_stream_privileged, journal_row_in_scope, stream_journal_poll_interval,
};
use super::{CdcEngine, CdcEnvelope, consumer_dlq, journal};
use crate::runtime::executor_utils::{
    internal_status, policy_status_with_code, sqlx_error_to_status,
};
use crate::runtime::system::SystemCatalogConfig;

/// Slots of a new group: the most members that can hold events at once. It
/// divides 256, so the first digest byte spreads keys evenly. An existing group
/// keeps the number of slot rows it was created with.
const GROUP_SLOTS: i32 = 64;
/// Most journal rows one claim transaction reads.
const MAX_SCAN_PAGE: usize = 1_000;
const MIN_SCAN_PAGE: usize = 100;
/// A claim stops near this much payload, below gRPC's default 4 MiB message.
const MAX_CLAIM_BYTES: usize = 2 * 1024 * 1024;
/// A position is stored without an event only when it moved this far; reading
/// fewer rows again is cheaper than writing every slot on every claim.
const POSITION_WRITE_STRIDE: i64 = 500;
/// How long one call keeps reading past events that are not the caller's.
const SCAN_BUDGET: Duration = Duration::from_secs(5);
/// The longest delay before a failed slot is delivered again.
const MAX_RETRY_DELAY_SECS: f64 = 60.0;

/// The reason recorded for an event whose last allowed lease ended.
const LEASE_ENDED_REASON: &str =
    "the lease ended on the last allowed delivery without an acknowledgment";

pub(crate) fn schema_statement(config: &SystemCatalogConfig) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} (
                tenant_id TEXT NOT NULL,
                project_id TEXT NOT NULL DEFAULT '',
                consumer_name TEXT NOT NULL,
                topic_pattern TEXT NOT NULL,
                slot INTEGER NOT NULL CHECK (slot >= 0),
                read_position BIGINT NOT NULL,
                pending_positions BIGINT[] NOT NULL DEFAULT '{{}}',
                pending_attempts INTEGER[] NOT NULL DEFAULT '{{}}',
                lease_id UUID,
                lease_member TEXT NOT NULL DEFAULT '',
                lease_through BIGINT NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 5,
                available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                revision BIGINT NOT NULL DEFAULT 0,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (tenant_id, project_id, consumer_name, topic_pattern, slot),
                FOREIGN KEY (tenant_id, project_id, consumer_name, topic_pattern)
                    REFERENCES {} (tenant_id, project_id, consumer_name, topic_pattern) ON DELETE CASCADE
            )",
        config.cdc_consumer_group_slots_relation(),
        config.cdc_consumer_cursors_relation()
    )
}

/// A group as its verified owner names it.
#[derive(Debug, Clone)]
pub(crate) struct GroupKey {
    pub(crate) tenant_id: String,
    pub(crate) project_id: String,
    pub(crate) group: String,
    pub(crate) topic_pattern: String,
    pub(crate) owner: String,
}

impl GroupKey {
    /// The group's name among the stored consumer positions. `/` is not allowed
    /// in a consumer name, so the two cannot collide.
    pub(crate) fn stored_name(&self) -> String {
        format!("group/{}", self.group)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ClaimOptions {
    pub(crate) member: String,
    pub(crate) max_events: usize,
    pub(crate) lease_seconds: u32,
    pub(crate) max_attempts: i32,
    pub(crate) wait: Duration,
}

#[derive(Debug)]
pub(crate) struct ClaimedEvent {
    pub(crate) envelope: CdcEnvelope,
    pub(crate) slot: i32,
    pub(crate) attempt: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeadLettered {
    pub(crate) event_id: Uuid,
    pub(crate) attempts: i32,
}

#[derive(Debug, Default)]
pub(crate) struct GroupClaim {
    pub(crate) lease_id: Option<Uuid>,
    pub(crate) events: Vec<ClaimedEvent>,
    pub(crate) dead_lettered: Vec<DeadLettered>,
    pub(crate) pruned: usize,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Settlement {
    pub(crate) lease_id: Uuid,
    pub(crate) acked: Vec<i64>,
    pub(crate) failed: Vec<(i64, String)>,
    pub(crate) renew_seconds: Option<u32>,
    pub(crate) release: bool,
}

#[derive(Debug, Default)]
pub(crate) struct Settled {
    pub(crate) rejected: Vec<i64>,
    pub(crate) dead_lettered: Vec<DeadLettered>,
    pub(crate) lease_held: bool,
    pub(crate) pruned: usize,
}

// ── Decisions ───────────────────────────────────────────────────────────────

/// One slot as stored. `pending` is ascending `(position, deliveries)`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SlotState {
    slot: i32,
    read_position: i64,
    pending: Vec<(i64, i32)>,
    lease_through: i64,
    max_attempts: i32,
    /// No lease or retry delay is running.
    available: bool,
    revision: i64,
}

impl SlotState {
    /// Everything at or below this is settled. `group_floor` is a position every
    /// slot has passed, so a quiet slot need not be written to move forward.
    fn floor(&self, group_floor: i64) -> i64 {
        match self.pending.first() {
            Some((position, _)) => position - 1,
            None => self.read_position.max(group_floor),
        }
    }
}

/// What one journal row means to a claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScanRow {
    slot: i32,
    position: i64,
    bytes: usize,
    deliverable: bool,
}

/// New slot contents. Serialized as one JSON array, so any number of slots is
/// one UPDATE.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
struct SlotWrite {
    slot: i32,
    revision: i64,
    read_position: i64,
    pending_positions: Vec<i64>,
    pending_attempts: Vec<i32>,
    leased: bool,
    lease_through: i64,
    /// Seconds from now until the slot is available; `None` keeps the time.
    hold_secs: Option<f64>,
}

impl SlotWrite {
    fn new(slot: &SlotState, read_position: i64, pending: &[(i64, i32)]) -> Self {
        Self {
            slot: slot.slot,
            revision: slot.revision,
            read_position,
            pending_positions: pending.iter().map(|(position, _)| *position).collect(),
            pending_attempts: pending.iter().map(|(_, attempts)| *attempts).collect(),
            leased: false,
            lease_through: 0,
            hold_secs: Some(0.0),
        }
    }
}

#[derive(Debug, Default, PartialEq)]
struct ClaimPlan {
    /// `(row index, delivery number)`.
    deliver: Vec<(usize, i32)>,
    /// `(row index, deliveries made)`.
    dead: Vec<(usize, i32)>,
    writes: Vec<SlotWrite>,
    floor: i64,
    pruned: usize,
}

/// From this many deliveries on, an event is delivered alone in its slot. A
/// crash charges every event of its batch, so this separates the event that
/// causes it from the ones that were only next to it before any is
/// dead-lettered.
fn isolate_from(max_attempts: i32) -> i32 {
    (max_attempts - 1).clamp(1, 2)
}

/// Decide what one claim delivers. `rows` is every journal row of the pattern
/// after the available slots' floors, in order, up to `reached`.
fn plan_claim(
    slots: &[SlotState],
    group_floor: i64,
    rows: &[ScanRow],
    reached: i64,
    caught_up: bool,
    options: &ClaimOptions,
) -> ClaimPlan {
    struct Work {
        waiting: VecDeque<(i64, i32)>,
        kept: Vec<(i64, i32)>,
        read: i64,
        lease_through: i64,
        closed: bool,
        changed: bool,
    }
    let mut plan = ClaimPlan::default();
    let mut work: Vec<Work> = slots
        .iter()
        .map(|slot| Work {
            waiting: slot.pending.iter().copied().collect(),
            kept: Vec::new(),
            read: slot.read_position.max(group_floor),
            lease_through: 0,
            closed: !slot.available,
            changed: false,
        })
        .collect();
    let isolate = isolate_from(options.max_attempts);
    let mut through = reached;
    let mut bytes = 0usize;
    for (index, row) in rows.iter().enumerate() {
        if plan.deliver.len() >= options.max_events
            || (bytes > 0 && bytes + row.bytes > MAX_CLAIM_BYTES)
        {
            through = row.position - 1;
            break;
        }
        let Some(slot) = usize::try_from(row.slot)
            .ok()
            .and_then(|slot| work.get_mut(slot))
        else {
            continue;
        };
        if slot.closed {
            continue;
        }
        // A delivered event the ordered read no longer returns was removed by
        // journal retention.
        while slot
            .waiting
            .front()
            .is_some_and(|(position, _)| *position < row.position)
        {
            slot.waiting.pop_front();
            slot.changed = true;
            plan.pruned += 1;
        }
        let earlier = match slot.waiting.front() {
            Some((position, attempts)) if *position == row.position => Some(*attempts),
            _ => None,
        };
        if earlier.is_some() {
            slot.waiting.pop_front();
        } else if row.position <= slot.read {
            continue; // Settled before an event in front of it was.
        }
        slot.read = slot.read.max(row.position);
        let attempts = earlier.unwrap_or(0);
        if !row.deliverable {
            slot.changed |= earlier.is_some();
            continue;
        }
        if attempts >= options.max_attempts {
            plan.dead.push((index, attempts));
            slot.changed = true;
            continue;
        }
        let alone = attempts >= isolate;
        if alone && slot.lease_through > 0 {
            slot.kept.push((row.position, attempts));
            slot.closed = true;
            continue;
        }
        plan.deliver.push((index, attempts + 1));
        slot.kept.push((row.position, attempts + 1));
        slot.lease_through = row.position;
        slot.closed = alone;
        bytes += row.bytes;
    }
    let mut floor = i64::MAX;
    for (state, mut slot) in slots.iter().zip(work) {
        if !state.available {
            floor = floor.min(state.floor(group_floor));
            continue;
        }
        if !slot.closed {
            while slot
                .waiting
                .front()
                .is_some_and(|(position, _)| *position <= through)
            {
                slot.waiting.pop_front();
                slot.changed = true;
                plan.pruned += 1;
            }
            slot.read = slot.read.max(through);
        }
        slot.kept.extend(slot.waiting);
        floor = floor.min(slot.kept.first().map_or(slot.read, |(first, _)| first - 1));
        let moved = slot.read - state.read_position;
        let leased = slot.lease_through > 0;
        if leased
            || slot.changed
            || moved >= POSITION_WRITE_STRIDE
            // A full page without an event must not be read again.
            || (moved > 0 && !caught_up)
        {
            let mut write = SlotWrite::new(state, slot.read, &slot.kept);
            if leased {
                write.leased = true;
                write.lease_through = slot.lease_through;
                write.hold_secs = Some(f64::from(options.lease_seconds));
            }
            plan.writes.push(write);
        }
    }
    plan.floor = if floor == i64::MAX {
        group_floor
    } else {
        floor
    };
    plan
}

#[derive(Debug, Default, PartialEq)]
struct SettlePlan {
    writes: Vec<SlotWrite>,
    /// `(position, deliveries made, reason)`.
    dead: Vec<(i64, i32, String)>,
    rejected: Vec<i64>,
    lease_held: bool,
}

fn retry_delay_secs(attempts: i32) -> f64 {
    2f64.powi((attempts - 1).clamp(0, 16))
        .min(MAX_RETRY_DELAY_SECS)
}

/// Apply one settlement to the slots its lease still holds.
fn plan_settle(slots: &[SlotState], settlement: &Settlement) -> SettlePlan {
    let mut plan = SettlePlan::default();
    let acked: HashSet<i64> = settlement.acked.iter().copied().collect();
    let failed: HashMap<i64, &str> = settlement
        .failed
        .iter()
        .map(|(position, reason)| (*position, reason.as_str()))
        .collect();
    let mut found = HashSet::new();
    for slot in slots {
        let mut kept = Vec::with_capacity(slot.pending.len());
        let mut retry_secs: Option<f64> = None;
        let mut returned = false;
        for (position, attempts) in slot.pending.iter().copied() {
            if let Some(reason) = failed.get(&position) {
                found.insert(position);
                returned = true;
                if attempts >= slot.max_attempts {
                    plan.dead.push((position, attempts, (*reason).to_string()));
                } else {
                    kept.push((position, attempts));
                    let delay = retry_delay_secs(attempts);
                    retry_secs = Some(retry_secs.map_or(delay, |other| other.max(delay)));
                }
            } else if acked.contains(&position) {
                found.insert(position);
            } else {
                kept.push((position, attempts));
            }
        }
        let outstanding = kept
            .iter()
            .any(|(position, _)| *position <= slot.lease_through);
        let give_back = returned || settlement.release;
        if give_back {
            // Delivered in this lease but never tried: not an attempt.
            for (position, attempts) in &mut kept {
                if *position <= slot.lease_through && !failed.contains_key(position) {
                    *attempts = (*attempts - 1).max(0);
                }
            }
        }
        let mut write = SlotWrite::new(slot, slot.read_position, &kept);
        if give_back || !outstanding {
            write.hold_secs = Some(retry_secs.unwrap_or(0.0));
        } else {
            plan.lease_held = true;
            write.leased = true;
            write.lease_through = slot.lease_through;
            write.hold_secs = settlement.renew_seconds.map(f64::from);
            if write.hold_secs.is_none() && kept.len() == slot.pending.len() {
                continue; // Nothing changed.
            }
        }
        plan.writes.push(write);
    }
    let mut rejected: Vec<i64> = settlement
        .acked
        .iter()
        .copied()
        .chain(settlement.failed.iter().map(|(position, _)| *position))
        .filter(|position| !found.contains(position))
        .collect();
    rejected.sort_unstable();
    rejected.dedup();
    plan.rejected = rejected;
    plan
}

// ── Storage ─────────────────────────────────────────────────────────────────

fn read_failed(err: sqlx::Error) -> Status {
    sqlx_error_to_status("CDC consumer group read failed", &err)
}

fn write_failed(err: sqlx::Error) -> Status {
    sqlx_error_to_status("CDC consumer group write failed", &err)
}

fn owner_refusal() -> Status {
    policy_status_with_code(
        tonic::Code::PermissionDenied,
        "cdc",
        "cdc_consumer_owner_mismatch",
        "consumer group belongs to another verified principal",
    )
}

fn slot_state(row: &sqlx::postgres::PgRow) -> Result<SlotState, sqlx::Error> {
    let positions: Vec<i64> = row.try_get("pending_positions")?;
    let attempts: Vec<i32> = row.try_get("pending_attempts")?;
    if positions.len() != attempts.len() || !positions.is_sorted() {
        return Err(sqlx::Error::Protocol(
            "CDC consumer group slot has inconsistent pending events".into(),
        ));
    }
    Ok(SlotState {
        slot: row.try_get("slot")?,
        read_position: row.try_get("read_position")?,
        pending: positions.into_iter().zip(attempts).collect(),
        lease_through: row.try_get("lease_through")?,
        max_attempts: row.try_get("max_attempts")?,
        available: row.try_get("available")?,
        revision: row.try_get("revision")?,
    })
}

/// Store slot decisions in one statement and return the slots written. A slot
/// another call changed since it was read keeps that change.
async fn write_slots(
    conn: &mut PgConnection,
    config: &SystemCatalogConfig,
    key: &GroupKey,
    writes: &[SlotWrite],
    lease_id: Uuid,
    claim: Option<&ClaimOptions>,
) -> Result<HashSet<i32>, Status> {
    if writes.is_empty() {
        return Ok(HashSet::new());
    }
    let updates = serde_json::to_value(writes).map_err(|err| {
        internal_status(
            "cdc",
            "consumer_group_write",
            format!("consumer group state does not serialize: {err}"),
        )
    })?;
    let written: Vec<i32> = sqlx::query_scalar(&format!(
        "UPDATE {} s SET \
           read_position = u.read_position, \
           pending_positions = u.pending_positions, \
           pending_attempts = u.pending_attempts, \
           lease_id = CASE WHEN u.leased THEN $6::UUID END, \
           lease_member = CASE WHEN u.leased THEN COALESCE($7::TEXT, s.lease_member) ELSE '' END, \
           lease_through = u.lease_through, \
           max_attempts = COALESCE($8::INTEGER, s.max_attempts), \
           available_at = CASE WHEN u.hold_secs IS NULL THEN s.available_at \
             ELSE clock_timestamp() + make_interval(secs => u.hold_secs) END, \
           revision = s.revision + 1, updated_at = NOW() \
         FROM jsonb_to_recordset($5::JSONB) AS u(slot INTEGER, revision BIGINT, read_position BIGINT, \
           pending_positions BIGINT[], pending_attempts INTEGER[], leased BOOLEAN, lease_through BIGINT, \
           hold_secs DOUBLE PRECISION) \
         WHERE s.tenant_id = $1 AND s.project_id = $2 AND s.consumer_name = $3 AND s.topic_pattern = $4 \
           AND s.slot = u.slot AND s.revision = u.revision \
         RETURNING s.slot",
        config.cdc_consumer_group_slots_relation()
    ))
    .bind(&key.tenant_id)
    .bind(&key.project_id)
    .bind(key.stored_name())
    .bind(&key.topic_pattern)
    .bind(updates)
    .bind(lease_id)
    .bind(claim.map(|options| options.member.as_str()))
    .bind(claim.map(|options| options.max_attempts))
    .fetch_all(conn)
    .await
    .map_err(write_failed)?;
    Ok(written.into_iter().collect())
}

/// One journal row read for a claim.
struct JournalRow {
    event_id: Uuid,
    payload: serde_json::Value,
    slot: i32,
    envelope: CdcEnvelope,
}

fn journal_row(row: &sqlx::postgres::PgRow) -> Result<JournalRow, sqlx::Error> {
    let entry = journal::JournalEntry::from_row(row)?;
    Ok(JournalRow {
        event_id: row.try_get("event_id")?,
        payload: row.try_get("payload")?,
        slot: row.try_get("slot")?,
        envelope: entry.envelope,
    })
}

/// The ordered read of the available slots. `$3` holds each slot's floor by slot
/// number, so a leased slot is excluded by a floor no position exceeds.
fn scan_sql(
    journal_relation: &str,
    filter: &super::topic_filter::TopicFilter,
    page: usize,
) -> (String, Vec<String>) {
    let (predicate, binds) = filter.sql("topic", 4);
    (
        format!(
            "SELECT event_id, topic, partition_key, payload, published_at, journal_position, slot \
             FROM (SELECT j.*, get_byte(sha256(convert_to(j.partition_key, 'UTF8')), 0) % cardinality($3::BIGINT[]) AS slot \
                   FROM {journal_relation} j \
                   WHERE journal_position > $1 AND journal_position <= $2 AND {predicate}) keyed \
             WHERE journal_position > ($3::BIGINT[])[slot + 1] \
             ORDER BY journal_position ASC LIMIT {page}"
        ),
        binds,
    )
}

/// The result of one claim transaction.
enum ClaimStep {
    /// Another member of the group is claiming right now.
    Busy,
    Done {
        claim: GroupClaim,
        caught_up: bool,
        /// Some slot is leased or waiting for a retry, so events can become
        /// ready without the journal growing.
        held: bool,
        head: i64,
    },
}

impl CdcEngine {
    /// Claim events for one member, waiting up to `options.wait` for the first.
    /// The caller has already authorized the topic pattern; the current topic
    /// policy and each event's tenant and project are checked here, as a stream
    /// does.
    pub(crate) async fn claim_group_events(
        &self,
        key: &GroupKey,
        scopes: &[String],
        start_earliest: bool,
        options: &ClaimOptions,
    ) -> Result<GroupClaim, Status> {
        self.validate_consumer_subscription(
            scopes,
            &key.topic_pattern,
            &key.tenant_id,
            &key.project_id,
        )?;
        let config = SystemCatalogConfig::current();
        self.open_group(&config, key, start_earliest).await?;
        let started = Instant::now();
        let mut total = GroupClaim::default();
        // Set once everything up to that head was read and no slot is held: until
        // the head moves, a waiting member costs one primary-key read per poll.
        let mut idle_head: Option<i64> = None;
        loop {
            let due = match idle_head {
                Some(seen) => {
                    journal::head(&self.pool, &config)
                        .await
                        .map_err(read_failed)?
                        > seen
                }
                None => true,
            };
            if due {
                match self.claim_once(&config, key, scopes, options).await? {
                    ClaimStep::Busy => idle_head = None,
                    ClaimStep::Done {
                        claim,
                        caught_up,
                        held,
                        head,
                    } => {
                        total.dead_lettered.extend(claim.dead_lettered);
                        total.pruned += claim.pruned;
                        if !claim.events.is_empty() {
                            total.lease_id = claim.lease_id;
                            total.events = claim.events;
                            return Ok(total);
                        }
                        if !caught_up && started.elapsed() < SCAN_BUDGET {
                            continue;
                        }
                        idle_head = (caught_up && !held).then_some(head);
                    }
                }
            }
            let left = options.wait.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Ok(total);
            }
            tokio::time::sleep(stream_journal_poll_interval().min(left)).await;
        }
    }

    /// Check the group's owner, creating the group on its first claim.
    async fn open_group(
        &self,
        config: &SystemCatalogConfig,
        key: &GroupKey,
        start_earliest: bool,
    ) -> Result<(), Status> {
        let cursors = config.cdc_consumer_cursors_relation();
        let owner_sql = format!(
            "SELECT owner_identity FROM {cursors} \
             WHERE tenant_id = $1 AND project_id = $2 AND consumer_name = $3 AND topic_pattern = $4"
        );
        let stored_name = key.stored_name();
        let mut owner: Option<String> = sqlx::query_scalar(&owner_sql)
            .bind(&key.tenant_id)
            .bind(&key.project_id)
            .bind(&stored_name)
            .bind(&key.topic_pattern)
            .fetch_optional(&self.pool)
            .await
            .map_err(read_failed)?;
        if owner.is_none() {
            let mut tx = self.pool.begin().await.map_err(write_failed)?;
            // A single consumer of this name and owner that is becoming a group
            // hands over its position, so no event between the two is missed.
            sqlx::query(&format!(
                "INSERT INTO {cursors} (tenant_id, project_id, consumer_name, topic_pattern, last_event_id, owner_identity, last_published_at, last_journal_position) \
                 SELECT $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::UUID, $6::TEXT, \
                   COALESCE(single.last_published_at, CASE WHEN $7::BOOLEAN THEN 'epoch'::TIMESTAMPTZ ELSE NOW() END), \
                   COALESCE(single.last_journal_position, CASE WHEN $7::BOOLEAN THEN 0 ELSE COALESCE((SELECT last_position FROM {} WHERE journal_schema = $8 AND journal_table = $9), 0) END) \
                 FROM (SELECT 1) AS one LEFT JOIN {cursors} single \
                   ON single.tenant_id = $1::TEXT AND single.project_id = $2::TEXT AND single.consumer_name = $10::TEXT \
                   AND single.topic_pattern = $4::TEXT AND single.owner_identity = $6::TEXT \
                 ON CONFLICT (tenant_id, project_id, consumer_name, topic_pattern) DO NOTHING",
                journal::head_relation(config)
            ))
            .bind(&key.tenant_id)
            .bind(&key.project_id)
            .bind(&stored_name)
            .bind(&key.topic_pattern)
            .bind(Uuid::nil())
            .bind(&key.owner)
            .bind(start_earliest)
            .bind(&config.cdc.system_schema)
            .bind(&config.cdc_journal_table)
            .bind(&key.group)
            .execute(&mut *tx)
            .await
            .map_err(write_failed)?;
            // Skipped when another member created the group first: its slot count
            // decides where every key goes.
            let slots = config.cdc_consumer_group_slots_relation();
            sqlx::query(&format!(
                "INSERT INTO {slots} (tenant_id, project_id, consumer_name, topic_pattern, slot, read_position) \
                 SELECT c.tenant_id, c.project_id, c.consumer_name, c.topic_pattern, n, c.last_journal_position \
                 FROM {cursors} c CROSS JOIN generate_series(0, $5::INTEGER - 1) AS n \
                 WHERE c.tenant_id = $1 AND c.project_id = $2 AND c.consumer_name = $3 AND c.topic_pattern = $4 \
                   AND NOT EXISTS (SELECT 1 FROM {slots} s WHERE s.tenant_id = c.tenant_id AND s.project_id = c.project_id \
                     AND s.consumer_name = c.consumer_name AND s.topic_pattern = c.topic_pattern) \
                 ON CONFLICT DO NOTHING"
            ))
            .bind(&key.tenant_id)
            .bind(&key.project_id)
            .bind(&stored_name)
            .bind(&key.topic_pattern)
            .bind(GROUP_SLOTS)
            .execute(&mut *tx)
            .await
            .map_err(write_failed)?;
            tx.commit().await.map_err(write_failed)?;
            owner = sqlx::query_scalar(&owner_sql)
                .bind(&key.tenant_id)
                .bind(&key.project_id)
                .bind(&stored_name)
                .bind(&key.topic_pattern)
                .fetch_optional(&self.pool)
                .await
                .map_err(read_failed)?;
        }
        if owner.as_deref() == Some(key.owner.as_str()) {
            Ok(())
        } else {
            Err(owner_refusal())
        }
    }

    async fn claim_once(
        &self,
        config: &SystemCatalogConfig,
        key: &GroupKey,
        scopes: &[String],
        options: &ClaimOptions,
    ) -> Result<ClaimStep, Status> {
        // The topic policy may change while a member waits.
        self.validate_consumer_subscription(
            scopes,
            &key.topic_pattern,
            &key.tenant_id,
            &key.project_id,
        )?;
        let cursors = config.cdc_consumer_cursors_relation();
        let stored_name = key.stored_name();
        let mut tx = self.pool.begin().await.map_err(read_failed)?;
        // The allocator holds the head row until commit, so every position at or
        // below a committed head is visible to the reads that follow.
        let group: Option<(i64, i64)> = sqlx::query_as(&format!(
            "SELECT c.last_journal_position, h.last_position FROM {cursors} c \
             JOIN {} h ON h.journal_schema = $5 AND h.journal_table = $6 \
             WHERE c.tenant_id = $1 AND c.project_id = $2 AND c.consumer_name = $3 AND c.topic_pattern = $4 \
             FOR UPDATE OF c SKIP LOCKED",
            journal::head_relation(config)
        ))
        .bind(&key.tenant_id)
        .bind(&key.project_id)
        .bind(&stored_name)
        .bind(&key.topic_pattern)
        .bind(&config.cdc.system_schema)
        .bind(&config.cdc_journal_table)
        .fetch_optional(&mut *tx)
        .await
        .map_err(read_failed)?;
        let Some((group_floor, head)) = group else {
            tx.rollback().await.map_err(read_failed)?;
            return Ok(ClaimStep::Busy);
        };
        let slots = sqlx::query(&format!(
            "SELECT slot, read_position, pending_positions, pending_attempts, lease_through, max_attempts, \
                    available_at <= clock_timestamp() AS available, revision \
             FROM {} WHERE tenant_id = $1 AND project_id = $2 AND consumer_name = $3 AND topic_pattern = $4 \
             ORDER BY slot",
            config.cdc_consumer_group_slots_relation()
        ))
        .bind(&key.tenant_id)
        .bind(&key.project_id)
        .bind(&stored_name)
        .bind(&key.topic_pattern)
        .fetch_all(&mut *tx)
        .await
        .map_err(read_failed)?
        .iter()
        .map(slot_state)
        .collect::<Result<Vec<_>, _>>()
        .map_err(read_failed)?;
        if slots.is_empty() || !slots.iter().zip(0i32..).all(|(slot, n)| slot.slot == n) {
            return Err(internal_status(
                "cdc",
                "consumer_group_slots",
                "the consumer group's slot rows are incomplete",
            ));
        }

        let floors: Vec<i64> = slots
            .iter()
            .map(|slot| {
                if slot.available {
                    slot.floor(group_floor)
                } else {
                    i64::MAX
                }
            })
            .collect();
        let from = floors.iter().copied().min().unwrap_or(i64::MAX);
        let page = options.max_events.clamp(MIN_SCAN_PAGE, MAX_SCAN_PAGE);
        let mut rows = Vec::new();
        if from < head {
            let filter = super::topic_filter::TopicFilter::compile(&key.topic_pattern);
            let (sql, binds) = scan_sql(&config.cdc_journal_relation(), &filter, page);
            let mut query = sqlx::query(&sql).bind(from).bind(head).bind(&floors);
            for value in &binds {
                query = query.bind(value);
            }
            rows = query
                .fetch_all(&mut *tx)
                .await
                .map_err(read_failed)?
                .iter()
                .map(journal_row)
                .collect::<Result<Vec<_>, _>>()
                .map_err(read_failed)?;
        }
        let caught_up = rows.len() < page;
        let reached = match rows.last() {
            Some(row) if !caught_up => row.envelope.journal_position,
            _ => head,
        };
        let matcher = WildMatch::new(&key.topic_pattern);
        let privileged = cdc_stream_privileged(scopes);
        let policies = self.topic_policies.load_full();
        let scan: Vec<ScanRow> = rows
            .iter()
            .map(|row| ScanRow {
                slot: row.slot,
                position: row.envelope.journal_position,
                bytes: row.envelope.payload_json.len(),
                deliverable: journal_row_in_scope(
                    &matcher,
                    &row.envelope.topic,
                    &row.payload,
                    &key.tenant_id,
                    &key.project_id,
                    privileged,
                    &policies,
                ),
            })
            .collect();
        let plan = plan_claim(&slots, group_floor, &scan, reached, caught_up, options);

        let lease_id = Uuid::new_v4();
        let written =
            write_slots(&mut tx, config, key, &plan.writes, lease_id, Some(options)).await?;
        let mut claim = GroupClaim {
            pruned: plan.pruned,
            ..GroupClaim::default()
        };
        for (index, attempts) in plan.dead {
            let row = &rows[index];
            if written.contains(&row.slot) {
                self.dead_letter(&mut tx, config, key, row, attempts, LEASE_ENDED_REASON)
                    .await?;
                claim.dead_lettered.push(DeadLettered {
                    event_id: row.event_id,
                    attempts,
                });
            }
        }
        let unreported = slots.iter().any(|slot| slot.read_position > group_floor);
        if plan.floor > group_floor
            && (unreported
                || !plan.writes.is_empty()
                || plan.floor - group_floor >= POSITION_WRITE_STRIDE)
        {
            sqlx::query(&format!(
                "UPDATE {cursors} SET last_journal_position = $5, last_event_id = $6, acked_at = NOW(), \
                   last_published_at = COALESCE((SELECT published_at FROM {} WHERE journal_position <= $5 ORDER BY journal_position DESC LIMIT 1), last_published_at) \
                 WHERE tenant_id = $1 AND project_id = $2 AND consumer_name = $3 AND topic_pattern = $4",
                config.cdc_journal_relation()
            ))
            .bind(&key.tenant_id)
            .bind(&key.project_id)
            .bind(&stored_name)
            .bind(&key.topic_pattern)
            .bind(plan.floor)
            .bind(journal::progress_token(plan.floor))
            .execute(&mut *tx)
            .await
            .map_err(write_failed)?;
        }
        tx.commit().await.map_err(write_failed)?;

        if claim.pruned > 0 {
            tracing::warn!(
                group = %key.group,
                topic_pattern = %key.topic_pattern,
                events = claim.pruned,
                "[cdc] journal retention removed events a consumer group had not acknowledged"
            );
        }
        let mut attempts: HashMap<usize, i32> = plan
            .deliver
            .into_iter()
            .filter(|(index, _)| written.contains(&rows[*index].slot))
            .collect();
        for (index, row) in rows.into_iter().enumerate() {
            if let Some(attempt) = attempts.remove(&index) {
                claim.events.push(ClaimedEvent {
                    envelope: row.envelope,
                    slot: row.slot,
                    attempt,
                });
            }
        }
        if !claim.events.is_empty() {
            claim.lease_id = Some(lease_id);
        }
        let held = written.len() < plan.writes.len() || slots.iter().any(|slot| !slot.available);
        Ok(ClaimStep::Done {
            claim,
            caught_up,
            held,
            head,
        })
    }

    async fn dead_letter(
        &self,
        conn: &mut PgConnection,
        config: &SystemCatalogConfig,
        key: &GroupKey,
        row: &JournalRow,
        attempts: i32,
        reason: &str,
    ) -> Result<(), Status> {
        let retained = consumer_dlq::retain(
            conn,
            config,
            &consumer_dlq::ConsumerFailure {
                event_id: row.event_id,
                topic: &row.envelope.topic,
                payload: &row.payload,
                tenant_id: &key.tenant_id,
                project_id: &key.project_id,
                owner: &key.owner,
                consumer: &key.stored_name(),
                topic_pattern: &key.topic_pattern,
                attempts: u32::try_from(attempts).unwrap_or(1),
                reason,
            },
        )
        .await
        .map_err(|err| sqlx_error_to_status("CDC consumer dead-letter write failed", &err))?;
        if retained {
            Ok(())
        } else {
            Err(policy_status_with_code(
                tonic::Code::PermissionDenied,
                "cdc",
                "cdc_ack_event_scope_mismatch",
                "existing dead-letter event belongs to another scope",
            ))
        }
    }

    /// Settle events of one claim. Acknowledgments, failures and dead-letter
    /// records commit together.
    pub(crate) async fn settle_group_events(
        &self,
        key: &GroupKey,
        scopes: &[String],
        settlement: &Settlement,
    ) -> Result<Settled, Status> {
        self.validate_consumer_subscription(
            scopes,
            &key.topic_pattern,
            &key.tenant_id,
            &key.project_id,
        )?;
        let config = SystemCatalogConfig::current();
        let mut tx = self.pool.begin().await.map_err(read_failed)?;
        let rows = sqlx::query(&format!(
            "SELECT s.slot, s.read_position, s.pending_positions, s.pending_attempts, s.lease_through, s.max_attempts, \
                    FALSE AS available, s.revision, c.owner_identity \
             FROM {} s JOIN {} c USING (tenant_id, project_id, consumer_name, topic_pattern) \
             WHERE s.tenant_id = $1 AND s.project_id = $2 AND s.consumer_name = $3 AND s.topic_pattern = $4 \
               AND s.lease_id = $5 \
             ORDER BY s.slot FOR UPDATE OF s",
            config.cdc_consumer_group_slots_relation(),
            config.cdc_consumer_cursors_relation()
        ))
        .bind(&key.tenant_id)
        .bind(&key.project_id)
        .bind(key.stored_name())
        .bind(&key.topic_pattern)
        .bind(settlement.lease_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(read_failed)?;
        if let Some(row) = rows.first() {
            let owner: String = row.try_get("owner_identity").map_err(read_failed)?;
            if owner != key.owner {
                return Err(owner_refusal());
            }
        }
        let slots = rows
            .iter()
            .map(slot_state)
            .collect::<Result<Vec<_>, _>>()
            .map_err(read_failed)?;
        let plan = plan_settle(&slots, settlement);
        write_slots(
            &mut tx,
            &config,
            key,
            &plan.writes,
            settlement.lease_id,
            None,
        )
        .await?;
        let mut settled = Settled {
            rejected: plan.rejected,
            lease_held: plan.lease_held,
            ..Settled::default()
        };
        if !plan.dead.is_empty() {
            let positions: Vec<i64> = plan.dead.iter().map(|(position, _, _)| *position).collect();
            let events: HashMap<i64, JournalRow> = sqlx::query(&format!(
                "SELECT event_id, topic, partition_key, payload, published_at, journal_position, 0 AS slot \
                 FROM {} WHERE journal_position = ANY($1)",
                config.cdc_journal_relation()
            ))
            .bind(&positions)
            .fetch_all(&mut *tx)
            .await
            .map_err(read_failed)?
            .iter()
            .map(|row| journal_row(row).map(|row| (row.envelope.journal_position, row)))
            .collect::<Result<_, _>>()
            .map_err(read_failed)?;
            for (position, attempts, reason) in &plan.dead {
                let Some(row) = events.get(position) else {
                    tracing::warn!(
                        group = %key.group,
                        topic_pattern = %key.topic_pattern,
                        journal_position = position,
                        "[cdc] journal retention removed a failed consumer group event before it could be dead-lettered"
                    );
                    settled.pruned += 1;
                    continue;
                };
                self.validate_consumer_event(
                    scopes,
                    &key.topic_pattern,
                    &row.envelope.topic,
                    &row.payload,
                    &key.tenant_id,
                    &key.project_id,
                )?;
                self.dead_letter(&mut tx, &config, key, row, *attempts, reason)
                    .await?;
                settled.dead_lettered.push(DeadLettered {
                    event_id: row.event_id,
                    attempts: *attempts,
                });
            }
        }
        tx.commit().await.map_err(write_failed)?;
        Ok(settled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slot(slot: i32, read_position: i64, pending: &[(i64, i32)]) -> SlotState {
        SlotState {
            slot,
            read_position,
            pending: pending.to_vec(),
            lease_through: pending.last().map_or(0, |(position, _)| *position),
            max_attempts: 5,
            available: true,
            revision: 7,
        }
    }

    fn row(slot: i32, position: i64) -> ScanRow {
        ScanRow {
            slot,
            position,
            bytes: 10,
            deliverable: true,
        }
    }

    fn options(max_events: usize, max_attempts: i32) -> ClaimOptions {
        ClaimOptions {
            member: "m".into(),
            max_events,
            lease_seconds: 30,
            max_attempts,
            wait: Duration::ZERO,
        }
    }

    fn delivered(plan: &ClaimPlan, rows: &[ScanRow]) -> Vec<(i64, i32)> {
        plan.deliver
            .iter()
            .map(|(index, attempt)| (rows[*index].position, *attempt))
            .collect()
    }

    fn settlement(acked: &[i64], failed: &[i64]) -> Settlement {
        Settlement {
            lease_id: Uuid::nil(),
            acked: acked.to_vec(),
            failed: failed.iter().map(|p| (*p, "bad".to_string())).collect(),
            ..Settlement::default()
        }
    }

    #[test]
    fn a_claim_leases_the_slots_it_delivers_from_and_only_those() {
        let slots = [slot(0, 10, &[]), slot(1, 10, &[]), slot(2, 10, &[])];
        let rows = [row(0, 11), row(1, 12), row(0, 13), row(2, 14)];
        let plan = plan_claim(&slots, 10, &rows, 20, true, &options(3, 5));
        assert_eq!(delivered(&plan, &rows), [(11, 1), (12, 1), (13, 1)]);
        assert_eq!(
            plan.writes.iter().map(|w| w.slot).collect::<Vec<_>>(),
            [0, 1],
            "slot 2 stays free for another member"
        );
        assert_eq!(plan.writes[0].pending_positions, [11, 13]);
        assert_eq!(plan.writes[0].lease_through, 13);
        assert_eq!(plan.writes[0].read_position, 13, "14 was not examined");
        assert!(plan.writes.iter().all(|w| w.leased));
        assert_eq!(plan.floor, 10, "11 is not settled");
    }

    #[test]
    fn a_leased_slot_is_left_alone_and_holds_the_group_position() {
        let mut busy = slot(0, 30, &[(12, 1)]);
        busy.available = false;
        let slots = [busy, slot(1, 10, &[])];
        let rows = [row(0, 40), row(1, 41)];
        let plan = plan_claim(&slots, 10, &rows, 50, true, &options(10, 5));
        assert_eq!(delivered(&plan, &rows), [(41, 1)]);
        assert_eq!(plan.floor, 11);
    }

    #[test]
    fn an_expired_slot_redelivers_only_its_unsettled_events() {
        // 11 and 13 were delivered; 12 was settled inside the ended lease.
        let slots = [slot(0, 13, &[(11, 1), (13, 1)])];
        let rows = [row(0, 11), row(0, 12), row(0, 13), row(0, 14)];
        let plan = plan_claim(&slots, 10, &rows, 20, true, &options(10, 5));
        assert_eq!(delivered(&plan, &rows), [(11, 2), (13, 2), (14, 1)]);
    }

    #[test]
    fn an_event_delivered_twice_goes_alone_so_only_it_can_reach_the_limit() {
        let slots = [slot(0, 13, &[(11, 2), (12, 2), (13, 2)])];
        let rows = [row(0, 11), row(0, 12), row(0, 13)];
        let plan = plan_claim(&slots, 10, &rows, 20, true, &options(10, 5));
        assert_eq!(delivered(&plan, &rows), [(11, 3)]);
        assert_eq!(plan.writes[0].pending_positions, [11, 12, 13]);
        assert_eq!(plan.writes[0].pending_attempts, [3, 2, 2]);
        assert_eq!(plan.writes[0].lease_through, 11);
        // One that waited in front of it is delivered without it.
        let slots = [slot(0, 12, &[(11, 0), (12, 2)])];
        let plan = plan_claim(&slots, 10, &rows[..2], 20, true, &options(10, 5));
        assert_eq!(delivered(&plan, &rows), [(11, 1)]);
        assert_eq!(plan.writes[0].pending_attempts, [1, 2]);
        assert_eq!(isolate_from(2), 1);
        assert_eq!(isolate_from(3), 2);
        assert_eq!(isolate_from(1000), 2);
    }

    #[test]
    fn an_event_out_of_deliveries_is_dead_lettered_and_the_slot_continues() {
        let slots = [slot(0, 12, &[(11, 3)])];
        let rows = [row(0, 11), row(0, 13)];
        let plan = plan_claim(&slots, 10, &rows, 20, true, &options(10, 3));
        assert_eq!(plan.dead, [(0, 3)]);
        assert_eq!(delivered(&plan, &rows), [(13, 1)]);
        assert_eq!(plan.writes[0].pending_positions, [13]);
        assert_eq!(plan.floor, 12);
    }

    #[test]
    fn foreign_events_advance_without_delivery_and_are_written_once_per_page() {
        let slots = [slot(0, 10, &[]), slot(1, 10, &[])];
        let mut rows = [row(0, 11), row(1, 12)];
        rows.iter_mut().for_each(|r| r.deliverable = false);
        let quiet = plan_claim(&slots, 10, &rows, 20, true, &options(10, 5));
        assert!(quiet.deliver.is_empty() && quiet.writes.is_empty());
        assert_eq!(quiet.floor, 20);
        let full_page = plan_claim(&slots, 10, &rows, 12, false, &options(10, 5));
        assert_eq!(full_page.writes.len(), 2, "a full page is not read twice");
        assert!(
            full_page
                .writes
                .iter()
                .all(|w| !w.leased && w.read_position == 12)
        );
        let far = plan_claim(&slots, 10, &[], 600, true, &options(10, 5));
        assert_eq!(far.writes.len(), 2);
    }

    #[test]
    fn events_retention_removed_are_counted_not_skipped_silently() {
        let slots = [slot(0, 14, &[(11, 1), (14, 1)])];
        let plan = plan_claim(&slots, 10, &[row(0, 15)], 20, true, &options(10, 5));
        assert_eq!(plan.pruned, 2);
        assert_eq!(plan.writes[0].pending_positions, [15]);
        let none = plan_claim(&slots, 10, &[], 20, true, &options(10, 5));
        assert_eq!((none.pruned, none.floor), (2, 20));
    }

    #[test]
    fn a_claim_stops_at_the_payload_bound_but_always_takes_one_event() {
        let slots = [slot(0, 0, &[])];
        let big = |position| ScanRow {
            bytes: MAX_CLAIM_BYTES + 1,
            ..row(0, position)
        };
        let rows = [big(1), big(2)];
        let plan = plan_claim(&slots, 0, &rows, 5, true, &options(10, 5));
        assert_eq!(delivered(&plan, &rows), [(1, 1)]);
        assert_eq!(plan.writes[0].read_position, 1);
    }

    #[test]
    fn settling_everything_frees_the_slot_and_part_of_it_keeps_the_lease() {
        let slots = [slot(0, 13, &[(11, 1), (13, 1)])];
        let part = plan_settle(&slots, &settlement(&[13], &[]));
        assert!(part.lease_held && part.writes[0].leased);
        assert_eq!(part.writes[0].pending_positions, [11]);
        assert_eq!(part.writes[0].hold_secs, None, "the lease end is unchanged");
        let all = plan_settle(&slots, &settlement(&[11, 13], &[]));
        assert!(!all.lease_held && !all.writes[0].leased);
        assert!(all.writes[0].pending_positions.is_empty() && all.rejected.is_empty());
    }

    #[test]
    fn settling_an_isolated_event_frees_the_slot_for_the_events_behind_it() {
        let mut isolated = slot(0, 13, &[(11, 3), (12, 2)]);
        isolated.lease_through = 11;
        let plan = plan_settle(&[isolated], &settlement(&[11], &[]));
        assert!(!plan.lease_held);
        assert_eq!(plan.writes[0].pending_attempts, [2]);
    }

    #[test]
    fn a_failure_returns_its_slot_after_a_delay_and_charges_only_itself() {
        let slots = [slot(0, 13, &[(11, 2), (12, 1)]), slot(1, 14, &[(14, 1)])];
        let plan = plan_settle(&slots, &settlement(&[], &[11]));
        assert_eq!(plan.writes.len(), 1);
        assert_eq!(plan.writes[0].pending_attempts, [2, 0]);
        assert_eq!(plan.writes[0].hold_secs, Some(2.0));
        assert!(!plan.writes[0].leased);
        assert!(plan.lease_held, "slot 1 is still this member's");
        assert_eq!(retry_delay_secs(1), 1.0);
        assert_eq!(retry_delay_secs(1000), MAX_RETRY_DELAY_SECS);
    }

    #[test]
    fn a_failure_on_the_last_delivery_is_dead_lettered() {
        let slots = [slot(0, 12, &[(11, 5), (12, 1)])];
        let plan = plan_settle(&slots, &settlement(&[], &[11]));
        assert_eq!(plan.dead, [(11, 5, "bad".to_string())]);
        assert_eq!(plan.writes[0].pending_positions, [12]);
        assert_eq!(plan.writes[0].hold_secs, Some(0.0));
    }

    #[test]
    fn release_charges_nothing_and_a_heartbeat_only_extends() {
        let slots = [slot(0, 12, &[(11, 1), (12, 1)])];
        let release = Settlement {
            release: true,
            ..settlement(&[11], &[])
        };
        let plan = plan_settle(&slots, &release);
        assert!(!plan.lease_held);
        assert_eq!(plan.writes[0].pending_attempts, [0]);
        let renew = Settlement {
            renew_seconds: Some(45),
            ..settlement(&[], &[])
        };
        let plan = plan_settle(&slots, &renew);
        assert!(plan.lease_held);
        assert_eq!(plan.writes[0].hold_secs, Some(45.0));
        assert!(plan_settle(&slots, &settlement(&[], &[])).writes.is_empty());
    }

    #[test]
    fn positions_the_lease_does_not_hold_are_rejected() {
        let slots = [slot(0, 12, &[(12, 1)])];
        let plan = plan_settle(&slots, &settlement(&[12, 99], &[50]));
        assert_eq!(plan.rejected, [50, 99]);
        let lost = plan_settle(&[], &settlement(&[12], &[]));
        assert_eq!(lost.rejected, [12]);
        assert!(!lost.lease_held);
    }

    #[test]
    fn group_names_never_collide_with_consumer_names() {
        let key = GroupKey {
            tenant_id: "t".into(),
            project_id: "p".into(),
            group: "billing".into(),
            topic_pattern: "*".into(),
            owner: "service:billing".into(),
        };
        assert_eq!(key.stored_name(), "group/billing");
    }

    #[test]
    fn the_scan_numbers_its_topic_binds_after_the_slot_floors() {
        let filter = super::super::topic_filter::TopicFilter::compile("orders.*");
        let (sql, binds) = scan_sql("udb_system.cdc_journal", &filter, 100);
        assert!(sql.contains("$4") && sql.contains("$5") && !sql.contains("$6"));
        assert_eq!(binds.len(), 2);
    }
}
