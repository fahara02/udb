pub mod apply;
pub mod backup_drill; // `udb db backup-drill`
pub mod diff;
pub mod diff_backends;
pub mod pg_target;
pub mod phase_runner; // U14: online migration phase orchestrator
pub mod plan;
pub mod row_check; // do existing rows allow the change
pub mod step_back; // `udb upgrade step-back`
pub mod sync; // relocated from crate-root db_ops_sync.rs (Phase H)
pub mod tenant_isolation; // `udb db check-isolation`

#[cfg(test)]
pub use apply::LoggingApplyTarget;
pub use apply::{
    ApplyError, ApplyFuture, ApplyTarget, ArtifactApplyResult, MigrationAuditSink,
    NoopMigrationAuditSink, apply_artifacts, apply_artifacts_audited, apply_artifacts_phased,
};
pub use diff::{ChangeKind, ChangeOperation, ChangeSafety, diff_manifests};
pub use phase_runner::PostgresPhaseLedger;
pub use plan::{
    LedgerEntry, MigrationFsmState, MigrationPlan, MigrationPlanConfig, ResourceAction,
    build_migration_plan,
};
