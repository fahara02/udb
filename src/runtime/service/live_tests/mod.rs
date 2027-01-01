//! Live tests for native non-auth services.
//!
//! Keep these outside `auth_service/tests` so test ownership follows the service
//! boundary rather than the historical shared auth Postgres harness.

mod asset_image_live;
mod asset_live;
mod asset_trigger_live;
#[cfg(feature = "http-client")]
mod asset_vector_live;
mod audit_sink_live;
mod authz_deny_path_live;
mod backup_drill_live;
mod backup_live;
mod bulk_upsert_live;
mod catalog_authority_live;
mod catalog_reviewed_transition_live;
#[cfg(feature = "kafka")]
mod cdc_consumer_live;
#[cfg(feature = "redis")]
mod data_cache_redaction_live;
mod data_contract_live;
mod data_error_matrix_live;
mod data_plane_contract_live;
mod data_plane_live;
mod data_plane_seam_live;
mod data_plane_tenant_rls_live;
mod data_port_boundary_live;
mod data_revision_live;
mod data_unchanged_live;
mod include_deleted_live;
mod journal_reader_gate_live;
#[cfg(feature = "kafka")]
mod livequery_journal_live;
mod migration_apply_live;
mod native_events_live;
mod native_worker_seams_live;
#[cfg(feature = "http-client")]
pub(super) mod notification_http_live;
pub(super) mod ops_seams_live;
pub(crate) mod owner_role_live;
mod owner_role_move_live;
mod pipeline_live;
mod project_relation_claims_live;
mod projection_drift_live;
#[cfg(feature = "redis")]
mod rate_limit_live;
#[cfg(feature = "redis")]
mod redis_shared_live;
mod scheduler_live;
mod schema_permission_live;
#[cfg(feature = "http-client")]
mod search_tenant_iso_live;
mod sql_generation_live;
mod startup_migrate_gate_live;
mod storage_live;
#[cfg(feature = "http-client")]
mod storage_object_live;
#[cfg(feature = "http-client")]
mod storage_object_tenant_iso_live;
#[cfg(feature = "http-client")]
mod storage_seams_live;
mod store_rpc_live;
mod subject_purge_live;
pub(crate) mod support;
mod tenant_isolation_live;
// C1/C5/C6/C7: Elasticsearch / Weaviate / Pinecone-stub vector isolation.
#[cfg(all(
    feature = "http-client",
    feature = "qdrant",
    feature = "elasticsearch",
    feature = "weaviate",
    feature = "pinecone"
))]
mod vector_backends_live;
// C2/C3/C8: served Qdrant vector RPC isolation on persisted routes.
#[cfg(feature = "http-client")]
mod vault_oauth_live;
#[cfg(all(feature = "http-client", feature = "qdrant"))]
mod vector_tenant_iso_live;
#[cfg(feature = "http-client")]
mod webhook_delivery_live;
mod webrtc_live;
mod wire_types_live;
mod workflow_live;
mod would_start_live;
