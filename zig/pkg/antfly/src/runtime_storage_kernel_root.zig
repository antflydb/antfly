// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Compiled owner of the storage_kernel runtime entry points.

// Only the VOPR archive variant imports the driver's hidden clock.
pub const vopr_scheduler_clock = @hasDecl(@import("capi_build_options"), "vopr_scheduler_clock") and @import("capi_build_options").vopr_scheduler_clock;
pub const antfly_tables = @import("antfly_runtime_tables").native;
pub const antfly_sources = @import("source_owner_storage.zig");

// This archive owns durable projection. Trace it independently of the pause fixture.
const build_options = @import("build_options");
pub const trace_ordered_projection = @hasDecl(build_options, "statement_terminal_trace") and build_options.statement_terminal_trace;
pub const statement_test_faults = @hasDecl(build_options, "statement_test_faults") and build_options.statement_test_faults;

const std = @import("std");
pub const std_options = @import("runtime_library_options.zig").options;

const bridge = @import("runtime_bridge.zig");

const process = @import("runtime_process.zig");

const runtimeEntry = process.runtimeEntry;

const exportInternal = process.exportInternal;

pub const runtime_impl = @import("capi_root.zig");

pub const storage_backend_erased = runtime_impl.storage_backend_erased;

pub const lsm_backend = runtime_impl.lsm_backend;

const restore_staging_exports = @import("standalone/restore_staging_exports.zig");

fn recordReplication(raft: u64, checkpoint: u64, quepaxa: u64) callconv(.c) void {
    @import("storage/wal_runtime.zig").recordReplication(raft, checkpoint, quepaxa);
}

fn processWriteTotals(out: *@import("antfly_local_sources").storage_write_amplification_trace.Process.Totals) callconv(.c) void {
    out.* = @import("antfly_local_sources").storage_write_amplification_trace.Process.snapshot();
}

const storage_kernel_exports = @import("capi/server_owner.zig");
comptime {
    exportInternal(&storage_kernel_exports.storageQueryExecutionIssue, "antfly_storage_query_execution_v1");
}
comptime {
    _ = @import("antfly_local_sources").capi_db;
    // Every non-inference server role links this archive. Keep the shared
    // leaf functions here so they reuse its standard library and panic code.
    @import("runtime_functions.zig").provide();
}

const lite_runtime = @import("cmd/lite.zig");

fn runLite(init: std.process.Init, _: []const u8, args: *std.process.Args.Iterator) !void {
    return lite_runtime.runFromIterator(init, "antfly", args);
}

fn liteEntry(context: *const bridge.Context) callconv(.c) c_int {
    return runtimeEntry(context, "lite", runLite);
}

fn runStorage(init: std.process.Init, command: []const u8, args: *std.process.Args.Iterator) !void {
    if (std.mem.eql(u8, command, "doctor")) return @import("cmd/storage.zig").runDoctor(init, args);
    return @import("cmd/storage.zig").runFromIterator(init, args);
}

fn storageEntry(context: *const bridge.Context) callconv(.c) c_int {
    return runtimeEntry(context, "storage", runStorage);
}

comptime {
    // The kernel owns physical DB and local-query compilation plus
    // the C API. Product-mode orchestration stays in the distributed
    // control unit and reaches these implementations through opaque
    // owner and restore-staging entry points.
    _ = storage_kernel_exports;
    exportInternal(&storage_kernel_exports.storageOwnerMergeArtifactsPage, "antfly_storage_owner_merge_artifacts_page");
    exportInternal(&storage_kernel_exports.storageOwnerMergeCleanupKeysPage, "antfly_storage_owner_merge_cleanup_keys_page");
    exportInternal(&storage_kernel_exports.storageOwnerRelationalTransitionRead, "antfly_storage_owner_relational_transition_read");
    exportInternal(&storage_kernel_exports.storageOwnerHiddenRestoreJson, "antfly_storage_owner_hidden_restore_json");
    exportInternal(&storage_kernel_exports.storageOwnerRestoreControlJson, "antfly_storage_owner_restore_control_json");
    exportInternal(&liteEntry, "antfly_runtime_lite");
    exportInternal(&storageEntry, "antfly_runtime_storage");
    exportInternal(&restore_staging_exports.inspect, "antfly_backup_preflight");
    exportInternal(&restore_staging_exports.inspectArchive, "antfly_backup_preflight_archive");
    exportInternal(&restore_staging_exports.inspectNative, "antfly_backup_preflight_native");
    exportInternal(&restore_staging_exports.syncData, "antfly_data_sync");
    exportInternal(&restore_staging_exports.freeInspection, "antfly_backup_preflight_free");
    exportInternal(&restore_staging_exports.create, "antfly_restore_staging_create");
    exportInternal(&restore_staging_exports.createArchive, "antfly_restore_staging_create_archive");
    exportInternal(&restore_staging_exports.createControlled, "antfly_restore_staging_create_controlled");
    exportInternal(&restore_staging_exports.destroy, "antfly_restore_staging_destroy");
    exportInternal(&@import("antfly_local_sources").storage_db_enrichment_enrichment_types.interactiveActivity, "antfly_storage_interactive_activity");
    exportInternal(&storage_kernel_exports.storageOwnerContextCreate, "antfly_storage_context_create");
    exportInternal(&storage_kernel_exports.storageOwnerContextCreateWithRuntime, "antfly_storage_context_create_with_runtime");
    exportInternal(&storage_kernel_exports.storageOwnerContextDestroy, "antfly_storage_context_destroy");
    exportInternal(&storage_kernel_exports.storageOwnerContextCheckpointRelay, "antfly_storage_context_checkpoint_relay");
    exportInternal(&storage_kernel_exports.storageOwnerContextTrimDuringQueries, "antfly_storage_context_trim_during_queries");
    exportInternal(&storage_kernel_exports.storageOwnerContextStopPhysicalMaintenance, "antfly_storage_context_stop_physical_maintenance");
    exportInternal(&storage_kernel_exports.storageContextAttachInferenceProvider, "antfly_storage_context_attach_inference_provider");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureSecrets, "antfly_storage_context_configure_secrets");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureTableDirectoryKeys, "antfly_storage_context_configure_table_directory_keys");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureRaftTableDirectoryKeys, "antfly_storage_context_configure_raft_table_directory_keys");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureNativeQueries, "antfly_storage_context_configure_native_queries");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureInferenceDefaults, "antfly_storage_context_configure_inference_defaults");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureInferenceConnections, "antfly_storage_context_configure_inference_connections");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureRemoteContentSource, "antfly_storage_context_configure_remote_content_source");
    exportInternal(&storage_kernel_exports.storageOwnerContextConfigureRemoteContentSecurity, "antfly_storage_context_configure_remote_content_security");
    exportInternal(&storage_kernel_exports.storageOwnerContextMetrics, "antfly_storage_context_metrics");
    exportInternal(&storage_kernel_exports.storageOwnerContextRelationLifetime, "antfly_storage_context_relation_lifetime");
    exportInternal(&storage_kernel_exports.storageOwnerCloseFallible, "antfly_storage_owner_close_fallible");
    exportInternal(&storage_kernel_exports.storageOwnerPipelineMetricsJson, "antfly_storage_context_pipeline_metrics_json");
    exportInternal(&storage_kernel_exports.storageOwnerContextInvalidateCaches, "antfly_storage_context_invalidate_caches");
    exportInternal(&storage_kernel_exports.storageContextSystemStoreOpen, "antfly_storage_context_system_store_open");
    exportInternal(&storage_kernel_exports.storageSystemStoreClose, "antfly_storage_system_store_close");
    exportInternal(&storage_kernel_exports.storageSystemStoreSync, "antfly_storage_system_store_sync");
    exportInternal(&storage_kernel_exports.storageSystemStoreBeginRead, "antfly_storage_system_store_begin_read");
    exportInternal(&storage_kernel_exports.storageSystemStoreBeginCurrentScan, "antfly_storage_system_store_begin_current_scan");
    exportInternal(&storage_kernel_exports.storageSystemStoreWritesSerialized, "antfly_storage_system_store_writes_serialized");
    exportInternal(&storage_kernel_exports.storageSystemStoreBeginWrite, "antfly_storage_system_store_begin_write");
    exportInternal(&storage_kernel_exports.storageSystemReadGet, "antfly_storage_system_read_get");
    exportInternal(&storage_kernel_exports.storageSystemReadOpenCursor, "antfly_storage_system_read_open_cursor");
    exportInternal(&storage_kernel_exports.storageSystemReadAbort, "antfly_storage_system_read_abort");
    exportInternal(&storage_kernel_exports.storageSystemCurrentScanOpenCursor, "antfly_storage_system_current_scan_open_cursor");
    exportInternal(&storage_kernel_exports.storageSystemCurrentScanAbort, "antfly_storage_system_current_scan_abort");
    exportInternal(&storage_kernel_exports.storageSystemWriteGet, "antfly_storage_system_write_get");
    exportInternal(&storage_kernel_exports.storageSystemWritePut, "antfly_storage_system_write_put");
    exportInternal(&storage_kernel_exports.storageSystemWriteDelete, "antfly_storage_system_write_delete");
    exportInternal(&storage_kernel_exports.storageSystemWriteOpenCursor, "antfly_storage_system_write_open_cursor");
    exportInternal(&storage_kernel_exports.storageSystemWriteCommit, "antfly_storage_system_write_commit");
    exportInternal(&storage_kernel_exports.storageSystemWriteAbort, "antfly_storage_system_write_abort");
    exportInternal(&storage_kernel_exports.storageSystemCursorMove, "antfly_storage_system_cursor_move");
    exportInternal(&storage_kernel_exports.storageSystemCursorClose, "antfly_storage_system_cursor_close");
    exportInternal(&storage_kernel_exports.storageContextLiteAdoptionProbe, "antfly_storage_context_lite_adoption_probe");
    exportInternal(&storage_kernel_exports.storageContextLiteAdoptAndVerify, "antfly_storage_context_lite_adopt_and_verify");
    exportInternal(&storage_kernel_exports.storageContextLiteMarkStandalone, "antfly_storage_context_lite_mark_standalone");
    exportInternal(&storage_kernel_exports.storageContextMaintenanceStatus, "antfly_storage_context_maintenance_status");
    exportInternal(&storage_kernel_exports.storageContextMaintenanceRun, "antfly_storage_context_maintenance_run");
    exportInternal(&storage_kernel_exports.metadataApplyStoreOpen, "antfly_metadata_apply_store_open");
    exportInternal(&storage_kernel_exports.metadataApplyStoreOpenManaged, "antfly_metadata_apply_store_open_managed");
    exportInternal(&storage_kernel_exports.metadataApplyStoreClose, "antfly_metadata_apply_store_close");
    exportInternal(&storage_kernel_exports.metadataApplyStoreRelationPublication, "antfly_metadata_apply_store_relation_publication");
    exportInternal(&storage_kernel_exports.metadataApplyStoreApplyBatch, "antfly_metadata_apply_store_apply_batch");
    exportInternal(&storage_kernel_exports.metadataApplyStoreEnrollQuePaxaGroup, "antfly_metadata_apply_store_enroll_quepaxa_group");
    exportInternal(&storage_kernel_exports.metadataApplyStoreApplyQuePaxaEntry, "antfly_metadata_apply_store_apply_quepaxa_entry");
    exportInternal(&storage_kernel_exports.metadataApplyStoreBuildSnapshot, "antfly_metadata_apply_store_build_snapshot");
    exportInternal(&storage_kernel_exports.metadataApplyStoreInstallQuePaxaSnapshot, "antfly_metadata_apply_store_install_quepaxa_snapshot");
    exportInternal(&storage_kernel_exports.metadataApplyStoreInstallSnapshot, "antfly_metadata_apply_store_install_snapshot");
    exportInternal(&storage_kernel_exports.metadataApplyStorePrepareSnapshot, "antfly_metadata_apply_store_prepare_snapshot");
    exportInternal(&storage_kernel_exports.metadataApplyPreparedSnapshotMaterialize, "antfly_metadata_apply_prepared_snapshot_materialize");
    exportInternal(&storage_kernel_exports.metadataApplyPreparedSnapshotCancel, "antfly_metadata_apply_prepared_snapshot_cancel");
    exportInternal(&storage_kernel_exports.metadataApplyPreparedSnapshotDestroy, "antfly_metadata_apply_prepared_snapshot_destroy");
    exportInternal(&storage_kernel_exports.metadataApplyStoreProjection, "antfly_metadata_apply_store_projection");
    exportInternal(&storage_kernel_exports.metadataSessionReadOpen, "antfly_metadata_session_read_open");
    exportInternal(&storage_kernel_exports.metadataSessionReadInvoke, "antfly_metadata_session_read_invoke");
    exportInternal(&storage_kernel_exports.metadataSessionReadClose, "antfly_metadata_session_read_close");
    exportInternal(&storage_kernel_exports.metadataSessionCursorOpen, "antfly_metadata_session_cursor_open");
    exportInternal(&storage_kernel_exports.metadataSessionCursorInvoke, "antfly_metadata_session_cursor_invoke");
    exportInternal(&storage_kernel_exports.metadataSessionCursorClose, "antfly_metadata_session_cursor_close");
    exportInternal(&storage_kernel_exports.metadataApplyStoreCopyHotStandbyCheckpoint, "antfly_metadata_apply_store_copy_ha_checkpoint");
    exportInternal(&storage_kernel_exports.metadataApplyStoreBindHotStandby, "antfly_metadata_apply_store_bind_ha");
    exportInternal(&storage_kernel_exports.metadataApplyStoreAddListeners, "antfly_metadata_apply_store_add_listeners");
    exportInternal(&storage_kernel_exports.metadataApplyStoreRemoveListeners, "antfly_metadata_apply_store_remove_listeners");
    exportInternal(&storage_kernel_exports.metadataReconcileReplicaRoot, "antfly_metadata_reconcile_replica_root");
    exportInternal(&storage_kernel_exports.managedFilePrepare, "antfly_managed_file_prepare");
    exportInternal(&storage_kernel_exports.managedFileOpen, "antfly_managed_file_open");
    exportInternal(&storage_kernel_exports.managedFileOpenWithGrant, "antfly_managed_file_open_with_grant");
    exportInternal(&storage_kernel_exports.managedFileOpenCheckpoint, "antfly_managed_file_open_checkpoint");
    exportInternal(&storage_kernel_exports.managedFileAcknowledge, "antfly_managed_file_acknowledge");
    exportInternal(&storage_kernel_exports.managedFileClose, "antfly_managed_file_close");
    exportInternal(&storage_kernel_exports.managedFileAdvanceGrant, "antfly_managed_file_advance_grant");
    exportInternal(&storage_kernel_exports.managedFileAuthorizeRows, "antfly_managed_file_authorize_rows");
    exportInternal(&storage_kernel_exports.managedFileApplyRows, "antfly_managed_file_apply_rows");
    exportInternal(&storage_kernel_exports.managedFileApplyVersionedRows, "antfly_managed_file_apply_versioned_rows");
    exportInternal(&storage_kernel_exports.managedFileAppliedReceipt, "antfly_managed_file_applied_receipt");
    exportInternal(&storage_kernel_exports.managedFileCopyArchive, "antfly_managed_file_copy_archive");
    exportInternal(&storage_kernel_exports.managedFileExportCheckpoint, "antfly_managed_file_export_checkpoint");
    exportInternal(&storage_kernel_exports.managedFileStageCheckpoint, "antfly_managed_file_stage_checkpoint");
    exportInternal(&storage_kernel_exports.managedFileStageInheritedCheckpoint, "antfly_managed_file_stage_inherited_checkpoint");
    exportInternal(&storage_kernel_exports.managedFileImportLearner, "antfly_managed_file_import_learner");
    exportInternal(&storage_kernel_exports.managedFileStageRotation, "antfly_managed_file_stage_rotation");
    exportInternal(&storage_kernel_exports.managedFileVerifyCheckpoint, "antfly_managed_file_verify_checkpoint");
    exportInternal(&storage_kernel_exports.managedFileVerifyInheritedCheckpoint, "antfly_managed_file_verify_inherited_checkpoint");
    exportInternal(&storage_kernel_exports.managedFileVerifyRotation, "antfly_managed_file_verify_rotation");
    exportInternal(&storage_kernel_exports.managedFileRequireWrappingDigest, "antfly_managed_file_require_wrapping_digest");
    exportInternal(&storage_kernel_exports.managedFileRead, "antfly_managed_file_read");
    exportInternal(&storage_kernel_exports.managedFileReadVersioned, "antfly_managed_file_read_versioned");
    exportInternal(&storage_kernel_exports.managedFileReadResultDestroy, "antfly_managed_file_read_result_destroy");
    exportInternal(&storage_kernel_exports.managedFileOpenRange, "antfly_managed_file_open_range");
    exportInternal(&storage_kernel_exports.managedFileRangePosition, "antfly_managed_file_range_position");
    exportInternal(&storage_kernel_exports.managedFileRangeNext, "antfly_managed_file_range_next");
    exportInternal(&storage_kernel_exports.managedFileRangeClose, "antfly_managed_file_range_close");
    exportInternal(&storage_kernel_exports.managedFileReadOperation, "antfly_managed_file_read_operation");
    exportInternal(&storage_kernel_exports.nativePrimaryPrepare, "antfly_native_primary_prepare");
    exportInternal(&storage_kernel_exports.nativePrimaryOpen, "antfly_native_primary_open");
    exportInternal(&storage_kernel_exports.nativePrimaryResume, "antfly_native_primary_resume");
    exportInternal(&storage_kernel_exports.nativePrimaryBackupPin, "antfly_native_primary_backup_pin");
    exportInternal(&storage_kernel_exports.nativePrimaryBackupWriteAfe, "antfly_native_primary_backup_write_afe");
    exportInternal(&storage_kernel_exports.nativePrimaryBackupWriteAfeWithCipher, "antfly_native_primary_backup_write_afe_with_cipher");
    exportInternal(&storage_kernel_exports.nativePrimaryBackupRelease, "antfly_native_primary_backup_release");
    exportInternal(&storage_kernel_exports.dataApplyStoreOpenScoped, "antfly_data_apply_store_open_scoped");
    exportInternal(&storage_kernel_exports.dataApplyStoreOpenManaged, "antfly_data_apply_store_open_managed");
    exportInternal(&storage_kernel_exports.dataApplyStoreOpen, "antfly_data_apply_store_open");
    exportInternal(&storage_kernel_exports.dataApplyStoreClose, "antfly_data_apply_store_close");
    exportInternal(&storage_kernel_exports.dataApplyStoreApplyBatch, "antfly_data_apply_store_apply_batch");
    exportInternal(&storage_kernel_exports.dataApplyStoreIdentifiedEntry, "antfly_data_apply_store_identified_entry");
    exportInternal(&storage_kernel_exports.dataApplyStoreBuildSnapshot, "antfly_data_apply_store_build_snapshot");
    exportInternal(&storage_kernel_exports.dataApplyStoreInstallSnapshot, "antfly_data_apply_store_install_snapshot");
    exportInternal(&storage_kernel_exports.dataApplyStoreStageCohort, "antfly_data_apply_store_stage_cohort");
    exportInternal(&storage_kernel_exports.dataApplyStorePrepareSnapshot, "antfly_data_apply_store_prepare_snapshot");
    exportInternal(&storage_kernel_exports.dataApplyStorePinSnapshot, "antfly_data_apply_store_pin_snapshot");
    exportInternal(&storage_kernel_exports.dataApplyPreparedSnapshotRequiresNative, "antfly_data_apply_prepared_snapshot_requires_native");
    exportInternal(&storage_kernel_exports.dataApplyPreparedSnapshotAttachNative, "antfly_data_apply_prepared_snapshot_attach_native");
    exportInternal(&storage_kernel_exports.dataApplyPreparedSnapshotMaterialize, "antfly_data_apply_prepared_snapshot_materialize");
    exportInternal(&storage_kernel_exports.dataApplyPreparedSnapshotCancel, "antfly_data_apply_prepared_snapshot_cancel");
    exportInternal(&storage_kernel_exports.dataApplyPreparedSnapshotDestroy, "antfly_data_apply_prepared_snapshot_destroy");
    exportInternal(&storage_kernel_exports.dataApplyStoreLatest, "antfly_data_apply_store_latest");
    exportInternal(&storage_kernel_exports.dataApplyStoreLatestForTransition, "antfly_data_apply_store_latest_for_transition");
    exportInternal(&storage_kernel_exports.dataApplyStoreLegacyBatchAdmission, "antfly_data_apply_store_legacy_batch_admission");
    exportInternal(&storage_kernel_exports.dataApplyStoreRaftBatchProtocolVersion, "antfly_data_apply_store_raft_batch_protocol_version");
    exportInternal(&storage_kernel_exports.dataApplyVerifyReturnCheckpoint, "antfly_data_apply_verify_return_checkpoint");
    exportInternal(&storage_kernel_exports.dataApplyStoreProjection, "antfly_data_apply_store_projection");
    exportInternal(&storage_kernel_exports.dataApplyStoreReconcileOwner, "antfly_data_apply_store_reconcile_owner");
    exportInternal(&storage_kernel_exports.dataApplyStoreRetainGroups, "antfly_data_apply_store_retain_groups");
    exportInternal(&storage_kernel_exports.dataApplyStoreBeginGroupTransition, "antfly_data_apply_store_begin_group_transition");
    exportInternal(&storage_kernel_exports.dataApplyStoreBeginStagedGroup, "antfly_data_apply_store_begin_staged_group");
    exportInternal(&storage_kernel_exports.dataApplyStoreCommitGroupTransition, "antfly_data_apply_store_commit_group_transition");
    exportInternal(&storage_kernel_exports.dataApplyStoreAbortGroupTransition, "antfly_data_apply_store_abort_group_transition");
    exportInternal(&storage_kernel_exports.dataApplyStoreDestroyGroupTransition, "antfly_data_apply_store_destroy_group_transition");
    exportInternal(&storage_kernel_exports.storageOwnerLocalTransition, "antfly_storage_owner_local_transition");
    exportInternal(&storage_kernel_exports.storageOwnerOpen, "antfly_storage_owner_open");
    exportInternal(&storage_kernel_exports.storageOwnerClose, "antfly_storage_owner_close");
    exportInternal(&storage_kernel_exports.storageHotStandbySeedActivateJson, "antfly_storage_hot_standby_seed_activate_json");
    exportInternal(&storage_kernel_exports.storageHotStandbySeedValidateJson, "antfly_storage_hot_standby_seed_validate_json");
    exportInternal(&storage_kernel_exports.storageHotStandbySeedPruneJson, "antfly_storage_hot_standby_seed_prune_json");
    exportInternal(&storage_kernel_exports.storageOwnerConfigure, "antfly_storage_owner_configure");
    exportInternal(&storage_kernel_exports.storageOwnerReconcile, "antfly_storage_owner_reconcile");
    exportInternal(&storage_kernel_exports.storageOwnerPrepareEnrichments, "antfly_storage_owner_prepare_enrichments");
    exportInternal(&storage_kernel_exports.storageOwnerPreflightWriteAdmission, "antfly_storage_owner_preflight_write_admission");
    exportInternal(&storage_kernel_exports.storageOwnerFindMedianKey, "antfly_storage_owner_find_median_key");
    exportInternal(&storage_kernel_exports.storageOwnerBulkBegin, "antfly_storage_owner_bulk_begin");
    exportInternal(&storage_kernel_exports.storageOwnerBulkFinish, "antfly_storage_owner_bulk_finish");
    exportInternal(&storage_kernel_exports.storageOwnerBulkAbort, "antfly_storage_owner_bulk_abort");
    exportInternal(&storage_kernel_exports.storageOwnerBatchJson, "antfly_storage_owner_batch_json");
    exportInternal(&storage_kernel_exports.storageOwnerBatchBorrowedDocuments, "antfly_storage_owner_batch_borrowed_documents");
    exportInternal(&storage_kernel_exports.storageOwnerReplicatedBatchJson, "antfly_storage_owner_replicated_batch_json");
    exportInternal(&storage_kernel_exports.storageOwnerTimestampedBatchAtRaftEntry, "antfly_storage_owner_timestamped_batch_at_raft_entry");
    exportInternal(&storage_kernel_exports.storageOwnerStatementSuccessor, "antfly_storage_owner_statement_successor");
    exportInternal(&storage_kernel_exports.storageOwnerStatementParent, "antfly_storage_owner_statement_parent");
    exportInternal(&storage_kernel_exports.storageOwnerStatementProgress, "antfly_storage_owner_statement_progress");
    exportInternal(&storage_kernel_exports.storageOwnerStatementParticipant, "antfly_storage_owner_statement_participant");
    exportInternal(&storage_kernel_exports.storageOwnerStatementAtRaftEntry, "antfly_storage_owner_statement_at_raft_entry");
    exportInternal(&storage_kernel_exports.storageOwnerReplicatedBatchAtRaftEntryJson, "antfly_storage_owner_replicated_batch_at_raft_entry_json");
    exportInternal(&storage_kernel_exports.storageOwnerNativeSourcePlanControl, "antfly_storage_owner_native_source_plan_control");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedSourcePlanControl, "antfly_storage_owner_ordered_source_plan_control");
    exportInternal(&storage_kernel_exports.storageOwnerSourcePlanObservation, "antfly_storage_owner_source_plan_observation");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedSourceScopeControl, "antfly_storage_owner_ordered_source_scope_control");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedSourceScopeOutcome, "antfly_storage_owner_ordered_source_scope_outcome");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedSourceRetirement, "antfly_storage_owner_ordered_source_retirement");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedLegacyTerminalResolution, "antfly_storage_owner_ordered_legacy_terminal_resolution");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedSourceProducerClosure, "antfly_storage_owner_ordered_source_producer_closure");
    exportInternal(&storage_kernel_exports.storageOwnerSourceRetirementOutcome, "antfly_storage_owner_source_retirement_outcome");
    exportInternal(&storage_kernel_exports.storageOwnerSourceScopeObservation, "antfly_storage_owner_source_scope_observation");
    exportInternal(&storage_kernel_exports.storageOwnerLegacyRecoveryInventory, "antfly_storage_owner_legacy_recovery_inventory");
    exportInternal(&storage_kernel_exports.storageOwnerLegacyTerminalOutcome, "antfly_storage_owner_legacy_terminal_outcome");
    exportInternal(&storage_kernel_exports.storageOwnerSourceProducerClosureObservation, "antfly_storage_owner_source_producer_closure_observation");
    exportInternal(&storage_kernel_exports.storageOwnerSourceCheckpointObservation, "antfly_storage_owner_source_checkpoint_observation");
    exportInternal(&storage_kernel_exports.storageOwnerSourcePlanChunk, "antfly_storage_owner_source_plan_chunk");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedSourcePlanOutcome, "antfly_storage_owner_ordered_source_plan_outcome");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedHistoryControlJson, "antfly_storage_owner_ordered_history_control_json");
    exportInternal(&storage_kernel_exports.storageOwnerArtifactPublicationHistory, "antfly_storage_owner_artifact_publication_history");
    exportInternal(&storage_kernel_exports.storageOwnerSplitImportProgress, "antfly_storage_owner_split_import_progress");
    exportInternal(&storage_kernel_exports.storageOwnerSplitHistoryPolicy, "antfly_storage_owner_split_history_policy");
    exportInternal(&storage_kernel_exports.storageOwnerSplitHistoryCut, "antfly_storage_owner_split_history_cut");
    exportInternal(&storage_kernel_exports.storageOwnerMergeHistoryCut, "antfly_storage_owner_merge_history_cut");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedHistoryPage, "antfly_storage_owner_ordered_history_page");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedHistoryBootstrapPage, "antfly_storage_owner_ordered_history_bootstrap_page");
    exportInternal(&storage_kernel_exports.storageOwnerOrderedHistoryOutcome, "antfly_storage_owner_ordered_history_outcome");
    exportInternal(&storage_kernel_exports.storageOwnerHistoryGrant, "antfly_storage_owner_history_grant");
    exportInternal(&storage_kernel_exports.storageOwnerHistoryResolution, "antfly_storage_owner_history_resolution");
    exportInternal(&storage_kernel_exports.storageOwnerHistoryDecision, "antfly_storage_owner_history_decision");
    exportInternal(&storage_kernel_exports.storageOwnerHistoryAdmission, "antfly_storage_owner_history_admission");
    exportInternal(&storage_kernel_exports.storageOwnerHistoryPublication, "antfly_storage_owner_history_publication");
    exportInternal(&storage_kernel_exports.storageOwnerNativeInitialChildControlJson, "antfly_storage_owner_native_initial_child_control_json");
    exportInternal(&storage_kernel_exports.storageOwnerNativeFkGenerationControlJson, "antfly_storage_owner_native_fk_generation_control_json");
    exportInternal(&storage_kernel_exports.storageOwnerNativeIndexControlJson, "antfly_storage_owner_native_index_control_json");
    exportInternal(&storage_kernel_exports.storageOwnerNativePublicationCaptureControl, "antfly_storage_owner_native_publication_capture_control");
    exportInternal(&storage_kernel_exports.storageOwnerNativeSchemaObservationJson, "antfly_storage_owner_native_schema_observation_json");
    exportInternal(&storage_kernel_exports.storageOwnerRaftSchemaObservationJson, "antfly_storage_owner_raft_schema_observation_json");
    exportInternal(&storage_kernel_exports.storageOwnerNativeSchemaControlJson, "antfly_storage_owner_native_schema_control_json");
    exportInternal(&storage_kernel_exports.storageOwnerSchemaPreparationJson, "antfly_storage_owner_schema_preparation_json");
    exportInternal(&storage_kernel_exports.storageOwnerPrepareSchemaProposal, "antfly_storage_owner_prepare_schema_proposal");
    exportInternal(&storage_kernel_exports.storageOwnerSchemaAuditJson, "antfly_storage_owner_schema_audit_json");
    exportInternal(&storage_kernel_exports.storageOwnerApplyRaftSchemaControl, "antfly_storage_owner_apply_raft_schema_control");
    exportInternal(&storage_kernel_exports.storageOwnerPrepareRaftSchemaControl, "antfly_storage_owner_prepare_raft_schema_control");
    exportInternal(&storage_kernel_exports.storageOwnerApplyPreparedRaftSchemaControl, "antfly_storage_owner_apply_prepared_raft_schema_control");
    exportInternal(&storage_kernel_exports.storageOwnerDestroyRaftSchemaPreparation, "antfly_storage_owner_destroy_raft_schema_preparation");
    exportInternal(&storage_kernel_exports.storageOwnerRaftIndexObservationJson, "antfly_storage_owner_raft_index_observation_json");
    exportInternal(&storage_kernel_exports.storageOwnerRaftIndexPreparationJson, "antfly_storage_owner_raft_index_preparation_json");
    exportInternal(&storage_kernel_exports.storageOwnerRaftIndexBuildJson, "antfly_storage_owner_raft_index_build_json");
    exportInternal(&storage_kernel_exports.storageOwnerRaftIndexSourceJson, "antfly_storage_owner_raft_index_source_json");
    exportInternal(&storage_kernel_exports.storageOwnerRaftIndexClaimsJson, "antfly_storage_owner_raft_index_claims_json");
    exportInternal(&storage_kernel_exports.storageOwnerRaftIndexLifecycleJson, "antfly_storage_owner_raft_index_lifecycle_json");
    exportInternal(&storage_kernel_exports.storageOwnerRaftIndexCancellationJson, "antfly_storage_owner_raft_index_cancellation_json");
    exportInternal(&storage_kernel_exports.storageOwnerTransactionStatus, "antfly_storage_owner_transaction_status");
    exportInternal(&storage_kernel_exports.storageOwnerWaitForSync, "antfly_storage_owner_wait_for_sync");
    exportInternal(&storage_kernel_exports.storageOwnerApplyHotStandbyReplicationRecord, "antfly_storage_owner_apply_hot_standby_replication_record");
    exportInternal(&storage_kernel_exports.storageOwnerBackupJson, "antfly_storage_owner_backup_json");
    exportInternal(&storage_kernel_exports.storageOwnerBackupPinControlJson, "antfly_storage_owner_backup_pin_control_json");
    exportInternal(&storage_kernel_exports.storageOwnerSourcePinPublicationJson, "antfly_storage_owner_source_pin_publication_json");
    exportInternal(&storage_kernel_exports.storageOwnerSourceArtifactJson, "antfly_storage_owner_source_artifact_json");
    exportInternal(&storage_kernel_exports.storageOwnerOnlineMergeIoJson, "antfly_storage_owner_online_merge_io_json");
    exportInternal(&storage_kernel_exports.storageBackupPinReclaimJson, "antfly_storage_backup_pin_reclaim_json");
    exportInternal(&storage_kernel_exports.storageSnapshotPrepare, "antfly_storage_snapshot_prepare");
    exportInternal(&storage_kernel_exports.storageSnapshotPrepareImport, "antfly_storage_snapshot_prepare_import");
    exportInternal(&storage_kernel_exports.storageSnapshotPrepareQuePaxaEnrollment, "antfly_storage_snapshot_prepare_quepaxa_enrollment");
    exportInternal(&storage_kernel_exports.storageOwnerSnapshotCapture, "antfly_storage_owner_snapshot_capture");
    exportInternal(&storage_kernel_exports.storageSnapshotCaptureDestroy, "antfly_storage_snapshot_capture_destroy");
    exportInternal(&storage_kernel_exports.storageSnapshotCaptureBindLease, "antfly_storage_snapshot_capture_bind_lease");
    exportInternal(&storage_kernel_exports.storageRestorePrepare, "antfly_storage_restore_prepare");
    exportInternal(&storage_kernel_exports.storageRestoreReconcile, "antfly_storage_restore_reconcile");
    exportInternal(&storage_kernel_exports.storageRestoreApplyBootstrap, "antfly_storage_restore_apply_bootstrap");
    exportInternal(&storage_kernel_exports.storageOwnerRestoreRepair, "antfly_storage_owner_restore_repair");
    exportInternal(&storage_kernel_exports.storageSnapshotPromote, "antfly_storage_snapshot_promote");
    exportInternal(&storage_kernel_exports.storageSnapshotPublishPrepared, "antfly_storage_snapshot_publish_prepared");
    exportInternal(&storage_kernel_exports.storageSnapshotCommit, "antfly_storage_snapshot_commit");
    exportInternal(&storage_kernel_exports.storageSnapshotRollback, "antfly_storage_snapshot_rollback");
    exportInternal(&storage_kernel_exports.storageSnapshotDestroy, "antfly_storage_snapshot_destroy");
    exportInternal(&storage_kernel_exports.storageOwnerQueryJson, "antfly_storage_owner_query_json");
    exportInternal(&storage_kernel_exports.storageOwnerLookupJson, "antfly_storage_owner_lookup_json");
    exportInternal(&storage_kernel_exports.storageOwnerScanStream, "antfly_storage_owner_scan_stream");
    exportInternal(&storage_kernel_exports.storageOwnerRelationalReadProvider, "antfly_storage_owner_relational_read_provider");
    exportInternal(&storage_kernel_exports.storageOwnerScanNdjson, "antfly_storage_owner_scan_ndjson");
    exportInternal(&storage_kernel_exports.storageOwnerSqlMaintenanceJson, "antfly_storage_owner_sql_maintenance_json");
    exportInternal(&storage_kernel_exports.storageOwnerGraphMetricMaintenanceJson, "antfly_storage_owner_graph_metric_maintenance_json");
    exportInternal(&storage_kernel_exports.storageOwnerResolverOperationJson, "antfly_storage_owner_resolver_operation_json");
    exportInternal(&storage_kernel_exports.storageOwnerPreflightJson, "antfly_storage_owner_preflight_json");
    exportInternal(&storage_kernel_exports.storageOwnerTextStatsJson, "antfly_storage_owner_text_stats_json");
    exportInternal(&storage_kernel_exports.storageOwnerAlgebraicPartialsJson, "antfly_storage_owner_algebraic_partials_json");
    exportInternal(&storage_kernel_exports.storageAggregateJson, "antfly_storage_aggregate_json");
    exportInternal(&storage_kernel_exports.storageOwnerGraphExpandJson, "antfly_storage_owner_graph_expand_json");
    exportInternal(&storage_kernel_exports.storageOwnerGraphHydrateJson, "antfly_storage_owner_graph_hydrate_json");
    exportInternal(&storage_kernel_exports.storageOwnerGraphEdgesJson, "antfly_storage_owner_graph_edges_json");
    exportInternal(&storage_kernel_exports.storageOwnerDocumentArtifactManifestJson, "antfly_storage_owner_document_artifact_manifest_json");
    exportInternal(&storage_kernel_exports.storageOwnerDocumentArtifactManifestsJson, "antfly_storage_owner_document_artifact_manifests_json");
    exportInternal(&storage_kernel_exports.storageOwnerVectorMigrationJson, "antfly_storage_owner_vector_migration_json");
    exportInternal(&storage_kernel_exports.storageOwnerArtifactOperationJson, "antfly_storage_owner_artifact_operation_json");
    exportInternal(&storage_kernel_exports.storageOwnerRuntimeStatusJson, "antfly_storage_owner_runtime_status_json");
    exportInternal(&storage_kernel_exports.storageOwnerObservedDynamicFieldCapabilitySetsJson, "antfly_storage_owner_observed_dynamic_field_capability_sets_json");
    exportInternal(&storage_kernel_exports.storageOwnerRestoreStateJson, "antfly_storage_owner_restore_state_json");
    exportInternal(&storage_kernel_exports.storageOwnerTextMemoryJson, "antfly_storage_owner_text_memory_json");
    exportInternal(&storage_kernel_exports.storageOwnerMaintenance, "antfly_storage_owner_maintenance");
    exportInternal(&storage_kernel_exports.storageWalOpen, "antfly_storage_wal_open");
    exportInternal(&storage_kernel_exports.storageWalClose, "antfly_storage_wal_close");
    exportInternal(&storage_kernel_exports.storageWalAbandon, "antfly_storage_wal_abandon");
    exportInternal(&storage_kernel_exports.storageWalAppend, "antfly_storage_wal_append");
    exportInternal(&storage_kernel_exports.storageWalAdmitAppendBytes, "antfly_storage_wal_admit_append_bytes");
    exportInternal(&storage_kernel_exports.storageWalAppendIdempotent, "antfly_storage_wal_append_idempotent");
    exportInternal(&storage_kernel_exports.storageWalSync, "antfly_storage_wal_sync");
    exportInternal(&storage_kernel_exports.storageWalTruncatePrefix, "antfly_storage_wal_truncate_prefix");
    exportInternal(&storage_kernel_exports.storageWalTruncateSuffix, "antfly_storage_wal_truncate_suffix");
    exportInternal(&storage_kernel_exports.storageWalIterate, "antfly_storage_wal_iterate");
    exportInternal(&storage_kernel_exports.storageWalRead, "antfly_storage_wal_read");
    exportInternal(&recordReplication, "antfly_replication_bytes_v1");
    exportInternal(&@import("storage/wal_runtime.zig").recordRaftEvent, "antfly_raft_event_v1");
    exportInternal(&processWriteTotals, "antfly_process_write_totals_v2");
    exportInternal(&storage_kernel_exports.storageWalStatsSnapshot, "antfly_storage_wal_stats_snapshot");
    exportInternal(&storage_kernel_exports.storageWalDirectoryStoreId, "antfly_storage_wal_directory_store_id");
    exportInternal(&storage_kernel_exports.storageWalLastLsn, "antfly_storage_wal_last_lsn");
    exportInternal(&storage_kernel_exports.storageOwnerBufferDestroy, "antfly_storage_owner_buffer_destroy");
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
