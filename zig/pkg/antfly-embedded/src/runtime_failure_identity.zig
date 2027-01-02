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

//! Lossless semantic-error registry for every compiled runtime boundary.
//!
//! `Status` values are stable identities, not broad error classes. Provider and
//! consumer must both use this table so adding an ABI boundary cannot silently
//! turn an expected domain error into `StorageKernelFailure`. Only errors that
//! are absent from this registry are unexpected provider failures and become
//! `.internal`.

const std = @import("std");
const abi = @import("runtime_failure_abi");
pub const Status = abi.Status;

test "merged runtime failure ABI preserves published reader and GCS status numbers" {
    try std.testing.expectEqual(@as(u32, 841), @backingInt(abi.Status.hierarchy_cursor_stale));
    try std.testing.expectEqual(@as(u32, 842), @backingInt(abi.Status.read_transient_failure));
    try std.testing.expectEqual(@as(u32, 843), @backingInt(abi.Status.read_request_failed));
    try std.testing.expectEqual(@as(u32, 844), @backingInt(abi.Status.invalid_gcs_url));
    try std.testing.expectEqual(@as(u32, 845), @backingInt(abi.Status.gcs_connection_not_found_or_out_of_scope));
    try std.testing.expectEqual(@as(u32, 846), @backingInt(abi.Status.ambiguous_gcs_connection));
    try std.testing.expectEqual(@as(u32, 847), @backingInt(abi.Status.invalid_connection_credentials));
    try std.testing.expect(@backingInt(abi.Status.catalog_occupancy_not_ready) > 847);
}

const Mapping = struct {
    status: abi.Status,
    err: anyerror,
};

test "SQL relation persistence native failures preserve every stable boundary identity" {
    const errors = [_]anyerror{ error.InvalidSqlRelationPersistence, error.SqlRelationOwnerChanged, error.SqlTemporaryRelationNotOwned, error.InvalidSqlTemporaryNamespace, error.SqlRelationPersistenceForeignKeyMismatch, error.SqlRelationRecoveryIncomplete, error.SqlRelationOwnerUnavailable };
    const expected = [_]u32{ 1045, 1046, 1047, 1048, 1049, 1050, 1051 };
    for (errors, expected) |err, number| {
        const status = statusFromError(err);
        try std.testing.expectEqual(@as(u32, @intCast(number)), @backingInt(status));
        try std.testing.expectError(err, statusToError(status));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 17);
        try validateFailureEnvelope(status, &failure, abi.abi_version);
    }
}

test "artifact seed rejections keep their identity across the storage owner boundary" {
    const errors = [_]anyerror{ error.InvalidArtifactSeed, error.UnknownArtifactSeed, error.ArtifactSeedNotAccepted, error.ArtifactSeedDocumentNotFound, error.ArtifactSeedSourceBindingRequired, error.ArtifactSeedConflict, error.ArtifactSeedMissing, error.ArtifactSeedSourceMismatch };
    for (errors, 1128..) |err, number| {
        const status = statusFromError(err);
        try std.testing.expectEqual(@as(u32, @intCast(number)), @backingInt(status));
        try std.testing.expectError(err, statusToError(status));
    }
}

const mappings = [_]Mapping{
    .{ .status = .invalid_changefeed, .err = error.InvalidChangefeed },
    .{ .status = .changefeed_corrupt, .err = error.ChangefeedCorrupt },
    .{ .status = .invalid_source_control, .err = error.InvalidSourceControl },
    .{ .status = .source_control_corrupt, .err = error.SourceControlCorrupt },
    .{ .status = .source_binding_conflict, .err = error.SourceBindingConflict },
    .{ .status = .read_unavailable, .err = error.ReadUnavailable },
    .{ .status = .source_checkpoint_conflict, .err = error.SourceCheckpointConflict },
    .{ .status = .source_transaction_identity_conflict, .err = error.SourceTransactionIdentityConflict },
    .{ .status = .source_already_committed, .err = error.SourceAlreadyCommitted },
    .{ .status = .unsupported_batch_protocol_version, .err = error.UnsupportedBatchProtocolVersion },
    .{ .status = .invalid_source_plan_wire, .err = error.InvalidSourcePlanWire },
    .{ .status = .invalid_source_admission, .err = error.InvalidSourceAdmission },
    .{ .status = .source_admission_corrupt, .err = error.SourceAdmissionCorrupt },
    .{ .status = .source_receipt_expired, .err = error.SourceReceiptExpired },
    .{ .status = .source_pending_work, .err = error.SourcePendingWork },
    .{ .status = .source_payload_conflict, .err = error.SourcePayloadConflict },
    .{ .status = .source_admission_backpressure, .err = error.SourceAdmissionBackpressure },
    .{ .status = .invalid_txn_record, .err = error.InvalidTxnRecord },
    .{ .status = .source_outcome_unresolved, .err = error.SourceOutcomeUnresolved },

    .{ .status = .changefeed_capability_unsupported, .err = error.ChangefeedCapabilityUnsupported },
    .{ .status = .history_consumer_conflict, .err = error.HistoryConsumerConflict },
    .{ .status = .invalid_history_admission, .err = error.InvalidHistoryAdmission },
    .{ .status = .history_too_large, .err = error.HistoryTooLarge },
    .{ .status = .history_full, .err = error.HistoryFull },
    .{ .status = .history_checkpoint_conflict, .err = error.HistoryCheckpointConflict },
    .{ .status = .corrupt_ordered_apply_receipt, .err = error.CorruptOrderedApplyReceipt },
    .{ .status = .history_authority_required, .err = error.HistoryAuthorityRequired },
    .{ .status = .history_corrupt, .err = error.HistoryCorrupt },
    .{ .status = .history_resynchronization_required, .err = error.HistoryResynchronizationRequired },
    .{ .status = .conflicting_ordered_apply_receipt, .err = error.ConflictingOrderedApplyReceipt },
    .{ .status = .invalid_ordered_apply_receipt, .err = error.InvalidOrderedApplyReceipt },
    .{ .status = .replay_document_not_visible, .err = error.ReplayDocumentNotVisible },
    .{ .status = .storage_descriptor_pressure, .err = error.StorageDescriptorPressure },
    .{ .status = .process_fd_quota_exceeded, .err = error.ProcessFdQuotaExceeded },
    .{ .status = .system_fd_quota_exceeded, .err = error.SystemFdQuotaExceeded },
    .{ .status = .persistent_descriptor_admission_exhausted, .err = error.PersistentDescriptorAdmissionExhausted },
    .{ .status = .unsupported_node_filter_query, .err = error.UnsupportedNodeFilterQuery },
    .{ .status = .storage_owner_admission_pending, .err = error.StorageOwnerAdmissionPending },
    .{ .status = .native_primary_retired, .err = error.NativePrimaryRetired },
    .{ .status = .restore_job_fenced, .err = error.RestoreJobFenced },
    .{ .status = .raft_apply_writer_unavailable, .err = error.RaftApplyWriterUnavailable },
    .{ .status = .read_transient_failure, .err = error.ReadTransientFailure },
    .{ .status = .read_request_timeout, .err = error.ReadRequestTimeout },
    .{ .status = .read_execution_timeout, .err = error.ReadExecutionTimeout },
    .{ .status = .read_model_load_timeout, .err = error.ReadModelLoadTimeout },
    .{ .status = .inference_capacity_unavailable, .err = error.InferenceCapacityUnavailable },
    .{ .status = .read_request_failed, .err = error.ReadRequestFailed },
    .{ .status = .invalid_gcs_url, .err = error.InvalidGcsUrl },
    .{ .status = .gcs_connection_not_found_or_out_of_scope, .err = error.GcsConnectionNotFoundOrOutOfScope },
    .{ .status = .ambiguous_gcs_connection, .err = error.AmbiguousGcsConnection },
    .{ .status = .invalid_azure_url, .err = error.InvalidAzureUrl },
    .{ .status = .azure_connection_not_found_or_out_of_scope, .err = error.AzureConnectionNotFoundOrOutOfScope },
    .{ .status = .ambiguous_azure_connection, .err = error.AmbiguousAzureConnection },
    .{ .status = .invalid_connection_credentials, .err = error.InvalidConnectionCredentials },
    .{ .status = .hierarchy_cursor_stale, .err = error.HierarchyCursorStale },
    .{ .status = .invalid_document_checkpoint, .err = error.InvalidDocumentCheckpoint },
    .{ .status = .too_many_active_jobs, .err = error.TooManyActiveJobs },
    .{ .status = .grouped_source_owner_changed, .err = error.GroupedSourceOwnerChanged },
    .{ .status = .grouped_source_topology_unavailable, .err = error.GroupedSourceTopologyUnavailable },
    .{ .status = .apple_intelligence_provider_unavailable, .err = error.AppleIntelligenceProviderUnavailable },
    .{ .status = .artifact_publication_pending, .err = error.ArtifactPublicationPending },
    .{ .status = .chatgpt_billing_fallback_forbidden, .err = error.ChatGPTBillingFallbackForbidden },
    .{ .status = .chatgpt_disabled, .err = error.ChatGPTDisabled },
    .{ .status = .chatgpt_interactive_only, .err = error.ChatGPTInteractiveOnly },
    .{ .status = .conflicting_rate_limit_policy, .err = error.ConflictingRateLimitPolicy },
    .{ .status = .constrained_input_too_large, .err = error.ConstrainedInputTooLarge },
    .{ .status = .decide_request_limit_exceeded, .err = error.DecideRequestLimitExceeded },
    .{ .status = .durable_root_incarnation_unavailable, .err = error.DurableRootIncarnationUnavailable },
    .{ .status = .enrichment_source_changed, .err = error.EnrichmentSourceChanged },
    .{ .status = .generated_extraction_limit_exceeded, .err = error.GeneratedExtractionLimitExceeded },
    .{ .status = .grouped_prior_context_limit_exceeded, .err = error.GroupedPriorContextLimitExceeded },
    .{ .status = .grouped_source_baseline_pending, .err = error.GroupedSourceBaselinePending },
    .{ .status = .grouped_source_busy, .err = error.GroupedSourceBusy },
    .{ .status = .grouped_source_corrupt, .err = error.GroupedSourceCorrupt },
    .{ .status = .grouped_source_earlier_work_pending, .err = error.GroupedSourceEarlierWorkPending },
    .{ .status = .grouped_source_identity_conflict, .err = error.GroupedSourceIdentityConflict },
    .{ .status = .grouped_source_limit_exceeded, .err = error.GroupedSourceLimitExceeded },
    .{ .status = .grouped_source_member_limit_exceeded, .err = error.GroupedSourceMemberLimitExceeded },
    .{ .status = .grouped_source_member_too_large, .err = error.GroupedSourceMemberTooLarge },
    .{ .status = .grouped_source_partition_too_large, .err = error.GroupedSourcePartitionTooLarge },
    .{ .status = .grouped_source_retirement_pending, .err = error.GroupedSourceRetirementPending },
    .{ .status = .invalid_constrained_generation_config, .err = error.InvalidConstrainedGenerationConfig },
    .{ .status = .invalid_constrained_output, .err = error.InvalidConstrainedOutput },
    .{ .status = .invalid_constrained_probabilities, .err = error.InvalidConstrainedProbabilities },
    .{ .status = .invalid_constrained_schema, .err = error.InvalidConstrainedSchema },
    .{ .status = .invalid_decide_request, .err = error.InvalidDecideRequest },
    .{ .status = .invalid_decision_output, .err = error.InvalidDecisionOutput },
    .{ .status = .invalid_generated_extractor_config, .err = error.InvalidGeneratedExtractorConfig },
    .{ .status = .invalid_generator_config, .err = error.InvalidGeneratorConfig },
    .{ .status = .invalid_generator_tool_config, .err = error.InvalidGeneratorToolConfig },
    .{ .status = .invalid_grouped_prior_context, .err = error.InvalidGroupedPriorContext },
    .{ .status = .invalid_grouped_source_command, .err = error.InvalidGroupedSourceCommand },
    .{ .status = .invalid_grouped_source_config, .err = error.InvalidGroupedSourceConfig },
    .{ .status = .invalid_grouped_source_member, .err = error.InvalidGroupedSourceMember },
    .{ .status = .invalid_grouped_source_mutation, .err = error.InvalidGroupedSourceMutation },
    .{ .status = .invalid_grouped_source_query, .err = error.InvalidGroupedSourceQuery },
    .{ .status = .invalid_grouped_source_transfer, .err = error.InvalidGroupedSourceTransfer },
    .{ .status = .invalid_rate_limit_policy, .err = error.InvalidRateLimitPolicy },
    .{ .status = .invalid_structured_output, .err = error.InvalidStructuredOutput },
    .{ .status = .missing_generator_credentials, .err = error.MissingGeneratorCredentials },
    .{ .status = .provider_token_budget_exceeded, .err = error.ProviderTokenBudgetExceeded },
    .{ .status = .secret_not_found, .err = error.SecretNotFound },
    .{ .status = .unknown_schema_version, .err = error.UnknownSchemaVersion },
    .{ .status = .unsupported_apple_generation_options, .err = error.UnsupportedAppleGenerationOptions },
    .{ .status = .unsupported_constrained_output, .err = error.UnsupportedConstrainedOutput },
    .{ .status = .unsupported_constrained_probabilities, .err = error.UnsupportedConstrainedProbabilities },
    .{ .status = .unsupported_constrained_schema, .err = error.UnsupportedConstrainedSchema },
    .{ .status = .unsupported_generated_extraction_schema, .err = error.UnsupportedGeneratedExtractionSchema },
    .{ .status = .unsupported_local_rate_limit, .err = error.UnsupportedLocalRateLimit },
    .{ .status = .unsupported_media_token_budget, .err = error.UnsupportedMediaTokenBudget },
    .{ .status = .setting_authority_unavailable, .err = error.SettingAuthorityUnavailable },
    .{ .status = .online_merge_artifact_tails_unsupported, .err = error.OnlineMergeArtifactTailsUnsupported },
    .{ .status = .artifact_catalog_corrupt, .err = error.ArtifactCatalogCorrupt },
    .{ .status = .artifact_catalog_epoch_exhausted, .err = error.ArtifactCatalogEpochExhausted },
    .{ .status = .initial_child_publication_changed, .err = error.InitialChildPublicationChanged },
    .{ .status = .initial_child_provision_already_committed, .err = error.InitialChildProvisionAlreadyCommitted },
    .{ .status = .invalid_initial_child_publication, .err = error.InvalidInitialChildPublication },
    .{ .status = .initial_fk_retirement_proof_unavailable, .err = error.InitialFkRetirementProofUnavailable },
    .{ .status = .invalid_initial_fk_retirement_ticket, .err = error.InvalidInitialFkRetirementTicket },
    .{ .status = .invalid_initial_fk_retirement_intent, .err = error.InvalidInitialFkRetirementIntent },
    .{ .status = .initial_fk_retirement_path_changed, .err = error.InitialFkRetirementPathChanged },
    .{ .status = .artifact_catalog_drift, .err = error.ArtifactCatalogDrift },
    .{ .status = .invalid_artifact_catalog_command, .err = error.InvalidArtifactCatalogCommand },
    .{ .status = .artifact_catalog_epoch_changed, .err = error.ArtifactCatalogEpochChanged },
    .{ .status = .artifact_catalog_scope_changed, .err = error.ArtifactCatalogScopeChanged },
    .{ .status = .online_merge_artifact_catalog_changed, .err = error.OnlineMergeArtifactCatalogChanged },
    .{ .status = .store_root_enrollment_changed, .err = error.StoreRootEnrollmentChanged },
    .{ .status = .invalid_checkpoint_activation, .err = error.InvalidCheckpointActivation },
    .{ .status = .invalid_checkpoint_verifier, .err = error.InvalidCheckpointVerifier },
    .{ .status = .checkpoint_activation_changed, .err = error.CheckpointActivationChanged },
    .{ .status = .checkpoint_policy_already_activated, .err = error.CheckpointPolicyAlreadyActivated },
    .{ .status = .incomplete_checkpoint_activation, .err = error.IncompleteCheckpointActivation },
    .{ .status = .invalid_checkpoint_proof_policy, .err = error.InvalidCheckpointProofPolicy },
    .{ .status = .checkpoint_proof_downgrade, .err = error.CheckpointProofDowngrade },
    .{ .status = .invalid_store_root_enrollment, .err = error.InvalidStoreRootEnrollment },
    .{ .status = .initial_child_root_receipt_changed, .err = error.InitialChildRootReceiptChanged },
    .{ .status = .invalid_initial_fk_retirement_signature, .err = error.InvalidInitialFkRetirementSignature },
    .{ .status = .initial_fk_retirement_signing_key_unavailable, .err = error.InitialFkRetirementSigningKeyUnavailable },
    .{ .status = .initial_fk_retirement_reporter_changed, .err = error.InitialFkRetirementReporterChanged },
    .{ .status = .initial_fk_retirement_work_changed, .err = error.InitialFkRetirementWorkChanged },
    .{ .status = .initial_fk_retirement_publication_changed, .err = error.InitialFkRetirementPublicationChanged },
    .{ .status = .initial_fk_retirement_reservation_changed, .err = error.InitialFkRetirementReservationChanged },
    .{ .status = .invalid_initial_fk_retirement_ack, .err = error.InvalidInitialFkRetirementAck },
    .{ .status = .invalid_initial_fk_retirement_page, .err = error.InvalidInitialFkRetirementPage },
    .{ .status = .initial_fk_retirement_root_changed, .err = error.InitialFkRetirementRootChanged },
    .{ .status = .replica_retirement_recovery_in_progress, .err = error.ReplicaRetirementRecoveryInProgress },
    .{ .status = .membership_change_fenced, .err = error.MembershipChangeFenced },
    .{ .status = .catalog_already_exists, .err = error.CatalogAlreadyExists },
    .{ .status = .catalog_command_too_large, .err = error.CatalogCommandTooLarge },
    .{ .status = .catalog_generation_changed, .err = error.CatalogGenerationChanged },
    .{ .status = .generation_publication_not_found, .err = error.GenerationPublicationNotFound },
    .{ .status = .generation_publication_changed, .err = error.GenerationPublicationChanged },
    .{ .status = .invalid_generation_publication, .err = error.InvalidGenerationPublication },
    .{ .status = .invalid_retirement_summary, .err = error.InvalidRetirementSummary },
    .{ .status = .invalid_control_receipt_position, .err = error.InvalidControlReceiptPosition },
    .{ .status = .invalid_graph_transfer, .err = error.InvalidGraphTransfer },
    .{ .status = .graph_generation_mismatch, .err = error.GraphGenerationMismatch },
    .{ .status = .generation_admission_acknowledgement_pending, .err = error.GenerationAdmissionAcknowledgementPending },
    .{ .status = .generation_admission_changed, .err = error.GenerationAdmissionChanged },
    .{ .status = .generation_admission_pending, .err = error.GenerationAdmissionPending },
    .{ .status = .generation_admission_revision_exhausted, .err = error.GenerationAdmissionRevisionExhausted },
    .{ .status = .invalid_generation_admission, .err = error.InvalidGenerationAdmission },
    .{ .status = .generation_admission_activation_required, .err = error.GenerationAdmissionActivationRequired },
    .{ .status = .generation_retirement_acknowledgement_pending, .err = error.GenerationRetirementAcknowledgementPending },
    .{ .status = .generation_retirement_changed, .err = error.GenerationRetirementChanged },
    .{ .status = .generation_retirement_handoff_required, .err = error.GenerationRetirementHandoffRequired },
    .{ .status = .generation_retirement_pending, .err = error.GenerationRetirementPending },
    .{ .status = .generation_retirement_revision_exhausted, .err = error.GenerationRetirementRevisionExhausted },
    .{ .status = .invalid_generation_retirement, .err = error.InvalidGenerationRetirement },
    .{ .status = .initial_child_publication_missing, .err = error.InitialChildPublicationMissing },
    .{ .status = .initial_child_not_published, .err = error.InitialChildNotPublished },
    .{ .status = .generation_retired, .err = error.GenerationRetired },
    .{ .status = .catalog_id_exhausted, .err = error.CatalogIdExhausted },
    .{ .status = .catalog_not_found, .err = error.CatalogNotFound },
    .{ .status = .catalog_projection_refresh_required, .err = error.CatalogProjectionRefreshRequired },
    .{ .status = .catalog_routing_snapshot_timeout, .err = error.CatalogRoutingSnapshotTimeout },
    .{ .status = .catalog_table_topology_required, .err = error.CatalogTableTopologyRequired },
    .{ .status = .create_table_request_too_large, .err = error.CreateTableRequestTooLarge },
    .{ .status = .database_not_empty, .err = error.DatabaseNotEmpty },
    .{ .status = .database_not_found, .err = error.DatabaseNotFound },
    .{ .status = .forbidden, .err = error.Forbidden },
    .{ .status = .invalid_catalog_mutation, .err = error.InvalidCatalogMutation },
    .{ .status = .invalid_catalog_name, .err = error.InvalidCatalogName },
    .{ .status = .invalid_catalog_record, .err = error.InvalidCatalogRecord },
    .{ .status = .invalid_catalog_route_fence, .err = error.InvalidCatalogRouteFence },
    .{ .status = .invalid_metadata_node_id, .err = error.InvalidNodeID },
    .{ .status = .invalid_store_reporter_fence, .err = error.InvalidStoreReporterFence },
    .{ .status = .invalid_tablespace_location, .err = error.InvalidTablespaceLocation },
    .{ .status = .invalid_tablespace_placement_policy, .err = error.InvalidTablespacePlacementPolicy },
    .{ .status = .metadata_incarnation_mismatch, .err = error.MetadataIncarnationMismatch },
    .{ .status = .metadata_incarnation_unavailable, .err = error.MetadataIncarnationUnavailable },
    .{ .status = .metadata_mutation_outcome_unknown, .err = error.MetadataMutationOutcomeUnknown },
    .{ .status = .metadata_replication_pending, .err = error.MetadataReplicationPending },
    .{ .status = .metadata_snapshot_head_mismatch, .err = error.MetadataSnapshotHeadMismatch },
    .{ .status = .namespace_not_empty, .err = error.NamespaceNotEmpty },
    .{ .status = .namespace_not_found, .err = error.NamespaceNotFound },
    .{ .status = .not_leader, .err = error.NotLeader },
    .{ .status = .protected_catalog_resource, .err = error.ProtectedCatalogResource },
    .{ .status = .resource_request_too_large, .err = error.ResourceRequestTooLarge },
    .{ .status = .store_report_base_mismatch, .err = error.StoreReportBaseMismatch },
    .{ .status = .table_already_exists, .err = error.TableAlreadyExists },
    .{ .status = .table_topology_protocol_upgrade_required, .err = error.TableTopologyProtocolUpgradeRequired },
    .{ .status = .schema_reader_upgrade_required, .err = error.SchemaReaderUpgradeRequired },
    .{ .status = .tablespace_in_use, .err = error.TablespaceInUse },
    .{ .status = .tablespace_not_found, .err = error.TablespaceNotFound },
    .{ .status = .ha_seed_snapshot_runtime_busy, .err = error.HASeedSnapshotRuntimeBusy },
    .{ .status = .ha_seed_capture_already_in_progress, .err = error.HASeedCaptureAlreadyInProgress },
    .{ .status = .relational_expression_overflow, .err = error.RelationalExpressionOverflow },
    .{ .status = .sql_feature_not_supported, .err = error.SqlFeatureNotSupported },
    .{ .status = .catalog_publication_proof_pending, .err = error.CatalogPublicationProofPending },
    .{ .status = .relational_expression_division_by_zero, .err = error.RelationalExpressionDivisionByZero },
    .{ .status = .relational_expression_budget_exceeded, .err = error.RelationalExpressionBudgetExceeded },
    .{ .status = .relational_index_key_too_large, .err = error.RelationalIndexKeyTooLarge },
    .{ .status = .invalid_relational_expression_input, .err = error.InvalidRelationalExpressionInput },
    .{ .status = .invalid_relational_row, .err = error.InvalidRelationalRow },
    .{ .status = .invalid_relational_generated_value, .err = error.InvalidRelationalGeneratedValue },
    .{ .status = .generated_column_rewrite_required, .err = error.GeneratedColumnRewriteRequired },
    .{ .status = .relational_index_not_ready, .err = error.RelationalIndexNotReady },
    .{ .status = .foreign_key_partial_support_index_required, .err = error.ForeignKeyPartialSupportIndexRequired },
    .{ .status = .foreign_key_partial_support_index_conflict, .err = error.ForeignKeyPartialSupportIndexConflict },
    .{ .status = .reserved_foreign_key_support_index, .err = error.ReservedForeignKeySupportIndex },
    .{ .status = .invalid_relational_index_bound, .err = error.InvalidRelationalIndexBound },
    .{ .status = .relational_index_column_not_found, .err = error.RelationalIndexColumnNotFound },
    .{ .status = .unsupported_relational_index_column, .err = error.UnsupportedRelationalIndexColumn },
    .{ .status = .relational_rows_output_budget_exceeded, .err = error.RelationalRowsOutputBudgetExceeded },
    .{ .status = .relational_row_result_too_large, .err = error.RelationalRowResultTooLarge },
    .{ .status = .relational_index_column_type_mismatch, .err = error.RelationalIndexColumnTypeMismatch },
    .{ .status = .relational_table_required, .err = error.RelationalTableRequired },
    .{ .status = .invalid_relational_index_forward_key, .err = error.InvalidRelationalIndexForwardKey },
    .{ .status = .metadata_ha_binding_busy, .err = error.MetadataHABindingBusy },
    .{ .status = .metadata_ha_outbox_pending, .err = error.MetadataHAOutboxPending },
    .{ .status = .metadata_ha_checkpoint_target_not_empty, .err = error.MetadataHACheckpointTargetNotEmpty },
    .{ .status = .invalid_metadata_ha_checkpoint, .err = error.InvalidMetadataHACheckpoint },
    .{ .status = .metadata_ha_migration_after_binding, .err = error.MetadataHAMigrationAfterBinding },
    .{ .status = .metadata_ha_incomplete_effect, .err = error.MetadataHAIncompleteEffect },
    .{ .status = .metadata_ha_source_changed, .err = error.MetadataHASourceChanged },
    .{ .status = .metadata_ha_sequence_gap, .err = error.MetadataHASequenceGap },
    .{ .status = .table_lifecycle_conflict, .err = error.TableLifecycleConflict },
    .{ .status = .invalid_metadata_ha_effect_chunk, .err = error.InvalidMetadataHAEffectChunk },
    .{ .status = .ha_sync_commit_would_block, .err = error.HASyncCommitWouldBlock },
    .{ .status = .ha_sync_commit_wait_missing_context, .err = error.HASyncCommitWaitMissingContext },
    .{ .status = .ha_sync_commit_wait_limit_exceeded, .err = error.HASyncCommitWaitLimitExceeded },
    .{ .status = .ha_sync_commit_wait_standby_not_in_policy, .err = error.HASyncCommitWaitStandbyNotInPolicy },
    .{ .status = .ha_fenced_primary, .err = error.HAFencedPrimary },
    .{ .status = .primary_fenced, .err = error.PrimaryFenced },
    .{ .status = .ha_promoted_standby_requires_primary_open, .err = error.HAPromotedStandbyRequiresPrimaryOpen },
    .{ .status = .ha_primary_not_configured, .err = error.HAPrimaryNotConfigured },
    .{ .status = .integrity_topology_cutover_required, .err = error.IntegrityTopologyCutoverRequired },
    .{ .status = .invalid_restore_terminal, .err = error.InvalidRestoreTerminal },
    .{ .status = .invalid_standalone_metadata_checkpoint, .err = error.InvalidStandaloneMetadataCheckpoint },
    .{ .status = .seed_below_ha_replay_floor, .err = error.SeedBelowHAReplayFloor },
    .{ .status = .seed_metadata_topology_mismatch, .err = error.SeedMetadataTopologyMismatch },
    .{ .status = .backup_seal_released, .err = error.BackupSealReleased },
    .{ .status = .integrity_address_mismatch, .err = error.IntegrityAddressMismatch },
    .{ .status = .integrity_handoff_collision, .err = error.IntegrityHandoffCollision },
    .{ .status = .integrity_handoff_destination_reset_required, .err = error.IntegrityHandoffDestinationResetRequired },
    .{ .status = .integrity_handoff_incomplete, .err = error.IntegrityHandoffIncomplete },
    .{ .status = .integrity_handoff_missing, .err = error.IntegrityHandoffMissing },
    .{ .status = .integrity_handoff_sequence_changed, .err = error.IntegrityHandoffSequenceChanged },
    .{ .status = .missing_integrity_binding, .err = error.MissingIntegrityBinding },
    .{ .status = .missing_integrity_catalog, .err = error.MissingIntegrityCatalog },
    .{ .status = .integrity_catalog_too_large, .err = error.IntegrityCatalogTooLarge },
    .{ .status = .integrity_handoff_too_large, .err = error.IntegrityHandoffTooLarge },
    .{ .status = .invalid_integrity_address, .err = error.InvalidIntegrityAddress },
    .{ .status = .invalid_integrity_budget, .err = error.InvalidIntegrityBudget },
    .{ .status = .invalid_integrity_catalog, .err = error.InvalidIntegrityCatalog },
    .{ .status = .invalid_integrity_definition, .err = error.InvalidIntegrityDefinition },
    .{ .status = .invalid_integrity_record, .err = error.InvalidIntegrityRecord },
    .{ .status = .coordinated_constraints_require_table_identity, .err = error.CoordinatedConstraintsRequireTableIdentity },
    .{ .status = .integrity_retirement_backlog_full, .err = error.IntegrityRetirementBacklogFull },
    .{ .status = .restore_projection_catch_up_pending, .err = error.RestoreProjectionCatchUpPending },
    .{ .status = .integrity_checksum_mismatch, .err = error.IntegrityChecksumMismatch },
    .{ .status = .integrity_missing_companion, .err = error.IntegrityMissingCompanion },
    .{ .status = .backup_integrity_failure, .err = error.BackupIntegrityFailure },
    .{ .status = .coordinated_constraint_portable_backup_unsupported, .err = error.CoordinatedConstraintPortableBackupUnsupported },
    .{ .status = .coordinated_constraint_restore_required, .err = error.CoordinatedConstraintRestoreRequired },
    .{ .status = .coordinated_constraint_topology_unsupported, .err = error.CoordinatedConstraintTopologyUnsupported },
    .{ .status = .integrity_generation_exhausted, .err = error.IntegrityGenerationExhausted },
    .{ .status = .backup_cohort_already_committed, .err = error.BackupCohortAlreadyCommitted },
    .{ .status = .backup_cohort_cancelled, .err = error.BackupCohortCancelled },
    .{ .status = .backup_cohort_changed, .err = error.BackupCohortChanged },
    .{ .status = .backup_cohort_fence_lost, .err = error.BackupCohortFenceLost },
    .{ .status = .backup_seal_mismatch, .err = error.BackupSealMismatch },
    .{ .status = .backup_seal_source_changed, .err = error.BackupSealSourceChanged },
    .{ .status = .restore_staging_canceled, .err = error.RestoreStagingCanceled },
    .{ .status = .restore_staging_progress_changed, .err = error.RestoreStagingProgressChanged },
    .{ .status = .restore_staging_scope_changed, .err = error.RestoreStagingScopeChanged },
    .{ .status = .integrity_topology_changed, .err = error.IntegrityTopologyChanged },
    .{ .status = .integrity_topology_completed, .err = error.IntegrityTopologyCompleted },
    .{ .status = .integrity_topology_fence_missing, .err = error.IntegrityTopologyFenceMissing },
    .{ .status = .integrity_catalog_changed, .err = error.IntegrityCatalogChanged },
    .{ .status = .integrity_catalog_incarnation_mismatch, .err = error.IntegrityCatalogIncarnationMismatch },
    .{ .status = .constraint_activation_changed, .err = error.ConstraintActivationChanged },
    .{ .status = .constraint_activation_owner_changed, .err = error.ConstraintActivationOwnerChanged },
    .{ .status = .constraint_retirement_changed, .err = error.ConstraintRetirementChanged },
    .{ .status = .foreign_key_parent_missing, .err = error.ForeignKeyParentMissing },
    .{ .status = .foreign_key_referenced, .err = error.ForeignKeyReferenced },
    .{ .status = .unique_constraint_violation, .err = error.UniqueConstraintViolation },
    .{ .status = .prepared_generation_changed, .err = error.PreparedGenerationChanged },
    .{ .status = .prepared_read_set_changed, .err = error.PreparedReadSetChanged },
    .{ .status = .foreign_key_action_mismatch, .err = error.ForeignKeyActionMismatch },
    .{ .status = .foreign_key_action_not_validated, .err = error.ForeignKeyActionNotValidated },
    .{ .status = .constraint_activation_failed, .err = error.ConstraintActivationFailed },
    .{ .status = .foreign_key_action_failed, .err = error.ForeignKeyActionFailed },
    .{ .status = .restore_staging_target_not_empty, .err = error.RestoreStagingTargetNotEmpty },
    .{ .status = .backup_pin_source_unavailable, .err = error.BackupPinSourceUnavailable },
    .{ .status = .restore_source_durability_uncertain, .err = error.RestoreSourceDurabilityUncertain },
    .{ .status = .restore_staging_in_progress, .err = error.RestoreStagingInProgress },
    .{ .status = .restore_validation_pending, .err = error.RestoreValidationPending },
    .{ .status = .integrity_topology_busy, .err = error.IntegrityTopologyBusy },
    .{ .status = .transaction_topology_busy, .err = error.TransactionTopologyBusy },
    .{ .status = .relational_topology_protocol_upgrade_required, .err = error.RelationalTopologyProtocolUpgradeRequired },
    .{ .status = .integrity_catalog_unavailable, .err = error.IntegrityCatalogUnavailable },
    .{ .status = .constraint_retirement_in_progress, .err = error.ConstraintRetirementInProgress },
    .{ .status = .constraint_activation_in_progress, .err = error.ConstraintActivationInProgress },
    .{ .status = .foreign_key_action_in_progress, .err = error.ForeignKeyActionInProgress },
    .{ .status = .coordinated_ttl_backpressure, .err = error.CoordinatedTtlBackpressure },
    .{ .status = .metadata_capability_unavailable, .err = error.MetadataCapabilityUnavailable },
    .{ .status = .backup_cohort_too_large, .err = error.BackupCohortTooLarge },
    .{ .status = .incomplete_backup_cohort, .err = error.IncompleteBackupCohort },
    .{ .status = .invalid_backup_cohort, .err = error.InvalidBackupCohort },
    .{ .status = .backup_seal_inventory_too_large, .err = error.BackupSealInventoryTooLarge },
    .{ .status = .invalid_backup_seal, .err = error.InvalidBackupSeal },
    .{ .status = .restore_dependency_missing, .err = error.RestoreDependencyMissing },
    .{ .status = .restore_source_proof_missing, .err = error.RestoreSourceProofMissing },
    .{ .status = .invalid_restore_source_checkpoint, .err = error.InvalidRestoreSourceCheckpoint },
    .{ .status = .invalid_restore_staging, .err = error.InvalidRestoreStaging },
    .{ .status = .invalid_restore_staging_command, .err = error.InvalidRestoreStagingCommand },
    .{ .status = .invalid_restore_staging_record, .err = error.InvalidRestoreStagingRecord },
    .{ .status = .invalid_integrity_topology_fence, .err = error.InvalidIntegrityTopologyFence },
    .{ .status = .invalid_metadata_ha_effect, .err = error.InvalidMetadataHAEffect },
    .{ .status = .invalid_metadata_ha_chunk, .err = error.InvalidMetadataHAChunk },
    .{ .status = .metadata_ha_checkpoint_too_large, .err = error.MetadataHACheckpointTooLarge },
    .{ .status = .metadata_ha_effect_too_large, .err = error.MetadataHAEffectTooLarge },
    .{ .status = .invalid_constraint_activation_command, .err = error.InvalidConstraintActivationCommand },
    .{ .status = .invalid_constraint_retirement_command, .err = error.InvalidConstraintRetirementCommand },
    .{ .status = .key_out_of_range, .err = error.KeyOutOfRange },
    .{ .status = .invalid_integrity_command, .err = error.InvalidIntegrityCommand },
    .{ .status = .invalid_integrity_operation, .err = error.InvalidIntegrityOperation },
    .{ .status = .invalid_integrity_continuation, .err = error.InvalidIntegrityContinuation },
    .{ .status = .integrity_claim_guard_required, .err = error.IntegrityClaimGuardRequired },
    .{ .status = .integrity_action_job_required, .err = error.IntegrityActionJobRequired },
    .{ .status = .invalid_relational_rows_request, .err = error.InvalidRelationalRowsRequest },
    .{ .status = .constraint_retirement_required, .err = error.ConstraintRetirementRequired },
    .{ .status = .invalid_integrity_key, .err = error.InvalidIntegrityKey },
    .{ .status = .integrity_record_too_large, .err = error.IntegrityRecordTooLarge },
    .{ .status = .invalid_range, .err = error.InvalidRange },
    .{ .status = .backup_seal_backend_unsupported, .err = error.BackupSealBackendUnsupported },
    .{ .status = .backup_seal_wal_budget_exceeded, .err = error.BackupSealWalBudgetExceeded },
    .{ .status = .relational_topology_migration_unsupported, .err = error.RelationalTopologyMigrationUnsupported },
    .{ .status = .foreign_key_coordination_required, .err = error.ForeignKeyCoordinationRequired },
    .{ .status = .constraint_not_found, .err = error.ConstraintNotFound },
    .{ .status = .integrity_topology_epoch_exhausted, .err = error.IntegrityTopologyEpochExhausted },
    .{ .status = .invalid_abi, .err = error.InvalidAbiVersion },
    .{ .status = .invalid_argument, .err = error.InvalidArgument },
    .{ .status = .invalid_arguments, .err = error.InvalidArguments },
    .{ .status = .not_found, .err = error.NotFound },
    .{ .status = .file_not_found, .err = error.FileNotFound },
    .{ .status = .busy, .err = error.StorageBusy },
    .{ .status = .invalid_manifest, .err = error.InvalidManifest },
    .{ .status = .lite_retirement_backlog_exceeded, .err = error.LiteRetirementBacklogExceeded },
    .{ .status = .missing_timeline_baseline, .err = error.MissingTimelineBaseline },
    .{ .status = .incompatible_timeline, .err = error.IncompatibleTimeline },
    .{ .status = .invalid_timeline_owner, .err = error.InvalidTimelineOwner },
    .{ .status = .invalid_timeline_position, .err = error.InvalidTimelinePosition },
    .{ .status = .invalid_doc_identity, .err = error.InvalidDocIdentity },
    .{ .status = .invalid_doc_identity_namespace, .err = error.InvalidDocIdentityNamespace },
    .{ .status = .invalid_visibility_chunk, .err = error.InvalidVisibilityChunk },
    .{ .status = .invalid_visibility_deleted_chunk, .err = error.InvalidVisibilityDeletedChunk },
    .{ .status = .invalid_visibility_manifest, .err = error.InvalidVisibilityManifest },
    .{ .status = .corrupt_replay_metadata, .err = error.CorruptReplayMetadata },
    .{ .status = .invalid_timeline_record, .err = error.InvalidTimelineRecord },
    .{ .status = .invalid_timeline_baseline, .err = error.InvalidTimelineBaseline },
    .{ .status = .capacity_unavailable, .err = error.CapacityUnavailable },
    .{ .status = .timeline_version_conflict, .err = error.TimelineVersionConflict },
    .{ .status = .timeline_topology_busy, .err = error.TimelineTopologyBusy },
    .{ .status = .timeline_unique_constraint_violation, .err = error.TimelineUniqueConstraintViolation },
    .{ .status = .timeline_artifact_epoch_changed, .err = error.TimelineArtifactEpochChanged },
    .{ .status = .timeline_artifact_scope_changed, .err = error.TimelineArtifactScopeChanged },
    .{ .status = .timeline_artifact_invalid_command, .err = error.TimelineArtifactInvalidCommand },
    .{ .status = .timeline_dag_cycle, .err = error.TimelineDagCycle },
    .{ .status = .timeline_dag_capacity, .err = error.TimelineDagCapacity },
    .{ .status = .timeline_dag_not_ready, .err = error.TimelineDagNotReady },
    .{ .status = .timeline_dag_owner_changed, .err = error.TimelineDagOwnerChanged },
    .{ .status = .timeline_dag_revision_changed, .err = error.TimelineDagRevisionChanged },
    .{ .status = .timeline_dag_busy, .err = error.TimelineDagBusy },
    .{ .status = .timeline_dag_attempt_conflict, .err = error.TimelineDagAttemptConflict },
    .{ .status = .timeline_dag_invalid_mutation, .err = error.TimelineDagInvalidMutation },
    .{ .status = .timeline_row_policy_denied, .err = error.TimelineRowPolicyDenied },
    .{ .status = .timeline_row_policy_authentication_required, .err = error.TimelineRowPolicyAuthenticationRequired },
    .{ .status = .timeline_row_policy_catalog_changed, .err = error.TimelineRowPolicyCatalogChanged },
    .{ .status = .timeline_row_policy_forbidden, .err = error.TimelineRowPolicyForbidden },
    .{ .status = .timeline_row_policy_mutation_unsupported, .err = error.TimelineRowPolicyMutationUnsupported },
    .{ .status = .timeline_row_policy_unsupported, .err = error.TimelineRowPolicyUnsupported },
    .{ .status = .file_busy, .err = error.FileBusy },
    .{ .status = .version_conflict, .err = error.VersionConflict },
    .{ .status = .intent_conflict, .err = error.IntentConflict },
    .{ .status = .decision_conflict, .err = error.DecisionConflict },
    .{ .status = .transaction_not_found, .err = error.TxnNotFound },
    .{ .status = .read_only, .err = error.ReadOnly },
    .{ .status = .ha_read_only_standby, .err = error.HAReadOnlyStandby },
    .{ .status = .out_of_memory, .err = error.OutOfMemory },
    .{ .status = .corrupted, .err = error.Corrupted },
    .{ .status = .identity_namespace_mismatch, .err = error.DocIdentityNamespaceMismatch },
    .{ .status = .invalid_query, .err = error.InvalidQueryRequest },
    .{ .status = .unsupported_query, .err = error.UnsupportedQueryRequest },
    .{ .status = .unsupported_exact_sort, .err = error.UnsupportedExactSort },
    .{ .status = .unsupported_hierarchy_grouping, .err = error.UnsupportedHierarchyGrouping },
    .{ .status = .semantic_index_required, .err = error.SemanticIndexRequired },
    .{ .status = .ambiguous_semantic_index, .err = error.AmbiguousSemanticIndex },
    .{ .status = .ambiguous_text_index, .err = error.AmbiguousTextIndex },
    .{ .status = .index_not_found, .err = error.IndexNotFound },
    .{ .status = .index_rebuilding, .err = error.IndexRebuilding },
    .{ .status = .incomplete_published_snapshot, .err = error.IncompletePublishedSnapshot },
    .{ .status = .distributed_query_unavailable, .err = error.DistributedQueryUnavailable },
    .{ .status = .invalid_generated_tool_arguments, .err = error.InvalidGeneratedToolArguments },
    .{ .status = .storage_read_temporarily_unavailable, .err = error.StorageReadTemporarilyUnavailable },
    .{ .status = .identity_read_generation_changed, .err = error.IdentityReadGenerationChanged },
    .{ .status = .timeout, .err = error.Timeout },
    .{ .status = .read_index_timeout, .err = error.ReadIndexTimeout },
    .{ .status = .table_visibility_timeout, .err = error.TableVisibilityTimeout },
    .{ .status = .cancelled, .err = error.Cancelled },
    .{ .status = .canceled, .err = error.Canceled },
    .{ .status = .snapshot_build_cancelled, .err = error.SnapshotBuildCancelled },
    .{ .status = .restore_identity_mismatch, .err = error.RestoreIdentityMismatch },
    .{ .status = .invalid_backup, .err = error.InvalidBackupRequest },
    .{ .status = .backup_integrity_missing, .err = error.BackupIntegrityMissing },
    .{ .status = .backup_artifact_missing, .err = error.BackupArtifactMissing },
    .{ .status = .backup_artifact_format_mismatch, .err = error.BackupArtifactFormatMismatch },
    .{ .status = .backup_artifact_integrity_mismatch, .err = error.BackupArtifactIntegrityMismatch },
    .{ .status = .invalid_backup_artifact_path, .err = error.InvalidBackupArtifactPath },
    .{ .status = .backup_artifact_too_large, .err = error.BackupArtifactTooLarge },
    .{ .status = .unsupported_backup_artifact, .err = error.UnsupportedBackupArtifact },
    .{ .status = .unsupported_backup_migration, .err = error.UnsupportedBackupMigrationState },
    .{ .status = .restore_identity_namespace_mismatch, .err = error.IdentityNamespaceMismatch },
    .{ .status = .invalid_aggregation, .err = error.InvalidAggregation },
    .{ .status = .unsupported_aggregation, .err = error.UnsupportedAggregation },
    .{ .status = .query_candidate_budget_exceeded, .err = error.QueryCandidateBudgetExceeded },
    .{ .status = .value_verification_requires_scan, .err = error.ValueSearchRequiresScan },
    .{ .status = .value_verification_limit_exceeded, .err = error.ValueSearchLimitExceeded },
    .{ .status = .decision_limit_exceeded, .err = error.DecisionLimitExceeded },
    .{ .status = .invalid_index_config, .err = error.InvalidIndexConfig },
    .{ .status = .algebraic_planner_scan_too_large, .err = error.AlgebraicPlannerScanTooLarge },
    .{ .status = .algebraic_result_bucket_limit, .err = error.AlgebraicResultBucketLimit },
    .{ .status = .invalid_algebraic_tensor_expr, .err = error.InvalidAlgebraicTensorExpr },
    .{ .status = .invalid_algebraic_tensor_row, .err = error.InvalidAlgebraicTensorRow },
    .{ .status = .lsm_root_writer_already_open, .err = error.LsmRootWriterAlreadyOpen },
    .{ .status = .generation_transition_active, .err = error.GenerationTransitionActive },
    .{ .status = .would_block, .err = error.WouldBlock },
    .{ .status = .path_already_exists, .err = error.PathAlreadyExists },
    .{ .status = .snapshot_too_large, .err = error.SnapshotTooLarge },
    .{ .status = .truncated_native_header, .err = error.TruncatedNativeHeader },
    .{ .status = .unsupported_native_format_version, .err = error.UnsupportedNativeFormatVersion },
    .{ .status = .missing_participant_resolver, .err = error.MissingParticipantResolver },
    .{ .status = .missing_replicated_recovery_hooks, .err = error.MissingReplicatedRecoveryHooks },
    .{ .status = .storage_kernel_callback_failed, .err = error.StorageKernelCallbackFailed },
    .{ .status = .storage_kernel_recovery_callback_failed, .err = error.StorageKernelRecoveryCallbackFailed },
    .{ .status = .resource_budget_exceeded, .err = error.ResourceBudgetExceeded },
    .{ .status = .table_not_found, .err = error.TableNotFound },
    .{ .status = .conflicting_enrichment_config, .err = error.ConflictingEnrichmentConfig },
    .{ .status = .invalid_table_index_metadata, .err = error.InvalidTableIndexMetadata },
    .{ .status = .invalid_table_schema, .err = error.InvalidTableSchema },
    .{ .status = .invalid_create_table_request, .err = error.InvalidCreateTableRequest },
    .{ .status = .unsupported_create_table_request, .err = error.UnsupportedCreateTableRequest },
    .{ .status = .storage_kernel_owner_unavailable, .err = error.StorageKernelOwnerUnavailable },
    .{ .status = .invalid_batch_request, .err = error.InvalidBatchRequest },
    .{ .status = .unsupported_batch_request_encoding, .err = error.UnsupportedBatchRequestEncoding },
    .{ .status = .unsupported_transform_operation, .err = error.UnsupportedTransformOperation },
    .{ .status = .value_too_long, .err = error.ValueTooLong },
    .{ .status = .invalid_filter_query_request, .err = error.InvalidFilterQueryRequest },
    .{ .status = .invalid_exclusion_query_request, .err = error.InvalidExclusionQueryRequest },
    .{ .status = .unsupported_filter_query_request, .err = error.UnsupportedFilterQueryRequest },
    .{ .status = .unsupported_exclusion_query_request, .err = error.UnsupportedExclusionQueryRequest },
    .{ .status = .invalid_native_snapshot_path, .err = error.InvalidNativeSnapshotPath },
    .{ .status = .invalid_native_magic, .err = error.InvalidNativeMagic },
    .{ .status = .invalid_native_header_size, .err = error.InvalidNativeHeaderSize },
    .{ .status = .native_header_checksum_mismatch, .err = error.NativeHeaderChecksumMismatch },
    .{ .status = .invalid_native_page_size, .err = error.InvalidNativePageSize },
    .{ .status = .invalid_native_checkpoint, .err = error.InvalidNativeCheckpoint },
    .{ .status = .truncated_native_file, .err = error.TruncatedNativeFile },
    .{ .status = .end_of_stream, .err = error.EndOfStream },
    .{ .status = .truncated, .err = error.Truncated },
    .{ .status = .invalid_magic, .err = error.InvalidMagic },
    .{ .status = .header_crc_mismatch, .err = error.HeaderCrcMismatch },
    .{ .status = .unsupported_version, .err = error.UnsupportedVersion },
    .{ .status = .block_crc_mismatch, .err = error.BlockCrcMismatch },
    .{ .status = .writer_locked, .err = error.WriterLocked },
    .{ .status = .corrupt_wal, .err = error.CorruptWal },
    .{ .status = .unsupported_kernel_wal_options, .err = error.UnsupportedKernelWalOptions },
    .{ .status = .wal_lsn_mismatch, .err = error.WalLsnMismatch },
    .{ .status = .read_only_transaction, .err = error.ReadOnlyTransaction },
    .{ .status = .arithmetic_overflow, .err = error.Overflow },
    .{ .status = .access_denied, .err = error.AccessDenied },
    .{ .status = .disk_quota, .err = error.DiskQuota },
    .{ .status = .file_too_big, .err = error.FileTooBig },
    .{ .status = .input_output, .err = error.InputOutput },
    .{ .status = .is_dir, .err = error.IsDir },
    .{ .status = .link_quota_exceeded, .err = error.LinkQuotaExceeded },
    .{ .status = .name_too_long, .err = error.NameTooLong },
    .{ .status = .no_device, .err = error.NoDevice },
    .{ .status = .not_dir, .err = error.NotDir },
    .{ .status = .read_only_file_system, .err = error.ReadOnlyFileSystem },
    .{ .status = .sym_link_loop, .err = error.SymLinkLoop },
    .{ .status = .system_resources, .err = error.SystemResources },
    .{ .status = .write_zero, .err = error.WriteZero },
    .{ .status = .broken_pipe, .err = error.BrokenPipe },
    .{ .status = .storage_closed, .err = error.StorageClosed },
    .{ .status = .backend_closing, .err = error.BackendClosing },
    .{ .status = .wal_record_too_large, .err = error.WalRecordTooLarge },
    .{ .status = .wal_retention_limit_exceeded, .err = error.WalRetentionLimitExceeded },
    .{ .status = .write_pressure_exceeded, .err = error.WritePressureExceeded },
    .{ .status = .corrupt_lsm_wal, .err = error.CorruptLsmWal },
    .{ .status = .corrupt_lsm_wal_index, .err = error.CorruptLsmWalIndex },
    .{ .status = .truncated_lsm_wal_sparse_hole, .err = error.TruncatedLsmWalSparseHole },
    .{ .status = .truncated_lsm_wal_tail_junk, .err = error.TruncatedLsmWalTailJunk },
    .{ .status = .unsupported_lsm_wal_header, .err = error.UnsupportedLsmWalHeader },
    .{ .status = .unsupported_lsm_wal_version, .err = error.UnsupportedLsmWalVersion },
    .{ .status = .durable_atomic_rename_unsupported, .err = error.DurableAtomicRenameUnsupported },
    .{ .status = .durable_atomic_write_unsupported, .err = error.DurableAtomicWriteUnsupported },
    .{ .status = .durable_directory_sync_unsupported, .err = error.DurableDirectorySyncUnsupported },
    .{ .status = .durable_file_sync_unsupported, .err = error.DurableFileSyncUnsupported },
    .{ .status = .unsupported_platform, .err = error.UnsupportedPlatform },
    .{ .status = .unsupported_evented_io_runtime, .err = error.UnsupportedEventedIoRuntime },
    .{ .status = .dense_repair_backpressure, .err = error.DenseRepairBackpressure },
    .{ .status = .invalid_document_extraction_config, .err = error.InvalidDocumentExtractionConfig },
    .{ .status = .bad_unit_input, .err = error.BadUnitInput },
    .{ .status = .document_extraction_chunk_range_missing, .err = error.DocumentExtractionChunkRangeMissing },
    .{ .status = .document_extraction_working_set_too_large, .err = error.DocumentExtractionWorkingSetTooLarge },
    .{ .status = .document_artifact_publication_failed, .err = error.DocumentArtifactPublicationFailed },
    .{ .status = .invalid_document_extraction_manifest, .err = error.InvalidDocumentExtractionManifest },
    .{ .status = .invalid_document_extraction_state, .err = error.InvalidDocumentExtractionState },
    .{ .status = .invalid_graph_asset_state, .err = error.InvalidGraphAssetState },
    .{ .status = .missing_docx_document_xml, .err = error.MissingDocxDocumentXml },
    .{ .status = .pdf_extraction_unavailable, .err = error.PdfExtractionUnavailable },
    .{ .status = .unsupported_compression_method, .err = error.UnsupportedCompressionMethod },
    .{ .status = .zip64_unsupported, .err = error.Zip64Unsupported },
    .{ .status = .zip_bad_cd_offset, .err = error.ZipBadCdOffset },
    .{ .status = .zip_bad_file_offset, .err = error.ZipBadFileOffset },
    .{ .status = .zip_cd_size_mismatch, .err = error.ZipCdSizeMismatch },
    .{ .status = .zip_decompress_size_mismatch, .err = error.ZipDecompressSizeMismatch },
    .{ .status = .zip_encryption_unsupported, .err = error.ZipEncryptionUnsupported },
    .{ .status = .zip_no_end_record, .err = error.ZipNoEndRecord },
    .{ .status = .zip_truncated, .err = error.ZipTruncated },
    .{ .status = .invalid_boundary_failure_identity, .err = error.InvalidBoundaryFailureIdentity },
    .{ .status = .invalid_boundary_query_response, .err = error.InvalidBoundaryQueryResponse },
    .{ .status = .invalid_config, .err = error.InvalidConfig },
    .{ .status = .invalid_inference_model_cache_config, .err = error.InvalidInferenceModelCacheConfig },
    .{ .status = .resource_limit_exceeded, .err = error.ResourceLimitExceeded },
    .{ .status = .resource_temporarily_unavailable, .err = error.ResourceTemporarilyUnavailable },
    .{ .status = .unsupported_generator_provider, .err = error.UnsupportedGeneratorProvider },
    .{ .status = .unsupported_embedding_provider, .err = error.UnsupportedEmbeddingProvider },
    .{ .status = .model_not_found, .err = error.ModelNotFound },
    .{ .status = .model_not_specified, .err = error.ModelNotSpecified },
    .{ .status = .model_artifacts_changing, .err = error.ModelArtifactsChanging },
    .{ .status = .invalid_generation_request, .err = error.InvalidGenerationRequest },
    .{ .status = .unsupported_reader_provider, .err = error.UnsupportedReaderProvider },
    .{ .status = .unsupported_transcriber_provider, .err = error.UnsupportedTranscriberProvider },
    .{ .status = .read_batch_too_large, .err = error.ReadBatchTooLarge },
    .{ .status = .invalid_read_result_count, .err = error.InvalidReadResultCount },
    .{ .status = .unsupported_audio_input, .err = error.UnsupportedAudioInput },
    .{ .status = .invalid_whisper_decoder_config, .err = error.InvalidWhisperDecoderConfig },
    .{ .status = .invalid_extraction_config, .err = error.InvalidExtractionConfig },
    .{ .status = .invalid_extraction_response, .err = error.InvalidExtractionResponse },
    .{ .status = .active_node_finalize_rejected, .err = error.ActiveNodeFinalizeRejected },
    .{ .status = .applied_snapshot_index_mismatch, .err = error.AppliedSnapshotIndexMismatch },
    .{ .status = .invalid_committed_entries_encoding, .err = error.InvalidCommittedEntriesEncoding },
    .{ .status = .invalid_metadata_apply_batch, .err = error.InvalidMetadataApplyBatch },
    .{ .status = .invalid_metadata_incarnation, .err = error.InvalidMetadataIncarnation },
    .{ .status = .invalid_metadata_record, .err = error.InvalidMetadataRecord },
    .{ .status = .invalid_metadata_snapshot, .err = error.InvalidMetadataSnapshot },
    .{ .status = .invalid_metadata_transition_encoding, .err = error.InvalidMetadataTransitionEncoding },
    .{ .status = .invalid_replication_cutover_intent, .err = error.InvalidReplicationCutoverIntent },
    .{ .status = .invalid_restore_intent_identity, .err = error.InvalidRestoreIntentIdentity },
    .{ .status = .invalid_restore_job_record, .err = error.InvalidRestoreJobRecord },
    .{ .status = .invalid_restore_progress_record, .err = error.InvalidRestoreProgressRecord },
    .{ .status = .invalid_split_admission, .err = error.InvalidSplitAdmission },
    .{ .status = .invalid_table_definition_replacement, .err = error.InvalidTableDefinitionReplacement },
    .{ .status = .invalid_table_id, .err = error.InvalidTableId },
    .{ .status = .invalid_table_transition_fence, .err = error.InvalidTableTransitionFence },
    .{ .status = .metadata_snapshot_too_large, .err = error.MetadataSnapshotTooLarge },
    .{ .status = .missing_metadata_batch, .err = error.MissingMetadataBatch },
    .{ .status = .missing_metadata_snapshot_source, .err = error.MissingMetadataSnapshotSource },
    .{ .status = .no_space_left, .err = error.NoSpaceLeft },
    .{ .status = .reserved_group_id, .err = error.ReservedGroupId },
    .{ .status = .table_transition_count_exhausted, .err = error.TableTransitionCountExhausted },
    .{ .status = .table_transition_generation_exhausted, .err = error.TableTransitionGenerationExhausted },
    .{ .status = .unexpected_metadata_snapshot_artifact, .err = error.UnexpectedMetadataSnapshotArtifact },
    .{ .status = .activation_binding_mismatch, .err = error.ActivationBindingMismatch },
    .{ .status = .activation_binding_missing, .err = error.ActivationBindingMissing },
    .{ .status = .activation_receipt_mismatch, .err = error.ActivationReceiptMismatch },
    .{ .status = .active_generation_conflict, .err = error.ActiveGenerationConflict },
    .{ .status = .active_receipt_missing, .err = error.ActiveReceiptMissing },
    .{ .status = .artifact_binding_required, .err = error.ArtifactBindingRequired },
    .{ .status = .auth_seed_artifact_mismatch, .err = error.AuthSeedArtifactMismatch },
    .{ .status = .auth_seed_generation_mismatch, .err = error.AuthSeedGenerationMismatch },
    .{ .status = .auth_seed_topology_mismatch, .err = error.AuthSeedTopologyMismatch },
    .{ .status = .capture_receipt_authority_missing, .err = error.CaptureReceiptAuthorityMissing },
    .{ .status = .extension_seed_artifact_mismatch, .err = error.ExtensionSeedArtifactMismatch },
    .{ .status = .extension_seed_catalog_mismatch, .err = error.ExtensionSeedCatalogMismatch },
    .{ .status = .invalid_activation_path, .err = error.InvalidActivationPath },
    .{ .status = .invalid_activation_pod_uid, .err = error.InvalidActivationPodUID },
    .{ .status = .invalid_activation_target, .err = error.InvalidActivationTarget },
    .{ .status = .invalid_active_receipt, .err = error.InvalidActiveReceipt },
    .{ .status = .invalid_artifact_receipt, .err = error.InvalidArtifactReceipt },
    .{ .status = .invalid_auth_seed_artifact, .err = error.InvalidAuthSeedArtifact },
    .{ .status = .invalid_capture_receipt_digest, .err = error.InvalidCaptureReceiptDigest },
    .{ .status = .invalid_extension_seed_artifact, .err = error.InvalidExtensionSeedArtifact },
    .{ .status = .invalid_extension_seed_catalog, .err = error.InvalidExtensionSeedCatalog },
    .{ .status = .invalid_materialization_target, .err = error.InvalidMaterializationTarget },
    .{ .status = .invalid_materialize_request, .err = error.InvalidMaterializeRequest },
    .{ .status = .invalid_materialized_path, .err = error.InvalidMaterializedPath },
    .{ .status = .invalid_materialized_receipt, .err = error.InvalidMaterializedReceipt },
    .{ .status = .invalid_node_id, .err = error.InvalidNodeId },
    .{ .status = .invalid_portable_auth_seed, .err = error.InvalidPortableAuthSeed },
    .{ .status = .invalid_seed_activation_checkpoint, .err = error.InvalidSeedActivationCheckpoint },
    .{ .status = .invalid_seed_activation_checkpoint_path, .err = error.InvalidSeedActivationCheckpointPath },
    .{ .status = .invalid_seed_generation, .err = error.InvalidSeedGeneration },
    .{ .status = .invalid_seed_topology, .err = error.InvalidSeedTopology },
    .{ .status = .invalid_slot_name, .err = error.InvalidSlotName },
    .{ .status = .invalid_staging_root, .err = error.InvalidStagingRoot },
    .{ .status = .invalid_target_pvc_name, .err = error.InvalidTargetPVCName },
    .{ .status = .invalid_target_pvc_uid, .err = error.InvalidTargetPVCUID },
    .{ .status = .invalid_topology_generation, .err = error.InvalidTopologyGeneration },
    .{ .status = .invalid_topology_id, .err = error.InvalidTopologyId },
    .{ .status = .live_auth_store_missing, .err = error.LiveAuthStoreMissing },
    .{ .status = .live_db_publication_conflict, .err = error.LiveDBPublicationConflict },
    .{ .status = .live_generation_conflict, .err = error.LiveGenerationConflict },
    .{ .status = .live_installing_root_exists, .err = error.LiveInstallingRootExists },
    .{ .status = .live_replica_catalog_mismatch, .err = error.LiveReplicaCatalogMismatch },
    .{ .status = .manifest_digest_mismatch, .err = error.ManifestDigestMismatch },
    .{ .status = .materialization_requires_binding, .err = error.MaterializationRequiresBinding },
    .{ .status = .materialization_target_missing, .err = error.MaterializationTargetMissing },
    .{ .status = .materialized_aggregate_mismatch, .err = error.MaterializedAggregateMismatch },
    .{ .status = .materialized_file_mismatch, .err = error.MaterializedFileMismatch },
    .{ .status = .materialized_receipt_digest_mismatch, .err = error.MaterializedReceiptDigestMismatch },
    .{ .status = .materialized_seed_file_too_large, .err = error.MaterializedSeedFileTooLarge },
    .{ .status = .materialized_seed_too_large, .err = error.MaterializedSeedTooLarge },
    .{ .status = .materialized_seed_too_many_files, .err = error.MaterializedSeedTooManyFiles },
    .{ .status = .materialized_topology_mismatch, .err = error.MaterializedTopologyMismatch },
    .{ .status = .non_canonical_portable_auth_seed, .err = error.NonCanonicalPortableAuthSeed },
    .{ .status = .non_canonical_seed_topology, .err = error.NonCanonicalSeedTopology },
    .{ .status = .overlapping_activation_paths, .err = error.OverlappingActivationPaths },
    .{ .status = .seed_activation_checkpoint_mismatch, .err = error.SeedActivationCheckpointMismatch },
    .{ .status = .seed_activation_checkpoint_missing, .err = error.SeedActivationCheckpointMissing },
    .{ .status = .seed_generation_conflict, .err = error.SeedGenerationConflict },
    .{ .status = .seed_logical_digest_mismatch, .err = error.SeedLogicalDigestMismatch },
    .{ .status = .seed_range_table_missing, .err = error.SeedRangeTableMissing },
    .{ .status = .seed_receipt_digest_mismatch, .err = error.SeedReceiptDigestMismatch },
    .{ .status = .seed_replica_identity_mismatch, .err = error.SeedReplicaIdentityMismatch },
    .{ .status = .seed_replica_policy_mismatch, .err = error.SeedReplicaPolicyMismatch },
    .{ .status = .seed_replica_range_missing, .err = error.SeedReplicaRangeMissing },
    .{ .status = .seed_replica_table_missing, .err = error.SeedReplicaTableMissing },
    .{ .status = .seed_target_generation_conflict, .err = error.SeedTargetGenerationConflict },
    .{ .status = .unexpected_activation_binding, .err = error.UnexpectedActivationBinding },
    .{ .status = .unexpected_capture_receipt_authority, .err = error.UnexpectedCaptureReceiptAuthority },
    .{ .status = .unsafe_activation_target, .err = error.UnsafeActivationTarget },
    .{ .status = .unsafe_materialized_seed_entry, .err = error.UnsafeMaterializedSeedEntry },
    .{ .status = .unsupported_activation_version, .err = error.UnsupportedActivationVersion },
    .{ .status = .wrong_capture_receipt_digest, .err = error.WrongCaptureReceiptDigest },
    .{ .status = .wrong_cluster, .err = error.WrongCluster },
    .{ .status = .artifact_aggregate_digest_mismatch, .err = error.ArtifactAggregateDigestMismatch },
    .{ .status = .artifact_binding_missing, .err = error.ArtifactBindingMissing },
    .{ .status = .artifact_chunk_digest_mismatch, .err = error.ArtifactChunkDigestMismatch },
    .{ .status = .artifact_chunk_size_mismatch, .err = error.ArtifactChunkSizeMismatch },
    .{ .status = .artifact_file_checksum_mismatch, .err = error.ArtifactFileChecksumMismatch },
    .{ .status = .artifact_file_digest_mismatch, .err = error.ArtifactFileDigestMismatch },
    .{ .status = .artifact_file_size_mismatch, .err = error.ArtifactFileSizeMismatch },
    .{ .status = .artifact_file_too_large, .err = error.ArtifactFileTooLarge },
    .{ .status = .artifact_manifest_digest_mismatch, .err = error.ArtifactManifestDigestMismatch },
    .{ .status = .artifact_object_too_large, .err = error.ArtifactObjectTooLarge },
    .{ .status = .artifact_receipt_too_large, .err = error.ArtifactReceiptTooLarge },
    .{ .status = .artifact_too_large, .err = error.ArtifactTooLarge },
    .{ .status = .artifact_total_size_mismatch, .err = error.ArtifactTotalSizeMismatch },
    .{ .status = .authoritative_lifecycle_receipt_mismatch, .err = error.AuthoritativeLifecycleReceiptMismatch },
    .{ .status = .capture_receipt_digest_mismatch, .err = error.CaptureReceiptDigestMismatch },
    .{ .status = .capture_receipt_digest_required, .err = error.CaptureReceiptDigestRequired },
    .{ .status = .capture_receipt_mismatch, .err = error.CaptureReceiptMismatch },
    .{ .status = .capture_receipt_required, .err = error.CaptureReceiptRequired },
    .{ .status = .corrupt_lifecycle_receipt_ledger, .err = error.CorruptLifecycleReceiptLedger },
    .{ .status = .current_generation_not_eligible, .err = error.CurrentGenerationNotEligible },
    .{ .status = .current_seed_generation_not_complete, .err = error.CurrentSeedGenerationNotComplete },
    .{ .status = .dir_not_empty, .err = error.DirNotEmpty },
    .{ .status = .duplicate_artifact_path, .err = error.DuplicateArtifactPath },
    .{ .status = .duplicate_protected_generation, .err = error.DuplicateProtectedGeneration },
    .{ .status = .empty_artifact, .err = error.EmptyArtifact },
    .{ .status = .generation_conflict, .err = error.GenerationConflict },
    .{ .status = .idempotency_conflict, .err = error.IdempotencyConflict },
    .{ .status = .invalid_idempotency_key, .err = error.InvalidIdempotencyKey },
    .{ .status = .graph_anchor_filter_requires_index, .err = error.GraphAnchorFilterRequiresIndex },
    .{ .status = .graph_distinct_budget_exceeded, .err = error.GraphDistinctBudgetExceeded },
    .{ .status = .graph_explored_edge_bytes_budget_exceeded, .err = error.GraphExploredEdgeBytesBudgetExceeded },
    .{ .status = .graph_explored_edges_budget_exceeded, .err = error.GraphExploredEdgesBudgetExceeded },
    .{ .status = .graph_external_alias_document_filter_unsupported, .err = error.GraphExternalAliasDocumentFilterUnsupported },
    .{ .status = .graph_external_alias_source_unsupported, .err = error.GraphExternalAliasSourceUnsupported },
    .{ .status = .graph_match_operation_limit_exceeded, .err = error.GraphMatchOperationLimitExceeded },
    .{ .status = .graph_max_weight_domain_violation, .err = error.GraphMaxWeightDomainViolation },
    .{ .status = .graph_metric_action_partial_outcome, .err = error.GraphMetricActionPartialOutcome },
    .{ .status = .graph_metric_disabled, .err = error.GraphMetricDisabled },
    .{ .status = .graph_metric_global_materialization_required, .err = error.GraphMetricGlobalMaterializationRequired },
    .{ .status = .graph_metric_materialization_rejected, .err = error.GraphMetricMaterializationRejected },
    .{ .status = .graph_metric_query_budget_exceeded, .err = error.GraphMetricQueryBudgetExceeded },
    .{ .status = .graph_metric_status_conflict, .err = error.GraphMetricStatusConflict },
    .{ .status = .graph_min_weight_domain_violation, .err = error.GraphMinWeightDomainViolation },
    .{ .status = .graph_path_weight_overflow, .err = error.GraphPathWeightOverflow },
    .{ .status = .graph_query_mode_unsupported, .err = error.GraphQueryModeUnsupported },
    .{ .status = .graph_start_identity_required, .err = error.GraphStartIdentityRequired },
    .{ .status = .graph_reverse_variable_path_unsupported, .err = error.GraphReverseVariablePathUnsupported },
    .{ .status = .graph_work_budget_exceeded, .err = error.GraphWorkBudgetExceeded },
    .{ .status = .invalid_graph_edges, .err = error.InvalidGraphEdges },
    .{ .status = .invalid_graph_metric_action, .err = error.InvalidGraphMetricAction },
    .{ .status = .invalid_graph_metric_build_worker, .err = error.InvalidGraphMetricBuildWorker },
    .{ .status = .invalid_graph_metric_runtime_config, .err = error.InvalidGraphMetricRuntimeConfig },
    .{ .status = .backend_runtime_shutting_down, .err = error.BackendRuntimeShuttingDown },
    .{ .status = .backend_runtime_unavailable, .err = error.BackendRuntimeUnavailable },
    .{ .status = .deadline_exceeded, .err = error.DeadlineExceeded },
    .{ .status = .durability_outcome_unknown, .err = error.DurabilityOutcomeUnknown },
    .{ .status = .file_locks_unsupported, .err = error.FileLocksUnsupported },
    .{ .status = .index_generation_mismatch, .err = error.IndexGenerationMismatch },
    .{ .status = .invalid_query_response, .err = error.InvalidQueryResponse },
    .{ .status = .metadata_mutation_not_applied, .err = error.MetadataMutationNotApplied },
    .{ .status = .metric_not_ready, .err = error.MetricNotReady },
    .{ .status = .metric_stale, .err = error.MetricStale },
    .{ .status = .portable_import_publication_in_progress, .err = error.PortableImportPublicationInProgress },
    .{ .status = .portable_import_recovery_required, .err = error.PortableImportRecoveryRequired },
    .{ .status = .portable_runtime_activation_pending, .err = error.PortableRuntimeActivationPending },
    .{ .status = .source_file_changed, .err = error.SourceFileChanged },
    .{ .status = .storage_unavailable, .err = error.StorageUnavailable },
    .{ .status = .transaction_too_large, .err = error.TransactionTooLarge },
    .{ .status = .unsupported_operation, .err = error.UnsupportedOperation },
    .{ .status = .unsupported_commit_requirement, .err = error.UnsupportedCommitRequirement },
    .{ .status = .commit_requirement_unavailable, .err = error.CommitRequirementUnavailable },
    .{ .status = .commit_requirement_too_large, .err = error.CommitRequirementTooLarge },
    .{ .status = .commit_requirement_failed, .err = error.CommitRequirementFailed },
    .{ .status = .incomplete_seed_artifact, .err = error.IncompleteSeedArtifact },
    .{ .status = .invalid_artifact_boundary, .err = error.InvalidArtifactBoundary },
    .{ .status = .invalid_artifact_chunk_size, .err = error.InvalidArtifactChunkSize },
    .{ .status = .invalid_artifact_chunks, .err = error.InvalidArtifactChunks },
    .{ .status = .invalid_artifact_digest, .err = error.InvalidArtifactDigest },
    .{ .status = .invalid_artifact_node_id, .err = error.InvalidArtifactNodeId },
    .{ .status = .invalid_artifact_path, .err = error.InvalidArtifactPath },
    .{ .status = .invalid_artifact_target_pvc_name, .err = error.InvalidArtifactTargetPVCName },
    .{ .status = .invalid_artifact_target_pvc_uid, .err = error.InvalidArtifactTargetPVCUID },
    .{ .status = .invalid_artifact_topology_generation, .err = error.InvalidArtifactTopologyGeneration },
    .{ .status = .invalid_artifact_topology_id, .err = error.InvalidArtifactTopologyId },
    .{ .status = .invalid_capture_receipt, .err = error.InvalidCaptureReceipt },
    .{ .status = .invalid_content_root, .err = error.InvalidContentRoot },
    .{ .status = .invalid_lifecycle_page, .err = error.InvalidLifecyclePage },
    .{ .status = .invalid_lifecycle_receipt, .err = error.InvalidLifecycleReceipt },
    .{ .status = .invalid_lifecycle_retention, .err = error.InvalidLifecycleRetention },
    .{ .status = .invalid_lifecycle_root, .err = error.InvalidLifecycleRoot },
    .{ .status = .invalid_local_gc_checkpoint, .err = error.InvalidLocalGCCheckpoint },
    .{ .status = .invalid_local_gc_limit, .err = error.InvalidLocalGCLimit },
    .{ .status = .invalid_local_gc_marker, .err = error.InvalidLocalGCMarker },
    .{ .status = .invalid_local_gc_retention, .err = error.InvalidLocalGCRetention },
    .{ .status = .invalid_local_gc_root, .err = error.InvalidLocalGCRoot },
    .{ .status = .invalid_local_gc_tombstone, .err = error.InvalidLocalGCTombstone },
    .{ .status = .invalid_manifest_id, .err = error.InvalidManifestId },
    .{ .status = .invalid_paired_local_gc_root, .err = error.InvalidPairedLocalGCRoot },
    .{ .status = .invalid_seed_retention, .err = error.InvalidSeedRetention },
    .{ .status = .lifecycle_receipt_conflict, .err = error.LifecycleReceiptConflict },
    .{ .status = .local_gc_concurrent_mutation, .err = error.LocalGCConcurrentMutation },
    .{ .status = .local_gc_eligibility_conflict, .err = error.LocalGCEligibilityConflict },
    .{ .status = .local_gc_generation_not_found, .err = error.LocalGCGenerationNotFound },
    .{ .status = .local_gc_tombstone_conflict, .err = error.LocalGCTombstoneConflict },
    .{ .status = .manifest_file_checksum_mismatch, .err = error.ManifestFileChecksumMismatch },
    .{ .status = .manifest_file_size_mismatch, .err = error.ManifestFileSizeMismatch },
    .{ .status = .manifest_receipt_mismatch, .err = error.ManifestReceiptMismatch },
    .{ .status = .manifest_too_large, .err = error.ManifestTooLarge },
    .{ .status = .no_such_key, .err = error.NoSuchKey },
    .{ .status = .object_not_found, .err = error.ObjectNotFound },
    .{ .status = .paired_local_gc_root_missing, .err = error.PairedLocalGCRootMissing },
    .{ .status = .precondition_failed, .err = error.PreconditionFailed },
    .{ .status = .stale_seed_artifact, .err = error.StaleSeedArtifact },
    .{ .status = .too_many_artifact_files, .err = error.TooManyArtifactFiles },
    .{ .status = .too_many_local_gc_entries, .err = error.TooManyLocalGCEntries },
    .{ .status = .unsafe_local_gc_generation, .err = error.UnsafeLocalGCGeneration },
    .{ .status = .unsafe_local_gc_root, .err = error.UnsafeLocalGCRoot },
    .{ .status = .unsafe_paired_local_gc_generation, .err = error.UnsafePairedLocalGCGeneration },
    .{ .status = .unsafe_seed_target, .err = error.UnsafeSeedTarget },
    .{ .status = .unsupported_artifact_source, .err = error.UnsupportedArtifactSource },
    .{ .status = .unsupported_artifact_version, .err = error.UnsupportedArtifactVersion },
    .{ .status = .wrong_artifact_generation, .err = error.WrongArtifactGeneration },
    .{ .status = .wrong_artifact_node, .err = error.WrongArtifactNode },
    .{ .status = .wrong_artifact_slot, .err = error.WrongArtifactSlot },
    .{ .status = .wrong_artifact_target_pvc_name, .err = error.WrongArtifactTargetPVCName },
    .{ .status = .wrong_artifact_target_pvc_uid, .err = error.WrongArtifactTargetPVCUID },
    .{ .status = .wrong_artifact_topology, .err = error.WrongArtifactTopology },
    .{ .status = .wrong_artifact_topology_generation, .err = error.WrongArtifactTopologyGeneration },
    .{ .status = .wrong_epoch, .err = error.WrongEpoch },
    .{ .status = .wrong_shard, .err = error.WrongShard },
    .{ .status = .wrong_table, .err = error.WrongTable },
    .{ .status = .wrong_timeline, .err = error.WrongTimeline },
    .{ .status = .restore_runtime_repair_incomplete, .err = error.RestoreRuntimeRepairIncomplete },
    .{ .status = .restore_dense_artifact_rebuild_incomplete, .err = error.RestoreDenseArtifactRebuildIncomplete },
    .{ .status = .restore_dense_config_proof_incomplete, .err = error.RestoreDenseConfigProofIncomplete },
    .{ .status = .restore_dense_counter_proof_incomplete, .err = error.RestoreDenseCounterProofIncomplete },
    .{ .status = .restore_dense_index_proof_incomplete, .err = error.RestoreDenseIndexProofIncomplete },
    .{ .status = .restore_dense_coverage_proof_incomplete, .err = error.RestoreDenseCoverageProofIncomplete },
    .{ .status = .invalid_pdf_decode_limits, .err = error.InvalidPdfDecodeLimits },
    .{ .status = .restore_dense_checkpoint_incomplete, .err = error.RestoreDenseCheckpointIncomplete },
    .{ .status = .restore_index_availability_incomplete, .err = error.RestoreIndexAvailabilityIncomplete },
    .{ .status = .provider_internal, .err = error.Internal },
    .{ .status = .invalid_online_source_command, .err = error.InvalidOnlineSourceCommand },
    .{ .status = .online_source_corrupt, .err = error.OnlineSourceCorrupt },
    .{ .status = .online_source_scope_changed, .err = error.OnlineSourceScopeChanged },
    .{ .status = .online_merge_artifact_catalog_uncoordinated, .err = error.OnlineMergeArtifactCatalogUncoordinated },
    .{ .status = .invalid_retained_effects_admission, .err = error.InvalidRetainedEffectsAdmission },
    .{ .status = .retained_effects_consumer_limit, .err = error.RetainedEffectsConsumerLimit },
    .{ .status = .retained_effects_corrupt, .err = error.RetainedEffectsCorrupt },
    .{ .status = .retained_effects_cursor_mismatch, .err = error.RetainedEffectsCursorMismatch },
    .{ .status = .retained_effects_fence_mismatch, .err = error.RetainedEffectsFenceMismatch },
    .{ .status = .retained_effects_full, .err = error.RetainedEffectsFull },
    .{ .status = .retained_effects_identity_required, .err = error.RetainedEffectsIdentityRequired },
    .{ .status = .retained_effects_mixed_control, .err = error.RetainedEffectsMixedControl },
    .{ .status = .retained_effects_namespace_mismatch, .err = error.RetainedEffectsNamespaceMismatch },
    .{ .status = .retained_effects_transaction_failed, .err = error.RetainedEffectsTransactionFailed },
    .{ .status = .invalid_source_snapshot, .err = error.InvalidSourceSnapshot },
    .{ .status = .source_snapshot_corrupt, .err = error.SourceSnapshotCorrupt },
    .{ .status = .source_snapshot_incomplete, .err = error.SourceSnapshotIncomplete },
    .{ .status = .source_snapshot_too_large, .err = error.SourceSnapshotTooLarge },
    .{ .status = .source_snapshot_cut_mismatch, .err = error.SourceSnapshotCutMismatch },
    .{ .status = .invalid_merge_page, .err = error.InvalidMergePage },
    .{ .status = .merge_page_incomplete, .err = error.MergePageIncomplete },
    .{ .status = .merge_page_required, .err = error.MergePageRequired },
    .{ .status = .merge_page_sequence_gap, .err = error.MergePageSequenceGap },
    .{ .status = .merge_page_source_missing, .err = error.MergePageSourceMissing },
    .{ .status = .missing_online_source_applied_index, .err = error.MissingOnlineSourceAppliedIndex },
    .{ .status = .online_source_pin_pending, .err = error.OnlineSourcePinPending },
    .{ .status = .online_source_pin_missing, .err = error.OnlineSourcePinMissing },
    .{ .status = .source_copy_restore_unsupported, .err = error.SourceCopyRestoreUnsupported },
    .{ .status = .merge_page_chunk_required, .err = error.MergePageChunkRequired },
    .{ .status = .invalid_vector_migration_budget, .err = error.InvalidVectorMigrationBudget },
    .{ .status = .invalid_vector_migration_id, .err = error.InvalidVectorMigrationId },
    .{ .status = .invalid_vector_migration_state, .err = error.InvalidVectorMigrationState },
    .{ .status = .unsupported_vector_migration_direction, .err = error.UnsupportedVectorMigrationDirection },
    .{ .status = .unsupported_vector_migration_version, .err = error.UnsupportedVectorMigrationVersion },
    .{ .status = .vector_migration_active, .err = error.VectorMigrationActive },
    .{ .status = .vector_migration_already_exists, .err = error.VectorMigrationAlreadyExists },
    .{ .status = .vector_migration_already_published, .err = error.VectorMigrationAlreadyPublished },
    .{ .status = .vector_migration_configuration_changed, .err = error.VectorMigrationConfigurationChanged },
    .{ .status = .vector_migration_coverage_mismatch, .err = error.VectorMigrationCoverageMismatch },
    .{ .status = .vector_migration_disk_reserve, .err = error.VectorMigrationDiskReserve },
    .{ .status = .vector_migration_idempotency_conflict, .err = error.VectorMigrationIdempotencyConflict },
    .{ .status = .vector_migration_identity_mismatch, .err = error.VectorMigrationIdentityMismatch },
    .{ .status = .vector_migration_inline_payload_remains, .err = error.VectorMigrationInlinePayloadRemains },
    .{ .status = .vector_migration_not_found, .err = error.VectorMigrationNotFound },
    .{ .status = .vector_migration_not_ready, .err = error.VectorMigrationNotReady },
    .{ .status = .vector_migration_read_epoch_changed, .err = error.VectorMigrationReadEpochChanged },
    .{ .status = .vector_migration_recovery_required, .err = error.VectorMigrationRecoveryRequired },
    .{ .status = .vector_migration_row_exceeds_budget, .err = error.VectorMigrationRowExceedsBudget },
    .{ .status = .vector_migration_temporary_budget_exceeded, .err = error.VectorMigrationTemporaryBudgetExceeded },
    .{ .status = .vector_migration_offline_admission, .err = error.VectorMigrationOfflineAdmission },
    .{ .status = .vector_migration_catalog_in_use, .err = error.VectorMigrationCatalogInUse },
    .{ .status = .vector_migration_copy_mismatch, .err = error.VectorMigrationCopyMismatch },
    .{ .status = .vector_migration_unsupported_file, .err = error.VectorMigrationUnsupportedFile },
    .{ .status = .vector_store_requires_empty_table, .err = error.VectorStoreRequiresEmptyTable },
    .{ .status = .vector_store_requires_local_single_shard_table, .err = error.VectorStoreRequiresLocalSingleShardTable },
    .{ .status = .vector_store_requires_offline_command, .err = error.VectorStoreRequiresOfflineCommand },
    .{ .status = .row_policy_authentication_required, .err = error.RowPolicyAuthenticationRequired },
    .{ .status = .row_policy_authority_unavailable, .err = error.RowPolicyAuthorityUnavailable },
    .{ .status = .row_policy_catalog_changed, .err = error.RowPolicyCatalogChanged },
    .{ .status = .row_policy_readers_active, .err = error.RowPolicyReadersActive },
    .{ .status = .row_policy_topology_unsupported, .err = error.RowPolicyTopologyUnsupported },
    .{ .status = .row_policy_mutation_unsupported, .err = error.RowPolicyMutationUnsupported },
    .{ .status = .row_policy_denied, .err = error.RowPolicyDenied },
    .{ .status = .invalid_row_policy_receipt, .err = error.InvalidRowPolicyReceipt },
    .{ .status = .invalid_row_policy_bundle, .err = error.InvalidRowPolicyBundle },
    .{ .status = .row_policy_unsupported, .err = error.RowPolicyUnsupported },
    .{ .status = .raft_batch_write_outcome_unknown, .err = error.RaftBatchWriteOutcomeUnknown },
    .{ .status = .unsupported_raft_batch_protocol_version, .err = error.UnsupportedRaftBatchProtocolVersion },
    .{ .status = .enrichment_retry_in_progress, .err = error.EnrichmentRetryInProgress },
    .{ .status = .enrichment_wait_canceled, .err = error.EnrichmentWaitCanceled },
    .{ .status = .enrichment_wait_timeout, .err = error.EnrichmentWaitTimeout },
    .{ .status = .enrichment_worker_failed, .err = error.EnrichmentWorkerFailed },
    .{ .status = .commit_visibility_not_satisfied, .err = error.CommitVisibilityNotSatisfied },
    .{ .status = .commit_propagation_incomplete, .err = error.CommitPropagationIncomplete },
    .{ .status = .cypher_aggregate_scope, .err = error.CypherAggregateScope },
    .{ .status = .cypher_aggregate_wildcard, .err = error.CypherAggregateWildcard },
    .{ .status = .cypher_ambiguous_search_table, .err = error.CypherAmbiguousSearchTable },
    .{ .status = .cypher_anchor_budget_exceeded, .err = error.CypherAnchorBudgetExceeded },
    .{ .status = .cypher_create_requires_label, .err = error.CypherCreateRequiresLabel },
    .{ .status = .cypher_deleted_entity, .err = error.CypherDeletedEntity },
    .{ .status = .cypher_derived_relationship_mutation, .err = error.CypherDerivedRelationshipMutation },
    .{ .status = .cypher_division_by_zero, .err = error.CypherDivisionByZero },
    .{ .status = .cypher_duplicate_identity, .err = error.CypherDuplicateIdentity },
    .{ .status = .cypher_edge_budget_exceeded, .err = error.CypherEdgeBudgetExceeded },
    .{ .status = .cypher_exists_mutation, .err = error.CypherExistsMutation },
    .{ .status = .cypher_function_arity, .err = error.CypherFunctionArity },
    .{ .status = .cypher_invalid_assignment, .err = error.CypherInvalidAssignment },
    .{ .status = .cypher_invalid_backend_cursor, .err = error.CypherInvalidBackendCursor },
    .{ .status = .cypher_invalid_backend_page, .err = error.CypherInvalidBackendPage },
    .{ .status = .cypher_invalid_backend_relationship, .err = error.CypherInvalidBackendRelationship },
    .{ .status = .cypher_invalid_create_relationship, .err = error.CypherInvalidCreateRelationship },
    .{ .status = .cypher_invalid_document, .err = error.CypherInvalidDocument },
    .{ .status = .cypher_invalid_grouping, .err = error.CypherInvalidGrouping },
    .{ .status = .cypher_invalid_owner, .err = error.CypherInvalidOwner },
    .{ .status = .cypher_invalid_range, .err = error.CypherInvalidRange },
    .{ .status = .cypher_invalid_relationship_metadata, .err = error.CypherInvalidRelationshipMetadata },
    .{ .status = .cypher_invalid_search_limit, .err = error.CypherInvalidSearchLimit },
    .{ .status = .cypher_invalid_search_result, .err = error.CypherInvalidSearchResult },
    .{ .status = .cypher_invalid_shortest_path, .err = error.CypherInvalidShortestPath },
    .{ .status = .cypher_invalid_substring, .err = error.CypherInvalidSubstring },
    .{ .status = .cypher_label_predicate_violation, .err = error.CypherLabelPredicateViolation },
    .{ .status = .cypher_legacy_id_unavailable, .err = error.CypherLegacyIdUnavailable },
    .{ .status = .cypher_limit_exceeded, .err = error.CypherLimitExceeded },
    .{ .status = .cypher_memory_budget_exceeded, .err = error.CypherMemoryBudgetExceeded },
    .{ .status = .cypher_mutations_unavailable, .err = error.CypherMutationsUnavailable },
    .{ .status = .cypher_node_has_relationships, .err = error.CypherNodeHasRelationships },
    .{ .status = .cypher_numeric_overflow, .err = error.CypherNumericOverflow },
    .{ .status = .cypher_observations_unavailable, .err = error.CypherObservationsUnavailable },
    .{ .status = .cypher_overlapping_owners, .err = error.CypherOverlappingOwners },
    .{ .status = .cypher_owner_budget_exceeded, .err = error.CypherOwnerBudgetExceeded },
    .{ .status = .cypher_path_budget_exceeded, .err = error.CypherPathBudgetExceeded },
    .{ .status = .cypher_query_requires_return, .err = error.CypherQueryRequiresReturn },
    .{ .status = .cypher_recursion_budget_exceeded, .err = error.CypherRecursionBudgetExceeded },
    .{ .status = .cypher_regex_unavailable, .err = error.CypherRegexUnavailable },
    .{ .status = .cypher_invalid_regex, .err = error.CypherInvalidRegex },
    .{ .status = .cypher_relationship_endpoint_mismatch, .err = error.CypherRelationshipEndpointMismatch },
    .{ .status = .cypher_remove_requires_property, .err = error.CypherRemoveRequiresProperty },
    .{ .status = .cypher_request_too_large, .err = error.CypherRequestTooLarge },
    .{ .status = .cypher_response_too_large, .err = error.CypherResponseTooLarge },
    .{ .status = .cypher_return_must_be_last, .err = error.CypherReturnMustBeLast },
    .{ .status = .cypher_return_predicate, .err = error.CypherReturnPredicate },
    .{ .status = .cypher_row_policy_unsupported, .err = error.CypherRowPolicyUnsupported },
    .{ .status = .cypher_search_after_write, .err = error.CypherSearchAfterWrite },
    .{ .status = .cypher_search_preparation_required, .err = error.CypherSearchPreparationRequired },
    .{ .status = .cypher_search_table_outside_graph, .err = error.CypherSearchTableOutsideGraph },
    .{ .status = .cypher_search_unavailable, .err = error.CypherSearchUnavailable },
    .{ .status = .cypher_snapshot_not_ready, .err = error.CypherSnapshotNotReady },
    .{ .status = .cypher_snapshot_required, .err = error.CypherSnapshotRequired },
    .{ .status = .cypher_state_budget_exceeded, .err = error.CypherStateBudgetExceeded },
    .{ .status = .cypher_transaction_already_active, .err = error.CypherTransactionAlreadyActive },
    .{ .status = .cypher_transaction_conflict, .err = error.CypherTransactionConflict },
    .{ .status = .cypher_transaction_required, .err = error.CypherTransactionRequired },
    .{ .status = .cypher_type_mismatch, .err = error.CypherTypeMismatch },
    .{ .status = .cypher_union_column_mismatch, .err = error.CypherUnionColumnMismatch },
    .{ .status = .cypher_value_depth_exceeded, .err = error.CypherValueDepthExceeded },
    .{ .status = .cypher_variable_conflict, .err = error.CypherVariableConflict },
    .{ .status = .cypher_variable_type_conflict, .err = error.CypherVariableTypeConflict },
    .{ .status = .cypher_write_union_unsupported, .err = error.CypherWriteUnionUnsupported },
    .{ .status = .duplicate_shape_name, .err = error.DuplicateShapeName },
    .{ .status = .generated_artifact_shape_required, .err = error.GeneratedArtifactShapeRequired },
    .{ .status = .no_supported_scopes, .err = error.NoSupportedScopes },
    .{ .status = .scope_must_not_name_table, .err = error.ScopeMustNotNameTable },
    .{ .status = .unknown_shape_reference, .err = error.UnknownShapeReference },
    .{ .status = .unsupported_manifest_api_version, .err = error.UnsupportedManifestApiVersion },
    .{ .status = .unsupported_package_kind, .err = error.UnsupportedPackageKind },
    .{ .status = .catalog_revision_exhausted, .err = error.CatalogRevisionExhausted },
    .{ .status = .duplicate_sql_extension_export, .err = error.DuplicateSqlExtensionExport },
    .{ .status = .duplicate_sql_extension_version, .err = error.DuplicateSqlExtensionVersion },
    .{ .status = .inconsistent_sql_extension_control, .err = error.InconsistentSqlExtensionControl },
    .{ .status = .invalid_package_digest, .err = error.InvalidPackageDigest },
    .{ .status = .invalid_sql_extension_artifact, .err = error.InvalidSqlExtensionArtifact },
    .{ .status = .invalid_sql_extension_control, .err = error.InvalidSqlExtensionControl },
    .{ .status = .invalid_sql_extension_dependency, .err = error.InvalidSqlExtensionDependency },
    .{ .status = .invalid_sql_extension_record, .err = error.InvalidSqlExtensionRecord },
    .{ .status = .invalid_sql_extension_runtime, .err = error.InvalidSqlExtensionRuntime },
    .{ .status = .invalid_sql_extension_package_mutation, .err = error.InvalidSqlExtensionPackageMutation },
    .{ .status = .duplicate_sql_extension_control, .err = error.DuplicateSqlExtensionControl },
    .{ .status = .sql_dependent_extension_object, .err = error.SqlDependentExtensionObject },
    .{ .status = .sql_duplicate_extension, .err = error.SqlDuplicateExtension },
    .{ .status = .sql_duplicate_function, .err = error.SqlDuplicateFunction },
    .{ .status = .sql_extension_control_conflict, .err = error.SqlExtensionControlConflict },
    .{ .status = .sql_extension_dependency_cycle, .err = error.SqlExtensionDependencyCycle },
    .{ .status = .sql_extension_promotion_nonce_conflict, .err = error.SqlExtensionPromotionNonceConflict },
    .{ .status = .sql_extension_schema_mismatch, .err = error.SqlExtensionSchemaMismatch },
    .{ .status = .sql_extension_unavailable, .err = error.SqlExtensionUnavailable },
    .{ .status = .sql_extension_update_path_unavailable, .err = error.SqlExtensionUpdatePathUnavailable },
    .{ .status = .sql_extension_version_unavailable, .err = error.SqlExtensionVersionUnavailable },
    .{ .status = .sql_function_return_type_changed, .err = error.SqlFunctionReturnTypeChanged },
    .{ .status = .sql_required_extension_not_installed, .err = error.SqlRequiredExtensionNotInstalled },
    .{ .status = .sql_undefined_extension, .err = error.SqlUndefinedExtension },
    .{ .status = .unsupported_sql_extension_object, .err = error.UnsupportedSqlExtensionObject },
    .{ .status = .sql_extension_owned_object, .err = error.SqlExtensionOwnedObject },
    .{ .status = .invalid_sql_relation_persistence, .err = error.InvalidSqlRelationPersistence },
    .{ .status = .sql_relation_owner_changed, .err = error.SqlRelationOwnerChanged },
    .{ .status = .sql_temporary_relation_not_owned, .err = error.SqlTemporaryRelationNotOwned },
    .{ .status = .invalid_sql_temporary_namespace, .err = error.InvalidSqlTemporaryNamespace },
    .{ .status = .sql_relation_persistence_foreign_key_mismatch, .err = error.SqlRelationPersistenceForeignKeyMismatch },
    .{ .status = .sql_relation_recovery_incomplete, .err = error.SqlRelationRecoveryIncomplete },
    .{ .status = .sql_relation_owner_unavailable, .err = error.SqlRelationOwnerUnavailable },
    .{ .status = .invalid_sql_trigger_definition, .err = error.InvalidSqlTriggerDefinition },
    .{ .status = .invalid_sql_trigger_manifest, .err = error.InvalidSqlTriggerManifest },
    .{ .status = .sql_trigger_context_required, .err = error.SqlTriggerContextRequired },
    .{ .status = .sql_trigger_returned_no_value, .err = error.SqlTriggerReturnedNoValue },
    .{ .status = .sql_trigger_return_value_required, .err = error.SqlTriggerReturnValueRequired },
    .{ .status = .sql_trigger_declared_arguments, .err = error.SqlTriggerDeclaredArguments },
    .{ .status = .sql_trigger_sql_language, .err = error.SqlTriggerSqlLanguage },
    .{ .status = .sql_trigger_coordination_required, .err = error.SqlTriggerCoordinationRequired },
    .{ .status = .sql_prepared_durability_unavailable, .err = error.SqlPreparedDurabilityUnavailable },
    .{ .status = .invalid_prepared_graph_effects, .err = error.InvalidPreparedGraphEffects },
    .{ .status = .commit_decision_unknown, .err = error.CommitDecisionUnknown },
    .{ .status = .invalid_participant, .err = error.InvalidParticipant },
    .{ .status = .invalid_lock_class, .err = error.InvalidLockClass },
    .{ .status = .invalid_lock_effect, .err = error.InvalidLockEffect },
    .{ .status = .invalid_lock_owner, .err = error.InvalidLockOwner },
    .{ .status = .invalid_lock_record, .err = error.InvalidLockRecord },
    .{ .status = .invalid_lock_resource, .err = error.InvalidLockResource },
    .{ .status = .invalid_lock_scope, .err = error.InvalidLockScope },
    .{ .status = .lock_effect_changed, .err = error.LockEffectChanged },
    .{ .status = .lock_effect_expired, .err = error.LockEffectExpired },
    .{ .status = .lock_effect_out_of_order, .err = error.LockEffectOutOfOrder },
    .{ .status = .lock_limit_exceeded, .err = error.LockLimitExceeded },
    .{ .status = .lock_owner_busy, .err = error.LockOwnerBusy },
    .{ .status = .lock_owner_changed, .err = error.LockOwnerChanged },
    .{ .status = .lock_owner_not_registered, .err = error.LockOwnerNotRegistered },
    .{ .status = .lock_plan_limit_exceeded, .err = error.LockPlanLimitExceeded },
    .{ .status = .sql_index_already_exists, .err = error.SqlIndexAlreadyExists },
    .{ .status = .sql_constraint_already_exists, .err = error.SqlConstraintAlreadyExists },
    .{ .status = .sql_index_not_found, .err = error.SqlIndexNotFound },
    .{ .status = .sql_constraint_not_found, .err = error.SqlConstraintNotFound },
    .{ .status = .catalog_generation_exhausted, .err = error.CatalogGenerationExhausted },
    .{ .status = .invalid_sequence_default_references, .err = error.InvalidSequenceDefaultReferences },
    .{ .status = .invalid_sequence_outcome, .err = error.InvalidSequenceOutcome },
    .{ .status = .invalid_sequence_state, .err = error.InvalidSequenceState },
    .{ .status = .invalid_sequence_definition, .err = error.InvalidSequenceDefinition },
    .{ .status = .maintenance_busy, .err = error.MaintenanceBusy },
    .{ .status = .invalid_sql_backend_response, .err = error.InvalidSqlBackendResponse },
    .{ .status = .invalid_sql_parameters, .err = error.InvalidSqlParameters },
    .{ .status = .unknown_sql_column, .err = error.UnknownSqlColumn },
    .{ .status = .duplicate_sql_column, .err = error.DuplicateSqlColumn },
    .{ .status = .unsupported_sql_execution, .err = error.UnsupportedSqlExecution },
    .{ .status = .unsupported_sql_shape, .err = error.UnsupportedSqlShape },
    .{ .status = .invalid_relation_population, .err = error.InvalidRelationPopulation },
    .{ .status = .relation_population_page_too_large, .err = error.RelationPopulationPageTooLarge },
    .{ .status = .relation_population_changed, .err = error.RelationPopulationChanged },
    .{ .status = .materialized_view_read_only, .err = error.MaterializedViewReadOnly },
    .{ .status = .foreign_key_validation_required, .err = error.ForeignKeyValidationRequired },
    .{ .status = .undefined_column, .err = error.UndefinedColumn },
    .{ .status = .conflicting_data_apply_batch, .err = error.ConflictingDataApplyBatch },
    .{ .status = .invalid_data_apply_batch, .err = error.InvalidDataApplyBatch },
    .{ .status = .split_source_projection_not_ready, .err = error.SplitSourceProjectionNotReady },
    .{ .status = .apply_store_group_retired, .err = error.ApplyStoreGroupRetired },
    .{ .status = .apply_store_shutting_down, .err = error.ApplyStoreShuttingDown },
    .{ .status = .schema_validation_command_rejected, .err = error.SchemaValidationCommandRejected },
    .{ .status = .schema_validation_preparation_changed, .err = error.SchemaValidationPreparationChanged },
    .{ .status = .corrupt_schema_apply_outcome, .err = error.CorruptSchemaApplyOutcome },
    .{ .status = .relational_check_violation, .err = error.RelationalCheckViolation },
    .{ .status = .foreign_key_match_full_violation, .err = error.ForeignKeyMatchFullViolation },
    .{ .status = .invalid_sql_view_record, .err = error.InvalidSqlViewRecord },
    .{ .status = .sql_view_cycle, .err = error.SqlViewCycle },
    .{ .status = .sql_view_column_rename, .err = error.SqlViewColumnRename },
    .{ .status = .sql_view_column_type_changed, .err = error.SqlViewColumnTypeChanged },
    .{ .status = .sql_view_column_dropped, .err = error.SqlViewColumnDropped },
    .{ .status = .sql_dependent_objects_exist, .err = error.SqlDependentObjectsExist },
    .{ .status = .sql_program_limit_exceeded, .err = error.SqlProgramLimitExceeded },
    .{ .status = .invalid_schema_reader_requirements, .err = error.InvalidSchemaReaderRequirements },
    .{ .status = .sql_invalid_power_argument, .err = error.SqlInvalidPowerArgument },
    .{ .status = .immutable_relational_index_definition_conflict, .err = error.ImmutableRelationalIndexDefinitionConflict },
    .{ .status = .invalid_index_publication_candidate, .err = error.InvalidIndexPublicationCandidate },
    .{ .status = .invalid_private_index_cancellation, .err = error.InvalidPrivateIndexCancellation },
    .{ .status = .invalid_private_index_claim_inventory, .err = error.InvalidPrivateIndexClaimInventory },
    .{ .status = .invalid_private_index_claim_receipt, .err = error.InvalidPrivateIndexClaimReceipt },
    .{ .status = .index_owner_receipt_changed, .err = error.IndexOwnerReceiptChanged },
    .{ .status = .invalid_private_index_inputs, .err = error.InvalidPrivateIndexInputs },
    .{ .status = .invalid_private_index_native_receipt, .err = error.InvalidPrivateIndexNativeReceipt },
    .{ .status = .invalid_private_index_owner_job, .err = error.InvalidPrivateIndexOwnerJob },
    .{ .status = .invalid_relational_index_progress, .err = error.InvalidRelationalIndexProgress },
    .{ .status = .missing_relational_index_definitions, .err = error.MissingRelationalIndexDefinitions },
    .{ .status = .private_index_cancellation_pending, .err = error.PrivateIndexCancellationPending },
    .{ .status = .private_index_cancellation_required, .err = error.PrivateIndexCancellationRequired },
    .{ .status = .private_index_job_required, .err = error.PrivateIndexJobRequired },
    .{ .status = .private_index_owner_job_changed, .err = error.PrivateIndexOwnerJobChanged },
    .{ .status = .private_index_root_recovery_required, .err = error.PrivateIndexRootRecoveryRequired },
    .{ .status = .invalid_schema_validation_job, .err = error.InvalidSchemaValidationJob },
    .{ .status = .schema_validation_job_changed, .err = error.SchemaValidationJobChanged },
    .{ .status = .schema_validation_job_required, .err = error.SchemaValidationJobRequired },
    .{ .status = .schema_validation_runtime_recovery_required, .err = error.SchemaValidationRuntimeRecoveryRequired },
    .{ .status = .invalid_schema_owner_control, .err = error.InvalidSchemaOwnerControl },
    .{ .status = .invalid_schema_validation_page_command, .err = error.InvalidSchemaValidationPageCommand },
    .{ .status = .invalid_nullability_replay, .err = error.InvalidNullabilityReplay },
    .{ .status = .schema_validation_canceled, .err = error.SchemaValidationCanceled },
    .{ .status = .schema_validation_not_ready, .err = error.SchemaValidationNotReady },
    .{ .status = .schema_validation_publication_required, .err = error.SchemaValidationPublicationRequired },
    .{ .status = .schema_validation_cancellation_required, .err = error.SchemaValidationCancellationRequired },
    .{ .status = .invalid_relational_index_budget, .err = error.InvalidRelationalIndexBudget },
    .{ .status = .private_index_claim_backlog_full, .err = error.PrivateIndexClaimBacklogFull },
    .{ .status = .private_index_publication_canceled, .err = error.PrivateIndexPublicationCanceled },
    .{ .status = .private_index_publication_required, .err = error.PrivateIndexPublicationRequired },
    .{ .status = .relational_index_catalog_schema_mismatch, .err = error.RelationalIndexCatalogSchemaMismatch },
    .{ .status = .catalog_occupancy_not_ready, .err = error.CatalogOccupancyNotReady },
    .{ .status = .sequence_catalog_state_required, .err = error.SequenceCatalogStateRequired },
    .{ .status = .sql_database_in_use, .err = error.SqlDatabaseInUse },
    .{ .status = .scope_retirement_changed, .err = error.ScopeRetirementChanged },
    .{ .status = .invalid_scope_retirement, .err = error.InvalidScopeRetirement },
    .{ .status = .sequence_admission_conflict, .err = error.SequenceAdmissionConflict },
    .{ .status = .invalid_table_retirement_manifest, .err = error.InvalidTableRetirementManifest },
    .{ .status = .extension_owned_object, .err = error.ExtensionOwnedObject },
    .{ .status = .invalid_native_backup_origin, .err = error.InvalidNativeBackupOrigin },
    .{ .status = .native_backup_origin_mismatch, .err = error.NativeBackupOriginMismatch },
    .{ .status = .native_backup_restore_keyring_unavailable, .err = error.NativeBackupRestoreKeyringUnavailable },
    .{ .status = .invalid_artifact_key, .err = error.InvalidArtifactKey },
    .{ .status = .artifact_key_required, .err = error.ArtifactKeyRequired },
    .{ .status = .artifact_store_read_only, .err = error.ArtifactStoreReadOnly },
    .{ .status = .table_transition_active, .err = error.TableTransitionActive },
    .{ .status = .invalid_external_decision_owner, .err = error.InvalidExternalDecisionOwner },
    .{ .status = .external_transaction_decision_required, .err = error.ExternalTransactionDecisionRequired },
    .{ .status = .external_transaction_decision_changed, .err = error.ExternalTransactionDecisionChanged },
    .{ .status = .external_transaction_role_required, .err = error.ExternalTransactionRoleRequired },
    .{ .status = .external_transaction_commit_not_activated, .err = error.ExternalTransactionCommitNotActivated },
    .{ .status = .external_transaction_admission_expired, .err = error.ExternalTransactionAdmissionExpired },
    .{ .status = .invalid_prepared_transaction_id, .err = error.InvalidPreparedTransactionId },
    .{ .status = .invalid_prepared_transaction_phase, .err = error.InvalidPreparedTransactionPhase },
    .{ .status = .sql_prepared_transaction_already_exists, .err = error.SqlPreparedTransactionAlreadyExists },
    .{ .status = .sql_prepared_transaction_not_found, .err = error.SqlPreparedTransactionNotFound },
    .{ .status = .sql_prepared_transaction_wrong_database, .err = error.SqlPreparedTransactionWrongDatabase },
    .{ .status = .sql_prepared_transaction_capacity_exceeded, .err = error.SqlPreparedTransactionCapacityExceeded },
    .{ .status = .unsupported_native_index_owner, .err = error.UnsupportedNativeIndexOwner },
    .{ .status = .temporal_overlap_violation, .err = error.TemporalOverlapViolation },
    .{ .status = .temporal_empty_range, .err = error.TemporalEmptyRange },
    .{ .status = .sql_invalid_parameter_value, .err = error.SqlInvalidParameterValue },
    .{ .status = .sql_wrong_object_type, .err = error.SqlWrongObjectType },
    .{ .status = .sql_ambiguous_function, .err = error.SqlAmbiguousFunction },
    .{ .status = .sql_undefined_procedure, .err = error.SqlUndefinedProcedure },
    .{ .status = .catalog_source_untracked, .err = error.CatalogSourceUntracked },
    // Artifact seeds (#1791): deterministic rejections of one write.
    .{ .status = .invalid_artifact_seed, .err = error.InvalidArtifactSeed },
    .{ .status = .unknown_artifact_seed, .err = error.UnknownArtifactSeed },
    .{ .status = .artifact_seed_not_accepted, .err = error.ArtifactSeedNotAccepted },
    .{ .status = .artifact_seed_document_not_found, .err = error.ArtifactSeedDocumentNotFound },
    .{ .status = .artifact_seed_source_binding_required, .err = error.ArtifactSeedSourceBindingRequired },
    .{ .status = .artifact_seed_conflict, .err = error.ArtifactSeedConflict },
    .{ .status = .artifact_seed_missing, .err = error.ArtifactSeedMissing },
    .{ .status = .artifact_seed_source_mismatch, .err = error.ArtifactSeedSourceMismatch },
    .{ .status = .graph_cycle, .err = error.GraphCycle },
    .{ .status = .graph_constraint_not_ready, .err = error.GraphConstraintNotReady },
    .{ .status = .graph_constraint_busy, .err = error.GraphConstraintBusy },
    .{ .status = .graph_constraint_capacity, .err = error.GraphConstraintCapacity },
    .{ .status = .graph_constraint_revision_changed, .err = error.GraphConstraintRevisionChanged },
    .{ .status = .graph_constraint_owner_changed, .err = error.GraphConstraintOwnerChanged },
    .{ .status = .graph_constraint_attempt_conflict, .err = error.GraphConstraintAttemptConflict },
    .{ .status = .graph_constraint_not_validated, .err = error.GraphConstraintNotValidated },
    .{ .status = .graph_constraint_already_exists, .err = error.GraphConstraintAlreadyExists },
    .{ .status = .transaction_prepare_aborted_graph_cycle, .err = error.TransactionPrepareAbortedGraphCycle },
    .{ .status = .lsm_directory_key_required, .err = error.LsmDirectoryKeyRequired },
    .{ .status = .corrupt_input, .err = error.CorruptInput },
    .{ .status = .unavailable, .err = error.Unavailable },
    .{ .status = .invalid_managed_apply_identity, .err = error.InvalidManagedApplyIdentity },
    .{ .status = .lsm_directory_key_missing, .err = error.LsmDirectoryKeyMissing },
    .{ .status = .invalid_standalone_native_owner, .err = error.InvalidStandaloneNativeOwner },
    .{ .status = .invalid_snapshot, .err = error.InvalidSnapshot },
    .{ .status = .snapshot_range_mismatch, .err = error.SnapshotRangeMismatch },
    .{ .status = .stored_destination_authorization_missing, .err = error.StoredDestinationAuthorizationMissing },
    .{ .status = .stored_destination_authorization_invalid, .err = error.StoredDestinationAuthorizationInvalid },
    .{ .status = .stored_destination_authorization_revoked, .err = error.StoredDestinationAuthorizationRevoked },
    .{ .status = .stored_destination_credential_unsupported, .err = error.StoredDestinationCredentialUnsupported },
    .{ .status = .context_budget_exceeded, .err = error.ContextBudgetExceeded },
    .{ .status = .context_dependency_not_owner, .err = error.ContextDependencyNotOwner },
    .{ .status = .context_dependent_unavailable, .err = error.ContextDependentUnavailable },
    .{ .status = .context_search_unavailable, .err = error.ContextSearchUnavailable },
    .{ .status = .context_source_feedback_cycle, .err = error.ContextSourceFeedbackCycle },
    .{ .status = .context_source_table_unavailable, .err = error.ContextSourceTableUnavailable },
    .{ .status = .invalid_context_sources_config, .err = error.InvalidContextSourcesConfig },
    .{ .status = .invalid_dependency_state, .err = error.InvalidDependencyState },
    .{ .status = .unknown_context_source_table, .err = error.UnknownContextSourceTable },
    .{ .status = .unsupported_context_predicate, .err = error.UnsupportedContextPredicate },
    .{ .status = .invalid_protected_field_policy, .err = error.InvalidProtectedFieldPolicy },
    .{ .status = .invalid_replica_state, .err = error.InvalidReplicaState },
    .{ .status = .invalid_encrypted_backup, .err = error.InvalidEncryptedBackup },
    .{ .status = .native_snapshot_superseded, .err = error.NativeSnapshotSuperseded },
    .{ .status = .artifact_journal_format_upgrade_required, .err = error.ArtifactJournalFormatUpgradeRequired },
    .{ .status = .materialized_authority_mismatch, .err = error.MaterializedAuthorityMismatch },
    .{ .status = .managed_apply_snapshot_protection_required, .err = error.ManagedApplySnapshotProtectionRequired },
    .{ .status = .wrong_application_history, .err = error.WrongApplicationHistory },
    .{ .status = .noncontiguous_application, .err = error.NoncontiguousApplication },
    .{ .status = .split_bootstrap_incomplete, .err = error.SplitBootstrapIncomplete },
    .{ .status = .stale_split_bootstrap, .err = error.StaleSplitBootstrap },
    .{ .status = .split_replication_sequence_gap, .err = error.SplitReplicationSequenceGap },
    .{ .status = .conflicting_split_transition, .err = error.ConflictingSplitTransition },
    .{ .status = .constraint_validation_failed, .err = error.ConstraintValidationFailed },
    .{ .status = .history_consumer_limit, .err = error.HistoryConsumerLimit },
    .{ .status = .history_prepared_transactions_present, .err = error.HistoryPreparedTransactionsPresent },
    .{ .status = .invalid_dag_mutation, .err = error.InvalidDagMutation },
    .{ .status = .merge_transition_not_ready, .err = error.MergeTransitionNotReady },
    .{ .status = .private_index_target_validation_required, .err = error.PrivateIndexTargetValidationRequired },
    .{ .status = .request_conflict, .err = error.RequestConflict },
    .{ .status = .identified_receipt_absent, .err = error.IdentifiedReceiptAbsent },
    .{ .status = .sync_policy_unsatisfied, .err = error.SyncPolicyUnsatisfied },
    .{ .status = .identified_batch_unsupported, .err = error.IdentifiedBatchUnsupported },
    .{ .status = .schema_in_use, .err = error.SchemaInUse },
    .{ .status = .sql_array_subscript_error, .err = error.SqlArraySubscriptError },
    .{ .status = .sql_invalid_text_representation, .err = error.SqlInvalidTextRepresentation },
};

pub fn statusFromError(err: anyerror) abi.Status {
    @setEvalBranchQuota(100000);
    inline for (mappings) |mapping| {
        if (err == mapping.err) return mapping.status;
    }
    return .internal;
}

// Status ordinals are stable on the wire. Build the reverse lookup in each
// archive so the values use that archive's own Zig error identities.
const errors_by_status = blk: {
    @setEvalBranchQuota(100_000);
    var last: usize = 0;
    for (mappings) |entry| last = @max(last, @backingInt(entry.status));
    if (last >= mappings.len * 2) @compileError("use a sparse status lookup");
    var table: [last + 1]?anyerror = @splat(null);
    for (mappings) |entry| {
        const slot = &table[@backingInt(entry.status)];
        if (slot.* != null) @compileError("duplicate runtime status");
        slot.* = entry.err;
    }
    break :blk table;
};

fn registeredError(status: abi.Status) ?anyerror {
    const id = @backingInt(status);
    return if (id < errors_by_status.len) errors_by_status[id] else null;
}

pub fn statusToError(status: abi.Status) !void {
    if (status == .ok) return;
    // ABI 27 used this broad status for all backup-integrity failures. Keep it
    // readable for mixed-version diagnostics; ABI 28 providers emit the exact
    // identities above.
    if (status == .backup_integrity) return error.BackupArtifactIntegrityMismatch;
    return registeredError(status) orelse error.StorageKernelFailure;
}

/// Build the wire identity for a provider error. Declared errors retain their
/// stable semantic status; undeclared defects retain their bounded diagnostic
/// name while deliberately using `.internal` for control flow.
pub fn failureFromError(
    err: anyerror,
    boundary: abi.FailureBoundary,
    boundary_version: u32,
    operation: u32,
) abi.FailureIdentity {
    var result = abi.FailureIdentity{
        .status = statusFromError(err),
        .boundary = boundary,
        .boundary_version = boundary_version,
        .operation = operation,
    };
    const name = @errorName(err);
    const len = @min(name.len, abi.failure_error_name_capacity);
    @memcpy(result.error_name[0..len], name[0..len]);
    result.error_name_len = @intCast(len);
    result.error_name_truncated = @intFromBool(name.len > len);
    result.error_name_hash = stableErrorNameHash(name);
    return result;
}

/// Verify that the provider's control-flow status and diagnostic envelope
/// describe the same failure. Keep the returned envelope intact when this
/// reports a protocol defect so logs can show both conflicting identities.
pub fn validateFailureEnvelope(
    status: abi.Status,
    failure: *const abi.FailureIdentity,
    expected_boundary_version: u32,
) !void {
    const zero_name: [abi.failure_error_name_capacity]u8 = @splat(0);
    if (status == .ok) {
        // Success has no originating boundary. Its canonical empty envelope
        // uses the shared contract default, independently of the caller ABI.
        if (failure.status != .ok or
            failure.boundary != .none or
            failure.boundary_version != abi.abi_version or
            failure.operation != 0 or
            failure.error_name_len != 0 or
            failure.error_name_truncated != 0 or
            failure.error_name_hash != 0 or
            !std.mem.eql(u8, &failure._reserved0, &@as([2]u8, @splat(0))) or
            !std.mem.eql(u8, &failure.error_name, &zero_name))
        {
            return error.InvalidBoundaryFailureIdentity;
        }
        return;
    }
    if (failure.status != status or
        failure.boundary == .none or
        failure.boundary_version != expected_boundary_version or
        failure.operation == 0 or
        failure.error_name_len == 0 or
        failure.error_name_len > abi.failure_error_name_capacity or
        failure.error_name_hash == 0 or
        failure.error_name_truncated > 1 or
        !std.mem.eql(u8, &failure._reserved0, &@as([2]u8, @splat(0))) or
        (failure.error_name_truncated != 0 and
            failure.error_name_len != abi.failure_error_name_capacity) or
        (failure.error_name_truncated == 0 and
            stableErrorNameHash(failure.errorName()) != failure.error_name_hash) or
        !std.mem.eql(
            u8,
            failure.error_name[failure.error_name_len..],
            zero_name[failure.error_name_len..],
        ))
    {
        return error.InvalidBoundaryFailureIdentity;
    }
}

fn stableErrorNameHash(name: []const u8) u64 {
    var hash: u64 = 14_695_981_039_346_656_037;
    for (name) |byte| {
        hash ^= byte;
        hash *%= 1_099_511_628_211;
    }
    return hash;
}

/// Consumer-owned relay for callbacks invoked across a provider boundary.
/// The ABI sees only a protocol sentinel so it can unwind; the originating
/// consumer receives the exact error value after the provider returns.
pub const CallbackErrorRelay = struct {
    exact_error: ?anyerror = null,

    pub fn capture(self: *CallbackErrorRelay, err: anyerror) abi.Status {
        if (self.exact_error == null) self.exact_error = err;
        return .storage_kernel_callback_failed;
    }

    pub fn finish(self: *const CallbackErrorRelay, provider_status: abi.Status) !void {
        if (self.exact_error) |err| return err;
        return statusToError(provider_status);
    }
};

fn hasRegisteredIdentity(status: abi.Status) bool {
    return registeredError(status) != null;
}

pub fn validateForTest() !void {
    @setEvalBranchQuota(100_000);
    // Execute the audit as loops. Expanding every mapping and pair into
    // separate checks produces quadratic-size IR and makes LLVM optimization
    // dominate compilation of the linked owner tests as the registry grows.
    for (mappings) |mapping| {
        try std.testing.expectEqual(mapping.status, statusFromError(mapping.err));
        try std.testing.expectError(mapping.err, statusToError(mapping.status));
    }
    try std.testing.expectEqual(abi.Status.internal, statusFromError(error.UnregisteredKernelError));
    try std.testing.expectError(error.StorageKernelFailure, statusToError(.internal));
    try statusToError(.ok);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, statusToError(.backup_integrity));
    for ([_]abi.Status{ .ok, .internal, .backup_integrity }) |sentinel| {
        try std.testing.expect(!hasRegisteredIdentity(sentinel));
    }

    // Adding a Status without adding its inverse mapping must break this test.
    // The three exceptions are protocol sentinels rather than domain-error
    // identities: success, the ABI-27 compatibility status, and the explicit
    // unexpected-provider-failure sentinel.
    for (std.meta.tags(abi.Status)) |status| {
        if (status == .ok or status == .backup_integrity or status == .internal) continue;
        try std.testing.expect(hasRegisteredIdentity(status));
    }

    for (mappings, 0..) |lhs, i| {
        for (mappings[i + 1 ..]) |rhs| {
            try std.testing.expect(lhs.status != rhs.status);
            try std.testing.expect(lhs.err != rhs.err);
        }
    }

    const declared = failureFromError(error.HAReadOnlyStandby, .storage_owner, 7, 41);
    try std.testing.expectEqual(abi.Status.ha_read_only_standby, declared.status);
    try std.testing.expectEqual(abi.FailureBoundary.storage_owner, declared.boundary);
    try std.testing.expectEqual(@as(u32, 7), declared.boundary_version);
    try std.testing.expectEqual(@as(u32, 41), declared.operation);
    try std.testing.expectEqualStrings("HAReadOnlyStandby", declared.errorName());
    try std.testing.expectEqual(@as(u8, 0), declared.error_name_truncated);
    try std.testing.expect(declared.error_name_hash != 0);
    try std.testing.expectError(error.HAReadOnlyStandby, statusToError(declared.status));

    const inference_config = failureFromError(
        error.InvalidInferenceModelCacheConfig,
        .inference_runtime,
        abi.abi_version,
        1,
    );
    try std.testing.expectEqual(
        abi.Status.invalid_inference_model_cache_config,
        inference_config.status,
    );
    try std.testing.expectEqual(abi.FailureBoundary.inference_runtime, inference_config.boundary);
    try std.testing.expectEqualStrings("InvalidInferenceModelCacheConfig", inference_config.errorName());
    try validateFailureEnvelope(inference_config.status, &inference_config, abi.abi_version);
    try std.testing.expectError(
        error.InvalidInferenceModelCacheConfig,
        statusToError(inference_config.status),
    );

    const defect = failureFromError(error.UnregisteredProviderDefect, .local_query, 8, 42);
    try std.testing.expectEqual(abi.Status.internal, defect.status);
    try std.testing.expectEqualStrings("UnregisteredProviderDefect", defect.errorName());
    try std.testing.expectError(error.StorageKernelFailure, statusToError(defect.status));

    try validateFailureEnvelope(declared.status, &declared, 7);
    try validateFailureEnvelope(defect.status, &defect, 8);
    const success: abi.FailureIdentity = .{};
    try validateFailureEnvelope(.ok, &success, abi.abi_version);
    try validateFailureEnvelope(.ok, &success, abi.abi_version + 1);
    var mismatched = declared;
    mismatched.status = .busy;
    try std.testing.expectError(
        error.InvalidBoundaryFailureIdentity,
        validateFailureEnvelope(.ha_read_only_standby, &mismatched, 7),
    );
    try std.testing.expectError(
        error.InvalidBoundaryFailureIdentity,
        validateFailureEnvelope(.ok, &declared, 7),
    );
    var corrupted_hash = declared;
    corrupted_hash.error_name_hash +%= 1;
    try std.testing.expectError(
        error.InvalidBoundaryFailureIdentity,
        validateFailureEnvelope(.ha_read_only_standby, &corrupted_hash, 7),
    );
    var noncanonical_success: abi.FailureIdentity = .{};
    noncanonical_success.error_name[0] = 'x';
    try std.testing.expectError(
        error.InvalidBoundaryFailureIdentity,
        validateFailureEnvelope(.ok, &noncanonical_success, abi.abi_version),
    );
    var noncanonical_failure = declared;
    noncanonical_failure.error_name[noncanonical_failure.error_name_len] = 'x';
    try std.testing.expectError(
        error.InvalidBoundaryFailureIdentity,
        validateFailureEnvelope(.ha_read_only_standby, &noncanonical_failure, 7),
    );
    var oversized_name = declared;
    oversized_name.error_name_len = abi.failure_error_name_capacity + 1;
    try std.testing.expectError(
        error.InvalidBoundaryFailureIdentity,
        validateFailureEnvelope(.ha_read_only_standby, &oversized_name, 7),
    );

    var relay = CallbackErrorRelay{};
    try std.testing.expectEqual(
        abi.Status.storage_kernel_callback_failed,
        relay.capture(error.CallbackReadOnly),
    );
    _ = relay.capture(error.LaterCallbackFailure);
    try std.testing.expectError(error.CallbackReadOnly, relay.finish(.storage_kernel_callback_failed));
    try std.testing.expectError(error.CallbackReadOnly, relay.finish(.ha_read_only_standby));
}

test "native private index control errors retain distinct compiled identities" {
    const errors = [_]anyerror{
        error.ImmutableRelationalIndexDefinitionConflict,
        error.InvalidIndexPublicationCandidate,
        error.InvalidPrivateIndexCancellation,
        error.InvalidPrivateIndexClaimInventory,
        error.InvalidPrivateIndexClaimReceipt,
        error.IndexOwnerReceiptChanged,
        error.InvalidPrivateIndexInputs,
        error.InvalidPrivateIndexNativeReceipt,
        error.InvalidPrivateIndexOwnerJob,
        error.InvalidRelationalIndexProgress,
        error.MissingRelationalIndexDefinitions,
        error.PrivateIndexCancellationPending,
        error.PrivateIndexCancellationRequired,
        error.PrivateIndexJobRequired,
        error.PrivateIndexOwnerJobChanged,
        error.PrivateIndexRootRecoveryRequired,
        error.InvalidRelationalIndexBudget,
        error.PrivateIndexClaimBacklogFull,
        error.PrivateIndexPublicationCanceled,
        error.PrivateIndexPublicationRequired,
        error.RelationalIndexCatalogSchemaMismatch,
    };
    for (errors) |expected| {
        const status = statusFromError(expected);
        try std.testing.expect(status != .internal);
        try std.testing.expectError(expected, statusToError(status));
        const failure = failureFromError(expected, .storage_owner, abi.abi_version, 14);
        try validateFailureEnvelope(status, &failure, abi.abi_version);
        try std.testing.expectEqualStrings(@errorName(expected), failure.errorName());
    }
}

test "index publication unsupported owner stays definite across compiled runtime boundaries" {
    const status = statusFromError(error.UnsupportedNativeIndexOwner);
    try std.testing.expectEqual(abi.Status.unsupported_native_index_owner, status);
    try std.testing.expectError(error.UnsupportedNativeIndexOwner, statusToError(status));
    const failure = failureFromError(error.UnsupportedNativeIndexOwner, .storage_owner, abi.abi_version, 23);
    try validateFailureEnvelope(status, &failure, abi.abi_version);
    try std.testing.expectEqualStrings("UnsupportedNativeIndexOwner", failure.errorName());
}

test "sequence catalog native checkpoint requirement is not an opaque provider failure" {
    const failure = failureFromError(error.SequenceCatalogStateRequired, .storage_owner, abi.abi_version, 23);
    try std.testing.expectEqual(abi.Status.sequence_catalog_state_required, failure.status);
    try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
    try std.testing.expectError(error.SequenceCatalogStateRequired, statusToError(failure.status));
    try std.testing.expectEqualStrings("SequenceCatalogStateRequired", failure.errorName());
}

test "standby seed refusals preserve reader compatibility and materialization authority failures" {
    const cases = [_]struct { cause: anyerror, status: Status, code: u32 }{
        .{ .cause = error.ArtifactJournalFormatUpgradeRequired, .status = .artifact_journal_format_upgrade_required, .code = 1256 },
        .{ .cause = error.MaterializedAuthorityMismatch, .status = .materialized_authority_mismatch, .code = 1257 },
    };
    for (cases) |case| {
        const failure = failureFromError(case.cause, .storage_owner, abi.abi_version, 23);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expectEqual(case.status, failure.status);
        try std.testing.expectEqual(case.code, @backingInt(failure.status));
        try std.testing.expectError(case.cause, statusToError(failure.status));
    }
}

test "seed replica policy mismatch survives compiled runtime boundaries" {
    try std.testing.expectEqual(abi.Status.seed_replica_policy_mismatch, statusFromError(error.SeedReplicaPolicyMismatch));
    try std.testing.expectError(error.SeedReplicaPolicyMismatch, statusToError(.seed_replica_policy_mismatch));
}

test "registered storage-kernel errors are unique and round trip without losing identity" {
    try std.testing.expectEqual(@as(u32, 102), abi.abi_version);
    const superseded = failureFromError(error.NativeSnapshotSuperseded, .storage_owner, abi.abi_version, 23);
    try validateFailureEnvelope(superseded.status, &superseded, abi.abi_version);
    try std.testing.expectError(error.InvalidBoundaryFailureIdentity, validateFailureEnvelope(superseded.status, &superseded, 101));
    try std.testing.expectEqual(@as(u32, 1254), @backingInt(superseded.status));
    try std.testing.expectError(error.NativeSnapshotSuperseded, statusToError(superseded.status));
    const fenced = failureFromError(error.PrimaryFenced, .storage_owner, abi.abi_version, 23);
    try validateFailureEnvelope(fenced.status, &fenced, abi.abi_version);
    try std.testing.expectEqual(@as(u32, 1245), @backingInt(fenced.status));
    try std.testing.expectError(error.PrimaryFenced, statusToError(fenced.status));
    try std.testing.expectError(error.HAFencedPrimary, statusToError(.ha_fenced_primary));
    const budget = failureFromError(error.BackupSealWalBudgetExceeded, .storage_owner, abi.abi_version, 23);
    try validateFailureEnvelope(budget.status, &budget, abi.abi_version);
    try std.testing.expectEqual(@as(u32, 1244), @backingInt(budget.status));
    try std.testing.expectError(error.BackupSealWalBudgetExceeded, statusToError(budget.status));
    const capacity = failureFromError(error.CapacityUnavailable, .storage_owner, abi.abi_version, 23);
    try validateFailureEnvelope(capacity.status, &capacity, abi.abi_version);
    try std.testing.expectEqual(@as(u32, 1179), @backingInt(abi.Status.checkpoint_policy_already_activated));
    try std.testing.expectEqual(@as(u32, 1221), @backingInt(capacity.status));
    const inference = failureFromError(error.InferenceCapacityUnavailable, .storage_owner, abi.abi_version, 23);
    try validateFailureEnvelope(inference.status, &inference, abi.abi_version);
    try std.testing.expectEqual(@as(u32, 1161), @backingInt(inference.status));
    try std.testing.expectError(error.InferenceCapacityUnavailable, statusToError(inference.status));
    try std.testing.expectError(error.CapacityUnavailable, statusToError(capacity.status));
    for ([_]anyerror{ error.InvalidDocumentCheckpoint, error.TooManyActiveJobs, error.SqlDatabaseInUse, error.ScopeRetirementChanged, error.InvalidScopeRetirement, error.SequenceAdmissionConflict, error.InvalidTableRetirementManifest, error.ExtensionOwnedObject, error.UnsupportedSqlShape }) |err| {
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 23);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expectError(err, statusToError(failure.status));
    }
    // Catalog admission must retain its definite pre-proposal lifecycle
    // conflict across the compiled owner, rather than report an internal
    // failure or invite replay of an allegedly ambiguous mutation.
    const transition = failureFromError(error.TableTransitionActive, .storage_owner, abi.abi_version, 23);
    try std.testing.expectEqual(abi.Status.table_transition_active, transition.status);
    try validateFailureEnvelope(transition.status, &transition, abi.abi_version);
    try std.testing.expectError(error.TableTransitionActive, statusToError(transition.status));
    try std.testing.expectEqual(abi.Status.sql_invalid_power_argument, statusFromError(error.SqlInvalidPowerArgument));
    try std.testing.expectError(error.SqlInvalidPowerArgument, statusToError(.sql_invalid_power_argument));
    // Typed occupancy is a publication precondition, not an undeclared
    // provider defect or proof of an uncertain admitted mutation.
    const occupancy = failureFromError(error.CatalogOccupancyNotReady, .storage_owner, abi.abi_version, 23);
    try std.testing.expectEqual(abi.Status.catalog_occupancy_not_ready, occupancy.status);
    try validateFailureEnvelope(occupancy.status, &occupancy, abi.abi_version);
    try std.testing.expectError(error.CatalogOccupancyNotReady, statusToError(occupancy.status));
    // A stale FK attachment must remain a semantic rejection across the
    // storage-owner ABI. Collapsing it to StorageKernelFailure can poison a
    // replicated apply entry and stall every later proposal on that owner.
    const retired = failureFromError(error.GenerationRetired, .storage_owner, abi.abi_version, 23);
    try std.testing.expectEqual(abi.Status.generation_retired, retired.status);
    try validateFailureEnvelope(retired.status, &retired, abi.abi_version);
    try std.testing.expectError(error.GenerationRetired, statusToError(retired.status));
    try std.testing.expectEqual(abi.Status.initial_child_provision_already_committed, statusFromError(error.InitialChildProvisionAlreadyCommitted));
    try std.testing.expectError(error.InitialChildProvisionAlreadyCommitted, statusToError(.initial_child_provision_already_committed));
    // A newly created/rebuilt ANN index has no serving generation yet. This
    // expected state must survive both compiled query boundaries as a retry,
    // rather than becoming an unregistered StorageKernelFailure (HTTP 500).
    try std.testing.expectEqual(abi.Status.index_rebuilding, statusFromError(error.IndexRebuilding));
    try std.testing.expectError(error.IndexRebuilding, statusToError(.index_rebuilding));
    // A fixed rewrite source row that violates the target layout must reach
    // restore validation as its exact error, not generic kernel pressure.
    try std.testing.expectEqual(abi.Status.invalid_relational_row, statusFromError(error.InvalidRelationalRow));
    try std.testing.expectError(error.InvalidRelationalRow, statusToError(.invalid_relational_row));
    try std.testing.expectEqual(abi.Status.relational_check_violation, statusFromError(error.RelationalCheckViolation));
    try std.testing.expectError(error.RelationalCheckViolation, statusToError(.relational_check_violation));
    try validateForTest();
}

test "index readiness survives the local query and storage owner boundary" {
    for ([_]anyerror{ error.IndexRebuilding, error.IncompletePublishedSnapshot }) |expected| {
        // The local query provider reports readiness through the storage
        // owner before the serving callback can return a retryable response.
        const failure = failureFromError(expected, .local_query, abi.abi_version, 4);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        const transported = blk: {
            statusToError(failure.status) catch |err| break :blk err;
            return error.ExpectedReadinessFailure;
        };
        try std.testing.expectEqual(expected, transported);
    }
}

test "hierarchy cursor conflicts survive local query and storage owner boundaries" {
    for ([_]abi.FailureBoundary{ .local_query, .storage_owner }) |boundary| {
        const failure = failureFromError(error.HierarchyCursorStale, boundary, abi.abi_version, 4);
        try std.testing.expectEqual(abi.Status.hierarchy_cursor_stale, failure.status);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expectError(error.HierarchyCursorStale, statusToError(failure.status));
    }
}

test "committed visibility outcomes survive the storage owner boundary" {
    for ([_]anyerror{
        error.EnrichmentRetryInProgress,
        error.EnrichmentWaitCanceled,
        error.EnrichmentWaitTimeout,
        error.EnrichmentWorkerFailed,
        error.CommitVisibilityNotSatisfied,
        error.CommitPropagationIncomplete,
    }) |err| {
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try std.testing.expect(failure.status != .internal);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expectError(err, statusToError(failure.status));
        try std.testing.expectEqualStrings(@errorName(err), failure.errorName());
    }
}

test "schema owner observation preserves exact conflict and runtime recovery failures" {
    for ([_]anyerror{
        error.InvalidSchemaOwnerControl,
        error.InvalidSchemaValidationPageCommand,
        error.InvalidNullabilityReplay,
        error.SchemaValidationCanceled,
        error.SchemaValidationNotReady,
        error.SchemaValidationPublicationRequired,
        error.SchemaValidationCancellationRequired,
        error.InvalidOrderedApplyReceipt,
        error.ConflictingOrderedApplyReceipt,
        error.InvalidSchemaValidationJob,
        error.SchemaValidationJobChanged,
        error.SchemaValidationJobRequired,
        error.SchemaValidationRuntimeRecoveryRequired,
        error.InvalidNativeBackupOrigin,
        error.NativeBackupOriginMismatch,
        error.NativeBackupRestoreKeyringUnavailable,
        error.InvalidArtifactKey,
        error.ArtifactKeyRequired,
        error.ArtifactStoreReadOnly,
    }) |err| {
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try std.testing.expect(failure.status != .internal);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expectError(err, statusToError(failure.status));
        try std.testing.expectEqualStrings(@errorName(err), failure.errorName());
    }
}

test "external lake evaluation limits survive the compiled query owner boundary" {
    const failure = failureFromError(error.DecisionLimitExceeded, .local_query, abi.abi_version, 4);
    try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
    try std.testing.expectError(error.DecisionLimitExceeded, statusToError(failure.status));
    try std.testing.expectEqualStrings("DecisionLimitExceeded", failure.errorName());
}

test "logical value query policy errors retain identity across compiled storage boundaries" {
    inline for (.{ error.ValueSearchRequiresScan, error.ValueSearchLimitExceeded }) |err| {
        try std.testing.expect(statusFromError(err) != .internal);
        try std.testing.expectError(err, statusToError(statusFromError(err)));
    }
}

test "graph start identity requirement survives the compiled query boundary" {
    const failure = failureFromError(error.GraphStartIdentityRequired, .local_query, abi.abi_version, 4);
    try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
    try std.testing.expectError(error.GraphStartIdentityRequired, statusToError(failure.status));
    try std.testing.expectEqualStrings("GraphStartIdentityRequired", failure.errorName());
}

test "logical value exact sort rejection survives both compiled query boundaries" {
    for ([_]abi.FailureBoundary{ .storage_owner, .local_query }) |boundary| {
        const failure = failureFromError(error.UnsupportedExactSort, boundary, abi.abi_version, 4);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expect(failure.status != .internal);
        try std.testing.expectError(error.UnsupportedExactSort, statusToError(failure.status));
        try std.testing.expectEqualStrings("UnsupportedExactSort", failure.errorName());
    }
}

test "materialized view write rejection survives the compiled storage owner boundary" {
    try std.testing.expectEqual(abi.Status.materialized_view_read_only, statusFromError(error.MaterializedViewReadOnly));
    try std.testing.expectError(error.MaterializedViewReadOnly, statusToError(.materialized_view_read_only));
}

test "catalog object annotation namespace diagnostics retain exact identity across compiled boundaries" {
    for ([_]anyerror{ error.SqlIndexAlreadyExists, error.SqlConstraintAlreadyExists, error.SqlIndexNotFound, error.SqlConstraintNotFound, error.CatalogGenerationExhausted }) |err| {
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expect(failure.status != .internal);
        try std.testing.expectError(err, statusToError(failure.status));
        try std.testing.expectEqualStrings(@errorName(err), failure.errorName());
    }
}

test "reader failures and scoped GCS failures retain exact storage boundary identity" {
    inline for (.{ error.ReadRequestTimeout, error.ReadExecutionTimeout, error.ReadModelLoadTimeout, error.InferenceCapacityUnavailable, error.ReadTransientFailure, error.ReadRequestFailed, error.InvalidGcsUrl, error.GcsConnectionNotFoundOrOutOfScope, error.AmbiguousGcsConnection, error.InvalidConnectionCredentials, error.InvalidAzureUrl, error.AzureConnectionNotFoundOrOutOfScope, error.AmbiguousAzureConnection }) |expected| {
        const failure = failureFromError(expected, .storage_owner, abi.abi_version, 4);
        try std.testing.expect(failure.status != .internal);
        try validateFailureEnvelope(failure.status, &failure, abi.abi_version);
        try std.testing.expectError(expected, statusToError(failure.status));
    }
}

test "native locking control failures preserve exact stable identities" {
    inline for (.{ error.RaftApplyWriterUnavailable, error.InvalidLockClass, error.InvalidLockEffect, error.InvalidLockOwner, error.InvalidLockRecord, error.InvalidLockResource, error.InvalidLockScope, error.LockEffectChanged, error.LockEffectExpired, error.LockEffectOutOfOrder, error.LockLimitExceeded, error.LockOwnerBusy, error.LockOwnerChanged, error.LockOwnerNotRegistered, error.LockPlanLimitExceeded }) |err| {
        const transported = statusFromError(err);
        try std.testing.expect(transported != .internal);
        try std.testing.expectError(err, statusToError(transported));
    }
}

test "SQL prepared durability refusal retains its semantic runtime identity" {
    const encoded = statusFromError(error.SqlPreparedDurabilityUnavailable);
    try std.testing.expectEqual(abi.Status.sql_prepared_durability_unavailable, encoded);
    try std.testing.expectError(error.SqlPreparedDurabilityUnavailable, statusToError(encoded));
}

test "graph preparation errors retain semantic wire identity across compiled receivers" {
    const status = statusFromError(error.InvalidPreparedGraphEffects);
    try std.testing.expectEqual(abi.Status.invalid_prepared_graph_effects, status);
    try std.testing.expectError(error.InvalidPreparedGraphEffects, statusToError(status));
}

test "native decision uncertainty retains its exact shared runtime identity" {
    const status = statusFromError(error.CommitDecisionUnknown);
    try std.testing.expectEqual(abi.Status.commit_decision_unknown, status);
    try std.testing.expectEqual(@as(u32, 1055), @backingInt(status));
    try std.testing.expectError(error.CommitDecisionUnknown, statusToError(status));
    var failure = failureFromError(error.CommitDecisionUnknown, .storage_owner, abi.abi_version, 1);
    try validateFailureEnvelope(status, &failure, abi.abi_version);
    try std.testing.expectEqualStrings("CommitDecisionUnknown", failure.errorName());
    failure.boundary_version = 89;
    try std.testing.expectError(error.InvalidBoundaryFailureIdentity, validateFailureEnvelope(status, &failure, abi.abi_version));
}

test "privacy committed Raft contention survives the active storage owner ABI" {
    for ([_]anyerror{ error.WriterLocked, error.RaftApplyWriterUnavailable }) |err| {
        const value = statusFromError(err);
        try std.testing.expect(value != .internal);
        try std.testing.expectError(err, statusToError(value));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try validateFailureEnvelope(value, &failure, abi.abi_version);
        try std.testing.expectEqualStrings(@errorName(err), failure.errorName());
    }
    try std.testing.expect(statusFromError(error.WriterLocked) != statusFromError(error.RaftApplyWriterUnavailable));
    try std.testing.expectEqual(@as(u32, 848), @backingInt(statusFromError(error.RaftApplyWriterUnavailable)));
}

// Invalid membership remains a protocol refusal across the owner boundary.
test "external terminal ACK preserves invalid participant failure identity" {
    const value = statusFromError(error.InvalidParticipant);
    try std.testing.expectEqual(abi.Status.invalid_participant, value);
    try std.testing.expectEqual(@as(u32, 1056), @backingInt(value));
    try std.testing.expectError(error.InvalidParticipant, statusToError(value));
    var failure = failureFromError(error.InvalidParticipant, .storage_owner, abi.abi_version, 1);
    try validateFailureEnvelope(value, &failure, abi.abi_version);
    try std.testing.expectEqualStrings("InvalidParticipant", failure.errorName());
    failure.boundary_version = abi.abi_version - 1;
    try std.testing.expectError(error.InvalidBoundaryFailureIdentity, validateFailureEnvelope(value, &failure, abi.abi_version));
}

test "SQL extension lifecycle boundary identities retain exact rejections" {
    const errors = [_]anyerror{ error.CatalogRevisionExhausted, error.DuplicateSqlExtensionExport, error.DuplicateSqlExtensionVersion, error.InconsistentSqlExtensionControl, error.InvalidPackageDigest, error.InvalidSqlExtensionArtifact, error.InvalidSqlExtensionControl, error.InvalidSqlExtensionDependency, error.InvalidSqlExtensionRecord, error.InvalidSqlExtensionRuntime, error.InvalidSqlExtensionPackageMutation, error.DuplicateSqlExtensionControl, error.SqlDependentExtensionObject, error.SqlDuplicateExtension, error.SqlDuplicateFunction, error.SqlExtensionControlConflict, error.SqlExtensionDependencyCycle, error.SqlExtensionPromotionNonceConflict, error.SqlExtensionSchemaMismatch, error.SqlExtensionUnavailable, error.SqlExtensionUpdatePathUnavailable, error.SqlExtensionVersionUnavailable, error.SqlFunctionReturnTypeChanged, error.SqlRequiredExtensionNotInstalled, error.SqlUndefinedExtension, error.UnsupportedSqlExtensionObject, error.SqlExtensionOwnedObject, error.DuplicateShapeName, error.GeneratedArtifactShapeRequired, error.NoSupportedScopes, error.ScopeMustNotNameTable, error.UnknownShapeReference, error.UnsupportedManifestApiVersion, error.UnsupportedPackageKind };
    const expected = [_]u32{ 1057, 1058, 1059, 1060, 1061, 1062, 1063, 1064, 1065, 1066, 1067, 1068, 1069, 1070, 1071, 1072, 1073, 1074, 1075, 1076, 1077, 1078, 1079, 1080, 1081, 1082, 1083, 1084, 1085, 1086, 1087, 1088, 1089, 1090 };
    for (errors, expected) |err, ordinal| {
        const status = statusFromError(err);
        try std.testing.expectEqual(@as(u32, @intCast(ordinal)), @backingInt(status));
        try std.testing.expectError(err, statusToError(status));
    }
}

test "ordered merge identity failures survive owner callbacks without a generic retry" {
    const errors = [_]anyerror{ error.InvalidDocIdentity, error.InvalidDocIdentityNamespace, error.InvalidVisibilityChunk, error.InvalidVisibilityDeletedChunk, error.InvalidVisibilityManifest, error.CorruptReplayMetadata };
    for (errors, 1226..) |err, number| {
        const wire = statusFromError(err);
        try std.testing.expectEqual(@as(u32, @intCast(number)), @backingInt(wire));
        try std.testing.expectError(err, statusToError(wire));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 17);
        try validateFailureEnvelope(wire, &failure, abi.abi_version);
    }
}

test "recorded duplicate-key refusal stays distinct from a raw storage error" {
    const recorded = statusFromError(error.TimelineUniqueConstraintViolation);
    try std.testing.expectEqual(@as(u32, 1253), @backingInt(recorded));
    try std.testing.expect(recorded != statusFromError(error.UniqueConstraintViolation));
    try std.testing.expectError(error.TimelineUniqueConstraintViolation, statusToError(recorded));
}

test "ordered policy rejections retain distinct identities across the storage owner boundary" {
    const errors = [_]anyerror{
        error.TimelineRowPolicyDenied,
        error.TimelineRowPolicyAuthenticationRequired,
        error.TimelineRowPolicyCatalogChanged,
        error.TimelineRowPolicyForbidden,
        error.TimelineRowPolicyMutationUnsupported,
        error.TimelineRowPolicyUnsupported,
    };
    for (errors, 1246..) |err, number| {
        const wire = statusFromError(err);
        try std.testing.expectEqual(@as(u32, @intCast(number)), @backingInt(wire));
        try std.testing.expectError(err, statusToError(wire));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 17);
        try validateFailureEnvelope(wire, &failure, abi.abi_version);
    }
}

test "ordered DAG rejections retain distinct identities across the storage owner boundary" {
    const errors = [_]anyerror{
        error.TimelineDagCycle,
        error.TimelineDagCapacity,
        error.TimelineDagNotReady,
        error.TimelineDagOwnerChanged,
        error.TimelineDagRevisionChanged,
        error.TimelineDagBusy,
        error.TimelineDagAttemptConflict,
        error.TimelineDagInvalidMutation,
    };
    for (errors, 1232..) |err, number| {
        const wire = statusFromError(err);
        try std.testing.expectEqual(@as(u32, @intCast(number)), @backingInt(wire));
        try std.testing.expectError(err, statusToError(wire));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 17);
        try validateFailureEnvelope(wire, &failure, abi.abi_version);
    }
}

test "document job failures retain distinct semantic identities at the compiled boundary" {
    try std.testing.expectEqual(@as(u32, 839), @backingInt(statusFromError(error.InvalidDocumentCheckpoint)));
    try std.testing.expectEqual(@as(u32, 840), @backingInt(statusFromError(error.TooManyActiveJobs)));
    try std.testing.expectEqual(@as(u32, 842), @backingInt(statusFromError(error.ReadTransientFailure)));
    try std.testing.expectEqual(@as(u32, 847), @backingInt(statusFromError(error.InvalidConnectionCredentials)));
    try std.testing.expectEqual(@as(u32, 849), @backingInt(statusFromError(error.CypherAggregateScope)));
    try std.testing.expectError(error.InvalidDocumentCheckpoint, statusToError(.invalid_document_checkpoint));
    try std.testing.expectError(error.TooManyActiveJobs, statusToError(.too_many_active_jobs));
}

test "storage owner lease admission retains its independent stable identity" {
    const err = error.StorageOwnerAdmissionPending;
    const value = statusFromError(err);
    try std.testing.expectEqual(@as(u32, 913), @backingInt(value));
    try std.testing.expectError(err, statusToError(value));
    try std.testing.expect(value != statusFromError(error.RaftApplyWriterUnavailable));
    const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
    try validateFailureEnvelope(value, &failure, abi.abi_version);
    try std.testing.expectEqualStrings(@errorName(err), failure.errorName());
}

test "encrypted restore cancellation survives the metadata owner boundary" {
    const err = error.RestoreJobFenced;
    const value = statusFromError(err);
    try std.testing.expectEqual(@as(u32, 1184), @backingInt(value));
    try std.testing.expectError(err, statusToError(value));
}

test "snapshot rejection identities survive the storage owner boundary" {
    inline for (.{ error.InvalidSnapshot, error.SnapshotRangeMismatch }, 1196..) |err, code| {
        const value = statusFromError(err);
        try std.testing.expectEqual(@as(u32, code), @backingInt(value));
        try std.testing.expectError(err, statusToError(value));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try validateFailureEnvelope(value, &failure, abi.abi_version);
    }
}

test "context host grants and source failures survive the storage owner boundary" {
    inline for (.{
        error.StoredDestinationAuthorizationMissing,
        error.StoredDestinationAuthorizationInvalid,
        error.StoredDestinationAuthorizationRevoked,
        error.StoredDestinationCredentialUnsupported,
        error.ContextBudgetExceeded,
        error.ContextDependencyNotOwner,
        error.ContextDependentUnavailable,
        error.ContextSearchUnavailable,
        error.ContextSourceFeedbackCycle,
        error.ContextSourceTableUnavailable,
        error.InvalidContextSourcesConfig,
        error.InvalidDependencyState,
        error.UnknownContextSourceTable,
        error.UnsupportedContextPredicate,
    }, 1198..) |err, code| {
        const value = statusFromError(err);
        try std.testing.expectEqual(@as(u32, code), @backingInt(value));
        try std.testing.expectError(err, statusToError(value));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try validateFailureEnvelope(value, &failure, abi.abi_version);
    }
}

test "managed checkpoint reopen rejections survive the storage owner boundary" {
    inline for (.{ error.InvalidProtectedFieldPolicy, error.InvalidReplicaState, error.InvalidEncryptedBackup }, 1212..) |err, code| {
        const value = statusFromError(err);
        try std.testing.expectEqual(@as(u32, code), @backingInt(value));
        try std.testing.expectError(err, statusToError(value));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try validateFailureEnvelope(value, &failure, abi.abi_version);
    }
}

test "unsupported graph node filter survives the storage boundary" {
    try std.testing.expectError(error.UnsupportedNodeFilterQuery, statusToError(statusFromError(error.UnsupportedNodeFilterQuery)));
}

test "descriptor pressure preserves actionable identities across storage owners" {
    inline for (.{ error.ProcessFdQuotaExceeded, error.SystemFdQuotaExceeded, error.PersistentDescriptorAdmissionExhausted, error.StorageDescriptorPressure, error.LiteRetirementBacklogExceeded }) |err| {
        const value = statusFromError(err);
        try std.testing.expect(value != .internal);
        try std.testing.expectError(err, statusToError(value));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try validateFailureEnvelope(value, &failure, abi.abi_version);
        try std.testing.expectEqualStrings(@errorName(err), failure.errorName());
    }
}

test "source plan failures preserve exact opaque owner identities" {
    inline for (.{ error.InvalidSourcePlanWire, error.InvalidSourceAdmission, error.SourceAdmissionCorrupt, error.SourceReceiptExpired, error.SourcePendingWork, error.SourcePayloadConflict, error.SourceAdmissionBackpressure, error.InvalidTxnRecord, error.SourceOutcomeUnresolved, error.UnsupportedBatchProtocolVersion, error.SourceCheckpointConflict, error.SourceTransactionIdentityConflict, error.SourceAlreadyCommitted }) |err| {
        const value = statusFromError(err);
        try std.testing.expect(value != .internal);
        try std.testing.expectError(err, statusToError(value));
        const failure = failureFromError(err, .storage_owner, abi.abi_version, 1);
        try validateFailureEnvelope(value, &failure, abi.abi_version);
        try std.testing.expectEqualStrings(@errorName(err), failure.errorName());
    }
    try std.testing.expectEqual(@as(u32, 935), @backingInt(statusFromError(error.InvalidSourcePlanWire)));
    try std.testing.expectEqual(@as(u32, 943), @backingInt(statusFromError(error.SourceOutcomeUnresolved)));
    try std.testing.expectEqual(@as(u32, 944), @backingInt(statusFromError(error.UnsupportedBatchProtocolVersion)));
    try std.testing.expectEqual(@as(u32, 945), @backingInt(statusFromError(error.SourceCheckpointConflict)));
    try std.testing.expectEqual(@as(u32, 946), @backingInt(statusFromError(error.SourceTransactionIdentityConflict)));
    try std.testing.expectEqual(@as(u32, 947), @backingInt(statusFromError(error.SourceAlreadyCommitted)));
}

test "invalid manifest survives the storage owner boundary" {
    const failure = failureFromError(error.InvalidManifest, .storage_owner, abi.abi_version, 0);
    try std.testing.expectEqual(@as(u32, 1157), @backingInt(failure.status));
    try std.testing.expectError(error.InvalidManifest, statusToError(failure.status));
}

test "unsupported SQL shape remains distinct from invalid manifest" {
    const failure = failureFromError(error.UnsupportedSqlShape, .storage_owner, abi.abi_version, 0);
    try std.testing.expectEqual(@as(u32, 1162), @backingInt(failure.status));
    try std.testing.expectError(error.UnsupportedSqlShape, statusToError(failure.status));
}
