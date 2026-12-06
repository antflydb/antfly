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

//! Metadata domain and control-plane types without the command runtime entry.

pub const storage = @import("storage/mod.zig");
pub const api = @import("api.zig");
pub const admin_read_operations = @import("admin_read_operations.zig");
pub const admin_mutation_operations = @import("admin_mutation_operations.zig");
pub const extension_operations = @import("extension_operations.zig");
pub const node_operations = @import("node_operations.zig");
pub const table_operations = @import("table_operations.zig");
pub const authority = @import("authority.zig");
pub const incarnation = @import("antfly_local_sources").metadata_incarnation;
pub const admin = @import("admin.zig");
pub const http_routes = @import("http_routes.zig");
pub const http_server = @import("http_server.zig");
pub const http_client = @import("http_client.zig");
pub const state = @import("state.zig");
pub const table_manager = @import("table_manager.zig");
pub const table_provisioner = @import("table_provisioner.zig");
pub const shard_db_adapter = @import("shard_db_adapter.zig");
pub const store_observer = @import("store_observer.zig");
pub const reconcile_lease = @import("reconcile_lease.zig");
pub const reallocation_request = @import("reallocation_request.zig");
pub const reconciler = @import("reconciler.zig");
pub const control_loop = @import("control_loop.zig");
pub const transition_state = @import("transition_state.zig");
pub const topology_protocol = @import("topology_protocol.zig");
pub const transition_actions = @import("transition_actions.zig");
pub const transition_controller = @import("transition_controller.zig");
pub const transition_driver = @import("transition_driver.zig");

pub const ApplyStore = storage.ApplyStore;
pub const RaftApplyStore = ApplyStore;
pub const ApplyStoreConfig = storage.ApplyStoreConfig;
pub const RaftApplyStoreConfig = ApplyStoreConfig;
pub const AppliedMetadataCheckpoint = storage.AppliedMetadataCheckpoint;
pub const TransitionCommand = storage.TransitionCommand;
pub const encodeTransitionCommand = storage.encodeTransitionCommand;
pub const decodeTransitionCommand = storage.decodeTransitionCommand;
pub const AdminSnapshot = api.AdminSnapshot;
pub const MetadataStatus = api.MetadataStatus;
pub const MetadataClusterIncarnation = incarnation.MetadataClusterIncarnation;
pub const captureAdminSnapshot = api.captureSnapshot;
pub const freeAdminSnapshot = api.freeSnapshot;
pub const ActiveTransitionCounts = admin.ActiveTransitionCounts;
pub const ActiveTransitions = admin.ActiveTransitions;
pub const findAdminTable = admin.findTable;
pub const findAdminRange = admin.findRange;
pub const findAdminStore = admin.findStore;
pub const countActiveAdminTransitions = admin.countActiveTransitions;
pub const listAdminTableRanges = admin.listTableRanges;
pub const listAdminGroupPlacement = admin.listGroupPlacement;
pub const listAdminActiveTransitions = admin.listActiveTransitions;
pub const freeAdminRangeRefs = admin.freeRangeRefs;
pub const freeAdminPlacementRefs = admin.freePlacementRefs;
pub const freeAdminActiveTransitions = admin.freeActiveTransitions;
pub const CapturedCurrentState = state.CapturedCurrentState;
pub const MetadataState = state.MetadataState;
pub const TableRecord = table_manager.TableRecord;
pub const PlacementClass = table_manager.PlacementClass;
pub const RangeRecord = table_manager.RangeRecord;
pub const RestoreIntentIdentity = table_manager.RestoreIntentIdentity;
pub const NodeRecord = table_manager.NodeRecord;
pub const StoreRecord = table_manager.StoreRecord;
pub const GroupStatusReport = table_manager.GroupStatusReport;
pub const StoreStatusReport = table_manager.StoreStatusReport;
pub const RuntimeGroupStatusReport = table_manager.RuntimeGroupStatusReport;
pub const RuntimeEnrichmentStatusReport = table_manager.RuntimeEnrichmentStatusReport;
pub const RuntimeDocIdentityStatusReport = table_manager.RuntimeDocIdentityStatusReport;
pub const RuntimeDocSetPlanningStatusReport = table_manager.RuntimeDocSetPlanningStatusReport;
pub const RuntimeIndexStatusReport = table_manager.RuntimeIndexStatusReport;
pub const RuntimeEmbeddingActivityStatusReport = table_manager.RuntimeEmbeddingActivityStatusReport;
pub const RuntimeIndexSourceReplayStatusReport = table_manager.RuntimeIndexSourceReplayStatusReport;
pub const IndexLifecycleWorkClass = table_manager.IndexLifecycleWorkClass;
pub const IndexRepairStatus = table_manager.IndexRepairStatus;
pub const DenseNativeStoragePhase = table_manager.DenseNativeStoragePhase;
pub const SchemaProgressRecord = table_manager.SchemaProgressRecord;
pub const RestoreProgressRecord = table_manager.RestoreProgressRecord;
pub const ReplicationSourceStatusRecord = table_manager.ReplicationSourceStatusRecord;
pub const CapturedNativeSnapshotPage = table_manager.CapturedNativeSnapshotPage;
pub const ShuffleJoinLeaseRecord = table_manager.ShuffleJoinLeaseRecord;
pub const StoreObservation = store_observer.StoreObservation;
pub const PlacementStatusTag = store_observer.PlacementStatusTag;
pub const PlacementStatus = store_observer.PlacementStatus;
pub const ReconcileLeaseRecord = reconcile_lease.ReconcileLeaseRecord;
pub const ReconcileLeaseState = reconcile_lease.State;
pub const ReconcileLeaseStats = reconcile_lease.Stats;
pub const ReallocationRequestRecord = reallocation_request.ReallocationRequestRecord;
pub const isValidReallocationRequest = reallocation_request.isValid;
pub const applyStoreObservation = store_observer.applyObservation;
pub const applyStoreObservations = store_observer.applyObservations;
pub const classifyStore = store_observer.classifyStore;
pub const SplitIntent = table_manager.SplitIntent;
pub const MergeIntent = table_manager.MergeIntent;
pub const TableManager = table_manager.TableManager;
pub const TableProvisionSummary = table_provisioner.ProvisionSummary;
pub const ReconcileReplicaRootOptions = table_provisioner.ReconcileReplicaRootOptions;
pub const ShardDbAdapter = shard_db_adapter.ShardDbAdapter;
pub const IndexActivationTarget = shard_db_adapter.IndexActivationTarget;
pub const IndexActivationProgress = shard_db_adapter.IndexActivationProgress;
pub const FallbackLocalShardDbAdapter = shard_db_adapter.FallbackLocalShardDbAdapter;
pub const groupDbPathFromReplicaRoot = table_provisioner.groupDbPathFromReplicaRoot;
pub const reconcileReplicaRootTables = table_provisioner.reconcileReplicaRoot;
pub const reconcileReplicaRootTablesWithOptions = table_provisioner.reconcileReplicaRootWithOptions;
pub const parsePlacementClass = table_manager.parsePlacementClass;
pub const placementRoleCompatible = table_manager.placementRoleCompatible;
pub const TransitionKind = transition_state.TransitionKind;
pub const TransitionPhase = transition_state.TransitionPhase;
pub const TransitionTableContract = transition_state.TransitionTableContract;
pub const SplitTransitionRecord = transition_state.SplitTransitionRecord;
pub const MergeTransitionRecord = transition_state.MergeTransitionRecord;
pub const SplitObservation = transition_state.SplitObservation;
pub const MergeObservation = transition_state.MergeObservation;
pub const TransitionRecord = transition_state.TransitionRecord;
pub const TransitionObservation = transition_state.TransitionObservation;
pub const SplitRuntimeObservation = reconciler.SplitRuntimeObservation;
pub const MergeRuntimeObservation = reconciler.MergeRuntimeObservation;
pub const CurrentMetadataState = reconciler.CurrentMetadataState;
pub const PlannedSplitStep = reconciler.PlannedSplitStep;
pub const PlannedMergeStep = reconciler.PlannedMergeStep;
pub const ReconciliationPlan = reconciler.ReconciliationPlan;
pub const Reconciler = reconciler.Reconciler;
pub const ReconcileSummary = control_loop.ReconcileSummary;
pub const MetadataControlLoop = control_loop.MetadataControlLoop;
pub const TransitionAction = transition_actions.TransitionAction;
pub const TransitionDecision = transition_actions.TransitionDecision;
pub const SplitExecutionStateTag = transition_controller.SplitExecutionStateTag;
pub const MergeExecutionStateTag = transition_controller.MergeExecutionStateTag;
pub const SplitExecutionState = transition_controller.SplitExecutionState;
pub const MergeExecutionState = transition_controller.MergeExecutionState;
pub const TransitionController = transition_controller.TransitionController;
pub const MetadataTransitionRuntime = transition_driver.TransitionRuntime;
pub const TransitionStepResult = transition_driver.StepResult;
pub const TransitionDriver = transition_driver.TransitionDriver;
