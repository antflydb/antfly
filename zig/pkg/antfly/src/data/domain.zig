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

//! Data-plane domain types without the command runtime entry point.

pub const storage = @import("storage/mod.zig");
pub const raft_batch = @import("raft_batch.zig");

pub const ApplyStore = storage.ApplyStore;
pub const RaftApplyStore = ApplyStore;
pub const ApplyStoreConfig = storage.ApplyStoreConfig;
pub const RaftApplyStoreConfig = ApplyStoreConfig;
pub const AppliedDataBatch = storage.AppliedDataBatch;
pub const AppliedDataKV = storage.AppliedDataKV;
pub const AppliedDataRange = storage.AppliedDataRange;
pub const DataOperation = storage.DataOperation;
pub const RangeTransitionKind = storage.RangeTransitionKind;
pub const RangeTransitionRole = storage.RangeTransitionRole;
pub const RangeTransitionPhase = storage.RangeTransitionPhase;
pub const SplitTransitionStatus = storage.SplitTransitionStatus;
pub const MergeTransitionStatus = storage.MergeTransitionStatus;
pub const MergeParticipantStatus = storage.MergeParticipantStatus;
pub const MergePairError = storage.MergePairError;
pub const SplitDestination = storage.SplitDestination;
pub const SplitDestinationConfig = storage.SplitDestinationConfig;
pub const MergeCoordinator = storage.MergeCoordinator;
pub const MergeConfig = storage.MergeConfig;
pub const MergeSyncStatus = storage.MergeSyncStatus;
pub const SplitTransitionPhase = storage.SplitTransitionPhase;
pub const SplitSyncCoordinator = storage.SplitSyncCoordinator;
pub const SplitSyncConfig = storage.SplitSyncConfig;
pub const SplitSyncStatus = storage.SplitSyncStatus;
