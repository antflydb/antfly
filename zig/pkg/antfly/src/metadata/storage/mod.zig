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

const storage_source_options = @import("storage_source_options");
pub const apply_store = @import("apply_store.zig");
pub const raft_apply_store = apply_store;
const raft_apply_client = @import("../../storage/metadata_raft_apply_client.zig");
pub const ApplyStore = if (storage_source_options.control_only) raft_apply_client.RaftApplyStore else apply_store.ApplyStore;
pub const RaftApplyStore = ApplyStore;
pub const ApplyStoreConfig = if (storage_source_options.control_only) raft_apply_client.RaftApplyStoreConfig else apply_store.ApplyStoreConfig;
pub const RaftApplyStoreConfig = ApplyStoreConfig;
pub const AppliedMetadataCheckpoint = apply_store.AppliedMetadataCheckpoint;
pub const TransitionCommand = apply_store.TransitionCommand;
pub const ColumnDescriptionCommand = apply_store.ColumnDescriptionCommand;
pub const ObjectDescriptionCommand = apply_store.ObjectDescriptionCommand;
pub const ExtensionLifecycleDelta = apply_store.ExtensionLifecycleDelta;
pub const ExtensionLifecycleTablePrecondition = apply_store.ExtensionLifecycleTablePrecondition;
pub const ExtensionMemberKey = apply_store.ExtensionMemberKey;
pub const ExtensionDependencyKey = apply_store.ExtensionDependencyKey;
pub const validateTransitionCommandDataGroupIds = apply_store.validateTransitionCommandDataGroupIds;
pub const encodeTransitionCommand = apply_store.encodeTransitionCommand;
pub const decodeTransitionCommand = apply_store.decodeTransitionCommand;

test "metadata storage module compiles" {
    _ = RaftApplyStore;
    _ = RaftApplyStoreConfig;
    _ = AppliedMetadataCheckpoint;
    _ = TransitionCommand;
    _ = ExtensionLifecycleDelta;
    _ = ExtensionLifecycleTablePrecondition;
    _ = ExtensionMemberKey;
    _ = ExtensionDependencyKey;
    _ = validateTransitionCommandDataGroupIds;
    _ = encodeTransitionCommand;
    _ = decodeTransitionCommand;
}
