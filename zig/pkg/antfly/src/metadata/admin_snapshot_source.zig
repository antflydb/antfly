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

//! The persisted metadata collections used by the administrative snapshot.
const std = @import("std");
const api = @import("api.zig");
const Store = @import("storage/mod.zig").ApplyStore;
const Self = @This();

store: *Store,
io: std.Io,
snapshot_status: api.MetadataStatus,

pub fn status(self: Self) !api.MetadataStatus {
    const group = self.snapshot_status.metadata_group_id;
    var current = self.snapshot_status;
    current.runtime_status_protocol_activated_version = try self.store.getRuntimeStatusProtocolActivationVersion(group);
    current.dense_native_storage_protocol_activated_version = try self.store.getDenseNativeStorageProtocolActivationVersion(group);
    return current;
}

pub fn getProjectedReallocationRequest(self: Self) !?@import("reallocation_request.zig").ReallocationRequestRecord {
    try self.io.checkCancel();
    return self.store.getReallocationRequest(self.snapshot_status.metadata_group_id);
}

fn list(comptime read: anytype) fn (Self, std.mem.Allocator) @typeInfo(@TypeOf(read)).@"fn".return_type.? {
    return struct {
        fn call(self: Self, alloc: std.mem.Allocator) @typeInfo(@TypeOf(read)).@"fn".return_type.? {
            try self.io.checkCancel();
            return read(self.store, alloc, self.snapshot_status.metadata_group_id);
        }
    }.call;
}

fn free(comptime release: anytype) fn (Self, std.mem.Allocator, @typeInfo(@TypeOf(release)).@"fn".param_types[2].?) void {
    const Rows = @typeInfo(@TypeOf(release)).@"fn".param_types[2].?;
    return struct {
        fn call(self: Self, alloc: std.mem.Allocator, rows: Rows) void {
            release(self.store, alloc, rows);
        }
    }.call;
}

pub const listProjectedTables = list(Store.listTables);
pub const listProjectedRanges = list(Store.listRanges);
pub const listProjectedNodes = list(Store.listNodes);
pub const listProjectedStores = list(Store.listStores);
pub const listProjectedPlacementIntents = list(Store.listPlacementIntents);
pub const listProjectedShuffleJoinLeases = list(Store.listShuffleJoinLeases);
pub const listProjectedSchemaProgress = list(Store.listSchemaProgress);
pub const listProjectedRestoreProgress = list(Store.listRestoreProgress);
pub const listProjectedReplicationSourceStatuses = list(Store.listReplicationSourceStatuses);
pub const listProjectedExtensionPackages = list(Store.listExtensionPackages);
pub const listProjectedSqlExtensionControls = list(Store.listSqlExtensionControls);
pub const listProjectedInstalledExtensions = list(Store.listInstalledExtensions);
pub const listProjectedExtensionMembers = list(Store.listExtensionMembers);
pub const listProjectedExtensionDependencies = list(Store.listExtensionDependencies);
pub const listProjectedSplitTransitions = list(Store.listSplitTransitions);
pub const listProjectedMergeTransitions = list(Store.listMergeTransitions);

pub const freeProjectedTables = free(Store.freeTables);
pub const freeProjectedRanges = free(Store.freeRanges);
pub const freeProjectedNodes = free(Store.freeNodes);
pub const freeProjectedStores = free(Store.freeStores);
pub const freeProjectedPlacementIntents = free(Store.freePlacementIntents);
pub const freeProjectedShuffleJoinLeases = free(Store.freeShuffleJoinLeases);
pub const freeProjectedSchemaProgress = free(Store.freeSchemaProgress);
pub const freeProjectedRestoreProgress = free(Store.freeRestoreProgress);
pub const freeProjectedReplicationSourceStatuses = free(Store.freeReplicationSourceStatuses);
pub const freeProjectedExtensionPackages = free(Store.freeExtensionPackages);
pub const freeProjectedSqlExtensionControls = free(Store.freeSqlExtensionControls);
pub const freeProjectedInstalledExtensions = free(Store.freeInstalledExtensions);
pub const freeProjectedExtensionMembers = free(Store.freeExtensionMembers);
pub const freeProjectedExtensionDependencies = free(Store.freeExtensionDependencies);
pub const freeProjectedSplitTransitions = free(Store.freeSplitTransitions);
pub const freeProjectedMergeTransitions = free(Store.freeMergeTransitions);
