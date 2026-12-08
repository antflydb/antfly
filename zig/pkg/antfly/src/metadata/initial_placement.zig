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

const std = @import("std");
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;
const group_ids = @import("antfly_local_sources").common_group_ids;
const manager = @import("table_manager.zig");

pub const max_bytes = 1024 * 1024;

pub const Command = struct {
    table_id: u64,
    group_id: u64,
    placements: []const PlacementIntent,

    pub fn validate(self: Command) !void {
        try group_ids.requireDataGroupId(self.group_id);
        if (self.table_id == 0 or self.placements.len == 0 or self.placements.len > std.math.maxInt(u16))
            return error.InvalidInitialPlacement;
        for (self.placements, 0..) |placement, i| {
            const record = placement.record;
            if (record.group_id != self.group_id or record.local_node_id == 0 or record.replica_id != i + 1 or
                placement.store_id == 0 or record.bootstrap_mode != .empty or record.metadata_version != 0 or
                record.initial_fk_root_generation != 0 or record.snapshot_bootstrap != null or record.backup_restore_bootstrap != null or
                placement.serving_state != .serving or placement.learner_node_ids.len != 0 or
                placement.relocation_generation != 0 or placement.relocation_source_node_id != 0 or placement.relocation_source_store_id != 0 or
                placement.relocation_doc_count_watermark != 0 or placement.relocation_disk_bytes_watermark != 0 or
                placement.relocation_target_sequence != 0 or placement.relocation_applied_sequence != 0 or
                placement.peer_node_ids.len != self.placements.len)
                return error.InvalidInitialPlacement;
            for (placement.peer_node_ids, self.placements) |node, member| {
                if (node != member.record.local_node_id) return error.InvalidInitialPlacement;
            }
            for (self.placements[0..i]) |previous| {
                if (record.local_node_id == previous.record.local_node_id or placement.store_id == previous.store_id)
                    return error.InvalidInitialPlacement;
            }
        }
    }
};

pub fn eligible(table: manager.TableRecord, range: manager.RangeRecord) bool {
    return table.sql_persistence == null and table.desired_replica_count != 0 and
        range.restore_backup_id.len == 0 and range.restore_artifact_backup_id.len == 0 and
        std.mem.allEqual(u8, &range.restore_admission_fingerprint, 0) and
        std.mem.allEqual(u8, &range.completed_restore_fingerprint, 0);
}

pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
    if (bytes.len > max_bytes) return error.InvalidInitialPlacement;
    var parsed = try std.json.parseFromSlice(Command, a, bytes, .{});
    errdefer parsed.deinit();
    try parsed.value.validate();
    return parsed;
}
