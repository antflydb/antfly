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

//! Shared restore-job admission and observation. The backend captures worker
//! authority once, checks decoder readiness and submits against that authority.
//! A successful proposal alone cannot distinguish a new job, a duplicate or
//! a refusal by the apply-time signature policy.
const std = @import("std");
const storage = @import("storage/mod.zig");
const Command = storage.TransitionCommand;
const protocol = @import("topology_protocol.zig");
const jobs = @import("../api/restore_jobs.zig");
const inputs = @import("../api/restore_job_inputs.zig");
const Allocator = std.mem.Allocator;

pub const Admission = struct {
    version: ?u16 = null,
    durable: bool = false,
};

pub fn load(store: *storage.ApplyStore, group: u64, a: Allocator) ![]jobs.ReplicatedPersistence.OwnedRow {
    const rows = try store.listRestoreJobRows(a, group);
    errdefer store.freeRestoreJobRows(a, rows);
    const out = try a.alloc(jobs.ReplicatedPersistence.OwnedRow, rows.len);
    for (rows, out) |row, *owned| owned.* = .{ .key = row.key, .value = row.value };
    a.free(rows);
    return out;
}

pub fn Mutations(comptime Session: type) type {
    return struct {
        pub fn put(ptr: *anyopaque, key: []const u8, value: []const u8, generation: u64) !void {
            const command: Command = .{ .upsert_restore_job = .{ .key = key, .value = value } };
            var session = try Session.begin(ptr, generation, command, .{});
            defer session.end();
            try session.commit(command);
            const a = session.alloc;
            const committed = (try session.store.getRestoreJobRecord(a, session.group_id, key)) orelse
                return error.RestoreJobCommitNotApplied;
            defer a.free(committed);
            if (!std.mem.eql(u8, committed, value)) {
                if (try inputs.isCompletedNativeBackup(a, committed)) return error.RestoreJobFenced;
                return error.RestoreJobCommitNotApplied;
            }
        }

        // A decoder activation may have an uncertain outcome, but begin
        // cannot have proposed this job. A failed receipt wait in commit,
        // including a term change, must instead preserve the candidate lease.
        fn beginCreate(ptr: *anyopaque, generation: u64, command: Command, admission: Admission) !Session {
            return Session.begin(ptr, generation, command, admission) catch |err| switch (err) {
                error.MetadataMutationOutcomeUnknown, error.MetadataSnapshotUnavailable, error.MetadataLinearizableReadTimeout, error.MetadataSnapshotHeadMismatch, error.ProposalDropped, error.LeaderTransferInProgress => error.MetadataMutationNotApplied,
                else => err,
            };
        }

        pub fn create(ptr: *anyopaque, a: Allocator, key: []const u8, value: []const u8, generation: u64) ![]u8 {
            const command: Command = .{ .create_restore_job = .{ .key = key, .value = value } };
            const native = try @import("catalog_lifecycle.zig").nativeRestoreJobDecoder(a, command);
            const required = native orelse if (try jobs.requiresPinnedRestoreWorker(a, value))
                protocol.pinned_restore_job_version
            else
                protocol.restore_job_admission_version;
            var session = try beginCreate(ptr, generation, command, .{ .version = required, .durable = native != null });
            defer session.end();
            const store = session.store;
            const group = session.group_id;
            const unsigned = native == protocol.native_primary_restore_cleanup_version;
            // A signed submission can raise the floor after an unsigned
            // admission. Preserve the original outcome for the same key.
            if (unsigned and try store.nativeRestoreManifestRequired(group))
                return (try store.getRestoreJobRecord(a, group, key)) orelse error.NativeRestoreManifestRequired;
            // An absent key is not an admission proof. Replicated apply
            // arbitrates concurrent creates and checks the manifest floor.
            try session.commit(command);
            if (try store.getRestoreJobRecord(a, group, key)) |committed| return committed;
            if (unsigned and try store.nativeRestoreManifestRequired(group)) return error.NativeRestoreManifestRequired;
            return error.RestoreJobCommitNotApplied;
        }

        pub fn createWithStaging(ptr: *anyopaque, a: Allocator, key: []const u8, value: []const u8, plan_json: []const u8, generation: u64) ![]u8 {
            const guard = try @import("restore_staging.zig").PlanGuard.read(a, plan_json);
            const required = if (guard.expected_incarnation != null)
                protocol.guarded_generation_admission_version
            else if (try jobs.requiresPinnedRestoreWorker(a, value))
                protocol.pinned_restore_job_version
            else
                protocol.coordinated_lifecycle_version;
            const command: Command = .{ .create_restore_job_with_staging = .{ .key = key, .value = value, .plan_json = plan_json } };
            var session = try beginCreate(ptr, generation, command, .{ .version = required });
            defer session.end();
            try session.store.requireMetadataIncarnation(session.group_id, guard.expected_incarnation);
            try session.commit(command);
            return (try session.store.getRestoreJobRecord(a, session.group_id, key)) orelse error.RestoreJobCommitNotApplied;
        }

        pub fn delete(ptr: *anyopaque, key: []const u8, generation: u64) !void {
            return deleteMany(ptr, &.{key}, generation);
        }

        pub fn deleteMany(ptr: *anyopaque, keys: []const []const u8, generation: u64) !void {
            if (keys.len == 0) return;
            const command: Command = if (keys.len == 1)
                .{ .remove_restore_job = .{ .key = keys[0] } }
            else
                .{ .remove_restore_jobs = .{ .keys = keys } };
            var session = try Session.begin(ptr, generation, command, .{});
            defer session.end();
            try session.commit(command);
            for (keys) |key| {
                if (try session.store.getRestoreJobValue(session.alloc, session.group_id, key)) |row| {
                    session.alloc.free(row);
                    return error.RestoreJobCommitNotApplied;
                }
            }
        }

        pub fn deleteMatching(ptr: *anyopaque, key: []const u8, value_hash: []const u8, generation: u64) !bool {
            const command: Command = .{ .remove_restore_job_if_matches = .{ .key = key, .value_hash = value_hash } };
            var session = try Session.begin(ptr, generation, command, .{ .version = protocol.restore_job_expiry_version });
            defer session.end();
            try session.commit(command);
            const current = (try session.store.getRestoreJobValue(session.alloc, session.group_id, key)) orelse return true;
            defer session.alloc.free(current);
            const digest = @import("job_state.zig").digest(current);
            if (std.mem.eql(u8, &digest, value_hash)) return error.RestoreJobCommitNotApplied;
            return false;
        }
    };
}
