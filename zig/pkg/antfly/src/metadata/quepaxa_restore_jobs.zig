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

// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const jobs = @import("../api/restore_jobs.zig");
const catalog = @import("quepaxa_catalog.zig");
const metadata_jobs = @import("job_state.zig");
const service = @import("service.zig");
const storage = @import("storage/mod.zig");
const staging = @import("restore_staging.zig");

/// One supervisor writes these generations. Worker and HTTP threads read
/// them independently. Losing quorum can suspend a dispatcher even when
/// the catalog subsequently confirms the same assignment.
pub const Dispatch = struct {
    active: std.atomic.Value(u64) = .init(0),
    ready: std.atomic.Value(u64) = .init(0),

    pub fn suspendWork(self: *Dispatch) void {
        self.ready.store(0, .release);
        self.active.store(0, .release);
    }

    pub fn current(self: *const Dispatch, generation: u64) bool {
        return generation != 0 and self.active.load(.acquire) == generation;
    }

    pub fn available(self: *const Dispatch) bool {
        return self.current(self.ready.load(.acquire));
    }

    pub fn prepare(self: *Dispatch, api: anytype, generation: u64) !void {
        if (generation == 0) return error.NotLeader;
        if (self.ready.load(.acquire) == generation) return;
        self.ready.store(0, .release);
        self.active.store(generation, .release);
        errdefer self.active.store(0, .release);
        // A fenced attempt can exit after dequeue. Rebuild the durable FIFO
        // before reopening admission, even if the generation did not change.
        try api.prepareRestoreLeadership(generation);
        self.ready.store(generation, .release);
    }
};

/// Only committed projection signals advance this local scheduling hint.
/// The apply callback runs under the store lock and cannot call the scheduler.
pub const Progress = struct {
    generation: std.atomic.Value(u64) = .init(1),
    registration: storage.apply_store.LifecycleListenerRegistration = undefined,

    pub fn attach(self: *Progress, store: *storage.ApplyStore) !void {
        self.registration = try store.addLifecycleListeners(
            .{ .ptr = self, .vtable = &.{ .on_projection_signal = observe } },
            .{ .ptr = self, .vtable = &.{ .matches_key = noKeys, .on_committed_key = unusedKey } },
        );
    }

    pub fn detach(self: *Progress, store: *storage.ApplyStore) void {
        // Synchronous removal drains any callbacks before the runtime is freed.
        if (!store.removeLifecycleListeners(self.registration)) unreachable;
    }

    fn observe(ptr: *anyopaque, signal: storage.apply_store.ProjectionSignal) void {
        const self: *Progress = @ptrCast(@alignCast(ptr));
        if (signal.wakesRestoreWorker()) _ = self.generation.fetchAdd(1, .release);
    }

    fn noKeys(_: *anyopaque, _: storage.apply_store.CommittedKeySignal) bool {
        return false;
    }

    fn unusedKey(_: *anyopaque, _: storage.apply_store.CommittedKeySignal) void {
        unreachable;
    }
};

pub fn Store(comptime Group: type) type {
    return struct {
        pub fn persistence(group: *Group) jobs.ReplicatedPersistence {
            return jobs.ReplicatedPersistence.fromLocal(group, .{
                .work_authority = .{ .acquire = acquireJobWork, .publish = publishJobState },
                .job_state = .{ .get = getJobState, .scan = scanJobState, .cas = compareJobState },
                .load = load,
                .get = get,
                .put = put,
                .create = create,
                .create_with_staging = createWithStaging,
                .delete = delete,
                .delete_many = deleteMany,
                .delete_matching = deleteMatching,
            });
        }

        pub fn executionGuard(group: *Group) jobs.ExecutionGuard {
            return .{ .ptr = group, .is_current = isCurrent, .capture = capture };
        }

        fn isCurrent(ptr: *anyopaque, generation: u64) bool {
            return groupFrom(ptr).locallyHoldsWork(generation);
        }

        fn capture(ptr: *anyopaque, generation: u64) !metadata_jobs.WorkToken {
            const token = try groupFrom(ptr).acquireWork();
            if (token.generation != generation) return error.NotLeader;
            return token;
        }

        fn groupFrom(ptr: *anyopaque) *Group {
            return @ptrCast(@alignCast(ptr));
        }

        fn acquireJobWork(ptr: *anyopaque) !metadata_jobs.WorkToken {
            return groupFrom(ptr).acquireWork();
        }

        fn getJobState(ptr: *anyopaque, a: std.mem.Allocator, key: []const u8) !?[]u8 {
            const group = groupFrom(ptr);
            const token = try group.acquireWork();
            return group.store.getJobState(a, token.group, key);
        }

        fn scanJobState(ptr: *anyopaque, a: std.mem.Allocator, after: ?[]const u8) ![]u8 {
            const group = groupFrom(ptr);
            const token = try group.acquireWork();
            return group.store.scanJobState(a, token.group, after);
        }

        fn compareJobState(ptr: *anyopaque, key: []const u8, expected: ?[]const u8, value: []const u8, generation: u64) !bool {
            if (metadata_jobs.isAgentStateKey(key) or std.mem.startsWith(u8, key, "privacy/")) return error.NotLeader;
            return publishJobState(ptr, try capture(ptr, generation), key, expected, value);
        }

        fn publishJobState(ptr: *anyopaque, token: metadata_jobs.WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
            const group = groupFrom(ptr);
            const a = group.peer.alloc;
            const deletion = metadata_jobs.isDeletion(key, value);
            if (deletion and expected == null) return false;
            const command: storage.TransitionCommand = if (deletion)
                .{ .remove_job_state_if_matches = .{ .key = key, .expected_hash = expected.? } }
            else
                .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = expected orelse "", .value = value } };
            const needs_job_decoder = deletion or metadata_jobs.isAgentStateKey(key);
            if (!needs_job_decoder) try requireDecoder(group, token, command);
            const entropy: std.Random.IoSource = .{ .io = group.peer.io };
            const request_id = entropy.interface().int(u128) | 1;
            for (0..4) |_| {
                var cut = try group.readWorkCut(token);
                if (needs_job_decoder) {
                    // Enrollment competes with other catalog writes too.
                    // Retry only a proven lost slot, never an uncertain CAS.
                    const enrolled = group.ensureJobStateReadyAt(cut) catch |err| switch (err) {
                        error.PrefixChanged => continue,
                        else => return err,
                    };
                    if (enrolled) cut = try group.readWorkCut(token);
                }
                const previous = try group.store.getJobState(a, cut.group, key);
                defer if (previous) |bytes| a.free(bytes);
                if (previous) |bytes| {
                    const hash = metadata_jobs.digest(bytes);
                    if (expected == null or !std.mem.eql(u8, &hash, expected.?)) return false;
                } else if (expected != null) return false;
                if (previous == null and std.mem.startsWith(u8, key, "documents/")) {
                    var scratch = std.heap.ArenaAllocator.init(a);
                    defer scratch.deinit();
                    const state = try metadata_jobs.ownerState(scratch.allocator(), value);
                    if (metadata_jobs.active(state) and try group.store.getJobOwnerCount(a, cut.group, state.owner) >= metadata_jobs.max_active_per_owner)
                        return error.TooManyActiveJobs;
                }
                const receipt = group.publishWorkAfter(token, cut, request_id, command) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                _ = try group.waitForApplied(receipt);
                const current = (try group.store.getJobState(a, cut.group, key)) orelse
                    return deletion or std.mem.startsWith(u8, key, "privacy/") and std.mem.eql(u8, value, metadata_jobs.delete_sentinel);
                defer a.free(current);
                return !deletion and std.mem.eql(u8, current, value);
            }
            return error.MetadataMutationNotApplied;
        }

        fn load(ptr: *anyopaque, a: std.mem.Allocator) ![]jobs.ReplicatedPersistence.OwnedRow {
            const group = groupFrom(ptr);
            const cut = try group.readCut();
            const rows = try group.store.listRestoreJobRows(a, cut.group);
            errdefer group.store.freeRestoreJobRows(a, rows);
            const out = try a.alloc(jobs.ReplicatedPersistence.OwnedRow, rows.len);
            for (rows, out) |row, *owned| owned.* = .{ .key = row.key, .value = row.value };
            a.free(rows);
            return out;
        }

        fn get(ptr: *anyopaque, a: std.mem.Allocator, key: []const u8) !?[]u8 {
            const group = groupFrom(ptr);
            const token = try group.acquireWork();
            return group.store.getRestoreJobRecord(a, token.group, key);
        }

        fn requireDecoder(group: *Group, token: metadata_jobs.WorkToken, command: storage.TransitionCommand) !void {
            const a = group.peer.alloc;
            try storage.raft_apply_store.validateTransitionCommandSchemaReaderRequirements(command);
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, command);
            if (required > catalog.table_topology_version) {
                const active = (try group.store.topologyActivation(token.group)) orelse
                    return error.TableTopologyProtocolUpgradeRequired;
                if (catalog.restoreTopologyDecoderVersion(required) == null or !active.satisfies(group.topologyActivation(required))) {
                    std.log.debug("QuePaxa restore command={s} requires decoder={} active={} limit={}", .{ @tagName(command), required, active.version, catalog.restore_topology_version });
                    return error.TableTopologyProtocolUpgradeRequired;
                }
            }
        }

        fn commit(group: *Group, generation: u64, command: storage.TransitionCommand) !metadata_jobs.WorkToken {
            const token = try capture(group, generation);
            try requireDecoder(group, token, command);
            const entropy: std.Random.IoSource = .{ .io = group.peer.io };
            const request_id = entropy.interface().int(u128) | 1;
            for (0..4) |_| {
                const receipt = group.publishWork(token, request_id, command) catch |err| switch (err) {
                    // The exact-prefix proposal never applied. Keep the
                    // captured owner and revalidate it at the next prefix.
                    error.PrefixChanged => continue,
                    else => return err,
                };
                _ = try group.waitForApplied(receipt);
                return token;
            }
            return error.MetadataMutationNotApplied;
        }

        fn put(ptr: *anyopaque, key: []const u8, value: []const u8, generation: u64) !void {
            const group = groupFrom(ptr);
            const token = try commit(group, generation, .{ .upsert_restore_job = .{ .key = key, .value = value } });
            const a = group.peer.alloc;
            const committed = (try group.store.getRestoreJobRecord(a, token.group, key)) orelse
                return error.RestoreJobCommitNotApplied;
            defer a.free(committed);
            if (!std.mem.eql(u8, committed, value)) return error.RestoreJobCommitNotApplied;
        }

        fn create(ptr: *anyopaque, a: std.mem.Allocator, key: []const u8, value: []const u8, generation: u64) ![]u8 {
            const group = groupFrom(ptr);
            const token = try commit(group, generation, .{ .create_restore_job = .{ .key = key, .value = value } });
            return (try group.store.getRestoreJobRecord(a, token.group, key)) orelse error.RestoreJobCommitNotApplied;
        }

        fn createWithStaging(ptr: *anyopaque, a: std.mem.Allocator, key: []const u8, value: []const u8, plan_json: []const u8, generation: u64) ![]u8 {
            const group = groupFrom(ptr);
            const guard = try staging.PlanGuard.read(a, plan_json);
            const cfg = group.peer.log.config;
            try group.store.requireMetadataIncarnation(cfg.group, guard.expected_incarnation);
            const token = try commit(group, generation, .{ .create_restore_job_with_staging = .{
                .key = key,
                .value = value,
                .plan_json = plan_json,
            } });
            return (try group.store.getRestoreJobRecord(a, token.group, key)) orelse error.RestoreJobCommitNotApplied;
        }

        fn delete(ptr: *anyopaque, key: []const u8, generation: u64) !void {
            return deleteMany(ptr, &.{key}, generation);
        }

        fn deleteMany(ptr: *anyopaque, keys: []const []const u8, generation: u64) !void {
            if (keys.len == 0) return;
            const group = groupFrom(ptr);
            const token = try commit(group, generation, .{ .remove_restore_jobs = .{ .keys = keys } });
            const a = group.peer.alloc;
            for (keys) |key| {
                if (try group.store.getRestoreJobValue(a, token.group, key)) |row| {
                    a.free(row);
                    return error.RestoreJobCommitNotApplied;
                }
            }
        }

        fn deleteMatching(ptr: *anyopaque, key: []const u8, value_hash: []const u8, generation: u64) !bool {
            const group = groupFrom(ptr);
            const token = try commit(group, generation, .{ .remove_restore_job_if_matches = .{
                .key = key,
                .value_hash = value_hash,
            } });
            const a = group.peer.alloc;
            const current = (try group.store.getRestoreJobValue(a, token.group, key)) orelse return true;
            defer a.free(current);
            const digest = metadata_jobs.digest(current);
            if (std.mem.eql(u8, &digest, value_hash)) return error.RestoreJobCommitNotApplied;
            return false;
        }
    };
}
