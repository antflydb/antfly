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

//! Authoritative job state shared by resumable workflow owners. Scheduling is
//! borrowed from BackendRuntime; this capability owns only bounded state CAS.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const memory = @import("runtime_memory_abi");
const errors = @import("antfly_runtime_abi").error_abi;
const A = std.mem.Allocator;
pub const max_value_bytes = 512 * 1024;
pub const max_page_rows = 32;
pub const max_active_per_owner: u64 = 16;
pub const agent_key_prefix = "documents/agents:";
pub fn isAgentStateKey(key: []const u8) bool {
    return std.mem.startsWith(u8, key, agent_key_prefix);
}

/// A compare-and-swap of a `documents/` row to this value deletes the row
/// (`remove_job_state_if_matches`): backends translate it before proposing
/// and never store it. Only inactive rows are removed, and only once every
/// metadata voter decodes the command (`job_state_delete_version`).
pub const delete_sentinel = "\x00";
pub fn isDeletion(key: []const u8, value: []const u8) bool {
    return std.mem.startsWith(u8, key, "documents/") and std.mem.eql(u8, value, delete_sentinel);
}

/// A completed log entry can still be a failed comparison. Verify its
/// projection before reporting success. Once a privacy upload is admitted,
/// a failed readback must never look like a refusal to stage the upload.
pub fn confirmPublication(a: A, key: []const u8, value: []const u8, observation: anyerror!?[]u8) !bool {
    const privacy = std.mem.startsWith(u8, key, "privacy/");
    const deletion = isDeletion(key, value) or (privacy and std.mem.eql(u8, value, delete_sentinel));
    const current = (observation catch |err| {
        if (privacy) return @import("transition_commit.zig").outcomeUnknown(err);
        return err;
    }) orelse return deletion;
    defer a.free(current);
    return !deletion and std.mem.eql(u8, current, value);
}

test "privacy publication requires a readable matching projection after apply" {
    const a = std.testing.allocator;
    const key = "privacy/upload";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, confirmPublication(a, key, "chunk", error.NotLeader));
    try std.testing.expect(!try confirmPublication(a, key, "chunk", null));
    try std.testing.expect(!try confirmPublication(a, key, "chunk", try a.dupe(u8, "other")));
    try std.testing.expect(try confirmPublication(a, key, "chunk", try a.dupe(u8, "chunk")));
    try std.testing.expect(try confirmPublication(a, key, delete_sentinel, null));
    try std.testing.expect(!try confirmPublication(a, key, delete_sentinel, try a.dupe(u8, "chunk")));
    try std.testing.expectError(error.NotLeader, confirmPublication(a, "documents/job", "value", error.NotLeader));
    try std.testing.expect(try confirmPublication(a, "documents/job", delete_sentinel, null));
}

pub const Row = struct { key: []const u8, value: []const u8 };
pub const Page = struct { rows: []const Row, next: ?[]const u8 = null };
pub fn validateKey(key: []const u8) !void {
    if (key.len == 0 or key.len > 128) return error.InvalidDocumentCheckpoint;
    for (key) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '/' and byte != '_' and byte != '-' and byte != ':') return error.InvalidDocumentCheckpoint;
}
pub fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &result, .{});
    return result;
}
pub const WorkToken = @import("antfly_local_sources").api_operation.GroupWorkToken;

/// Borrowed authority for agent rows or catalog-owned privacy checkpoints. The original
/// token travels with every publication, including intermediate result chunks.
pub const GroupWorkAuthority = struct {
    ptr: *anyopaque,
    methods: *const Methods,
    pub const Methods = extern struct {
        acquire: *const fn (*anyopaque, *WorkToken) callconv(.c) errors.Status,
        publish: *const fn (*anyopaque, *const WorkToken, memory.Bytes, memory.Bytes, memory.Bytes, *u8) callconv(.c) errors.Status,
    };
    pub const Local = struct {
        acquire: *const fn (*anyopaque) anyerror!WorkToken,
        publish: *const fn (*anyopaque, WorkToken, []const u8, ?[]const u8, []const u8) anyerror!bool,
    };
    pub fn adapt(comptime local: Local) *const Methods {
        const Adapter = struct {
            fn acquire(ptr: *anyopaque, out: *WorkToken) callconv(.c) errors.Status {
                out.* = local.acquire(ptr) catch |err| return errors.statusFromErrorWithFallback(err, error.RestoreJobPersistenceUnavailable);
                return .ok;
            }
            fn publish(ptr: *anyopaque, token: *const WorkToken, key: memory.Bytes, expected: memory.Bytes, value: memory.Bytes, out: *u8) callconv(.c) errors.Status {
                out.* = @intFromBool(local.publish(ptr, token.*, key.slice(), if (expected.len == 0) null else expected.slice(), value.slice()) catch |err| return errors.statusFromErrorWithFallback(err, error.RestoreJobPersistenceUnavailable));
                return .ok;
            }
        };
        return &.{ .acquire = Adapter.acquire, .publish = Adapter.publish };
    }
    pub fn acquire(self: GroupWorkAuthority) !WorkToken {
        var token: WorkToken = undefined;
        try check(self.methods.acquire(self.ptr, &token));
        return token;
    }
    pub fn publish(self: GroupWorkAuthority, token: WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
        if (!isAgentStateKey(key)) return error.InvalidDocumentCheckpoint;
        return self.publishOwned(token, key, expected, value);
    }

    /// The caller must use the catalog binding even with independent agent voters.
    pub fn publishPrivacyCheckpoint(self: GroupWorkAuthority, token: WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
        if (!std.mem.startsWith(u8, key, "privacy/")) return error.InvalidDocumentCheckpoint;
        return self.publishOwned(token, key, expected, value);
    }

    fn publishOwned(self: GroupWorkAuthority, token: WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
        try validateMutation(key, expected, value);
        var out: u8 = 0;
        try check(self.methods.publish(self.ptr, &token, .fromSlice(key), .fromSlice(expected orelse ""), .fromSlice(value), &out));
        return out != 0;
    }
};

/// A host-provisioned agent namespace. Both capabilities borrow the same
/// serving group until the public API and its workers have drained.
pub const FencedAgentGroup = extern struct {
    persistence: Persistence,
    work_methods: *const GroupWorkAuthority.Methods,

    worker_node: ?*const fn (*anyopaque, *u64) callconv(.c) errors.Status = null,

    pub fn assignedWorker(self: FencedAgentGroup) !?u64 {
        const lookup = self.worker_node orelse return null;
        var node: u64 = 0;
        try check(lookup(self.persistence.context, &node));
        return if (node != 0) node else null;
    }

    pub fn workerLookup(comptime lookup: *const fn (*anyopaque) anyerror!?u64) *const fn (*anyopaque, *u64) callconv(.c) errors.Status {
        return struct {
            fn call(ptr: *anyopaque, node: *u64) callconv(.c) errors.Status {
                node.* = (lookup(ptr) catch |err| return errors.statusFromErrorWithFallback(err, error.RestoreJobPersistenceUnavailable)) orelse 0;
                return .ok;
            }
        }.call;
    }

    pub fn workAuthority(self: FencedAgentGroup) GroupWorkAuthority {
        return .{ .ptr = self.persistence.context, .methods = self.work_methods };
    }
};

fn validateMutation(key: []const u8, expected: ?[]const u8, value: []const u8) !void {
    try validateKey(key);
    if (value.len == 0 or value.len > max_value_bytes or (expected != null and expected.?.len != 32)) return error.InvalidDocumentCheckpoint;
}

/// No callbacks cross the native boundary with Zig allocator/error layouts.
/// Context is borrowed until the API owner drains its maintenance registrations.
pub const Persistence = extern struct {
    version: u32 = 1,
    struct_size: u32 = @sizeOf(@This()),
    context: *anyopaque,
    get_fn: *const fn (*anyopaque, *const memory.Allocator, memory.Bytes, *memory.OptionalOwnedBytes) callconv(.c) errors.Status,
    scan_fn: *const fn (*anyopaque, *const memory.Allocator, memory.Bytes, *memory.OwnedBytes) callconv(.c) errors.Status,
    cas_fn: *const fn (*anyopaque, memory.Bytes, memory.Bytes, memory.Bytes, u64, *u8) callconv(.c) errors.Status,
    pub fn disabled() Persistence {
        return .{ .version = 0, .context = undefined, .get_fn = undefined, .scan_fn = undefined, .cas_fn = undefined };
    }
    pub fn valid(self: Persistence) bool {
        return self.version == 1 and self.struct_size == @sizeOf(Persistence);
    }
    pub const Local = struct {
        get: *const fn (*anyopaque, A, []const u8) anyerror!?[]u8,
        scan: *const fn (*anyopaque, A, ?[]const u8) anyerror![]u8,
        cas: *const fn (*anyopaque, []const u8, ?[]const u8, []const u8, u64) anyerror!bool,
    };
    pub fn fromLocal(context: *anyopaque, comptime local: Local) Persistence {
        const Adapter = struct {
            fn failure(err: anyerror) errors.Status {
                return errors.statusFromErrorWithFallback(err, error.RestoreJobPersistenceUnavailable);
            }
            fn get(raw: *anyopaque, allocator: *const memory.Allocator, key: memory.Bytes, out: *memory.OptionalOwnedBytes) callconv(.c) errors.Status {
                if (!allocator.valid()) return failure(error.UnsupportedVersion);
                const bytes = local.get(raw, allocator.asStd(), key.slice()) catch |err| return failure(err);
                out.* = if (bytes) |value| .{ .bytes = .{ .ptr = value.ptr, .len = value.len }, .present = 1 } else .{};
                return .ok;
            }
            fn scan(raw: *anyopaque, allocator: *const memory.Allocator, after: memory.Bytes, out: *memory.OwnedBytes) callconv(.c) errors.Status {
                if (!allocator.valid()) return failure(error.UnsupportedVersion);
                const value = local.scan(raw, allocator.asStd(), if (after.len == 0) null else after.slice()) catch |err| return failure(err);
                out.* = .{ .ptr = value.ptr, .len = value.len };
                return .ok;
            }
            fn cas(raw: *anyopaque, key: memory.Bytes, expected: memory.Bytes, value: memory.Bytes, term: u64, out: *u8) callconv(.c) errors.Status {
                out.* = @intFromBool(local.cas(raw, key.slice(), if (expected.len == 0) null else expected.slice(), value.slice(), term) catch |err| return failure(err));
                return .ok;
            }
        };
        return .{ .context = context, .get_fn = Adapter.get, .scan_fn = Adapter.scan, .cas_fn = Adapter.cas };
    }
    pub fn get(self: Persistence, a: A, key: []const u8) !?[]u8 {
        if (!self.valid()) return error.UnsupportedVersion;
        try validateKey(key);
        var backing = a;
        var allocator = memory.Allocator.fromStd(&backing);
        var out: memory.OptionalOwnedBytes = .{};
        try check(self.get_fn(self.context, &allocator, .fromSlice(key), &out));
        return if (out.present != 0) out.bytes.slice() else null;
    }
    pub fn scan(self: Persistence, a: A, after: ?[]const u8) ![]u8 {
        if (!self.valid()) return error.UnsupportedVersion;
        var backing = a;
        var allocator = memory.Allocator.fromStd(&backing);
        var out: memory.OwnedBytes = .{};
        try check(self.scan_fn(self.context, &allocator, .fromSlice(after orelse ""), &out));
        return out.slice();
    }
    /// Delete the row if it still hashes to `expected`. Returns true once the
    /// row is gone. Fails with `error.TableTopologyProtocolUpgradeRequired`
    /// while some metadata voter cannot decode deletions; callers defer.
    pub fn remove(self: Persistence, key: []const u8, expected: *const [32]u8, term: u64) !bool {
        return self.compareExchange(key, expected, delete_sentinel, term);
    }
    pub fn compareExchange(self: Persistence, key: []const u8, expected: ?[]const u8, value: []const u8, term: u64) !bool {
        if (!self.valid()) return error.UnsupportedVersion;
        try validateMutation(key, expected, value);
        var out: u8 = 0;
        try check(self.cas_fn(self.context, .fromSlice(key), .fromSlice(expected orelse ""), .fromSlice(value), term, &out));
        return out != 0;
    }
};

fn check(status: errors.Status) !void {
    if (!status.isOk()) return errors.errorFromStatus(status);
}

pub const OwnerState = struct { owner: []const u8, state: enum { queued, running, succeeded, failed, cancelled }, expires_at_ms: u64 = 0, lease_until_ms: u64 = 0, created_at_ms: u64 = 0, not_before_ms: u64 = 0, maintenance_not_before_ms: u64 = 0 };
pub fn ownerState(a: A, value: []const u8) !OwnerState {
    const state = record_reader.parseFromSliceLeaky(OwnerState, a, value, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentCheckpoint,
    };
    if (state.owner.len == 0 or state.owner.len > 4096) return error.InvalidDocumentCheckpoint;
    return state;
}
pub fn active(state: OwnerState) bool {
    return state.state == .queued or state.state == .running;
}

test "document artifact run quota errors preserve their identity across owner callbacks" {
    const Backend = struct {
        fn get(_: *anyopaque, _: A, _: []const u8) !?[]u8 {
            return null;
        }
        fn scan(_: *anyopaque, a: A, _: ?[]const u8) ![]u8 {
            return a.dupe(u8, "{\"rows\":[]}");
        }
        fn cas(_: *anyopaque, _: []const u8, _: ?[]const u8, _: []const u8, _: u64) !bool {
            return error.TooManyActiveJobs;
        }
    };
    var raw: u8 = 0;
    const state = Persistence.fromLocal(&raw, .{ .get = Backend.get, .scan = Backend.scan, .cas = Backend.cas });
    try std.testing.expectError(error.TooManyActiveJobs, state.compareExchange("documents/id", null, "{}", 1));
}
