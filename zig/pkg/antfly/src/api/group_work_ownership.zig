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

//! Volatile scheduling ownership for restartable group work. Durable effects
//! still require their own authority/receipt checks after a leadership change.
const std = @import("std");
const Persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
const RequestContext = @import("antfly_local_sources").api_operation.RequestContext;

/// Scheduling selection only. Captured operation authorities and native root
/// proofs still govern every effect; election never authorizes a row read.
pub const NativePurpose = enum { serving, retirement };
pub const NativeSelection = struct {
    table_id: u64,
    group_id: u64,
    descriptor: Persistence.Descriptor,
    purpose: NativePurpose,
};
pub const WorkToken = @import("../data/quepaxa_work.zig").Token.Encoded;
pub const RetirementToken = WorkToken;
pub const ReplicatedWork = union(enum) {
    fallback,
    unavailable,
    owned: WorkToken,
};

pub const GenerationGc = @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.GcCommand;

const transaction = @import("antfly_local_sources").api_local_transaction_contract;
const SyncLevel = @import("antfly_local_sources").storage_db_types.SyncLevel;

pub const OwnedTransaction = struct {
    table_id: u64,
    group_id: u64,
    token: WorkToken,
    root: union(enum) {
        control,
        activation: []const u8,
        retirement: []const u8,
    } = .control,
};

pub const Source = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    // The coordinator may live in a different kernel from the owner.
    // Error numbers are local to each Zig binary, including NotLeader.
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub const VTable = struct {
        is_local_leader: *const fn (ptr: *anyopaque, group_id: u64) bool,
        /// Capture a local catalog worker before reading its input. The
        /// metadata proposal path checks this authority under its runtime lock.
        capture_metadata: ?*const fn (*anyopaque, u64, RequestContext) anyerror!@import("antfly_local_sources").api_operation.GroupWorkToken = null,
        native_local: ?*const fn (*anyopaque, std.mem.Allocator, NativeSelection, RequestContext) anyerror!bool = null,
        commit_owned_transaction: ?*const fn (*anyopaque, std.mem.Allocator, OwnedTransaction, []const transaction.TableCommitRequest, SyncLevel, RequestContext) anyerror!?transaction.CommitOutcome = null,
        /// Capture before reading a page or transaction control row. The
        /// publishing callback must validate this same token at admission.
        replicated_work: ?*const fn (*anyopaque, u64, RequestContext) anyerror!ReplicatedWork = null,
        publish_generation_gc: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, GenerationGc, WorkToken, RequestContext) anyerror!void = null,
    };

    /// Bind a maintenance pass before reading catalog input. A resumed pass
    /// must never replace its existing authority with a newer assignment.
    pub fn bindMetadataWork(self: Source, group: u64, context: *RequestContext) !bool {
        const capture = self.vtable.capture_metadata orelse return false;
        const token = Boundary.call("capture_metadata", self.boundary_dispatch, capture, .{ self.ptr, group, context.* }) catch |err| switch (err) {
            error.NotLeader => return false,
            else => return err,
        };
        if (token.group != group or token.generation == 0) return false;
        if (context.metadata_work) |previous| {
            if (!std.meta.eql(previous, token)) return false;
        }
        context.metadata_work = token;
        return true;
    }

    pub fn replicatedWork(self: Source, group: u64, context: RequestContext) !ReplicatedWork {
        const acquire = self.vtable.replicated_work orelse return .fallback;
        return Boundary.call("replicated_work", self.boundary_dispatch, acquire, .{ self.ptr, group, context });
    }

    pub fn commitOwned(self: Source, a: std.mem.Allocator, owner: OwnedTransaction, tables: []const transaction.TableCommitRequest, level: SyncLevel, context: RequestContext) !?transaction.CommitOutcome {
        const publish = self.vtable.commit_owned_transaction orelse return error.ShardWorkChanged;
        return Boundary.call("commit_owned_transaction", self.boundary_dispatch, publish, .{ self.ptr, a, owner, tables, level, context });
    }

    pub fn publishGc(self: Source, a: std.mem.Allocator, name: []const u8, command: GenerationGc, token: WorkToken, context: RequestContext) !void {
        const publish = self.vtable.publish_generation_gc orelse return error.ShardWorkChanged;
        return Boundary.call("publish_generation_gc", self.boundary_dispatch, publish, .{ self.ptr, a, name, command, token, context });
    }

    pub fn isLocalLeader(self: Source, group_id: u64) bool {
        return self.vtable.is_local_leader(self.ptr, group_id);
    }
};

pub fn scheduleRetirement(source: ?Source, a: std.mem.Allocator, table_id: u64, group_id: u64, descriptor: ?Persistence.Descriptor, context: RequestContext, token: *RetirementToken, selected: *RequestContext) !bool {
    selected.* = context;
    selected.retirement_work_token = null;
    var authority: ?WorkToken = null;
    if (!try schedule(source, a, table_id, group_id, descriptor, .retirement, context, &authority)) return false;
    if (authority) |captured| {
        token.* = captured;
        selected.retirement_work_token = token;
    }
    return true;
}

pub fn mayCoordinate(source: ?Source, a: std.mem.Allocator, table_id: u64, group_id: u64, descriptor: ?Persistence.Descriptor, purpose: NativePurpose, context: RequestContext) !bool {
    var authority: ?WorkToken = null;
    return schedule(source, a, table_id, group_id, descriptor, purpose, context, &authority);
}

/// Capture the mounted engine's work token before reading a maintenance page.
pub fn schedule(source: ?Source, a: std.mem.Allocator, table_id: u64, group_id: u64, descriptor: ?Persistence.Descriptor, purpose: NativePurpose, context: RequestContext, authority: *?WorkToken) !bool {
    authority.* = null;
    if (table_id == 0 or group_id == 0) return error.InvalidCatalogRecord;
    if (descriptor == null) if (source) |scheduler| {
        switch (try scheduler.replicatedWork(group_id, context)) {
            .fallback => {},
            .unavailable => return false,
            .owned => |token| {
                authority.* = token;
                return true;
            },
        }
    };
    return mayCoordinateFallback(source, a, table_id, group_id, descriptor, purpose, context);
}

fn mayCoordinateFallback(source: ?Source, a: std.mem.Allocator, table_id: u64, group_id: u64, descriptor: ?Persistence.Descriptor, purpose: NativePurpose, context: RequestContext) !bool {
    if (descriptor) |native| {
        try native.validate();
        const selected = source orelse return false;
        const callback = selected.vtable.native_local orelse return false;
        const selection = NativeSelection{ .table_id = table_id, .group_id = group_id, .descriptor = native, .purpose = purpose };
        return Source.Boundary.call("native_local", selected.boundary_dispatch, callback, .{ selected.ptr, a, selection, context });
    }
    return if (source) |selected| selected.isLocalLeader(group_id) else true;
}

test "SQL relation lifetime maintenance selects captured native owner without a Raft fallback" {
    const Fake = struct {
        raft_calls: usize = 0,
        native_calls: usize = 0,
        replicated: ReplicatedWork = .fallback,
        fn raft(ptr: *anyopaque, _: u64) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.raft_calls += 1;
            return true;
        }
        fn native(ptr: *anyopaque, _: std.mem.Allocator, selection: NativeSelection, _: RequestContext) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.native_calls += 1;
            return selection.table_id == 11 and selection.group_id == 22 and selection.descriptor.owner_node_id == 33 and selection.purpose == .retirement;
        }
        fn retirement(ptr: *anyopaque, _: u64, _: RequestContext) !ReplicatedWork {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.replicated;
        }
    };
    const a = std.testing.allocator;
    var fake: Fake = .{};
    const descriptor: Persistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 33, .owner_store_id = 44, .generation_instance = @splat(5), .data_generation = 1 };
    const raft_only: Source = .{ .ptr = &fake, .vtable = &.{ .is_local_leader = Fake.raft } };
    try std.testing.expect(!try mayCoordinate(null, a, 11, 22, descriptor, .retirement, .{}));
    try std.testing.expect(!try mayCoordinate(raft_only, a, 11, 22, descriptor, .retirement, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.raft_calls);
    const source: Source = .{ .ptr = &fake, .vtable = &.{ .is_local_leader = Fake.raft, .native_local = Fake.native, .replicated_work = Fake.retirement } };
    try std.testing.expect(try mayCoordinate(source, a, 11, 22, descriptor, .retirement, .{}));
    try std.testing.expect(!try mayCoordinate(source, a, 12, 22, descriptor, .retirement, .{}));
    try std.testing.expect(!try mayCoordinate(source, a, 11, 22, descriptor, .serving, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.raft_calls);
    try std.testing.expect(try mayCoordinate(source, a, 11, 22, null, .serving, .{}));
    try std.testing.expectEqual(@as(usize, 1), fake.raft_calls);
    var token: RetirementToken = undefined;
    var selected: RequestContext = undefined;
    fake.replicated = .unavailable;
    try std.testing.expect(!try mayCoordinate(source, a, 11, 22, null, .serving, .{}));
    try std.testing.expect(!try scheduleRetirement(source, a, 11, 22, null, .{}, &token, &selected));
    fake.replicated = .{ .owned = @splat(9) };
    try std.testing.expect(try mayCoordinate(source, a, 11, 22, null, .serving, .{}));
    try std.testing.expect(try scheduleRetirement(source, a, 11, 22, null, .{}, &token, &selected));
    try std.testing.expectEqualSlices(u8, &@as(RetirementToken, @splat(9)), selected.retirement_work_token.?);
    try std.testing.expect(try scheduleRetirement(source, a, 11, 22, descriptor, .{}, &token, &selected));
    try std.testing.expect(selected.retirement_work_token == null);
    try std.testing.expectEqual(@as(usize, 1), fake.raft_calls);
}

test "catalog recovery binds worker callback errors across kernel boundaries without admitting fallback" {
    const Fixture = struct {
        fn capture(_: *anyopaque, _: u64, _: RequestContext) anyerror!@import("antfly_local_sources").api_operation.GroupWorkToken {
            return error.NotLeader;
        }
        fn unavailable(_: *anyopaque, _: u64, _: RequestContext) anyerror!ReplicatedWork {
            return error.ShardWorkChanged;
        }
    };
    var state: u8 = 0;
    try std.testing.expectError(error.NotLeader, Source.Boundary.callRemote(
        "capture_metadata",
        Source.Boundary.local_dispatch,
        &Fixture.capture,
        .{ &state, 7, RequestContext{} },
    ));
    try std.testing.expectError(error.ShardWorkChanged, Source.Boundary.callRemote(
        "replicated_work",
        Source.Boundary.local_dispatch,
        &Fixture.unavailable,
        .{ &state, 7, RequestContext{} },
    ));
}
