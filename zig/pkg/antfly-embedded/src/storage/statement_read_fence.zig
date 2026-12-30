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

//! Short owner-held capture capability. It blocks primary and replay mutation
//! only while the coordinator pins snapshots, never while scanning their rows.
const callbacks = @import("../runtime_callback_abi.zig");
const std = @import("std");
const types = @import("db/types.zig");
pub const RetainedGraphRead = @import("graph_read_snapshot.zig");
const View = @import("relational_read_view.zig").View;
pub const GraphInput = @import("cypher_read.zig").Input;
pub const GraphRead = @import("cypher_read.zig").Read;
pub const GraphStatement = @import("cypher_read.zig").Statement;
pub const GraphTable = @import("cypher_read.zig").Table;

/// A coordinator prepares the request before taking any fence. Its
/// immutable inputs and cancellation signal belong to the ranked lease,
/// independently of the shorter-lived capture and transport buffers.
pub const RankedInput = struct {
    table: []const u8,
    table_id: u64,
    schema_version: ?u32,
    request: types.SearchRequest,
    /// Local scheduling hint for a rejected pin. Only set synchronously
    /// after a validated prefix falls short. Never a read authorization.
    insufficient_prefix: ?*u64 = null,
};

pub const timeline = @import("statement_timeline.zig");
pub const test_receipts = if (@import("builtin").is_test) @import("db/apply_receipts.zig") else void;
pub const max_statement_lag = types.max_statement_lag;
pub const RankedRead = @import("ranked_read.zig").Read;

pub const KeyGeneration = @import("statement_read_generation.zig");

pub const Fence = struct {
    /// Borrowed from the admitting storage owner, never from an RPC. Only
    /// protected storage supplies a generation. The owner pins it before
    /// making the first statement handle available to another reader.
    key_generation: ?KeyGeneration = null,
    /// Opt in only when a deferred graph cut's validate operation finalizes
    /// this fence's admission proof. Custom fences retain explicit validation.
    graph_finalizes_validation: bool = false,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: Abi.Dispatch = Abi.local_dispatch,

    pub const VTable = struct {
        validate: *const fn (*anyopaque) anyerror!void,
        native_sequence: ?*const fn (*anyopaque) anyerror!u64 = null,
        open: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8, types.ScanOptions) anyerror!View,
        capture_snapshot: ?*const fn (*anyopaque, std.mem.Allocator) anyerror!Snapshot = null,
        capture_snapshot_with_graphs: ?*const fn (*anyopaque, std.mem.Allocator, []const []const u8) anyerror!Snapshot = null,
        capture_graph: ?*const fn (*anyopaque, std.mem.Allocator, @import("cypher_read.zig").Input) anyerror!@import("cypher_read.zig").Read = null,
        release: *const fn (*anyopaque) void,
        capture_ranked: ?*const fn (*anyopaque, std.mem.Allocator, RankedInput) anyerror!RankedRead = null,
    };
    const Abi = callbacks.Boundary(VTable);

    pub fn validate(self: Fence) !void {
        return Abi.call("validate", self.boundary_dispatch, self.vtable.validate, .{self.ptr});
    }

    pub fn nativeSequence(self: Fence) !u64 {
        const sequence = self.vtable.native_sequence orelse return error.SqlStatementSnapshotRequired;
        return Abi.call("native_sequence", self.boundary_dispatch, sequence, .{self.ptr});
    }

    /// The fence itself is the admission proof. Re-running a Raft read-index
    /// barrier while mutation is frozen could wait for an apply it blocks.
    pub fn open(self: Fence, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: types.ScanOptions) !View {
        return Abi.call("open", self.boundary_dispatch, self.vtable.open, .{ self.ptr, alloc, from, to, opts });
    }

    /// Forkable immutable cut, captured while the short owner fence is held.
    /// Callers release the fence before opening delayed SQL branches.
    pub fn captureSnapshot(self: Fence, alloc: std.mem.Allocator) !Snapshot {
        const capture = self.vtable.capture_snapshot orelse return error.SqlStatementSnapshotRequired;
        return Abi.call("capture_snapshot", self.boundary_dispatch, capture, .{ self.ptr, alloc });
    }
    pub fn captureRanked(self: Fence, alloc: std.mem.Allocator, input: RankedInput) !RankedRead {
        const capture = self.vtable.capture_ranked orelse return error.UnsupportedQueryRequest;
        return Abi.call("capture_ranked", self.boundary_dispatch, capture, .{ self.ptr, alloc, input });
    }

    pub fn captureGraph(self: Fence, alloc: std.mem.Allocator, input: @import("cypher_read.zig").Input) !@import("cypher_read.zig").Read {
        const capture = self.vtable.capture_graph orelse return error.CypherSnapshotRequired;
        return Abi.call("capture_graph", self.boundary_dispatch, capture, .{ self.ptr, alloc, input });
    }

    pub fn captureSnapshotWithGraphs(self: Fence, alloc: std.mem.Allocator, indexes: []const []const u8) !Snapshot {
        if (indexes.len == 0) return self.captureSnapshot(alloc);
        const capture = self.vtable.capture_snapshot_with_graphs orelse return error.SqlStatementSnapshotRequired;
        return Abi.call("capture_snapshot_with_graphs", self.boundary_dispatch, capture, .{ self.ptr, alloc, indexes });
    }

    pub fn deinit(self: Fence) void {
        Abi.call("release", self.boundary_dispatch, self.vtable.release, .{self.ptr}) catch unreachable;
    }
};

pub const Snapshot = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: SnapshotAbi.Dispatch = SnapshotAbi.local_dispatch,

    pub const VTable = struct {
        renew: ?*const fn (*anyopaque, ?u64) anyerror!void = null,
        graph_page: ?*const fn (*anyopaque, std.mem.Allocator, RetainedGraphRead.Request) anyerror!RetainedGraphRead.Page = null,
        open: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8, types.ScanOptions) anyerror!View,
        release: *const fn (*anyopaque) void,
    };
    const SnapshotAbi = callbacks.Boundary(VTable);

    pub fn open(self: Snapshot, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: types.ScanOptions) !View {
        return SnapshotAbi.call("open", self.boundary_dispatch, self.vtable.open, .{ self.ptr, alloc, from, to, opts });
    }

    pub fn graphPage(self: Snapshot, alloc: std.mem.Allocator, request: RetainedGraphRead.Request) !RetainedGraphRead.Page {
        try request.check();
        const callback = self.vtable.graph_page orelse return error.SqlStatementSnapshotRequired;
        var page = try SnapshotAbi.call("graph_page", self.boundary_dispatch, callback, .{ self.ptr, alloc, request });
        errdefer page.deinit(alloc);
        try page.proof.validate();
        try request.check();
        return page;
    }

    pub fn renew(self: Snapshot, deadline_ns: ?u64) !void {
        const callback = self.vtable.renew orelse return;
        return SnapshotAbi.call("renew", self.boundary_dispatch, callback, .{ self.ptr, deadline_ns });
    }

    pub fn deinit(self: Snapshot) void {
        SnapshotAbi.call("release", self.boundary_dispatch, self.vtable.release, .{self.ptr}) catch unreachable;
    }
};

test "dynamic statement snapshot must be explicitly supplied by the fenced owner" {
    const Fixture = struct {
        pub fn validate(_: *anyopaque) !void {}
        fn open(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: types.ScanOptions) !View {
            return error.TestUnexpectedResult;
        }
        fn release(_: *anyopaque) void {}
    };
    var token: u8 = 0;
    const fence: Fence = .{ .ptr = &token, .vtable = &.{ .validate = Fixture.validate, .open = Fixture.open, .release = Fixture.release } };
    try std.testing.expectError(error.SqlStatementSnapshotRequired, fence.captureSnapshot(std.testing.allocator));
}
