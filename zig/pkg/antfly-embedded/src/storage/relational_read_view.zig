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

//! Storage-owned statement snapshot capability shared with the API coordinator.
const std = @import("std");
const callbacks = @import("../runtime_callback_abi.zig");
const types = @import("db/types.zig");
const KeyGeneration = @import("statement_read_generation.zig");

pub const View = struct {
    /// Coordinated scans report the number of owner cursors actually opened.
    /// Do not infer it from matching rows or reopen the catalog for profiling.
    groups_queried: usize = 0,
    /// Acknowledgement of an exact unranked text selection. Missing proof is
    /// never permission to run a primary scan for a requested text predicate.
    text_filter_digest: ?[32]u8 = null,
    required_indexes_digest: ?[32]u8 = null,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: Abi.Dispatch = Abi.local_dispatch,

    pub const Row = struct {
        id: []const u8,
        version: u64,
        schema_version: u32,
        value: std.json.Value,
        /// Complete native SQL cells, owned by the page arena.
        typed_cells: ?@import("../sql/catalog.zig").Row.TypedCells = null,
        expected_content_digest: ?[32]u8 = null,
        expected_mutation_revision: ?u64 = null,
        stale_frozen_birth: bool = false,
        document: ?std.json.Value = null,
        /// SQL NULL flags aligned with value.object insertion order. A JSON
        /// payload containing null has a false flag.
        sql_nulls: ?[]const bool = null,

        /// Borrowed SQL view; payload lifetime is exactly the owning page.
        /// Native and legacy providers share the same cell/null accessor.
        pub fn sqlRow(self: Row) @import("../sql/catalog.zig").Row {
            return .{ .id = self.id, .version = self.version, .value = self.value, .typed_cells = self.typed_cells, .sql_nulls = self.sql_nulls, .expected_content_digest = self.expected_content_digest, .expected_mutation_revision = self.expected_mutation_revision, .stale_frozen_birth = self.stale_frozen_birth, .document = self.document };
        }

        pub fn cell(self: Row, name: []const u8) !@import("../sql/catalog.zig").Row.Cell {
            return self.sqlRow().cell(name);
        }
    };
    pub const Page = struct {
        owner_release: ?@import("read_session_contract.zig").Release = null,
        arena: std.heap.ArenaAllocator,
        rows: []const Row,
        after: ?[]const u8,

        /// Leases pin immutable payloads through coordinated merges. The
        /// original page and every output reference release independently.
        lease: ?*Lease = null,
        retained_pages: []Page = &.{},
        columnar_blocks: []const @import("../sql/spill.zig").ColumnarBlock = &.{},
        const Lease = struct { alloc: std.mem.Allocator, refs: std.atomic.Value(usize), page: Page };
        pub fn retain(self: *Page, alloc: std.mem.Allocator) !Page {
            const lease = self.lease orelse blk: {
                const owner = try alloc.create(Lease);
                owner.* = .{ .alloc = alloc, .refs = .init(1), .page = self.* };
                self.lease = owner;
                break :blk owner;
            };
            _ = lease.refs.fetchAdd(1, .monotonic);
            return self.*;
        }
        pub fn deinit(self: *Page) void {
            if (self.lease) |lease| {
                if (lease.refs.fetchSub(1, .acq_rel) == 1) {
                    lease.page.deinit();
                    lease.alloc.destroy(lease);
                }
            } else if (self.owner_release) |owner| {
                self.arena.deinit();
                owner.deinit();
            } else {
                for (self.retained_pages) |*page| page.deinit();
                for (self.columnar_blocks) |block| block.deinit();
                self.arena.deinit();
            }
            self.* = undefined;
        }
    };

    pub const VTable = struct {
        range_proofs: ?*const fn (*anyopaque, std.mem.Allocator) anyerror![]@import("range_protection.zig").Proof = null,
        /// Exact, non-consuming count of the pinned view, or null to scan.
        count_rows: ?*const fn (*anyopaque) anyerror!?u64 = null,
        next: *const fn (*anyopaque, std.mem.Allocator, u32) anyerror!Page,
        normalize: ?*const fn (*anyopaque, std.mem.Allocator, []const types.BatchWrite) anyerror![]types.BatchWrite = null,
        close: *const fn (*anyopaque) void,
    };
    const Abi = callbacks.Boundary(VTable);

    pub const RequestContext = @import("../api/operation.zig").RequestContext;

    /// Embed in a stable local owner. The request is borrowed only during
    /// nextControlled, never stored with the snapshot or a suspended portal.
    /// Keep the compiled View, VTable and foreign callback signature intact.
    pub const Controlled = struct {
        owner: *anyopaque,
        methods: *const Methods,
        discarded: bool = false,

        pub const Methods = struct {
            next: *const fn (*anyopaque, std.mem.Allocator, u32, *const RequestContext) anyerror!Page,
            close: @FieldType(VTable, "close"),
            range_proofs: @FieldType(VTable, "range_proofs") = null,
            count_rows: @FieldType(VTable, "count_rows") = null,
            normalize: @FieldType(VTable, "normalize") = null,
        };
        const local: VTable = .{ .next = pull, .close = close, .range_proofs = proofs, .count_rows = count, .normalize = writes };

        pub fn bind(self: *Controlled, owner: *anyopaque, methods: *const Methods, text: ?[32]u8, indexes: ?[32]u8) View {
            self.* = .{ .owner = owner, .methods = methods };
            return .{ .ptr = self, .vtable = &local, .text_filter_digest = text, .required_indexes_digest = indexes };
        }
        /// A local cleanup may absorb only its own controlled owners.
        /// A foreign boundary or another owner's methods must close itself.
        pub fn ownerFor(view: View, methods: *const Methods) ?*anyopaque {
            if (view.boundary_dispatch != Abi.local_dispatch or view.vtable != &local) return null;
            const slot = cast(view.ptr);
            return if (slot.methods == methods) slot.owner else null;
        }
        fn cast(raw: *anyopaque) *Controlled {
            return @ptrCast(@alignCast(raw));
        }
        fn read(self: *Controlled, alloc: std.mem.Allocator, limit: u32, request: *const RequestContext) !Page {
            if (self.discarded) return error.InvalidSqlCursor;
            return self.methods.next(self.owner, alloc, limit, request);
        }
        fn pull(raw: *anyopaque, alloc: std.mem.Allocator, limit: u32) !Page {
            return cast(raw).read(alloc, limit, &.{});
        }
        fn close(raw: *anyopaque) void {
            const self = cast(raw);
            self.methods.close(self.owner);
        }
        fn count(raw: *anyopaque) !?u64 {
            const self = cast(raw);
            const callback = self.methods.count_rows orelse return null;
            return callback(self.owner);
        }
        fn proofs(raw: *anyopaque, alloc: std.mem.Allocator) ![]@import("range_protection.zig").Proof {
            const self = cast(raw);
            const callback = self.methods.range_proofs orelse return error.SqlRangeTrackingRequired;
            return callback(self.owner, alloc);
        }
        fn writes(raw: *anyopaque, alloc: std.mem.Allocator, rows: []const types.BatchWrite) ![]types.BatchWrite {
            const self = cast(raw);
            const callback = self.methods.normalize orelse return error.UnsupportedSqlExecution;
            return callback(self.owner, alloc, rows);
        }
    };

    /// Consume a standalone cursor, including on allocation failure. Cursors
    /// forked under a statement inherit that owner's pin and never wrap again.
    pub fn pinIndependent(self: View, alloc: std.mem.Allocator, generation: ?KeyGeneration) !View {
        const key = generation orelse return self;
        errdefer self.deinit();
        const cursor = try alloc.create(GenerationCursor);
        cursor.* = .{ .alloc = alloc, .inner = self, .pin = key.pin() };
        var view = cursor.controls.bind(cursor, &GenerationCursor.methods, self.text_filter_digest, self.required_indexes_digest);
        view.groups_queried = self.groups_queried;
        return view;
    }

    const GenerationCursor = struct {
        alloc: std.mem.Allocator,
        inner: View,
        pin: KeyGeneration.Pin,
        controls: Controlled = undefined,

        const methods = Controlled.Methods{
            .next = pull,
            .close = close,
            .count_rows = count,
            .normalize = writes,
            .range_proofs = proofs,
        };

        fn cast(raw: *anyopaque) *@This() {
            return @ptrCast(@alignCast(raw));
        }

        fn pull(raw: *anyopaque, alloc: std.mem.Allocator, limit: u32, request: *const RequestContext) !Page {
            return cast(raw).inner.nextControlled(alloc, limit, request);
        }

        fn count(raw: *anyopaque) !?u64 {
            return cast(raw).inner.countRows();
        }

        fn writes(raw: *anyopaque, alloc: std.mem.Allocator, input: []const types.BatchWrite) ![]types.BatchWrite {
            return cast(raw).inner.normalize(alloc, input);
        }

        fn proofs(raw: *anyopaque, alloc: std.mem.Allocator) ![]@import("range_protection.zig").Proof {
            return cast(raw).inner.rangeProofs(alloc);
        }

        fn close(raw: *anyopaque) void {
            const self = cast(raw);
            self.inner.deinit();
            self.pin.deinit();
            self.alloc.destroy(self);
        }
    };

    /// Foreign and older views keep their original ABI. They can only be
    /// checked before and after the synchronous call, including at EOF.
    pub fn nextControlled(self: View, alloc: std.mem.Allocator, limit: u32, request: *const RequestContext) !Page {
        try request.ensureActive();
        const local = if (self.boundary_dispatch == Abi.local_dispatch and self.vtable == &Controlled.local) Controlled.cast(self.ptr) else null;
        const result: anyerror!Page = if (local) |slot| slot.read(alloc, limit, request) else self.next(alloc, limit);
        var page = result catch |err| {
            request.ensureActive() catch |inactive| return switch (err) {
                error.Unauthorized, error.Forbidden, error.RowPolicyDenied, error.RowPolicyAuthenticationRequired => err,
                else => inactive,
            };
            return err;
        };
        errdefer {
            // A delivered page may have advanced a stateful owner.
            if (local) |slot| slot.discarded = true;
            page.deinit();
        }
        try request.ensureActive();
        return page;
    }

    pub fn countRows(self: View) !?u64 {
        const callback = self.vtable.count_rows orelse return null;
        return Abi.call("count_rows", self.boundary_dispatch, callback, .{self.ptr});
    }
    pub fn next(self: View, alloc: std.mem.Allocator, limit: u32) !Page {
        return Abi.call("next", self.boundary_dispatch, self.vtable.next, .{ self.ptr, alloc, limit });
    }
    pub fn rangeProofs(self: View, alloc: std.mem.Allocator) ![]@import("range_protection.zig").Proof {
        const callback = self.vtable.range_proofs orelse return error.SqlRangeTrackingRequired;
        return Abi.call("range_proofs", self.boundary_dispatch, callback, .{ self.ptr, alloc });
    }
    pub fn normalize(self: View, alloc: std.mem.Allocator, writes: []const types.BatchWrite) ![]types.BatchWrite {
        const callback = self.vtable.normalize orelse return error.UnsupportedSqlExecution;
        return Abi.call("normalize", self.boundary_dispatch, callback, .{ self.ptr, alloc, writes });
    }
    pub fn deinit(self: View) void {
        Abi.call("close", self.boundary_dispatch, self.vtable.close, .{self.ptr}) catch unreachable;
    }
};
