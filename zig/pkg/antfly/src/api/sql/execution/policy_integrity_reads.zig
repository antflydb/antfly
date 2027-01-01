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

//! Request-owned authority cache retaining native pinned routing and fanout.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const operation = @import("antfly_local_sources").api_operation;
const domain = @import("antfly_local_sources").system_catalog_domain;
const http = @import("antfly_source_root").antfly_sources.http_server;

const Owner = struct {
    database: []const u8,
    // The caller already pins the physical ID for writes. A legacy
    // fallback also has to prove it via the forward catalog lookup.
    forward_id: ?u64 = null,

    pub fn requireId(self: Owner, expected: ?u64) !u64 {
        const id = expected orelse return error.RowPolicyCatalogChanged;
        if (id == 0 or (self.forward_id != null and self.forward_id.? != id)) return error.RowPolicyCatalogChanged;
        return id;
    }
};

/// Resolve one bounded batch in the caller's scratch arena. Legacy
/// default.public tables predate reverse bindings. The absence of a
/// binding alone never proves a table's identity or its database.
pub fn resolveOwners(
    source: http.StatusSource,
    scratch: std.mem.Allocator,
    context: operation.RequestContext,
    physicals: []const []const u8,
    revision: ?u64,
    mode: enum { sign, discover },
) !struct { revision: u64, owners: []const Owner } {
    if (physicals.len > 256) return error.CatalogCommandTooLarge;
    const reversed = try source.systemCatalog(scratch, context, .{ .resolve_many = .{ .storage_names = physicals, .expected_revision = revision } });
    const names = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, scratch, reversed, .{});
    if (names.logical_names.len != physicals.len or (revision != null and names.revision != revision.?)) return error.RowPolicyCatalogChanged;
    const owners = try scratch.alloc(Owner, physicals.len);
    var targets: std.ArrayList(domain.Target) = .empty;
    for (physicals, names.logical_names, owners) |physical, logical, *owner| {
        const target = if (logical) |name| try domain.Target.parse(name) else legacy: {
            // A generated storage name can never be a legacy policy scope.
            if (std.mem.startsWith(u8, physical, "table:")) return error.RowPolicyCatalogChanged;
            break :legacy domain.Target.literal(physical) catch return error.RowPolicyCatalogChanged;
        };
        owner.* = .{ .database = target.database };
        if (logical == null or mode == .discover) try targets.append(scratch, target);
    }
    // No extra RPC on the ordinary, fully bound write path.
    if (targets.items.len != 0) {
        const forward = try source.systemCatalog(scratch, context, .{ .resolve_many = .{ .targets = targets.items, .expected_revision = names.revision } });
        const resolved = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, scratch, forward, .{});
        if (resolved.revision != names.revision or resolved.tables.len != targets.items.len) return error.RowPolicyCatalogChanged;
        var next: usize = 0;
        for (physicals, names.logical_names, owners) |physical, logical, *owner| {
            if (logical != null and mode == .sign) continue;
            const table = resolved.tables[next] orelse return error.RowPolicyCatalogChanged;
            next += 1;
            if (table.table_id == 0 or !std.mem.eql(u8, table.name, physical)) return error.RowPolicyCatalogChanged;
            if (logical == null) try table.requireRequestAccess(context.native_service, context.sql_relation_owner);
            owner.forward_id = table.table_id;
        }
    }
    return .{ .revision = names.revision, .owners = owners };
}

pub const Cache = struct {
    /// Borrowed from the immutable, already-authorized admission frame. This
    /// is a routing witness, never a grant: the proof provider still signs it.
    pub const Binding = struct { table_id: u64, database: []const u8, schema_version: ?u32 = null };
    pub const Bindings = struct {
        ptr: *const anyopaque,
        resolve: *const fn (*const anyopaque, []const u8) anyerror!?Binding,
    };
    server: *http.ApiHttpServer,
    context: operation.RequestContext,
    known: ?Bindings = null,
    arena: std.heap.ArenaAllocator,
    mutex: std.Io.Mutex = .init,
    entries: std.StringHashMapUnmanaged(?operation.RowPolicyIntegrityRead.Proof) = .empty,

    pub fn init(server: *http.ApiHttpServer, context: operation.RequestContext) Cache {
        return .{ .server = server, .context = context, .arena = .init(server.alloc) };
    }
    pub fn deinit(self: *Cache) void {
        self.arena.deinit();
    }
    pub fn attach(self: *Cache, context: operation.RequestContext) operation.RequestContext {
        var result = context;
        if (result.row_policy_integrity_read == null) result = self.overlay(context);
        return result;
    }
    /// A write/transaction admission owns a distinct, immutable authority
    /// frame. Initialize this cache after that scope reaches its final address.
    /// Its proofs must never share a physical-name-only cache with another
    /// frame, even when the same table appears in both.
    pub fn overlay(self: *Cache, context: operation.RequestContext) operation.RequestContext {
        var result = context;
        if (self.server.cfg.trusted_principal_secret != null and
            (context.row_policy_credential != null or context.row_policy_proof_provider != null))
            result.row_policy_integrity_read = .{ .ptr = self, .authorize = authorize };
        return result;
    }
    fn authorize(ptr: *anyopaque, _: std.mem.Allocator, physical: []const u8) !?operation.RowPolicyIntegrityRead.Proof {
        const self: *Cache = @ptrCast(@alignCast(ptr));
        const io = self.server.embedding_provider_runtime.io;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        try self.context.ensureActive();
        if (self.entries.get(physical)) |cached| return cached;
        // Discovery and signing can allocate transient catalog/proof buffers.
        // Retain only the final token and database for this admission's life.
        var scratch = std.heap.ArenaAllocator.init(self.server.alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        const known = if (self.known) |bindings| try bindings.resolve(bindings.ptr, physical) else null;
        const binding = known orelse try self.discover(a, physical);
        if (binding.table_id == 0 or binding.database.len == 0) return error.RowPolicyCatalogChanged;
        const proof: ?operation.RowPolicyIntegrityRead.Proof = if (self.context.row_policy_proof_provider) |provider| scoped: {
            switch (try provider.sign(provider.ptr, a, binding.table_id, physical, binding.database, binding.schema_version, .integrity)) {
                .handled => |admission| break :scoped if (admission) |signed| .{ .token = signed.proof, .database = binding.database } else null,
                .unhandled => if (known != null) return error.RowPolicyCatalogChanged,
            }
            // Discovered participants retain the prior admission's authority.
            // The SQL target grant cannot authorize an unrelated parent table.
            if (self.context.row_policy_integrity_read) |prior|
                break :scoped try prior.authorize(prior.ptr, a, physical);
            const token = try self.server.rowPolicyIntegrityReadProof(a, self.context, binding.table_id, physical, binding.database);
            break :scoped if (token) |bytes| .{ .token = bytes, .database = binding.database } else null;
        } else legacy: {
            if (known != null) return error.RowPolicyCatalogChanged;
            const token = try self.server.rowPolicyIntegrityReadProof(a, self.context, binding.table_id, physical, binding.database);
            break :legacy if (token) |bytes| .{ .token = bytes, .database = binding.database } else null;
        };
        try self.context.ensureActive();
        const retained = self.arena.allocator();
        const owned: ?operation.RowPolicyIntegrityRead.Proof = if (proof) |value| .{
            .token = try retained.dupe(u8, value.token),
            .database = try retained.dupe(u8, value.database),
        } else null;
        try self.entries.put(retained, try retained.dupe(u8, physical), owned);
        return owned;
    }
    fn discover(self: *Cache, a: std.mem.Allocator, physical: []const u8) !Binding {
        const resolved = try resolveOwners(self.server.source, a, self.context, &.{physical}, null, .discover);
        const owner = resolved.owners[0];
        return .{ .table_id = owner.forward_id orelse return error.RowPolicyCatalogChanged, .database = owner.database };
    }
};

test "SQL privileges legacy policy owners require a matching forward identity" {
    const Source = struct {
        forwards: usize = 0,
        response: enum { valid, absent, renamed, stale, incomplete, service } = .valid,

        fn call(raw: *anyopaque, a: std.mem.Allocator, _: operation.RequestContext, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input != .resolve_many) return error.UnexpectedCall;
            const query = input.resolve_many;
            if (query.storage_names.len != 0) {
                const logical = try a.alloc(?[]const u8, query.storage_names.len);
                for (query.storage_names, logical) |name, *entry| {
                    entry.* = if (std.mem.eql(u8, name, "table:bound"))
                        try (domain.Target{ .database = "other", .table = "orders" }).resourceNameAlloc(a)
                    else
                        null;
                }
                return std.json.Stringify.valueAlloc(a, domain.ResolvedMany{ .revision = 5, .tables = &.{}, .logical_names = logical }, .{});
            }
            try std.testing.expectEqual(@as(?u64, 5), query.expected_revision);
            self.forwards += 1;
            const tables = try a.alloc(?domain.ResolvedTable, query.targets.len);
            for (query.targets, tables) |target, *entry| {
                try std.testing.expect(target.isDefault());
                entry.* = if (self.response == .absent) null else .{
                    .name = if (self.response == .renamed) "other" else target.table,
                    .table_id = if (std.mem.eql(u8, target.table, "sales.events")) 7 else 9,
                    .native_service = if (self.response == .service) .memory else null,
                };
            }
            return std.json.Stringify.valueAlloc(a, domain.ResolvedMany{
                .revision = if (self.response == .stale) 6 else 5,
                .tables = if (self.response == .incomplete) &.{} else tables,
            }, .{});
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var state: Source = .{};
    const source: http.StatusSource = .{ .ptr = &state, .vtable = &.{ .status = undefined, .system_catalog = Source.call } };
    const bound = try resolveOwners(source, a, .{}, &.{"table:bound"}, 5, .sign);
    try std.testing.expectEqualStrings("other", bound.owners[0].database);
    try std.testing.expectEqual(@as(usize, 0), state.forwards);
    const result = try resolveOwners(source, a, .{}, &.{ "sales.events", "table:bound", "docs" }, null, .sign);
    try std.testing.expectEqual(@as(usize, 1), state.forwards);
    try std.testing.expectEqualStrings("default", result.owners[0].database);
    try std.testing.expectEqual(@as(u64, 7), try result.owners[0].requireId(7));
    try std.testing.expectError(error.RowPolicyCatalogChanged, result.owners[0].requireId(8));
    try std.testing.expectEqualStrings("other", result.owners[1].database);
    try std.testing.expectEqual(@as(u64, 9), try result.owners[2].requireId(9));
    try std.testing.expectError(error.RowPolicyCatalogChanged, resolveOwners(source, a, .{}, &.{"table:orphan"}, null, .sign));
    try std.testing.expectError(error.RowPolicyCatalogChanged, resolveOwners(source, a, .{}, &.{"docs"}, 4, .sign));
    const read = try resolveOwners(source, a, .{}, &.{"docs"}, null, .discover);
    try std.testing.expectEqual(@as(?u64, 9), read.owners[0].forward_id);
    inline for (.{ .absent, .renamed, .stale, .incomplete }) |response| {
        state.response = response;
        try std.testing.expectError(error.RowPolicyCatalogChanged, resolveOwners(source, a, .{}, &.{"docs"}, null, .sign));
    }
    state.response = .service;
    try std.testing.expectError(error.Forbidden, resolveOwners(source, a, .{}, &.{"docs"}, null, .sign));
}

test "SQL privileges integrity proof caches remain bound to their admission authority" {
    const a = std.testing.allocator;
    const Source = struct {
        calls: usize = 0,
        fn call(raw: *anyopaque, alloc: std.mem.Allocator, _: operation.RequestContext, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (input != .resolve_many) return error.UnexpectedCall;
            const request = input.resolve_many;
            if (request.storage_names.len == 1) return std.json.Stringify.valueAlloc(alloc, .{ .revision = @as(u64, 1), .tables = @as([]const ?domain.ResolvedTable, &.{}), .logical_names = .{@as([]const u8, if (std.mem.eql(u8, request.storage_names[0], "physical_docs")) "docs" else "parent")} }, .{});
            if (request.targets.len != 1) return error.UnexpectedCall;
            const docs = std.mem.eql(u8, request.targets[0].table, "docs");
            return std.json.Stringify.valueAlloc(alloc, .{ .revision = @as(u64, 1), .tables = .{.{ .table_id = @as(u64, if (docs) 7 else 8), .name = @as([]const u8, if (docs) "physical_docs" else "physical_parent") }} }, .{});
        }
    };
    const Frame = struct {
        label: []const u8,
        calls: usize = 0,
        allow: bool = true,
        bound: bool = false,
        fn binding(_: *const anyopaque, physical: []const u8) !?Cache.Binding {
            if (!std.mem.eql(u8, physical, "physical_docs")) return null;
            return .{ .table_id = 7, .database = "default", .schema_version = 3 };
        }
        fn sign(raw: *const anyopaque, alloc: std.mem.Allocator, id: u64, _: []const u8, database: []const u8, version: ?u32, purpose: @import("../../../usermgr/mod.zig").row_policy_authority.Purpose) !operation.RowPolicyProofProvider.Result {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (id != 7 or !self.allow) return .unhandled;
            try std.testing.expectEqualStrings("default", database);
            try std.testing.expectEqual(if (self.bound) @as(?u32, 3) else null, version);
            try std.testing.expectEqual(.integrity, purpose);
            self.calls += 1;
            return .{ .handled = .{ .proof = try alloc.dupe(u8, self.label), .admitted_at_seconds = 123 } };
        }
    };
    const Parent = struct {
        calls: usize = 0,
        fn read(raw: *anyopaque, _: std.mem.Allocator, physical: []const u8) !?operation.RowPolicyIntegrityRead.Proof {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!std.mem.eql(u8, physical, "physical_parent")) return error.Forbidden;
            self.calls += 1;
            return .{ .token = "native-parent-proof", .database = "default" };
        }
    };
    var source: Source = .{};
    var server = http.ApiHttpServer.init(a, .{ .trusted_principal_secret = "01234567890123456789012345678901" }, .{ .ptr = &source, .vtable = &.{ .status = undefined, .system_catalog = Source.call } }, null, null);
    defer server.deinit();
    var parent: Parent = .{};
    var first: Frame = .{ .label = "sql-frame-a", .bound = true };
    var second: Frame = .{ .label = "sql-frame-b" };
    var denied: Frame = .{ .label = "denied", .allow = false };
    for ([_]*Frame{ &first, &second, &denied }, 0..) |frame, ordinal| {
        const context: operation.RequestContext = .{ .row_policy_integrity_read = .{ .ptr = &parent, .authorize = Parent.read }, .row_policy_proof_provider = .{ .ptr = frame, .sign = Frame.sign } };
        var cache = Cache.init(&server, context);
        defer cache.deinit();
        if (frame.bound) cache.known = .{ .ptr = frame, .resolve = Frame.binding };
        const scoped = cache.overlay(context).row_policy_integrity_read.?;
        const before = source.calls;
        if (ordinal == 2) {
            try std.testing.expectError(error.Forbidden, scoped.authorize(scoped.ptr, a, "physical_docs"));
            continue;
        }
        for (0..2) |_| {
            const proof = (try scoped.authorize(scoped.ptr, a, "physical_docs")).?;
            try std.testing.expectEqualStrings(frame.label, proof.token);
        }
        try std.testing.expectEqual(@as(usize, 1), frame.calls);
        try std.testing.expectEqual(before + @as(usize, if (frame.bound) 0 else 2), source.calls);
        for (0..2) |_| {
            const proof = (try scoped.authorize(scoped.ptr, a, "physical_parent")).?;
            try std.testing.expectEqualStrings("native-parent-proof", proof.token);
        }
    }
    try std.testing.expectEqual(@as(usize, 2), parent.calls);
    try std.testing.expectEqual(@as(usize, 0), denied.calls);
    try std.testing.expectEqual(@as(usize, 8), source.calls);
    // A binding is not permission. Declined signing cannot borrow another
    // admission frame's authority, even when it names the same table.
    const denied_context: operation.RequestContext = .{ .row_policy_integrity_read = .{ .ptr = &parent, .authorize = Parent.read }, .row_policy_proof_provider = .{ .ptr = &denied, .sign = Frame.sign } };
    var denied_cache = Cache.init(&server, denied_context);
    defer denied_cache.deinit();
    denied_cache.known = .{ .ptr = &denied, .resolve = Frame.binding };
    const denied_scoped = denied_cache.overlay(denied_context).row_policy_integrity_read.?;
    try std.testing.expectError(error.RowPolicyCatalogChanged, denied_scoped.authorize(denied_scoped.ptr, a, "physical_docs"));
    try std.testing.expectEqual(@as(usize, 8), source.calls);
    try std.testing.expectEqual(@as(usize, 2), parent.calls);
}
