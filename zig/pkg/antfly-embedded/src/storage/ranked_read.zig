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

//! Sequential local operations on a single ranked statement. Only the
//! physical owner sees the DB and its transaction. The caller holds the
//! database lease and the prepared request until release.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const types = @import("db/types.zig");
const callbacks = @import("../runtime_callback_abi.zig");
const Allocator = std.mem.Allocator;
const artifact_ids = @import("db/artifact_ids.zig");

pub const Read = struct {
    pub const TraceContext = @import("db/operation_trace.zig").Context;
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: Abi.Dispatch = Abi.local_dispatch,
    reserved: bool = false,
    read_revision: u64,
    target_revision: u64,
    schema_version: ?u32,
    identity_generation: u64,
    target_identity_generation: ?u64 = null,
    projection_ready: ?bool = null,
    range_digest: [32]u8,
    /// Physical primary lineage. Only the complete tuple with read
    /// revision, schema, identity and range identifies a published view.
    publication: ?[16]u8 = null,
    sequence_domain: ?[16]u8 = null,
    visibility_window: ?@import("statement_timeline.zig").Window = null,

    /// Wrap a native reader in a local owner. Preserve the complete
    /// statement evidence across the ABI, including future proof fields.
    /// The inner reader keeps its own dispatch for calls back into storage.
    pub fn wrapLocal(self: Read, ptr: *anyopaque, vtable: *const VTable) Read {
        var wrapped = self;
        wrapped.ptr = ptr;
        wrapped.vtable = vtable;
        wrapped.boundary_dispatch = Abi.local_dispatch;
        return wrapped;
    }

    /// Bind both byte strings without exporting document keys in the RPC.
    pub fn rangeDigest(start: []const u8, end: []const u8) [32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, @intCast(start.len), .big);
        hash.update(&length);
        hash.update(start);
        hash.update(end);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest;
    }

    pub const Stats = @FieldType(types.SearchRequest, "distributed_text_stats");
    // The coordinator chooses groups from the scored prefixes. Neither a
    // foreign document ordinal nor caller-selected fields cross this boundary.
    pub const UnitKey = struct {
        id: []const u8,
        envelope: []const u8,

        fn check(self: UnitKey, a: Allocator, ref: types.ArtifactRef) !void {
            if (ref.kind != .asset or ref.unit_id == null or ref.source != null) return error.InvalidChunkArtifact;
            const canonical = try artifact_ids.artifactPublicIdAlloc(a, ref);
            defer a.free(canonical);
            if (!std.mem.eql(u8, self.id, canonical)) return error.InvalidChunkArtifact;
            const parsed = try record_reader.parseFromSlice(struct { _hierarchy_unit_revision_token: []const u8 }, a, self.envelope, .{});
            defer parsed.deinit();
            if (parsed.value._hierarchy_unit_revision_token.len == 0) return error.InvalidChunkArtifact;
        }

        fn open(self: UnitKey, a: Allocator) !types.SearchHit {
            var hit = types.SearchHit{ .id = try a.dupe(u8, self.id) };
            errdefer hit.deinit(a);
            hit.artifact_ref = try artifact_ids.decodeArtifactPublicIdAlloc(a, self.id) orelse return error.InvalidChunkArtifact;
            try self.check(a, hit.artifact_ref.?);
            hit.stored_data = try a.dupe(u8, self.envelope);
            return hit;
        }
    };

    pub const UnitEvidence = struct {
        // The payload and its matching passages can have different owners.
        // ID-only hits still need an affirmative generation check.
        hydrated: bool,
        stored_data: ?[]u8,
        chunk_hits: []types.ChunkHit,
    };

    pub fn freeUnits(a: Allocator, rows: []UnitEvidence) void {
        for (rows) |row| {
            if (row.stored_data) |bytes| a.free(bytes);
            for (row.chunk_hits) |*chunk| chunk.deinit(a);
            a.free(row.chunk_hits);
        }
        a.free(rows);
    }

    pub fn unitKeys(a: Allocator, selected: []const types.SearchHit) ![]UnitKey {
        if (selected.len == 0 or selected.len > types.max_canonical_hierarchy_groups) return error.QueryCandidateBudgetExceeded;
        const keys = try a.alloc(UnitKey, selected.len);
        errdefer a.free(keys);
        for (keys, selected) |*key, hit| {
            key.* = .{ .id = hit.id, .envelope = hit.stored_data orelse return error.InvalidChunkArtifact };
            try key.check(a, hit.artifact_ref orelse return error.InvalidChunkArtifact);
        }
        return keys;
    }

    pub const Placement = @import("read_consistency.zig").ReadSafetyBarrier.Placement;
    pub fn retainedPlacement(self: Read) !?Placement {
        const lookup = self.vtable.retained_placement orelse return null;
        return Abi.call("retained_placement", self.boundary_dispatch, lookup, .{self.ptr});
    }

    pub const VTable = struct {
        retained_placement: ?*const fn (*anyopaque) anyerror!?Placement = null,
        align_reserved: ?*const fn (*anyopaque) anyerror!?u64 = null,
        validate: *const fn (*anyopaque) anyerror!void,
        field: *const fn (*anyopaque, usize) anyerror!?[]const u8,
        stats: *const fn (*anyopaque, Allocator, usize) anyerror!Stats,
        search: *const fn (*anyopaque, Allocator, []const Stats) anyerror!types.SearchResult,
        temporal: *const fn (*anyopaque, Allocator, ?[]const u8, TraceContext) anyerror![]u8,
        release: *const fn (*anyopaque) void,
        background: ?*const fn (*anyopaque, Allocator, ?[]const u8) anyerror![]u8 = null,
        authorize_graph_keys: ?*const fn (*anyopaque, Allocator, []const []const u8) anyerror![]bool = null,
        bind_scope: ?*const fn (*anyopaque, types.SearchRequest) anyerror!void = null,
        /// The retained reader owns a certifiable completed prefix. Call
        /// only after releasing the capture fence, within admission's budget.
        validate_admission: ?*const fn (*anyopaque, u64, bool) anyerror!void = null,
        check_primary_interval: ?*const fn (*anyopaque) anyerror!void = null,
        units: ?*const fn (*anyopaque, Allocator, []const Stats, []const UnitKey, bool) anyerror![]UnitEvidence = null,
    };
    const Abi = callbacks.Boundary(VTable);

    /// Called on the original owner after the last statement pin. The
    /// epoch never leaves the storage engine and cannot be compared across
    /// owners. A missed interval requires a completely new admission.
    pub fn checkPrimaryInterval(self: Read) !void {
        const check = self.vtable.check_primary_interval orelse return error.SqlStatementSnapshotRequired;
        return Abi.call("check_primary_interval", self.boundary_dispatch, check, .{self.ptr});
    }

    pub fn validateAdmission(self: Read, deadline: u64, unchanged: bool) !void {
        const check = self.vtable.validate_admission orelse return error.SqlStatementSnapshotRequired;
        return Abi.call("validate_admission", self.boundary_dispatch, check, .{ self.ptr, deadline, unchanged });
    }

    pub fn authorizeGraphKeys(self: Read, a: Allocator, keys: []const []const u8) ![]bool {
        const check = self.vtable.authorize_graph_keys orelse return error.UnsupportedQueryRequest;
        return Abi.call("authorize_graph_keys", self.boundary_dispatch, check, .{ self.ptr, a, keys });
    }

    pub fn bindScope(self: Read, req: types.SearchRequest) !void {
        const bind = self.vtable.bind_scope orelse return error.UnsupportedQueryRequest;
        return Abi.call("bind_scope", self.boundary_dispatch, bind, .{ self.ptr, req });
    }

    pub fn alignReserved(self: *Read) !bool {
        if (!self.reserved) return false;
        const expected = self.target_identity_generation orelse return error.CatalogGenerationChanged;
        const align_fn = self.vtable.align_reserved orelse return false;
        const identity = (try Abi.call("align_reserved", self.boundary_dispatch, align_fn, .{self.ptr})) orelse return false;
        if (identity != expected) return error.CatalogGenerationChanged;
        self.visibility_window = null;
        self.read_revision = self.target_revision;
        self.identity_generation = identity;
        self.reserved = false;
        return true;
    }
    pub fn validate(self: Read) !void {
        return Abi.call("validate", self.boundary_dispatch, self.vtable.validate, .{self.ptr});
    }
    pub fn componentField(self: Read, i: usize) !?[]const u8 {
        return Abi.call("field", self.boundary_dispatch, self.vtable.field, .{ self.ptr, i });
    }
    pub fn componentStats(self: Read, a: Allocator, i: usize) !Stats {
        return Abi.call("stats", self.boundary_dispatch, self.vtable.stats, .{ self.ptr, a, i });
    }
    pub fn backgroundCounts(self: Read, a: Allocator, candidates: ?[]const u8) ![]u8 {
        const fold = self.vtable.background orelse return error.UnsupportedQueryRequest;
        return Abi.call("background", self.boundary_dispatch, fold, .{ self.ptr, a, candidates });
    }
    pub fn temporalReduce(self: Read, a: Allocator, shards: ?[]const u8) ![]u8 {
        return self.temporalReduceTraced(a, shards, .{});
    }
    pub fn temporalReduceTraced(self: Read, a: Allocator, shards: ?[]const u8, context: TraceContext) ![]u8 {
        return Abi.call("temporal", self.boundary_dispatch, self.vtable.temporal, .{ self.ptr, a, shards, context });
    }
    pub fn search(self: Read, a: Allocator, lists: []const Stats) !types.SearchResult {
        var result = try Abi.call("search", self.boundary_dispatch, self.vtable.search, .{ self.ptr, a, lists });
        errdefer result.deinit();
        if (result.read_revision != self.read_revision or result.target_revision != self.target_revision)
            return error.CatalogGenerationChanged;
        return result;
    }
    pub fn units(self: Read, a: Allocator, lists: []const Stats, selected: []const types.SearchHit, expand: bool) ![]UnitEvidence {
        const keys = try unitKeys(a, selected);
        defer a.free(keys);
        return self.resolveUnits(a, lists, keys, expand);
    }

    pub fn resolveUnits(self: Read, a: Allocator, lists: []const Stats, keys: []const UnitKey, expand: bool) ![]UnitEvidence {
        const resolve = self.vtable.units orelse return error.UnsupportedQueryRequest;
        if (lists.len > 1 or keys.len == 0 or keys.len > types.max_canonical_hierarchy_groups) return error.InvalidQueryRequest;
        return Abi.call("units", self.boundary_dispatch, resolve, .{ self.ptr, a, lists, keys, expand });
    }

    pub fn deinit(self: Read) void {
        Abi.call("release", self.boundary_dispatch, self.vtable.release, .{self.ptr}) catch unreachable;
    }

    pub fn capture(a: Allocator, db: anytype, fence: anytype, input: @import("statement_read_fence.zig").RankedInput) !Read {
        const DB = @TypeOf(db.*);
        const Owner = struct {
            alloc: Allocator,
            pin: DB.RankedStatement,
            primary_admission: @TypeOf(fence.primary.admission),
            primary_epoch: u64,
            units_selected: bool = false,

            fn checkPrimaryInterval(raw: *anyopaque) !void {
                const owner = from(raw);
                if (owner.pin.reader.db.core.snapshot_admission != owner.primary_admission) return error.CatalogGenerationChanged;
                const current = owner.primary_admission.quietRevision() orelse {
                    std.log.debug("statement interval busy", .{});
                    return error.Backpressured;
                };
                if (current != owner.primary_epoch) {
                    std.log.debug("statement interval mutation from={d} to={d}", .{ owner.primary_epoch, current });
                    return error.Backpressured;
                }
            }

            fn from(raw: *anyopaque) *@This() {
                return @ptrCast(@alignCast(raw));
            }
            fn advance(raw: *anyopaque) !?u64 {
                const pin = &from(raw).pin;
                if (comptime !@hasDecl(DB.RankedStatement, "alignReserved")) return null;
                if (!try pin.alignReserved()) return null;
                return pin.identity();
            }
            fn authorize(raw: *anyopaque, alloc: Allocator, keys: []const []const u8) ![]bool {
                if (comptime !@hasDecl(DB.RankedStatement, "authorizeGraphKeys")) return error.UnsupportedQueryRequest;
                return from(raw).pin.authorizeGraphKeys(alloc, keys);
            }
            fn bind(raw: *anyopaque, req: types.SearchRequest) !void {
                if (comptime !@hasDecl(DB.RankedStatement, "bindScope")) return error.UnsupportedQueryRequest;
                try from(raw).pin.bindScope(req);
            }
            fn check(raw: *anyopaque) !void {
                const owner = from(raw);
                try owner.pin.validateDelivery(owner.alloc);
            }
            fn field(raw: *anyopaque, i: usize) !?[]const u8 {
                return from(raw).pin.componentField(i);
            }
            fn stats(raw: *anyopaque, alloc: Allocator, i: usize) !Stats {
                return from(raw).pin.componentStats(alloc, i);
            }
            fn rank(raw: *anyopaque, alloc: Allocator, lists: []const Stats) !types.SearchResult {
                const pin = &from(raw).pin;
                pin.routed_reduction = true;
                defer pin.routed_reduction = false;
                var page = try pin.searchShard(alloc, lists);
                errdefer page.result.deinit();
                if (page.request.hierarchy_group_level == .unit) {
                    if (page.result.hits.len > types.max_canonical_hierarchy_total_matches) return error.QueryCandidateBudgetExceeded;
                    from(raw).units_selected = true;
                } else if (page.request.hierarchy_grouped_matches) {
                    // Source parents have disjoint owners. With common
                    // statistics and ordering every global winner must be
                    // in its owner's prefix. Expand from that same pin.
                    if (!types.canonicalHierarchyExecutionWithinBudget(page.request)) return error.QueryCandidateBudgetExceeded;
                    const count = @min(page.request.limit, page.result.hits.len);
                    var winners: [32]*types.SearchHit = undefined;
                    var offset: usize = 0;
                    while (offset < count) {
                        const batch = winners[0..@min(count - offset, winners.len)];
                        for (batch, page.result.hits[offset..][0..batch.len]) |*slot, *hit| slot.* = hit;
                        try pin.expandShardWinners(alloc, batch, lists);
                        offset += batch.len;
                    }
                    try pin.validateCurrent();
                }
                return page.result;
            }
            fn resolve(raw: *anyopaque, alloc: Allocator, lists: []const Stats, keys: []const UnitKey, expand: bool) ![]UnitEvidence {
                if (comptime !@hasDecl(DB.RankedStatement, "resolveShardUnit")) return error.UnsupportedQueryRequest;
                const owner = from(raw);
                if (!owner.units_selected) return error.UnsupportedQueryRequest;
                const pin = &owner.pin;
                const req = pin.reader.request;
                if (expand and (!req.hierarchy_grouped_matches or keys.len > req.limit or
                    keys.len * req.max_chunks_per_parent > types.max_canonical_hierarchy_total_matches))
                    return error.QueryCandidateBudgetExceeded;
                try pin.validateCurrent();
                const rows = try alloc.alloc(UnitEvidence, keys.len);
                @memset(rows, .{ .hydrated = false, .stored_data = null, .chunk_hits = &.{} });
                errdefer freeUnits(alloc, rows);
                for (keys, rows) |key, *row| {
                    var hit = try key.open(alloc);
                    defer hit.deinit(alloc);
                    row.hydrated = try pin.resolveShardUnit(alloc, &hit, lists, expand);
                    if (row.hydrated) {
                        row.stored_data = hit.stored_data;
                        hit.stored_data = null;
                    }
                    if (hit.chunk_hits.len > (if (expand) req.max_chunks_per_parent else 0)) return error.QueryCandidateBudgetExceeded;
                    row.chunk_hits = hit.chunk_hits;
                    hit.chunk_hits = &.{};
                }
                try pin.validateCurrent();
                return rows;
            }
            fn background(raw: *anyopaque, alloc: Allocator, candidates: ?[]const u8) ![]u8 {
                return from(raw).pin.backgroundCounts(alloc, candidates);
            }
            fn temporal(raw: *anyopaque, alloc: Allocator, shards: ?[]const u8, context: TraceContext) ![]u8 {
                return from(raw).pin.temporalReduceTraced(alloc, shards, context);
            }
            fn release(raw: *anyopaque) void {
                const self = from(raw);
                self.pin.deinit();
                self.alloc.destroy(self);
            }
        };
        if (input.request.prepared_read_table_id != 0 and input.request.prepared_read_table_id != input.table_id)
            return error.CatalogGenerationChanged;
        const target = try db.statementFenceSequence(fence);
        const owner = try a.create(Owner);
        errdefer a.destroy(owner);
        owner.* = .{ .alloc = a, .primary_admission = fence.primary.admission, .primary_epoch = fence.primary.admission.mutationRevision(), .pin = try db.captureRankedStatementAtFence(a, input.request, fence) };
        errdefer owner.pin.deinit();
        const schema = owner.pin.schemaVersion();
        if (input.schema_version != null and input.schema_version != schema) return error.SchemaVersionChanged;
        const window = if (@hasDecl(DB.RankedStatement, "visibilityWindow")) try owner.pin.visibilityWindow() else null;
        if (window != null and owner.pin.publicationId() == null) return error.CatalogGenerationChanged;
        // An earlier local view needs a shared frontier certificate to
        // participate in a distributed cut. Never silently combine it.
        if (owner.pin.revision() < target and owner.pin.publicationId() == null) return error.IndexRebuilding;
        if (owner.pin.revision() > target or try db.statementFenceSequence(fence) != target) return error.CatalogGenerationChanged;
        return .{
            .ptr = owner,
            .reserved = if (@hasDecl(DB.RankedStatement, "canAlign")) owner.pin.canAlign() else false,
            .vtable = &.{ .authorize_graph_keys = Owner.authorize, .bind_scope = Owner.bind, .align_reserved = Owner.advance, .validate = Owner.check, .check_primary_interval = Owner.checkPrimaryInterval, .field = Owner.field, .stats = Owner.stats, .search = Owner.rank, .units = Owner.resolve, .temporal = Owner.temporal, .background = Owner.background, .release = Owner.release },
            .read_revision = owner.pin.revision(),
            .target_revision = target,
            .schema_version = schema,
            .identity_generation = owner.pin.identity(),
            .target_identity_generation = try db.currentIdentityReadGenerationForRequest(null),
            .projection_ready = owner.pin.projectionReady(),
            .publication = owner.pin.publicationId(),
            .visibility_window = window,
            .sequence_domain = if (@hasDecl(DB.RankedStatement, "sequenceDomain")) owner.pin.sequenceDomain() else null,
            .range_digest = rangeDigest(owner.pin.owner_range.start, owner.pin.owner_range.end),
        };
    }
};
