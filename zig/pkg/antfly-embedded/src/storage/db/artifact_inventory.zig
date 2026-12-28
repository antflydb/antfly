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

//! Ordered desired artifact catalog and independently checked local materialization.
//! The expected bytes are replicated; replica-local readiness never influences
//! the deterministic result of applying the command. All records live in the
//! primary store, so native snapshots carry the complete authority together.
const std = @import("std");
pub const index_key = "\x00\x00__metadata__:indexes";
pub const enrichment_key = "\x00\x00__metadata__:enrichments";
pub const resolver_key = "\x00\x00__metadata__:resolvers";
pub const ordered_key = "\x00\x00__metadata__:ordered_artifact_catalog";
pub const local_key = "\x00\x00__metadata__:artifact_inventory";

pub fn isCatalogKey(key: []const u8) bool {
    return std.mem.eql(u8, key, index_key) or std.mem.eql(u8, key, enrichment_key) or std.mem.eql(u8, key, resolver_key);
}

/// The common DocStore writer refreshes this identity atomically with every
/// catalog put/delete. Readiness and restore audits still use `local`, which
/// independently checks all bytes. Publication reads only this bounded record.
pub fn publicationIdentity(txn: anytype) !?LocalBinding {
    const raw = try get(txn, local_key);
    if (raw.len == 0) return null;
    if (raw.len != 40) return error.ArtifactCatalogCorrupt;
    const epoch = std.mem.readInt(u64, raw[0..8], .little);
    if (epoch == 0) return error.ArtifactCatalogCorrupt;
    return .{ .epoch = epoch, .digest = raw[8..40].* };
}

pub fn requirePublicationDigest(txn: anytype, expected: [32]u8) !void {
    if (try publicationIdentity(txn)) |identity| {
        if (!std.mem.eql(u8, &identity.digest, &expected)) return error.EnrichmentSourceChanged;
    } else {
        // Older stores install the witness only after checking current bytes
        // under the writer. No format migration or repeated catalog scan.
        if (!std.mem.eql(u8, &(try catalogs(txn)).digest(), &expected)) return error.EnrichmentSourceChanged;
        try refresh(txn);
    }
}

pub const dense_artifact_flags_protocol: u16 = 19;
/// One revision-bound scalar replacement may also retire its prior windows.
pub const scalar_window_retirement_protocol: u16 = 20;
/// Reserve the same number across release lines. Floors 21 and 22 were
/// assigned to seeds and reader proofs on main.
pub const ocr_recovery_protocol: u16 = 23;
/// Every applying member must understand visual recipes and attributed PDF units.
pub const visual_description_protocol: u16 = 24;
/// Earlier readers reject the additional page and region selection fields.
pub const caption_selection_protocol: u16 = 25;
pub const content_aware_ocr_protocol: u16 = 26;
pub const retained_literal_protocol: u16 = 27;
pub const multi_literal_protocol: u16 = 28;
pub const model_rotation_protocol: u16 = 29;
pub const max_effect_protocol: u16 = model_rotation_protocol;

pub const Binding = struct {
    epoch: u64,
    digest: [32]u8,
    semantic_digest: [32]u8,
    /// Part of the immutable transfer identity, not a replica-local feature
    /// flag. Protocol 14 captures direct vectors; 15 captures producer effects.
    effect_protocol: u16 = 14,

    pub fn valid(self: Binding) bool {
        return self.epoch != 0 and ((self.effect_protocol >= 14 and self.effect_protocol <= scalar_window_retirement_protocol) or (self.effect_protocol >= ocr_recovery_protocol and self.effect_protocol <= max_effect_protocol));
    }

    /// Protocol 16 extends protocol 15's receipt-backed stream witnesses.
    /// Keep this a capability check so compatible extensions retain them.
    pub fn supportsProducerWitnesses(self: Binding) bool {
        return self.valid() and self.effect_protocol >= 15;
    }
    // Installing a decoder for an unchanged, already receipt-backed
    // catalog must not retire its machine outputs or caller-owned seeds.
    // The complete previous binding is still compared at ordered apply.
    fn canUpgradeModelReader(self: Binding, next: Binding) bool {
        return self.supportsProducerWitnesses() and self.effect_protocol < model_rotation_protocol and
            next.effect_protocol == model_rotation_protocol and self.epoch == next.epoch and
            std.meta.eql(self.digest, next.digest) and std.meta.eql(self.semantic_digest, next.semantic_digest);
    }

    pub fn compatible(a: Binding, b: Binding) bool {
        return a.valid() and b.valid() and a.effect_protocol == b.effect_protocol and std.mem.eql(u8, &a.semantic_digest, &b.semantic_digest);
    }
};
pub const Catalogs = struct {
    indexes: []const u8 = "",
    enrichments: []const u8 = "",
    resolvers: []const u8 = "",

    // Inspect the decoded mode, including escaped JSON. Only catalog changes
    // need discovery. SemanticDigestCache retains the result for readiness.
    pub fn requiresRetainedReplay(a: std.mem.Allocator, raw: []const u8) !bool {
        if (std.mem.indexOf(u8, raw, "preserve_from") == null and std.mem.indexOf(u8, raw, "compare_with") == null and std.mem.indexOf(u8, raw, "recovery_render") == null and std.mem.indexOfScalar(u8, raw, '\\') == null) return false;
        return (try visualProtocol(a, raw)) >= retained_literal_protocol;
    }

    fn visualProtocol(alloc: std.mem.Allocator, raw: []const u8) !u16 {
        if (raw.len == 0) return 0;
        const parsed = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch |err| {
            if (err == error.OutOfMemory) return err;
            return 0;
        };
        defer parsed.deinit();
        const root = parsed.value;
        if (root != .object) return 0;
        const kind = root.object.get("type") orelse return 0;
        if (kind != .string or !std.mem.eql(u8, kind.string, "document_extraction")) return 0;
        const config = root.object.get("config") orelse return 0;
        if (config != .object) return 0;
        const ocr = config.object.get("ocr") orelse return 0;
        if (ocr != .object) return 0;
        if (ocr.object.contains("compare_with")) return multi_literal_protocol;
        if (ocr.object.contains("preserve_from") or ocr.object.contains("recovery_render")) return retained_literal_protocol;
        if (ocr.object.contains("content_aware") or ocr.object.contains("detector")) return content_aware_ocr_protocol;
        const mode = ocr.object.get("mode") orelse return 0;
        if (mode != .string or !std.mem.eql(u8, mode.string, "visual_descriptions")) return 0;
        if (ocr.object.contains("caption_selection") or ocr.object.contains("caption_regions") or ocr.object.contains("caption_pages")) return caption_selection_protocol;
        return visual_description_protocol;
    }

    /// Select capabilities from this immutable definition cut, independently
    /// of the database's monotonic reader floor. Resolver/producer receipts
    /// need protocol 15; grouped producer ownership needs protocol 16.
    /// Base vectors need protocol 17 and scoped chunk vectors need protocol 18.
    pub fn requiredEffectProtocol(self: Catalogs, alloc: std.mem.Allocator) !u16 {
        const enrichments = @import("catalog/enrichment_catalog.zig");
        const producers = if (self.enrichments.len != 0)
            try enrichments.deserializeCatalog(alloc, self.enrichments)
        else
            try alloc.alloc(enrichments.EnrichmentConfig, 0);
        defer {
            for (producers) |*cfg| cfg.deinit(alloc);
            alloc.free(producers);
        }
        var visual_floor: u16 = 0;
        for (producers) |cfg| if (cfg.kind == .asset) {
            // Replacement models live in the execution policy. The immutable
            // producer alone cannot tell an older replica to use them.
            if (cfg.execution_json.len != 0) {
                const policy = try @import("enrichment/execution_policy.zig").parseExecutionPolicyJson(alloc, cfg.execution_json);
                if (policy.ocr_reader_model != null or policy.ocr_recovery_model != null or policy.ocr_detector_model != null or policy.invocation_model != null or policy.model_generation != null) return model_rotation_protocol;
            }
            visual_floor = @max(visual_floor, try visualProtocol(alloc, cfg.producer_json));
            if (visual_floor == max_effect_protocol) return visual_floor;
        };
        if (visual_floor != 0) return visual_floor;
        var required: u16 = if (producers.len != 0) 15 else 14;
        for (producers) |cfg| if (cfg.group_source_json.len != 0 or cfg.prior_context_json.len != 0) {
            required = 16;
        };
        if (self.indexes.len != 0) {
            const indexes = @import("catalog/index_manager.zig");
            const configs = try indexes.deserializeCatalog(alloc, self.indexes);
            defer @import("types.zig").freeIndexConfigs(alloc, configs);
            for (configs) |cfg| {
                if (try indexes.denseArtifactFlagsRequired(alloc, cfg)) return dense_artifact_flags_protocol;
                if (try indexes.onlineGeneratedChunkVectorConfig(alloc, cfg, producers)) required = @max(required, 18);
                if (try indexes.onlineBaseGeneratedVectorConfig(alloc, cfg, producers)) required = @max(required, 17);
            }
        }
        if (self.resolvers.len != 0) {
            const configs = try @import("catalog/resolver_catalog.zig").deserializeCatalog(alloc, self.resolvers);
            defer {
                for (configs) |*cfg| cfg.deinit(alloc);
                alloc.free(configs);
            }
            if (configs.len != 0) required = @max(required, 15);
        }
        return required;
    }

    /// Protocol requirements and the installed reader floor are independent.
    /// An activation may raise either, but must never lower an installed floor.
    pub fn effectProtocolFor(self: Catalogs, alloc: std.mem.Allocator, previous: ?Binding, minimum: u16) !u16 {
        const floor = @max(minimum, if (previous) |binding| binding.effect_protocol else 14);
        // The highest supported floor already covers every catalog feature.
        // Ordinary readiness polling must not deserialize all index/producer
        // definitions once that floor is installed. Catalog validation remains
        // owned by admission, semantic binding and materialization.
        if (floor == max_effect_protocol) return floor;
        return @max(try self.requiredEffectProtocol(alloc), floor);
    }

    pub fn jsonStringify(self: Catalogs, stream: anytype) @TypeOf(stream.*).Error!void {
        // AIDX contains arbitrary generation/count bytes, not UTF-8. Catalog
        // control messages are bounded and occur once per schema/copy epoch.
        try @import("relational_integrity_json.zig").write(self, stream);
    }

    /// Compatibility is about definitions, not owner-local physical generation
    /// numbers or catalog insertion order. Exact `digest` still binds all bytes.
    pub fn semanticDigest(self: Catalogs, alloc: std.mem.Allocator) ![32]u8 {
        return @import("artifact_semantics.zig").digest(alloc, self.indexes, self.enrichments, self.resolvers);
    }

    pub fn matchesSemanticDigest(self: Catalogs, alloc: std.mem.Allocator, expected: [32]u8) !bool {
        if (std.meta.eql(expected, try self.semanticDigest(alloc))) return true;
        return std.meta.eql(expected, try @import("artifact_semantics.zig").legacyDigest(alloc, self.indexes, self.enrichments, self.resolvers));
    }

    pub fn digest(self: Catalogs) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-artifact-catalog-v1");
        inline for (.{ self.indexes, self.enrichments, self.resolvers }) |bytes| {
            var size: [8]u8 = undefined;
            std.mem.writeInt(u64, &size, bytes.len, .little);
            hash.update(&size);
            hash.update(bytes);
        }
        return hash.finalResult();
    }
    pub fn deinit(self: *Catalogs, alloc: std.mem.Allocator) void {
        alloc.free(self.indexes);
        alloc.free(self.enrichments);
        alloc.free(self.resolvers);
        self.* = undefined;
    }
};
pub const Command = struct {
    namespace: [24]u8,
    previous: ?Binding = null,
    binding: Binding,
    catalogs: Catalogs,

    pub fn validate(self: Command) !void {
        const previous_epoch = if (self.previous) |p| p.epoch else 0;
        const reader_upgrade = if (self.previous) |previous| previous.canUpgradeModelReader(self.binding) else false;
        if (!self.binding.valid() or (!reader_upgrade and (previous_epoch == std.math.maxInt(u64) or self.binding.epoch != previous_epoch + 1)) or
            !std.mem.eql(u8, &self.binding.digest, &self.catalogs.digest()) or
            self.catalogs.indexes.len > 1024 * 1024 or self.catalogs.enrichments.len > 1024 * 1024 or self.catalogs.resolvers.len > 1024 * 1024 or
            self.catalogs.indexes.len + self.catalogs.enrichments.len + self.catalogs.resolvers.len > 1024 * 1024)
            return error.InvalidArtifactCatalogCommand;
        {
            const semantic = self.binding.semantic_digest;
            if (!(self.catalogs.matchesSemanticDigest(std.heap.page_allocator, semantic) catch return error.InvalidArtifactCatalogCommand)) return error.InvalidArtifactCatalogCommand;
        }
    }
};
pub const Ordered = struct { command: Command, applied_index: u64 };
pub const LocalBinding = struct { epoch: u64, digest: [32]u8 };
pub const Status = struct { ordered: ?Binding, applied_index: u64, local: LocalBinding, ready: bool };

/// Plan against one immutable catalog observation. Catalog bytes are borrowed
/// from the caller; this function never changes their ownership.
pub fn desiredCommand(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, catalogs_value: Catalogs, observed: Status, minimum: u16) !Command {
    const effect_protocol = try catalogs_value.effectProtocolFor(alloc, observed.ordered, minimum);
    if (observed.ready and observed.ordered.?.effect_protocol == effect_protocol) {
        var installed = (try load(alloc, txn)).?;
        defer installed.deinit();
        var command = installed.value.command;
        command.catalogs = catalogs_value;
        return command;
    }
    if (observed.ready and effect_protocol == model_rotation_protocol) {
        const previous = observed.ordered.?;
        var next = previous;
        next.effect_protocol = effect_protocol;
        if (previous.canUpgradeModelReader(next) and std.meta.eql(next.digest, catalogs_value.digest()))
            return .{ .namespace = namespace, .previous = previous, .binding = next, .catalogs = catalogs_value };
    }
    return .{ .namespace = namespace, .previous = observed.ordered, .binding = .{
        .epoch = try std.math.add(u64, if (observed.ordered) |binding| binding.epoch else 0, 1),
        .digest = catalogs_value.digest(),
        .semantic_digest = try catalogs_value.semanticDigest(alloc),
        .effect_protocol = effect_protocol,
    }, .catalogs = catalogs_value };
}

test "ordered artifact inventory only a model reader upgrade can preserve the exact catalog epoch" {
    const a = std.testing.allocator;
    const catalogs_value = Catalogs{ .enrichments = "[]" };
    const old: Binding = .{ .epoch = 2, .digest = catalogs_value.digest(), .semantic_digest = try catalogs_value.semanticDigest(a), .effect_protocol = 15 };
    var command: Command = .{ .namespace = @splat(1), .catalogs = catalogs_value, .binding = old, .previous = old };
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.binding.effect_protocol = model_rotation_protocol;
    try command.validate();
    command.previous.?.effect_protocol = 14;
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.previous = old;
    command.previous.?.semantic_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.previous = old;
    command.catalogs.enrichments = " [ ] ";
    command.binding.digest = command.catalogs.digest();
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.binding.epoch += 1;
    try command.validate();
}

test "grouped sources production ordered artifact inventory compatibility binds the complete effect protocol" {
    const direct: Binding = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3) };
    var extended = direct;
    extended.effect_protocol = 15;
    try std.testing.expect(direct.valid() and extended.valid());
    try std.testing.expect(!direct.compatible(extended));
    try std.testing.expect(extended.compatible(extended));
    try std.testing.expect(!direct.supportsProducerWitnesses());
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = 16;
    try std.testing.expect(extended.supportsProducerWitnesses());
    try std.testing.expect(!direct.compatible(extended));
    extended.effect_protocol = 17;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = 18;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = 19;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = scalar_window_retirement_protocol;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = max_effect_protocol + 1;
    try std.testing.expect(!extended.supportsProducerWitnesses());
    try std.testing.expect(!extended.valid() and !extended.compatible(extended));
}

test "ordered artifact inventory catalog JSON preserves arbitrary binary layout bytes" {
    const original: Catalogs = .{ .indexes = "AIDX\x00\xff\xc0\x80", .enrichments = "[\x80]", .resolvers = "\x00\xfe" };
    const alloc = std.testing.allocator;
    const encoded = try std.json.Stringify.valueAlloc(alloc, original, .{});
    defer alloc.free(encoded);
    var parsed = try std.json.parseFromSlice(Catalogs, alloc, encoded, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    try std.testing.expectEqualDeep(original, parsed.value);
}

pub fn validateRequest(req: anytype) !void {
    const command = req.artifact_catalog orelse return;
    try command.validate();
    const empty: @TypeOf(req) = .{};
    inline for (@typeInfo(@TypeOf(req)).@"struct".field_names, @typeInfo(@TypeOf(req)).@"struct".field_types) |reflected_name, field_type| {
        if (comptime std.mem.eql(u8, reflected_name, "document_version_scheme")) continue;
        if (comptime !std.mem.eql(u8, reflected_name, "artifact_catalog") and !std.mem.eql(u8, reflected_name, "sync_level") and !std.mem.eql(u8, reflected_name, "online_source") and !std.mem.eql(u8, reflected_name, "merge_checkpoint") and !std.mem.eql(u8, reflected_name, "merge_replication")) {
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (@field(req, reflected_name).len != 0) return error.InvalidArtifactCatalogCommand;
            } else if (!std.meta.eql(@field(req, reflected_name), @field(empty, reflected_name))) return error.InvalidArtifactCatalogCommand;
        }
    }
    if (req.online_source) |source| if (source != .admit or req.merge_checkpoint != null or req.merge_replication != null or !std.meta.eql(source.admit.artifact_catalog, @as(?Binding, command.binding))) return error.InvalidArtifactCatalogCommand;
    if (req.merge_checkpoint) |checkpoint| if (checkpoint.kind != .accept and checkpoint.kind != .begin_copy) return error.InvalidArtifactCatalogCommand;
    if (req.merge_replication) |context| {
        const checkpoint = req.merge_checkpoint orelse return error.InvalidArtifactCatalogCommand;
        if (checkpoint.transition_id != context.transition_id or checkpoint.donor_group_id != context.donor_group_id or checkpoint.receiver_group_id != context.receiver_group_id or !std.meta.eql(checkpoint.copy_attempt, context.copy_attempt)) return error.InvalidArtifactCatalogCommand;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], context.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], context.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], context.identity_namespace.range_id, .big);
        if (!std.mem.eql(u8, &namespace, &command.namespace)) return error.InvalidArtifactCatalogCommand;
    }
}

fn get(txn: anytype, key: []const u8) ![]const u8 {
    return txn.get(key) catch |err| {
        if (err == error.NotFound) return "";
        return err;
    };
}
/// Content identity fences this scalar cache across publication, rollback and
/// restored histories. No cached value borrows a transaction or catalog buffer.
pub const SemanticDigestCache = struct {
    mutex: std.atomic.Mutex = .unlocked,
    entry: ?struct { catalog: [32]u8, semantic: [32]u8 } = null,
    protocol_entry: ?struct { catalog: [32]u8, required: u16 } = null,

    /// Reader floors below the latest capability still need feature discovery.
    /// Cache that discovery by immutable catalog content so an upgrade does not
    /// add catalog parsing to every ordinary readiness poll.
    pub fn effectProtocolFor(self: *SemanticDigestCache, alloc: std.mem.Allocator, value: Catalogs, previous: ?Binding, minimum: u16) !u16 {
        const floor = @max(minimum, if (previous) |binding| binding.effect_protocol else 14);
        if (floor == max_effect_protocol) return floor;
        const identity = value.digest();
        {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
            defer self.mutex.unlock();
            if (self.protocol_entry) |cached| if (std.mem.eql(u8, &cached.catalog, &identity)) return @max(floor, cached.required);
        }
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const required = try value.requiredEffectProtocol(arena.allocator());
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        self.protocol_entry = .{ .catalog = identity, .required = required };
        return @max(floor, required);
    }

    pub fn get(self: *SemanticDigestCache, alloc: std.mem.Allocator, value: Catalogs) ![32]u8 {
        const identity = value.digest();
        {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
            defer self.mutex.unlock();
            if (self.entry) |cached| if (std.mem.eql(u8, &cached.catalog, &identity)) return cached.semantic;
        }
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const semantic = try value.semanticDigest(arena.allocator());
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        self.entry = .{ .catalog = identity, .semantic = semantic };
        return semantic;
    }
};

test "leann protocol readiness caches catalog discovery across floor upgrades" {
    var cache = SemanticDigestCache{};
    const catalogs_value = Catalogs{};
    try std.testing.expectEqual(@as(u16, 18), try cache.effectProtocolFor(std.testing.allocator, catalogs_value, null, 18));
    // A cache hit needs no allocator, including after a semantic-cache lookup.
    _ = try cache.get(std.testing.allocator, catalogs_value);
    try std.testing.expectEqual(@as(u16, 18), try cache.effectProtocolFor(std.testing.failing_allocator, catalogs_value, null, 18));
    // Another immutable catalog cannot inherit that cached requirement.
    if (cache.effectProtocolFor(std.testing.allocator, .{ .enrichments = "[" }, null, 18)) |_| {
        return error.TestUnexpectedResult;
    } else |_| {}
}

pub fn catalogs(txn: anytype) !Catalogs {
    return .{ .indexes = try get(txn, index_key), .enrichments = try get(txn, enrichment_key), .resolvers = try get(txn, resolver_key) };
}
pub fn copyCatalogs(alloc: std.mem.Allocator, txn: anytype) !Catalogs {
    const view = try catalogs(txn);
    const indexes = try alloc.dupe(u8, view.indexes);
    errdefer alloc.free(indexes);
    const enrichments = try alloc.dupe(u8, view.enrichments);
    errdefer alloc.free(enrichments);
    return .{ .indexes = indexes, .enrichments = enrichments, .resolvers = try alloc.dupe(u8, view.resolvers) };
}
pub fn local(txn: anytype) !LocalBinding {
    const bytes = try get(txn, local_key);
    const current = (try catalogs(txn)).digest();
    if (bytes.len == 0) return .{ .epoch = 0, .digest = current };
    if (bytes.len != 40) return error.ArtifactCatalogCorrupt;
    // A missed mutation hook or corrupt restore must not authorize readiness.
    if (!std.mem.eql(u8, bytes[8..40], &current)) return error.ArtifactCatalogDrift;
    return .{ .epoch = std.mem.readInt(u64, bytes[0..8], .little), .digest = current };
}
/// Called in the same write transaction as every local catalog mutation.
pub fn refresh(txn: anytype) !void {
    const bytes = try get(txn, local_key);
    if (bytes.len != 0 and bytes.len != 40) return error.ArtifactCatalogCorrupt;
    const current = (try catalogs(txn)).digest();
    if (bytes.len == 40 and std.mem.eql(u8, bytes[8..40], &current)) return;
    const previous = if (bytes.len == 40) std.mem.readInt(u64, bytes[0..8], .little) else 0;
    var encoded: [40]u8 = undefined;
    std.mem.writeInt(u64, encoded[0..8], std.math.add(u64, previous, 1) catch return error.ArtifactCatalogEpochExhausted, .little);
    @memcpy(encoded[8..40], &current);
    try txn.put(local_key, &encoded);
}
pub fn load(alloc: std.mem.Allocator, txn: anytype) !?std.json.Parsed(Ordered) {
    const raw = try get(txn, ordered_key);
    if (raw.len == 0) return null;
    const parsed = std.json.parseFromSlice(Ordered, alloc, raw, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.ArtifactCatalogCorrupt,
    };
    errdefer parsed.deinit();
    parsed.value.command.validate() catch return error.ArtifactCatalogCorrupt;
    if (parsed.value.applied_index == 0) return error.ArtifactCatalogCorrupt;
    return parsed;
}
pub fn stageOrdered(alloc: std.mem.Allocator, txn: anytype, command: Command, applied_index: u64) !void {
    const raw = try prepareOrdered(alloc, txn, command, applied_index);
    defer if (raw) |value| alloc.free(value);
    if (raw) |value| try txn.put(ordered_key, value);
    try @import("artifact_catalog_activation.zig").stage(alloc, txn, command);
}

pub fn prepareOrdered(alloc: std.mem.Allocator, txn: anytype, command: Command, applied_index: u64) !?[]u8 {
    try command.validate();
    if (applied_index == 0) return error.InvalidArtifactCatalogCommand;
    const old = try load(alloc, txn);
    defer if (old) |value| value.deinit();
    if (old) |value| {
        if (!std.mem.eql(u8, &value.value.command.namespace, &command.namespace)) return error.ArtifactCatalogScopeChanged;
        if (std.meta.eql(value.value.command.binding, command.binding)) return null;
        if (!std.meta.eql(command.previous, @as(?Binding, value.value.command.binding)) or applied_index <= value.value.applied_index)
            return error.ArtifactCatalogEpochChanged;
    } else if (command.previous != null) return error.ArtifactCatalogEpochChanged;
    return try std.json.Stringify.valueAlloc(alloc, Ordered{ .command = command, .applied_index = applied_index }, .{});
}
pub fn status(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8) !Status {
    const current = try local(txn);
    const ordered = try load(alloc, txn);
    defer if (ordered) |value| value.deinit();
    const value = ordered orelse return .{ .ordered = null, .applied_index = 0, .local = current, .ready = false };
    return .{ .ordered = value.value.command.binding, .applied_index = value.value.applied_index, .local = current, .ready = std.mem.eql(u8, &value.value.command.namespace, &namespace) and std.mem.eql(u8, &value.value.command.binding.digest, &current.digest) };
}
pub fn requireReady(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, expected: Binding) !void {
    const observed = try status(alloc, txn, namespace);
    if (!observed.ready or !std.meta.eql(observed.ordered, @as(?Binding, expected))) return error.ArtifactCatalogDrift;
}

pub fn requireCompatibleReady(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, expected: Binding) !void {
    const observed = try status(alloc, txn, namespace);
    if (!observed.ready or observed.ordered == null or !expected.valid() or !observed.ordered.?.valid() or observed.ordered.?.effect_protocol != expected.effect_protocol) return error.ArtifactCatalogDrift;
    if (observed.ordered.?.compatible(expected)) return;
    // An existing ordered command may carry the pre-policy digest. Validate
    // against its exact current catalogs rather than accepting an arbitrary
    // mismatched digest or rewriting immutable proof bytes.
    if (!(try (try catalogs(txn)).matchesSemanticDigest(alloc, expected.semantic_digest))) return error.ArtifactCatalogDrift;
}

/// A new owner must establish its own ordering. Copying a source's seal into a
/// split or restore target would incorrectly inherit that source's Raft cut.
pub fn invalidateOrdered(txn: anytype) !void {
    txn.delete(ordered_key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    txn.delete("__metadata__:artifact_reconcile_intent") catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    txn.delete("__metadata__:artifact_reconcile_resolver_cursor") catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
}

const TestTxn = struct {
    values: std.StringHashMap([]u8),
    fn init() TestTxn {
        return .{ .values = std.StringHashMap([]u8).init(std.testing.allocator) };
    }
    pub fn deinit(self: *TestTxn) void {
        var it = self.values.iterator();
        while (it.next()) |entry| {
            std.testing.allocator.free(entry.key_ptr.*);
            std.testing.allocator.free(entry.value_ptr.*);
        }
        self.values.deinit();
    }
    pub fn get(self: *TestTxn, key: []const u8) anyerror![]const u8 {
        return self.values.get(key) orelse error.NotFound;
    }
    pub fn put(self: *TestTxn, key: []const u8, value: []const u8) !void {
        const copy = try std.testing.allocator.dupe(u8, value);
        errdefer std.testing.allocator.free(copy);
        if (self.values.getPtr(key)) |old| {
            std.testing.allocator.free(old.*);
            old.* = copy;
        } else {
            const owned_key = try std.testing.allocator.dupe(u8, key);
            errdefer std.testing.allocator.free(owned_key);
            try self.values.put(owned_key, copy);
        }
    }
    pub fn delete(self: *TestTxn, key: []const u8) anyerror!void {
        const old = self.values.fetchRemove(key) orelse return error.NotFound;
        std.testing.allocator.free(old.key);
        std.testing.allocator.free(old.value);
    }
    pub fn openPhysicalCursorAdapter(self: *TestTxn) !Cursor {
        return .{ .txn = self };
    }
    const Cursor = struct {
        txn: *TestTxn,
        const Item = struct { key: []const u8, value: []const u8 };
        pub fn seekAtOrAfter(self: *Cursor, key: []const u8) !?Item {
            var found: ?Item = null;
            var it = self.txn.values.iterator();
            while (it.next()) |entry| {
                const candidate = entry.key_ptr.*;
                if (std.mem.order(u8, candidate, key) == .lt) continue;
                if (found) |previous| if (std.mem.order(u8, candidate, previous.key) != .lt) continue;
                found = .{ .key = candidate, .value = entry.value_ptr.* };
            }
            return found;
        }
        pub fn close(_: *Cursor) void {}
    };
};

test "ordered artifact inventory semantic compatibility ignores history order and owner generations" {
    const alloc = std.testing.allocator;
    const empty: Catalogs = .{};
    const historical: Catalogs = .{ .indexes = "AIDX\x02\x00\x00\x00\x00\x00\x00\x00", .enrichments = " [ ] ", .resolvers = "[]" };
    try std.testing.expectEqual(try empty.semanticDigest(alloc), try historical.semanticDigest(alloc));
    const header = "AIDX\x02\x00\x00\x00\x02\x00\x00\x00";
    const a = "\x01\x00\x00\x00a\x00\x02\x00\x00\x00{}";
    const b = "\x01\x00\x00\x00b\x00\x02\x00\x00\x00{}";
    const one = "\x01\x00\x00\x00\x00\x00\x00\x00";
    const two = "\x02\x00\x00\x00\x00\x00\x00\x00";
    const first: Catalogs = .{ .indexes = header ++ a ++ one ++ b ++ two };
    const second: Catalogs = .{ .indexes = header ++ b ++ one ++ a ++ two, .enrichments = "[]" };
    const left: Binding = .{ .epoch = 1, .digest = first.digest(), .semantic_digest = try first.semanticDigest(alloc) };
    const right: Binding = .{ .epoch = 9, .digest = second.digest(), .semantic_digest = try second.semanticDigest(alloc) };
    try std.testing.expect(!std.mem.eql(u8, &left.digest, &right.digest));
    try std.testing.expect(left.compatible(right));
    const json_prefix = "AIDX\x02\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00a\x00\x0d\x00\x00\x00";
    const json_left: Catalogs = .{ .indexes = json_prefix ++ "{\"a\":1,\"b\":2}" ++ one };
    const json_right: Catalogs = .{ .indexes = json_prefix ++ "{\"b\":2,\"a\":1}" ++ two };
    const json_changed: Catalogs = .{ .indexes = json_prefix ++ "{\"b\":3,\"a\":1}" ++ two };
    try std.testing.expectEqual(try json_left.semanticDigest(alloc), try json_right.semanticDigest(alloc));
    try std.testing.expect(!std.mem.eql(u8, &try json_left.semanticDigest(alloc), &try json_changed.semanticDigest(alloc)));
    const changed: Catalogs = .{ .indexes = header ++ a ++ one ++ a ++ two };
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, changed.semanticDigest(alloc));
    const renamed: Catalogs = .{ .indexes = header ++ a ++ one ++ "\x01\x00\x00\x00c\x00\x02\x00\x00\x00{}" ++ two };
    try std.testing.expect(!std.mem.eql(u8, &left.semantic_digest, &try renamed.semanticDigest(alloc)));
    var forged: Command = .{ .namespace = @splat(1), .binding = left, .catalogs = first };
    forged.binding.semantic_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, forged.validate());
}

test "ordered artifact inventory is deterministic despite local drift and recovers after reconciliation" {
    const alloc = std.testing.allocator;
    var leader = TestTxn.init();
    defer leader.deinit();
    var follower = TestTxn.init();
    defer follower.deinit();
    const expected: Catalogs = .{ .indexes = "AIDX\x02\x00\x00\x00\x00\x00\x00\x00", .resolvers = "[]", .enrichments = "[]" };
    const command: Command = .{ .namespace = @splat(1), .binding = .{ .epoch = 1, .digest = expected.digest(), .semantic_digest = try expected.semanticDigest(alloc) }, .catalogs = expected };
    try leader.put(index_key, expected.indexes);
    try leader.put(resolver_key, expected.resolvers);
    try leader.put(enrichment_key, expected.enrichments);
    try refresh(&leader);
    try follower.put(index_key, "different-local-index");
    try refresh(&follower);
    try stageOrdered(alloc, &leader, command, 7);
    try stageOrdered(alloc, &follower, command, 7);
    try std.testing.expectEqualSlices(u8, try leader.get(ordered_key), try follower.get(ordered_key));
    try requireReady(alloc, &leader, command.namespace, command.binding);
    try std.testing.expectError(error.ArtifactCatalogDrift, requireReady(alloc, &follower, command.namespace, command.binding));
    try follower.put(index_key, expected.indexes);
    try follower.put(resolver_key, expected.resolvers);
    try follower.put(enrichment_key, expected.enrichments);
    try refresh(&follower);
    try requireReady(alloc, &follower, command.namespace, command.binding);
    const restored = (try load(alloc, &follower)).?;
    defer restored.deinit();
    try std.testing.expectEqualSlices(u8, expected.indexes, restored.value.command.catalogs.indexes);
    try std.testing.expect(!(try status(alloc, &follower, @splat(2))).ready);
    try invalidateOrdered(&follower);
    try std.testing.expect(!(try status(alloc, &follower, command.namespace)).ready);
}

test "ordered artifact inventory covers every config generation and rejects stale ordering" {
    const alloc = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    const initial = try catalogs(&txn);
    const command: Command = .{ .namespace = @splat(1), .binding = .{ .epoch = 1, .digest = initial.digest(), .semantic_digest = try initial.semanticDigest(alloc) }, .catalogs = initial };
    try stageOrdered(alloc, &txn, command, 9);
    try stageOrdered(alloc, &txn, command, 9);
    inline for (.{ index_key, enrichment_key, resolver_key }) |key| {
        try txn.put(key, "config-or-generation-change");
        try refresh(&txn);
        try std.testing.expectError(error.ArtifactCatalogDrift, requireReady(alloc, &txn, command.namespace, command.binding));
        try txn.delete(key);
        try refresh(&txn);
    }
    var next = command;
    next.binding.epoch = 2;
    next.previous = command.binding;
    try std.testing.expectError(error.ArtifactCatalogEpochChanged, stageOrdered(alloc, &txn, next, 8));
    try stageOrdered(alloc, &txn, next, 10);
    try std.testing.expectError(error.ArtifactCatalogEpochChanged, stageOrdered(alloc, &txn, command, 11));
    try txn.put(index_key, "untracked-corruption");
    try std.testing.expectError(error.ArtifactCatalogDrift, local(&txn));
}

test "resolver curation semantic cache fences content generations and rollback without allocations" {
    var cache: SemanticDigestCache = .{};
    var old: Catalogs = .{ .resolvers = "[{\"name\":\"r\",\"config_generation\":1}]" };
    const first = try cache.get(std.testing.allocator, old);
    var empty: [0]u8 = .{};
    var bounded = std.heap.FixedBufferAllocator.init(&empty);
    try std.testing.expectEqualDeep(first, try cache.get(bounded.allocator(), old));
    var next = old;
    next.resolvers = "[{\"name\":\"r\",\"config_generation\":2}]";
    try std.testing.expectError(error.OutOfMemory, cache.get(bounded.allocator(), next));
    const second = try cache.get(std.testing.allocator, next);
    try std.testing.expect(!std.mem.eql(u8, &first, &second));
    try std.testing.expectEqualDeep(first, try cache.get(std.testing.allocator, old));
    old.resolvers = "[{\"name\":\"different\",\"config_generation\":1}]";
    try std.testing.expectError(error.OutOfMemory, cache.get(bounded.allocator(), old));
}

test "content aware OCR requires a compatible catalog reader even for explicit false" {
    try std.testing.expectEqual(content_aware_ocr_protocol, try Catalogs.visualProtocol(std.testing.allocator,
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":false}}}
    ));
}

test "content aware OCR rotations require capable replicas for the same producer" {
    const a = std.testing.allocator;
    const catalog = @import("catalog/enrichment_catalog.zig");
    const raw = try catalog.serializeCatalog(a, &.{.{
        .name = "literal",
        .kind = .asset,
        .source_field = "pdf",
        .producer_json = "{\"type\":\"document_extraction\",\"config\":{\"ocr\":{\"content_aware\":true}}}",
        .execution_json = "{\"ocr_reader_model\":\"owner/next@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}",
    }});
    defer a.free(raw);
    const cut = Catalogs{ .enrichments = raw };
    try std.testing.expectEqual(model_rotation_protocol, try cut.requiredEffectProtocol(a));
}
