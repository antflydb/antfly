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

//! Pure catalog transformations. The caller commits the returned index catalog
//! with the existing table-definition CAS; no process-local alias state exists.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const V = std.json.Value;
pub const key = "_index_aliases";
pub const receipts_key = "_index_alias_receipts";
pub const receipt_lifetime_ms: u64 = 24 * 60 * 60 * 1000;
pub const max_receipts_per_alias = 128;
pub const max_aliases_per_table = 64;
pub const max_control_bytes = 512 * 1024;

/// Structural detection, including escaped JSON member names. Invalid input
/// fails closed at protocol admission; allocation failures always propagate.
pub fn uses(a: A, bytes: []const u8) A.Error!bool {
    if (std.mem.indexOfScalar(u8, bytes, '\\') == null and std.mem.indexOf(u8, bytes, "_index_alias") == null) return false;
    var parsed = std.json.parseFromSlice(V, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return true,
    };
    defer parsed.deinit();
    return parsed.value == .object and (parsed.value.object.contains(key) or parsed.value.object.contains(receipts_key) or parsed.value.object.contains("_index_alias_epoch"));
}

/// Minimum store capability for the actual persisted alias representation.
/// Legacy bindings/receipts are readable by v3; only lifecycle state needs v4.
pub fn requiredStoreProtocol(a: A, bytes: []const u8) A.Error!u16 {
    if (std.mem.indexOfScalar(u8, bytes, '\\') == null and std.mem.indexOf(u8, bytes, "_index_alias") == null) return 0;
    var parsed = std.json.parseFromSlice(V, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return 4,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return 0;
    if (parsed.value.object.contains("_index_alias_epoch")) return 4;
    return if (parsed.value.object.contains(key) or parsed.value.object.contains(receipts_key)) 3 else 0;
}

pub fn requiredEnvelopeStoreProtocol(a: A, bytes: []const u8) A.Error!u16 {
    var parsed = std.json.parseFromSlice(V, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return 4,
    };
    defer parsed.deinit();
    return envelopeProtocol(a, parsed.value);
}
fn envelopeProtocol(a: A, value: V) A.Error!u16 {
    var required: u16 = 0;
    switch (value) {
        .object => |object| {
            if (object.contains("_index_alias_epoch")) return 4;
            if (object.contains(key) or object.contains(receipts_key)) required = 3;
            var entries = object.iterator();
            while (entries.next()) |entry| {
                const next = if (std.mem.eql(u8, entry.key_ptr.*, "indexes_json") and entry.value_ptr.* == .string)
                    try requiredStoreProtocol(a, entry.value_ptr.string)
                else
                    try envelopeProtocol(a, entry.value_ptr.*);
                required = @max(required, next);
            }
        },
        .array => |items| for (items.items) |item| {
            required = @max(required, try envelopeProtocol(a, item));
        },
        else => {},
    }
    return required;
}

/// Transition envelopes contain TableRecord.indexes_json as an escaped string.
/// Inspect that structural field, never arbitrary prompt/document strings.
pub fn usesEnvelope(a: A, bytes: []const u8) A.Error!bool {
    var parsed = std.json.parseFromSlice(V, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return true,
    };
    defer parsed.deinit();
    return envelopeValue(a, parsed.value);
}
fn envelopeValue(a: A, value: V) A.Error!bool {
    switch (value) {
        .object => |object| {
            if (object.contains(key) or object.contains(receipts_key) or object.contains("_index_alias_epoch")) return true;
            var entries = object.iterator();
            while (entries.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "indexes_json") and entry.value_ptr.* == .string) {
                    if (try uses(a, entry.value_ptr.string)) return true;
                } else if (try envelopeValue(a, entry.value_ptr.*)) return true;
            }
        },
        .array => |array| for (array.items) |item| {
            if (try envelopeValue(a, item)) return true;
        },
        else => {},
    }
    return false;
}

// Privacy job cursors and coverage hints belong to the authoritative metadata
// controller. They are not serving evidence or storage-owner configuration.
// Reuse its exact allowlist; policy, generation, consumer recipes and unknown
// fields remain in the descriptor so semantic changes still replace owners.
fn removePrivacyProgress(root: *V) bool {
    if (root.* != .object) return false;
    const resource = root.object.getPtr("_privacy") orelse return false;
    if (resource.* != .object) return false;
    const before = resource.object.count();
    @import("../privacy/catalog.zig").removeProgress(root);
    return before != resource.object.count();
}

pub fn mayContainOwnerControls(bytes: []const u8) bool {
    return std.mem.indexOfScalar(u8, bytes, '\\') != null or
        std.mem.indexOf(u8, bytes, "_index_alias") != null or
        std.mem.indexOf(u8, bytes, "_privacy") != null;
}

/// Null means the original bytes are already the physical recipe. The fast
/// path allocates nothing; catalogs containing controls are parsed only once.
pub fn physicalProjectionIfNeeded(out: A, bytes: []const u8) !?[]u8 {
    if (!mayContainOwnerControls(bytes)) return null;
    var arena = std.heap.ArenaAllocator.init(out);
    defer arena.deinit();
    var root = try std.json.parseFromSliceLeaky(V, arena.allocator(), bytes, .{});
    if (root != .object) return error.InvalidTableIndexMetadata;
    const removed_aliases = root.object.orderedRemove(key);
    const removed_receipts = root.object.orderedRemove(receipts_key);
    const removed_epoch = root.object.orderedRemove("_index_alias_epoch");
    const removed_privacy_progress = removePrivacyProgress(&root);
    if (!removed_aliases and !removed_receipts and !removed_epoch and !removed_privacy_progress) return null;
    return try std.json.Stringify.valueAlloc(out, root, .{});
}
pub fn physicalProjection(out: A, bytes: []const u8) ![]u8 {
    return (try physicalProjectionIfNeeded(out, bytes)) orelse try out.dupe(u8, bytes);
}

/// Materialize at catalog publication, never on the query hot path.
pub fn queryProjectionIfNeeded(out: A, bytes: []const u8) !?[]u8 {
    if (!mayContainOwnerControls(bytes)) return null;
    var arena = std.heap.ArenaAllocator.init(out);
    defer arena.deinit();
    const a = arena.allocator();
    var root = try std.json.parseFromSliceLeaky(V, a, bytes, .{});
    if (root != .object) return error.InvalidTableIndexMetadata;
    const removed_privacy_progress = removePrivacyProgress(&root);
    if (!root.object.contains(key) and !root.object.contains(receipts_key) and !root.object.contains("_index_alias_epoch") and !removed_privacy_progress) return null;
    _ = root.object.orderedRemove("_index_alias_epoch");
    _ = root.object.orderedRemove(receipts_key);
    if (root.object.getPtr(key)) |declarations| {
        if (declarations.* != .object) return error.InvalidTableIndexMetadata;
        for (declarations.object.values()) |*resource| {
            if (resource.* != .object) return error.InvalidTableIndexMetadata;
            const target = resource.object.get("index") orelse return error.InvalidTableIndexMetadata;
            resource.* = .{ .object = .empty };
            try resource.object.put(a, "index", target);
        }
    }
    return try std.json.Stringify.valueAlloc(out, root, .{});
}

pub fn queryProjection(out: A, bytes: []const u8) ![]u8 {
    return (try queryProjectionIfNeeded(out, bytes)) orelse try out.dupe(u8, bytes);
}

pub const Requirement = enum { queryable, complete };
pub const Request = struct {
    index: []const u8,
    expected_index: ?[]const u8 = null,
    require: Requirement = .complete,
    idempotency_key: []const u8,
};
pub const Resource = struct {
    index: []const u8,
    previous_index: ?[]const u8,
    swapped_at_ms: u64,
    require: Requirement,
    idempotency_key: []const u8,
    readiness: V,
};

const Receipt = struct {
    request: Request,
    response: Resource,
};

/// Retries reconcile the original result even after a later swap or rollback.
/// Receipts have a documented 24-hour retention window and bounded admission.
pub fn replay(a: A, root: V, name: []const u8, request: Request) !?Resource {
    const ledger = root.object.get(receipts_key) orelse return null;
    if (ledger != .object) return error.InvalidTableIndexMetadata;
    const entries = ledger.object.get(name) orelse return null;
    if (entries != .array) return error.InvalidTableIndexMetadata;
    for (entries.array.items) |entry| {
        const receipt = try record_reader.parseFromValueLeaky(Receipt, a, entry, .{});
        if (!std.mem.eql(u8, receipt.request.idempotency_key, request.idempotency_key)) continue;
        if (!std.mem.eql(u8, receipt.request.index, request.index) or receipt.request.require != request.require or
            !optionalEqual(receipt.request.expected_index, request.expected_index)) return error.IndexAliasIdempotencyConflict;
        return receipt.response;
    }
    return null;
}

/// Strong resource validator for conditional deletion, including ABA recreation.
/// The JSON is the same persisted alias representation returned by GET.
pub fn resourceEtag(a: A, bytes: []const u8) ![]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return std.fmt.allocPrint(a, "\"alias-{s}\"", .{std.fmt.bytesToHex(digest, .lower)});
}

// Scope validators to the restored catalog without changing public resources
// or the original idempotency receipts.
pub fn catalogResourceEtag(a: A, root: V, resource: V) ![]u8 {
    const bytes = try std.json.Stringify.valueAlloc(a, resource, .{});
    defer a.free(bytes);
    const epoch = root.object.get("_index_alias_epoch") orelse return resourceEtag(a, bytes);
    const scoped = try std.json.Stringify.valueAlloc(a, .{ epoch, resource }, .{});
    defer a.free(scoped);
    return resourceEtag(a, scoped);
}

pub fn renewRestoreEpoch(a: A, bytes: []const u8, nonce: []const u8) ![]u8 {
    var parsed = try parse(a, bytes);
    defer parsed.deinit();
    if (parsed.value.object.get(key) == null) return a.dupe(u8, bytes);
    try parsed.value.object.put(parsed.arena.allocator(), "_index_alias_epoch", .{ .string = nonce });
    return std.json.Stringify.valueAlloc(a, parsed.value, .{});
}

pub fn remove(a: A, bytes: []const u8, name: []const u8, if_match: ?[]const u8) ![]u8 {
    if (!validName(name)) return error.InvalidIndexAliasRequest;
    const supplied = if_match orelse return error.IndexAliasPreconditionRequired;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var parsed = try parse(scratch, bytes);
    const bindings = parsed.value.object.getPtr(key) orelse return error.IndexAliasNotFound;
    const resource = bindings.object.get(name) orelse return error.IndexAliasNotFound;
    const tag = try catalogResourceEtag(scratch, parsed.value, resource);
    if (!std.mem.eql(u8, supplied, tag)) return error.IndexAliasPreconditionFailed;
    _ = bindings.object.orderedRemove(name);
    // Retain PUT receipts: an old retry must reconcile its original result,
    // never recreate a deleted binding or act on a later same-name alias.
    return std.json.Stringify.valueAlloc(a, parsed.value, .{});
}

fn validName(name: []const u8) bool {
    return name.len != 0 and name.len <= 256 and name[0] != '_' and
        std.mem.indexOfAny(u8, name, "/\x00") == null and !std.mem.eql(u8, name, "enrichments") and !std.mem.eql(u8, name, "resolvers");
}

fn parse(a: A, bytes: []const u8) !std.json.Parsed(V) {
    var result = try std.json.parseFromSlice(V, a, bytes, .{ .allocate = .alloc_always });
    errdefer result.deinit();
    if (result.value != .object) return error.InvalidTableIndexMetadata;
    if (result.value.object.get(key)) |aliases| if (aliases != .object) return error.InvalidTableIndexMetadata;
    return result;
}

pub fn resolve(root: V, name: []const u8) ![]const u8 {
    if (root != .object) return error.InvalidTableIndexMetadata;
    const aliases = root.object.get(key) orelse return name;
    if (aliases != .object) return error.InvalidTableIndexMetadata;
    const resource = aliases.object.get(name) orelse return name;
    if (resource != .object) return error.InvalidTableIndexMetadata;
    const target = resource.object.get("index") orelse return error.InvalidTableIndexMetadata;
    if (target != .string or !root.object.contains(target.string)) return error.InvalidTableIndexMetadata;
    return target.string;
}

pub fn ensureUnreferenced(a: A, bytes: []const u8, name: []const u8) !void {
    var parsed = try parse(a, bytes);
    defer parsed.deinit();
    const aliases = parsed.value.object.get(key) orelse return;
    for (aliases.object.values()) |resource| {
        if (resource != .object) return error.InvalidTableIndexMetadata;
        const target = resource.object.get("index") orelse return error.InvalidTableIndexMetadata;
        if (target != .string) return error.InvalidTableIndexMetadata;
        if (std.mem.eql(u8, target.string, name)) return error.IndexReferencedByAlias;
    }
}

pub fn validateReferences(root: V) !void {
    if (root != .object) return error.InvalidTableIndexMetadata;
    const aliases = root.object.get(key) orelse return;
    if (aliases != .object) return error.InvalidTableIndexMetadata;
    var it = aliases.object.iterator();
    while (it.next()) |entry| {
        if (!validName(entry.key_ptr.*) or root.object.contains(entry.key_ptr.*)) return error.IndexAliasNameConflict;
        const target = try resolve(root, entry.key_ptr.*);
        if (!validName(target)) return error.InvalidTableIndexMetadata;
        _ = try shape(root.object.get(target) orelse return error.IndexReferencedByAlias);
    }
}

/// Alias lifecycle and declaration execution updates do not mutate an object
/// table's physical recipe. Provider configuration remains immutable.
pub fn configurationEqual(a: A, left: []const u8, right: []const u8) !bool {
    if (std.mem.eql(u8, left, right)) return true;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const s = arena.allocator();
    var l = parse(s, left) catch |err| return if (err == error.OutOfMemory) err else false;
    var r = parse(s, right) catch |err| return if (err == error.OutOfMemory) err else false;
    _ = l.value.object.orderedRemove(key);
    _ = l.value.object.orderedRemove(receipts_key);
    _ = l.value.object.orderedRemove("_index_alias_epoch");
    _ = r.value.object.orderedRemove(key);
    _ = r.value.object.orderedRemove(receipts_key);
    _ = r.value.object.orderedRemove("_index_alias_epoch");
    normalizeExecutionPolicies(l.value);
    normalizeExecutionPolicies(r.value);
    return std.mem.eql(u8, try std.json.Stringify.valueAlloc(s, l.value, .{}), try std.json.Stringify.valueAlloc(s, r.value, .{}));
}

/// Both replicated and standalone owners apply these checks to the expected
/// and candidate catalogs before publication. Replay uses the admitted result.
pub fn validateSourceMutation(out: A, before: []const u8, after: []const u8) !void {
    try validateDefaultTextMutation(out, before, after);
    try validateGroupedSourceMutation(out, before, after);
}

/// A default text index can contain postings for an opted-in producer
/// without naming it. Withdrawing that routing leaves no stream to retire
/// those members on future source updates. Check the exact expected catalog
/// before admission only. Older committed transitions must still replay.
pub fn validateDefaultTextMutation(out: A, before: []const u8, after: []const u8) !void {
    if (std.mem.eql(u8, before, after) or after.len == 0) return;
    // Avoid parsing ordinary catalogs containing only full_text_index_v0.
    // Escaped field names and legacy stringified chunkers need decoding.
    if (std.mem.indexOfScalar(u8, before, '\\') == null and
        std.mem.indexOf(u8, before, "\"full_text_index\"") == null) return;
    var arena = std.heap.ArenaAllocator.init(out);
    defer arena.deinit();
    const a = arena.allocator();
    const old = try std.json.parseFromSliceLeaky(V, a, before, .{});
    if (old != .object) return error.InvalidTableIndexMetadata;
    var active: DefaultTextRoutes = .{};
    try active.visitCatalog(a, old, .collect);
    if (active.routes.count() == 0) return;
    const next = try std.json.parseFromSliceLeaky(V, a, after, .{});
    if (next != .object) return error.InvalidTableIndexMetadata;
    try active.visitCatalog(a, next, .retain);
    if (active.routes.count() == 0) return;

    // A consumer must survive with the same physical incarnation. A map
    // keeps this linear even across list-to-map catalog upgrades.
    const metadata = @import("index_metadata.zig");
    const incarnation = @import("index_incarnation.zig");
    var consumers: std.StringHashMapUnmanaged(?u64) = .empty;
    var previous = try metadata.PhysicalIndexes.init(old.object);
    while (try previous.next()) |entry| {
        if (defaultTextConsumer(entry)) try consumers.put(a, entry.name, incarnation.get(entry.config));
    }
    if (consumers.count() == 0) return;
    var current = try metadata.PhysicalIndexes.init(next.object);
    while (try current.next()) |entry| {
        const prior = consumers.getPtr(entry.name) orelse continue;
        if (!defaultTextConsumer(entry)) continue;
        if (incarnation.get(entry.config)) |fresh| if (prior.* != fresh) continue;
        return error.EnrichmentInUse;
    }
}

/// Follow nested declarations just as provisioning does, excluding opaque
/// evidence and provider data inside each enrichment declaration.
fn visitEnrichments(a: A, value: V, receiver: anytype, comptime visit: anytype) !void {
    switch (value) {
        .object => |object| {
            if (object.get("enrichments")) |entries| if (entries == .array) {
                for (entries.array.items) |config| {
                    if (config != .object) continue;
                    const name = config.object.get("name") orelse continue;
                    if (name == .string) try visit(receiver, a, name.string, config);
                }
            };
            for (object.keys(), object.values()) |name, child| {
                if (child != .object and child != .array) continue;
                if (std.mem.eql(u8, name, "enrichments") or @import("index_metadata.zig").isOpaqueEntry(name)) continue;
                try visitEnrichments(a, child, receiver, visit);
            }
        },
        .array => |array| for (array.items) |child| try visitEnrichments(a, child, receiver, visit),
        else => {},
    }
}

/// Only retain the names of enabled producers.
const DefaultTextRoutes = struct {
    routes: std.StringHashMapUnmanaged(DefaultTextProducer) = .empty,

    const Action = enum { collect, retain };

    fn visitCatalog(self: *DefaultTextRoutes, a: A, value: V, comptime action: Action) !void {
        try visitEnrichments(a, value, self, if (action == .collect) collect else retain);
        if (action == .retain and self.routes.count() == 0) return;
        // Embedding shorthand is lowered into a generated chunk enrichment
        // by storage. It has no separate declaration in the public catalog.
        var indexes = try @import("index_metadata.zig").PhysicalIndexes.init(value.object);
        while (try indexes.next()) |entry| {
            const name = try defaultEmbeddingChunks(a, entry) orelse continue;
            if (action == .collect) {
                try self.routes.put(a, name, .chunk);
            } else if (self.routes.get(name) == .chunk) {
                _ = self.routes.remove(name);
            }
        }
    }

    fn collect(self: *DefaultTextRoutes, a: A, name: []const u8, config: V) !void {
        const kind = try defaultTextProducer(a, config) orelse return;
        try self.routes.put(a, name, kind);
    }

    fn retain(self: *DefaultTextRoutes, a: A, name: []const u8, config: V) !void {
        const prior = self.routes.get(name) orelse return;
        if (try defaultTextProducer(a, config) == prior) _ = self.routes.remove(name);
    }
};

/// A grouped producer is certified by its own private-unit baseline. A
/// surviving consumer cannot inherit a different group's already-ready
/// baseline or exchange private units for primary rows. Check only new
/// admissions, so previously committed metadata remains replayable.
fn validateGroupedSourceMutation(out: A, before: []const u8, after: []const u8) !void {
    if (before.len == 0 or after.len == 0 or std.mem.eql(u8, before, after)) return;
    // Every group declares group_by. Escaped keys still need decoding.
    for ([_][]const u8{ before, after }) |bytes| {
        if (std.mem.indexOf(u8, bytes, "\"group_by\"") != null or std.mem.indexOf(u8, bytes, "\\u") != null) break;
    } else return;
    var arena = std.heap.ArenaAllocator.init(out);
    defer arena.deinit();
    const a = arena.allocator();
    var old = try GroupRoutes.init(a, before);
    var next = try GroupRoutes.init(a, after);
    if (!old.grouped and !next.grouped) return;

    const PhysicalIndexes = @import("index_metadata.zig").PhysicalIndexes;
    const incarnation = @import("index_incarnation.zig");
    var consumers: std.StringHashMapUnmanaged(PhysicalIndexes.Entry) = .empty;
    var previous = try PhysicalIndexes.init(old.root.object);
    while (try previous.next()) |entry| try consumers.put(a, entry.name, entry);
    var checked: std.StringHashMapUnmanaged(void) = .empty;
    var current = try PhysicalIndexes.init(next.root.object);
    while (try current.next()) |entry| {
        const prior = consumers.get(entry.name) orelse continue;
        if (incarnation.get(entry.config)) |fresh| if (incarnation.get(prior.config) != fresh) continue;
        const inputs = try old.inputs(a, prior);
        if (inputs.count() == 0) continue;
        const retained = try next.inputs(a, entry);
        for (inputs.keys()) |name| {
            if (!retained.contains(name) or (try checked.getOrPut(a, name)).found_existing) continue;
            if (!std.meta.eql(try old.identity(a, name), try next.identity(a, name))) return error.EnrichmentInUse;
        }
    }
}

const GroupRoutes = struct {
    const groups = @import("../storage/db/group_sources.zig");
    const Names = std.StringArrayHashMapUnmanaged(void);
    const Route = struct {
        name: []const u8,
        kind: enum { group, ordinary },
        source_artifact_name: []const u8,
        source: V,
    };

    root: V,
    routes: std.StringArrayHashMapUnmanaged(Route) = .empty,
    grouped: bool = false,
    defaults: ?Names = null,

    fn init(a: A, bytes: []const u8) !GroupRoutes {
        var self: GroupRoutes = .{ .root = try std.json.parseFromSliceLeaky(V, a, bytes, .{}) };
        if (self.root != .object) return error.InvalidTableIndexMetadata;
        try visitEnrichments(a, self.root, &self, collect);
        return self;
    }

    fn collect(self: *GroupRoutes, a: A, name: []const u8, config: V) !void {
        const kind = config.object.get("kind") orelse V.null;
        const grouped = kind == .string and std.mem.eql(u8, kind.string, "group");
        const upstream = config.object.get("source_artifact_name") orelse V.null;
        if (!grouped and (upstream != .string or upstream.string.len == 0)) return;
        self.grouped = self.grouped or grouped;
        try self.routes.put(a, name, .{
            .name = name,
            .kind = if (grouped) .group else .ordinary,
            .source_artifact_name = if (upstream == .string) upstream.string else "",
            .source = config.object.get("source") orelse .null,
        });
    }

    fn identity(self: *const GroupRoutes, a: A, name: []const u8) !?groups.Digest {
        if (!self.grouped) return null;
        const root = @import("../storage/db/enrichment/enrichment_types.zig").groupRoot(self.routes.values(), name) orelse return null;
        const config = try record_reader.parseFromValueLeaky(groups.Config, a, self.routes.get(root).?.source, .{ .ignore_unknown_fields = true });
        return groups.definitionDigest(root, config);
    }

    fn inputs(self: *GroupRoutes, a: A, entry: @import("index_metadata.zig").PhysicalIndexes.Entry) !Names {
        var names: Names = .empty;
        if (entry.config != .object or entry.definition != .object) return names;
        const config = entry.config.object;
        const kind = entry.definition.object.get("type") orelse V.null;
        if (kind == .string and (std.mem.eql(u8, kind.string, "algebraic") or std.mem.eql(u8, kind.string, "relational"))) return names;
        if (config.get("sources")) |sources| if (sources == .array) {
            for (sources.array.items) |source| try addSource(a, &names, source);
        };
        if (kind == .string and std.mem.eql(u8, kind.string, "embeddings")) {
            if (names.count() != 0) return names;
            if (config.get("external")) |external| if (external == .bool and external.bool) return names;
            // The stored generator owns the embedding. Its chunk name is
            // an output, not an input to the vector projection.
            if (entry.stored) {
                if (config.get("generator")) |generator| if (generator == .object) {
                    const name = generator.object.get("embedding_name") orelse V{ .string = entry.name };
                    if (name == .string) try names.put(a, name.string, {});
                    return names;
                };
            }
            if (config.get("embedding_name")) |name| {
                if (name == .string) try names.put(a, name.string, {});
            } else if (config.get("embedder")) |embedder| {
                if (embedder == .object) try names.put(a, entry.name, {});
            }
            return names;
        }
        if (kind == .string and std.mem.eql(u8, kind.string, "graph")) {
            if (config.get("source")) |source| try addSource(a, &names, source);
            return names;
        }
        for ([_][]const u8{ "artifact_name", "chunk_name" }) |field| {
            const name = config.get(field) orelse continue;
            if (name == .string and name.string.len != 0) try names.put(a, name.string, {});
        }
        if (names.count() != 0) return names;
        if (defaultTextConsumer(entry)) {
            if (self.defaults == null) {
                try addDefaultTextSources(a, self.root, &names);
                self.defaults = names;
            }
            return self.defaults.?;
        }
        return names;
    }

    fn addSource(a: A, names: *Names, source: V) !void {
        if (source != .object) return;
        const name = source.object.get("artifact") orelse return;
        if (name == .string and name.string.len != 0) try names.put(a, name.string, {});
    }
};

fn defaultTextConsumer(entry: @import("index_metadata.zig").PhysicalIndexes.Entry) bool {
    const definition = entry.definition;
    if (definition == .object) {
        if (definition.object.get("type")) |kind| {
            if (kind != .string or !std.mem.eql(u8, kind.string, "full_text")) return false;
        } else if (@import("index_metadata.zig").looksLikeStoredAlgebraicIndexConfig(definition)) return false;
    }
    return usesDefaultTextSources(entry.config);
}

/// Call after resolving the physical index and checking its full-text kind.
/// A named source replaces the implicit routes, even on the default index.
pub fn usesDefaultTextSources(config: V) bool {
    if (config != .object) return true;
    for ([_][]const u8{ "artifact_name", "chunk_name" }) |field| {
        if (config.object.get(field)) |source| if (source != .null) return false;
    }
    if (config.object.get("sources")) |sources| if (sources == .array and sources.array.items.len != 0) return false;
    return true;
}

/// Use the same routing rules for query authorization and mutation fences.
/// The query arena owns any synthesized names for embedding chunkers.
pub fn addDefaultTextSources(a: A, catalog: V, names: *std.StringArrayHashMapUnmanaged(void)) !void {
    if (catalog != .object) return error.InvalidTableIndexMetadata;
    var active: DefaultTextRoutes = .{};
    defer active.routes.deinit(a);
    try active.visitCatalog(a, catalog, .collect);
    var iter = active.routes.keyIterator();
    while (iter.next()) |name| try names.put(a, name.*, {});
}

fn chunkerFeedsDefaultText(chunker: V) bool {
    if (chunker != .object) return false;
    const route = chunker.object.get("full_text_index") orelse return false;
    return route != .null;
}

fn defaultEmbeddingChunks(a: A, entry: @import("index_metadata.zig").PhysicalIndexes.Entry) !?[]const u8 {
    if (entry.definition != .object or entry.config != .object) return null;
    const kind = entry.definition.object.get("type") orelse return null;
    if (kind != .string or !std.mem.eql(u8, kind.string, "embeddings")) return null;
    const config = entry.config.object;
    if (entry.stored) {
        const generator = config.get("generator") orelse return null;
        if (generator != .object) return null;
        const fields = generator.object;
        if (!chunkerFeedsDefaultText(fields.get("chunker") orelse return null)) return null;
        const name = fields.get("chunk_name") orelse fields.get("artifact_name") orelse fields.get("source_field") orelse return null;
        return if (name == .string) name.string else null;
    }
    if (config.get("external")) |external| if (external == .bool and external.bool) return null;
    if (!chunkerFeedsDefaultText(config.get("chunker") orelse return null)) return null;
    return try @import("index_metadata.zig").embeddingChunkNameAlloc(a, entry.name);
}

const DefaultTextProducer = enum { chunk, asset, group };

fn defaultTextProducer(a: A, config: V) !?DefaultTextProducer {
    const value = config.object.get("kind") orelse return null;
    if (value != .string) return null;
    const kind = std.meta.stringToEnum(DefaultTextProducer, value.string) orelse return null;
    if (config.object.get("full_text_index")) |flag| if (flag == .bool and flag.bool) return kind;
    if (kind != .chunk) return null;
    const chunker = config.object.get("chunker") orelse blk: {
        const encoded = config.object.get("chunker_json") orelse return null;
        if (encoded != .string or encoded.string.len == 0) return null;
        break :blk std.json.parseFromSliceLeaky(V, a, encoded.string, .{}) catch |err| {
            if (err == error.OutOfMemory) return err;
            return null;
        };
    };
    return if (chunkerFeedsDefaultText(chunker)) kind else null;
}

/// A physical consumer's incarnation covers its entire artifact recipe. Reject
/// upstream changes while that incarnation survives, including after an alias
/// has moved away: already-bound requests can still carry its old fence. Rebuild
/// dependent indexes under new incarnations before changing their producers.
/// Declaration-level execution policies are prospective and do not change that
/// recipe; provider configuration remains semantic, including same-named keys.
/// This runs on catalog mutations, never on search paths.
pub fn validateDependencyMutation(out: A, before: []const u8, after: []const u8) !void {
    if (std.mem.eql(u8, before, after)) return;
    var arena = std.heap.ArenaAllocator.init(out);
    defer arena.deinit();
    const a = arena.allocator();
    const old = try parse(a, if (before.len == 0) "{}" else before);
    const next = try parse(a, if (after.len == 0) "{}" else after);
    normalizeExecutionPolicies(old.value);
    normalizeExecutionPolicies(next.value);
    try normalizeInheritedEmbeddingRecipes(a, old.value);
    try normalizeInheritedEmbeddingRecipes(a, next.value);
    if (old.value.object.get(key)) |bindings| if (bindings == .object) {
        const current_bindings = next.value.object.get(key);
        for (bindings.object.keys()) |alias| {
            const target = try resolve(old.value, alias);
            if (current_bindings == null or current_bindings.? != .object or !current_bindings.?.object.contains(alias)) continue;
            if (!std.mem.eql(u8, target, try resolve(next.value, alias))) continue;
            const l = old.value.object.get(target) orelse return error.IndexReferencedByAlias;
            const r = next.value.object.get(target) orelse return error.IndexReferencedByAlias;
            if (!ownerRecipeEqual(l, r) or @import("index_incarnation.zig").get(l) != @import("index_incarnation.zig").get(r)) return error.IndexReferencedByAlias;
        }
    };
    const prior = try ArtifactRecipes.init(a, old.value);
    const replacement = try ArtifactRecipes.init(a, next.value);
    var checked: std.StringHashMapUnmanaged(void) = .empty;
    var entries = old.value.object.iterator();
    while (entries.next()) |entry| {
        const name = entry.key_ptr.*;
        const config = entry.value_ptr.*;
        if (config != .object or config.object.get("type") == null) continue;
        const surviving = next.value.object.get(name) orelse continue;
        if (surviving != .object) continue;
        const old_inc = @import("index_incarnation.zig").get(config);
        const new_inc = @import("index_incarnation.zig").get(surviving);
        // A legacy incarnation is implicit. Assigning an explicit fresh one
        // also replaces it; captured legacy alias fences (zero) fail against
        // the new positive generation. Active aliases remain fenced above.
        if (new_inc != null and old_inc != new_inc) continue;
        // An aliased owner also needs protection when only inline enrichment
        // declarations change (these are absent from its runtime config hash).
        try prior.checkSources(a, replacement, config, &checked);
    }
}

// Execution policy governs future invocations, not the accepted recipe of a
// surviving consumer. Normalize only declaration boundaries: provider config,
// prompts and schemas may contain semantic fields also named "execution".
// Retain remaining member order for frozen object-catalog byte comparisons.
fn normalizeExecutionPolicies(root: V) void {
    if (root.object.getPtr("enrichments")) |definitions| removeDeclarationExecution(definitions);
    var entries = root.object.iterator();
    while (entries.next()) |entry| {
        // Control maps can contain aliases named "type" and "execution".
        // They are not index declarations and must retain all their fences.
        if (!validName(entry.key_ptr.*)) continue;
        const config = entry.value_ptr;
        if (config.* != .object) continue;
        const kind = config.object.get("type") orelse continue;
        if (kind != .string) continue;
        _ = config.object.orderedRemove("execution");
        if (config.object.getPtr("enrichments")) |definitions| removeDeclarationExecution(definitions);
    }
}
fn removeDeclarationExecution(definitions: *V) void {
    if (definitions.* != .array) return;
    for (definitions.array.items) |*definition| if (definition.* == .object) {
        _ = definition.object.orderedRemove("execution");
    };
}

// Compare the effective producer contract. Registering an already inherited
// identity is representation-only; changing it still invalidates every reader.
fn normalizeInheritedEmbeddingRecipes(a: A, root: V) !void {
    for (root.object.values()) |*config| {
        if (config.* != .object or config.object.get("embedder") == null) continue;
        const semantic = config.object.get("semantic_producer") orelse continue;
        if (semantic != .string or semantic.string.len == 0) continue;
        const definitions = config.object.getPtr("enrichments") orelse continue;
        if (definitions.* != .array) continue;
        for (definitions.array.items) |*definition| {
            if (definition.* != .object) continue;
            if (definition.object.get("kind")) |kind| {
                if (kind != .string or !std.mem.eql(u8, kind.string, "embedding")) continue;
            }
            if (definition.object.get("producer_json")) |producer| {
                if (producer != .string) continue;
                if (producer.string.len != 0) {
                    const declared = std.json.parseFromSliceLeaky(V, a, producer.string, .{}) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        continue;
                    };
                    const inherited = std.json.parseFromSliceLeaky(V, a, semantic.string, .{}) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        continue;
                    };
                    if (!recipeEqual(declared, inherited)) continue;
                }
            }
            try definition.object.put(a, "producer_json", semantic);
        }
    }
}

const ArtifactRecipes = struct {
    owners: std.StringHashMapUnmanaged(V) = .empty,
    declarations: std.StringHashMapUnmanaged(V) = .empty,

    fn init(a: A, root: V) !ArtifactRecipes {
        var self: ArtifactRecipes = .{};
        if (root.object.get("enrichments")) |definitions| try self.addDeclarations(a, definitions);
        var entries = root.object.iterator();
        while (entries.next()) |entry| {
            const config = entry.value_ptr.*;
            if (config != .object or config.object.get("type") == null) continue;
            if (config.object.get("enrichments")) |definitions| try self.addDeclarations(a, definitions);
            if (config.object.get("embedder") == null) continue;
            if (config.object.get("enrichments")) |definitions| if (definitions == .array) {
                for (definitions.array.items) |definition| if (definition == .object) {
                    const kind = definition.object.get("kind");
                    if (kind != null and (kind.? != .string or !std.mem.eql(u8, kind.?.string, "embedding"))) continue;
                    if (definition.object.get("name")) |name| if (name == .string) try self.owners.put(a, name.string, config);
                };
            };
            if (config.object.get("embedding_name")) |name| if (name == .string) {
                try self.owners.put(a, name.string, config);
            };
            if (config.object.get("sources")) |sources| if (sources == .array) {
                for (sources.array.items) |source| if (source == .object) {
                    if (source.object.get("artifact")) |name| if (name == .string) {
                        try self.owners.put(a, name.string, config);
                    };
                };
            };
        }
        return self;
    }
    fn addDeclarations(self: *ArtifactRecipes, a: A, definitions: V) !void {
        if (definitions != .array) return;
        for (definitions.array.items) |definition| if (definition == .object) {
            if (definition.object.get("name")) |name| if (name == .string) {
                try self.declarations.put(a, name.string, definition);
            };
        };
    }
    fn checkSources(self: ArtifactRecipes, a: A, next: ArtifactRecipes, config: V, checked: *std.StringHashMapUnmanaged(void)) anyerror!void {
        if (config.object.get("sources")) |sources| if (sources == .array) {
            for (sources.array.items) |source| if (source == .object) {
                if (source.object.get("artifact")) |name| if (name == .string) try self.checkArtifact(a, next, name.string, checked);
            };
        };
        if (config.object.get("artifact_name")) |name| if (name == .string) try self.checkArtifact(a, next, name.string, checked);
        if (config.object.get("embedding_name")) |name| if (name == .string) try self.checkArtifact(a, next, name.string, checked);
        if (config.object.get("enrichments")) |definitions| if (definitions == .array) {
            for (definitions.array.items) |definition| if (definition == .object) {
                if (definition.object.get("name")) |name| if (name == .string) try self.checkArtifact(a, next, name.string, checked);
            };
        };
    }
    fn checkArtifact(self: ArtifactRecipes, a: A, next: ArtifactRecipes, name: []const u8, checked: *std.StringHashMapUnmanaged(void)) anyerror!void {
        var current = name;
        while (true) {
            const slot = try checked.getOrPut(a, current);
            if (slot.found_existing) return;
            if (!optionalOwnerRecipeEqual(self.owners.get(current), next.owners.get(current)) or
                !optionalRecipeEqual(self.declarations.get(current), next.declarations.get(current))) return error.IndexReferencedByAlias;
            if (self.declarations.get(current)) |definition| {
                if (definition.object.get("source_artifact_name")) |source| if (source == .string and source.string.len != 0) {
                    current = source.string;
                    continue;
                };
            }
            return;
        }
    }
};
fn optionalRecipeEqual(left: ?V, right: ?V) bool {
    if (left == null or right == null) return left == null and right == null;
    return recipeEqual(left.?, right.?);
}
fn optionalOwnerRecipeEqual(left: ?V, right: ?V) bool {
    if (left == null or right == null) return left == null and right == null;
    return ownerRecipeEqual(left.?, right.?);
}
fn recipeFieldIgnored(name: []const u8, object: std.json.ObjectMap) bool {
    for ([_][]const u8{ "_index_incarnation", "_coverage_incarnation", "description", "validation" }) |field| {
        if (std.mem.eql(u8, name, field)) return true;
    }
    // Only the known index-level embedder is represented by this persisted
    // identity. Never ignore similarly named keys in user input or recipes.
    return std.mem.eql(u8, name, "embedder") and object.contains("semantic_producer");
}
fn ownerRecipeEqual(left: V, right: V) bool {
    if (left != .object or right != .object) return recipeEqual(left, right);
    for (left.object.keys(), left.object.values()) |name, value| {
        if (recipeFieldIgnored(name, left.object)) continue;
        if (!recipeEqual(value, right.object.get(name) orelse return false)) return false;
    }
    for (right.object.keys()) |name| {
        if (!recipeFieldIgnored(name, right.object) and !left.object.contains(name)) return false;
    }
    return true;
}
fn recipeEqual(left: V, right: V) bool {
    if (std.meta.activeTag(left) != std.meta.activeTag(right)) return false;
    return switch (left) {
        .object => |object| blk: {
            for (object.keys(), object.values()) |name, value| {
                if (!recipeEqual(value, right.object.get(name) orelse break :blk false)) break :blk false;
            }
            for (right.object.keys()) |name| {
                if (!object.contains(name)) break :blk false;
            }
            break :blk true;
        },
        .array => |array| blk: {
            if (array.items.len != right.array.items.len) break :blk false;
            for (array.items, right.array.items) |l, r| if (!recipeEqual(l, r)) break :blk false;
            break :blk true;
        },
        .string => |value| std.mem.eql(u8, value, right.string),
        .number_string => |value| std.mem.eql(u8, value, right.number_string),
        .integer => |value| value == right.integer,
        .float => |value| value == right.float,
        .bool => |value| value == right.bool,
        .null => true,
    };
}

fn shape(config: V) !struct { kind: []const u8, sparse: bool } {
    if (config != .object) return error.InvalidTableIndexMetadata;
    const kind = config.object.get("type") orelse return error.InvalidTableIndexMetadata;
    if (kind != .string) return error.InvalidTableIndexMetadata;
    const sparse = config.object.get("sparse") orelse V{ .bool = false };
    if (sparse != .bool) return error.InvalidTableIndexMetadata;
    return .{ .kind = kind.string, .sparse = sparse.bool };
}

/// Readiness is the existing public index readiness object, not inferred from
/// progress percentages. A definition CAS binds this proof to the same catalog.
pub fn put(a: A, bytes: []const u8, name: []const u8, request: Request, readiness: V, now_ms: u64) ![]u8 {
    if (!validName(name) or !validName(request.index) or request.idempotency_key.len == 0 or request.idempotency_key.len > 256) return error.InvalidIndexAliasRequest;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var parsed = try parse(scratch, bytes);
    defer parsed.deinit();
    var root = &parsed.value;
    if (try replay(scratch, root.*, name, request) != null) return a.dupe(u8, bytes);
    if (root.object.contains(name)) return error.IndexAliasNameConflict;
    const target = root.object.get(request.index) orelse return error.IndexNotFound;
    const target_shape = try shape(target);
    var aliases = root.object.get(key) orelse V{ .object = std.json.ObjectMap{} };
    const current = aliases.object.get(name);
    if (current == null and aliases.object.count() >= max_aliases_per_table) return error.IndexAliasReceiptCapacity;
    var previous: ?[]const u8 = null;
    if (current) |value| {
        const resource = try record_reader.parseFromValueLeaky(Resource, scratch, value, .{});
        // Reconcile a lost response before checking the caller's old expected
        // target or today's readiness. A retry never performs a second swap.
        if (std.mem.eql(u8, resource.idempotency_key, request.idempotency_key)) {
            if (!std.mem.eql(u8, resource.index, request.index) or resource.require != request.require or
                !optionalEqual(resource.previous_index, request.expected_index)) return error.IndexAliasIdempotencyConflict;
            return a.dupe(u8, bytes);
        }
        previous = resource.index;
        const old_shape = try shape(root.object.get(resource.index) orelse return error.InvalidTableIndexMetadata);
        if (!std.mem.eql(u8, old_shape.kind, target_shape.kind) or old_shape.sparse != target_shape.sparse) return error.IncompatibleIndexAliasTarget;
    }
    if (!optionalEqual(previous, request.expected_index)) return error.IndexAliasExpectedIndexMismatch;
    if (readiness != .object) return error.IndexAliasTargetNotReady;
    const ready = readiness.object.get(@tagName(request.require)) orelse return error.IndexAliasTargetNotReady;
    if (ready != .bool or !ready.bool) return error.IndexAliasTargetNotReady;
    const encoded = try std.json.Stringify.valueAlloc(scratch, Resource{
        .index = request.index,
        .previous_index = previous,
        .swapped_at_ms = now_ms,
        .require = request.require,
        .idempotency_key = request.idempotency_key,
        .readiness = readiness,
    }, .{});
    try aliases.object.put(scratch, name, try std.json.parseFromSliceLeaky(V, scratch, encoded, .{ .allocate = .alloc_always }));
    try root.object.put(scratch, key, aliases);
    var ledger = root.object.get(receipts_key) orelse V{ .object = .{} };
    if (ledger != .object) return error.InvalidTableIndexMetadata;
    // Reclaim expired receipts for every alias on every mutation. Fresh
    // receipts are never evicted to admit another operation.
    for (ledger.object.values()) |*old| {
        if (old.* != .array) return error.InvalidTableIndexMetadata;
        var retained = V{ .array = std.array_list.Managed(V).init(scratch) };
        for (old.array.items) |entry| {
            const receipt = try record_reader.parseFromValueLeaky(Receipt, scratch, entry, .{});
            if (now_ms -| receipt.response.swapped_at_ms <= receipt_lifetime_ms) try retained.array.append(entry);
        }
        old.* = retained;
    }
    var entries = ledger.object.get(name) orelse V{ .array = std.array_list.Managed(V).init(scratch) };
    if (entries.array.items.len >= max_receipts_per_alias) return error.IndexAliasReceiptCapacity;
    const receipt = try std.json.Stringify.valueAlloc(scratch, Receipt{
        .request = request,
        .response = try record_reader.parseFromSliceLeaky(Resource, scratch, encoded, .{}),
    }, .{});
    try entries.array.append(try std.json.parseFromSliceLeaky(V, scratch, receipt, .{}));
    try ledger.object.put(scratch, name, entries);
    try root.object.put(scratch, receipts_key, ledger);
    var control_root: V = .{ .object = .empty };
    try control_root.object.put(scratch, key, aliases);
    try control_root.object.put(scratch, receipts_key, ledger);
    const control = try std.json.Stringify.valueAlloc(scratch, control_root, .{});
    if (control.len > max_control_bytes) return error.IndexAliasReceiptCapacity;
    return std.json.Stringify.valueAlloc(a, root.*, .{});
}

fn optionalEqual(left: ?[]const u8, right: ?[]const u8) bool {
    if (left) |l| return if (right) |r| std.mem.eql(u8, l, r) else false;
    return right == null;
}

/// Bind a serialized request without rounding decimal operands elsewhere in it.
pub fn parseBoundQuery(a: A, root: V, bytes: []const u8) !V {
    var query = try std.json.parseFromSliceLeaky(V, a, bytes, .{ .allocate = .alloc_always, .parse_numbers = false });
    try bindQuery(a, root, &query);
    return query;
}

// Named text lists are application labels, even if a catalog alias has
// the same spelling. Only vector-list keys name embedding indexes.
fn textListKey(query: V, name: []const u8, single: []const u8) bool {
    if (query.object.get("full_text_search")) |text| {
        if (text != .null and std.mem.eql(u8, name, single)) return true;
    }
    const lists = query.object.get("_full_text_queries") orelse return false;
    if (lists != .array or lists.array.items.len > 16) return false;
    for (lists.array.items) |item| {
        if (item != .object) continue;
        const label = item.object.get("name") orelse continue;
        if (label == .string and std.mem.eql(u8, label.string, name)) return true;
    }
    return false;
}

/// Rewrite only structural index names. Never descend into filters, documents,
/// prompts, or embedding values, which may contain arbitrary user keys.
pub fn bindQuery(a: A, root: V, query: *V) !void {
    if (query.* != .object) return error.InvalidQueryRequest;
    var fences = query.object.get("_index_alias_fences") orelse V{ .array = std.array_list.Managed(V).init(a) };
    if (fences != .array or fences.array.items.len > max_aliases_per_table) return error.InvalidQueryRequest;
    for (fences.array.items) |*fence| {
        if (fence.* != .object) return error.InvalidQueryRequest;
        const name = fence.object.get("name") orelse return error.InvalidQueryRequest;
        const incarnation = fence.object.getPtr("incarnation") orelse return error.InvalidQueryRequest;
        if (incarnation.* == .number_string) {
            const number = std.fmt.parseInt(i64, incarnation.number_string, 10) catch return error.InvalidQueryRequest;
            incarnation.* = .{ .integer = number };
        }
        if (name != .string or incarnation.* != .integer or incarnation.integer < 0) return error.InvalidQueryRequest;
    }
    if (query.object.getPtr("hierarchy")) |hierarchy| if (hierarchy.* == .object) {
        if (hierarchy.object.getPtr("children")) |children| if (children.* == .object) {
            if (children.object.get("index_alias")) |alias| {
                const level = children.object.get("level") orelse return error.InvalidQueryRequest;
                if (level != .string or !std.mem.eql(u8, level.string, "unit") or alias != .string or
                    !validName(alias.string) or children.object.contains("artifact")) return error.InvalidQueryRequest;
                const target = try bindName(a, root, alias.string, &fences);
                if (std.mem.eql(u8, target, alias.string)) return error.InvalidQueryRequest;
                const producer = try unitProducer(a, root, root.object.get(target).?);
                _ = children.object.orderedRemove("index_alias");
                try children.object.put(a, "artifact", .{ .string = try a.dupe(u8, producer) });
            }
        };
    };
    if (query.object.getPtr("full_text_index")) |name| {
        if (name.* != .null) {
            if (name.* != .string) return error.InvalidQueryRequest;
            name.* = .{ .string = try a.dupe(u8, try bindName(a, root, name.string, &fences)) };
        }
    }
    if (query.object.getPtr("indexes")) |names| if (names.* != .null) {
        if (names.* != .array) return error.InvalidQueryRequest;
        for (names.array.items) |*name| {
            if (name.* != .string) return error.InvalidQueryRequest;
            name.* = .{ .string = try a.dupe(u8, try bindName(a, root, name.string, &fences)) };
        }
    };
    for ([_][]const u8{ "embeddings", "sparse_embeddings", "index_distance_bounds", "_embedding_limits", "_list_filters" }) |field| {
        if (query.object.getPtr(field)) |values| {
            if (values.* == .null) continue;
            if (values.* != .object) return error.InvalidQueryRequest;
            var replacement = std.json.ObjectMap{};
            var it = values.object.iterator();
            while (it.next()) |entry| {
                const name = if (std.mem.eql(u8, field, "_list_filters") and textListKey(query.*, entry.key_ptr.*, "$full_text_results"))
                    entry.key_ptr.*
                else
                    try bindName(a, root, entry.key_ptr.*, &fences);
                if (replacement.contains(name)) return error.InvalidQueryRequest;
                try replacement.put(a, try a.dupe(u8, name), entry.value_ptr.*);
            }
            values.* = .{ .object = replacement };
        }
    }
    if (query.object.getPtr("merge_config")) |merge| if (merge.* != .null) {
        if (merge.* != .object) return error.InvalidQueryRequest;
        if (merge.object.getPtr("weights")) |weights| {
            if (weights.* != .object) return error.InvalidQueryRequest;
            var replacement: std.json.ObjectMap = .{};
            var it = weights.object.iterator();
            while (it.next()) |entry| {
                const name = if (textListKey(query.*, entry.key_ptr.*, "full_text"))
                    entry.key_ptr.*
                else
                    try bindName(a, root, entry.key_ptr.*, &fences);
                if (replacement.contains(name)) return error.InvalidQueryRequest;
                try replacement.put(a, try a.dupe(u8, name), entry.value_ptr.*);
            }
            weights.* = .{ .object = replacement };
        }
    };
    for ([_][]const u8{ "graph_queries", "graph_searches", "graph_metric_queries" }) |field| {
        if (query.object.getPtr(field)) |graphs| {
            if (graphs.* == .null) continue;
            if (graphs.* != .object) return error.InvalidQueryRequest;
            for (graphs.object.values()) |*graph| try bindIndexFields(a, root, graph, &fences);
        }
    }
    for ([_][]const u8{ "graph_metric_rerank", "graph_metric" }) |field| {
        if (query.object.getPtr(field)) |metric| try bindIndexFields(a, root, metric, &fences);
    }
    if (fences.array.items.len != 0) try query.object.put(a, "_index_alias_fences", fences);
}

// Bind a page reader to the same physical incarnation as the search alias.
// Walk only declared inputs. Inline enrichments may include unrelated producers.
fn unitProducer(a: A, root: V, index: V) ![]const u8 {
    if (index != .object) return error.InvalidQueryRequest;
    const sources = index.object.get("sources");
    if (sources != null and sources.? != .array) return error.InvalidQueryRequest;
    const recipes = try ArtifactRecipes.init(a, root);
    var selected: ?[]const u8 = null;
    // The catalog retains the single-source shorthand even when the public
    // index resource has normalized it to a sources array.
    if (index.object.get("artifact_name")) |input| {
        if (input != .string) return error.InvalidQueryRequest;
        if (input.string.len != 0) selected = try resolveUnitInput(a, recipes, input.string);
    }
    if (sources) |list| for (list.array.items) |source| {
        if (source != .object) return error.InvalidQueryRequest;
        const input = source.object.get("artifact") orelse return error.InvalidQueryRequest;
        if (input != .string) return error.InvalidQueryRequest;
        const resolved = try resolveUnitInput(a, recipes, input.string);
        if (selected) |prior| if (!std.mem.eql(u8, prior, resolved)) return error.InvalidQueryRequest;
        selected = resolved;
    };
    return selected orelse error.InvalidQueryRequest;
}

fn resolveUnitInput(a: A, recipes: ArtifactRecipes, input: []const u8) ![]const u8 {
    var name = input;
    var remaining = recipes.declarations.count();
    while (true) {
        if (remaining == 0) return error.InvalidQueryRequest;
        remaining -= 1;
        const definition = recipes.declarations.get(name) orelse return error.InvalidQueryRequest;
        if (definition.object.get("source_artifact_name")) |upstream| {
            if (upstream != .string) return error.InvalidQueryRequest;
            if (upstream.string.len != 0) {
                name = upstream.string;
                continue;
            }
        }
        const raw = definition.object.get("producer") orelse definition.object.get("producer_json") orelse return error.InvalidQueryRequest;
        const producer = if (raw == .string) try std.json.parseFromSliceLeaky(V, a, raw.string, .{}) else raw;
        if (producer != .object) return error.InvalidQueryRequest;
        const kind = producer.object.get("type") orelse return error.InvalidQueryRequest;
        if (kind != .string or !std.mem.eql(u8, kind.string, "document_extraction")) return error.InvalidQueryRequest;
        return name;
    }
}

test "index alias unit traversal rejects cyclic, missing and ambiguous sources" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a,
        \\{"enrichments":[{"name":"a","source_artifact_name":"b"},{"name":"b","source_artifact_name":"a"},{"name":"p1","producer":{"type":"document_extraction"}},{"name":"p2","producer":{"type":"document_extraction"}}]}
    , .{});
    for ([_][]const u8{
        \\{"artifact_name":"a"}
        ,
        \\{"artifact_name":"gone"}
        ,
        \\{"sources":[{"artifact":"p1"},{"artifact":"p2"}]}
        ,
    }) |raw| {
        const index = try std.json.parseFromSliceLeaky(V, a, raw, .{});
        try std.testing.expectError(error.InvalidQueryRequest, unitProducer(a, root, index));
    }
}

test "index alias unit traversal selects one upstream producer and fences it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a,
        \\{"_index_aliases":{"live":{"index":"text"}},"text":{"type":"full_text","_index_incarnation":9,"sources":[{"artifact":"chunks"}],"enrichments":[{"name":"chunks","kind":"chunk","source_artifact_name":"pages"},{"name":"pages","kind":"asset","producer":{"type":"document_extraction"}}]}}
    , .{});
    const body =
        \\{"hierarchy":{"children":{"level":"unit","index_alias":"live","parent":{"level":"source","id":"doc"}}}}
    ;
    var query = try std.json.parseFromSliceLeaky(V, a, body, .{});
    try bindQuery(a, root, &query);
    const children = query.object.get("hierarchy").?.object.get("children").?;
    try std.testing.expectEqualStrings("pages", children.object.get("artifact").?.string);
    try std.testing.expect(!children.object.contains("index_alias"));
    try std.testing.expectEqual(@as(i64, 9), query.object.get("_index_alias_fences").?.array.items[0].object.get("incarnation").?.integer);
    for ([_][]const u8{ try std.mem.replaceOwned(u8, a, body, "live", "text"), try std.mem.replaceOwned(u8, a, body, "unit", "member") }) |invalid| {
        var bad = try std.json.parseFromSliceLeaky(V, a, invalid, .{});
        try std.testing.expectError(error.InvalidQueryRequest, bindQuery(a, root, &bad));
    }
}

fn bindName(a: A, root: V, name: []const u8, fences: *V) ![]const u8 {
    const target = try resolve(root, name);
    if (std.mem.eql(u8, name, target)) return target;
    for (fences.array.items) |fence| if (std.mem.eql(u8, fence.object.get("name").?.string, target)) return target;
    const generation = @import("index_incarnation.zig").get(root.object.get(target).?) orelse 0;
    const encoded = try std.json.Stringify.valueAlloc(a, .{ .name = target, .incarnation = generation }, .{});
    try fences.array.append(try std.json.parseFromSliceLeaky(V, a, encoded, .{}));
    return target;
}

fn bindIndexFields(a: A, root: V, value: *V, fences: *V) !void {
    if (value.* == .null) return;
    if (value.* != .object) return error.InvalidQueryRequest;
    for ([_][]const u8{ "index", "index_name" }) |field| {
        if (value.object.getPtr(field)) |name| {
            if (name.* != .string) return error.InvalidQueryRequest;
            name.* = .{ .string = try a.dupe(u8, try bindName(a, root, name.string, fences)) };
        }
    }
}

test "alias binding preserves exact operands and accepts existing integer fences" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a,
        \\{"v":{"type":"embeddings"},"_index_aliases":{"live":{"index":"v"}}}
    , .{});
    const bound = try parseBoundQuery(a, root,
        \\{"indexes":["live"],"filter_query":{"equals":1.12345678901234567890123},"_index_alias_fences":[{"name":"v","incarnation":42}]}
    );
    try std.testing.expectEqualStrings("v", bound.object.get("indexes").?.array.items[0].string);
    try std.testing.expectEqualStrings("1.12345678901234567890123", bound.object.get("filter_query").?.object.get("equals").?.number_string);
    try std.testing.expectEqual(@as(i64, 42), bound.object.get("_index_alias_fences").?.array.items[0].object.get("incarnation").?.integer);
}

test "alias cutover binds names to one immutable catalog and fences deletion" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const s = arena.allocator();
    const base = "{\"a\":{\"type\":\"embeddings\"},\"b\":{\"type\":\"embeddings\"},\"s\":{\"type\":\"embeddings\",\"sparse\":true}}";
    const ready = try std.json.parseFromSliceLeaky(V, s, "{\"queryable\":true,\"complete\":true}", .{});
    const first = try put(s, base, "live", .{ .index = "a", .idempotency_key = "1" }, ready, 1);
    const second = try put(s, first, "live", .{ .index = "b", .expected_index = "a", .idempotency_key = "2" }, ready, 2);
    const retry = try put(s, second, "live", .{ .index = "b", .expected_index = "a", .idempotency_key = "2" }, .null, 3);
    try std.testing.expectEqualStrings(second, retry);
    try std.testing.expectError(error.IndexReferencedByAlias, ensureUnreferenced(s, second, "b"));
    try ensureUnreferenced(s, second, "a");
    try std.testing.expectError(error.IndexAliasExpectedIndexMismatch, put(s, second, "live", .{ .index = "a", .expected_index = "a", .idempotency_key = "3" }, ready, 3));
    try std.testing.expectError(error.IncompatibleIndexAliasTarget, put(s, second, "live", .{ .index = "s", .expected_index = "b", .idempotency_key = "3" }, ready, 3));
    try std.testing.expectError(error.IndexAliasTargetNotReady, put(s, second, "live", .{ .index = "a", .expected_index = "b", .idempotency_key = "3" }, .null, 3));
    const old = try std.json.parseFromSliceLeaky(V, s, first, .{});
    const new = try std.json.parseFromSliceLeaky(V, s, second, .{});
    try std.testing.expectEqualStrings("a", try resolve(old, "live"));
    try std.testing.expectEqualStrings("b", try resolve(new, "live"));
    var query = try std.json.parseFromSliceLeaky(V, s, "{\"indexes\":[\"live\"],\"embeddings\":{\"live\":[1,2]},\"index_distance_bounds\":{\"live\":{\"max_distance\":0.3}},\"filter_query\":{\"term\":{\"live\":\"live\"}}}", .{});
    try bindQuery(s, old, &query);
    try std.testing.expectEqualStrings("a", query.object.get("indexes").?.array.items[0].string);
    try std.testing.expect(query.object.get("embeddings").?.object.contains("a"));
    try std.testing.expect(query.object.get("index_distance_bounds").?.object.contains("a"));
    try std.testing.expect(query.object.get("filter_query").?.object.get("term").?.object.contains("live"));
    const rollback = try put(s, second, "live", .{ .index = "a", .expected_index = "b", .idempotency_key = "3" }, ready, 3);
    const replay_after_rollback = try put(s, rollback, "live", .{ .index = "b", .expected_index = "a", .idempotency_key = "2" }, .null, 4);
    try std.testing.expectEqualStrings(rollback, replay_after_rollback);
    const rolled = try std.json.parseFromSliceLeaky(V, s, rollback, .{});
    const original_response = (try replay(s, rolled, "live", .{ .index = "b", .expected_index = "a", .idempotency_key = "2" })).?;
    try std.testing.expectEqualStrings("b", original_response.index);
    try std.testing.expectEqual(@as(u64, 2), original_response.swapped_at_ms);
    try std.testing.expectError(error.IndexAliasIdempotencyConflict, put(s, rollback, "live", .{ .index = "a", .expected_index = "a", .idempotency_key = "2" }, ready, 4));
}

test "alias transformations release every partial allocation" {
    const Check = struct {
        fn run(a: A) !void {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const ready = try std.json.parseFromSliceLeaky(V, arena.allocator(), "{\"complete\":true}", .{});
            const result = try put(a, "{\"dense\":{\"type\":\"embeddings\"}}", "live", .{ .index = "dense", .idempotency_key = "key" }, ready, 1);
            defer a.free(result);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "canonical graph and merge weights bind only structural names" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a, "{\"g2\":{\"type\":\"graph\"},\"_index_aliases\":{\"live\":{\"index\":\"g2\"}}}", .{});
    var query = try std.json.parseFromSliceLeaky(V, a, "{\"graph_queries\":{\"walk\":{\"index\":\"live\",\"traverse\":{\"start_nodes\":[\"live\"]}}},\"merge_config\":{\"weights\":{\"live\":0.5}}}", .{});
    try bindQuery(a, root, &query);
    const graph = query.object.get("graph_queries").?.object.get("walk").?;
    try std.testing.expectEqualStrings("g2", graph.object.get("index").?.string);
    try std.testing.expectEqualStrings("live", graph.object.get("traverse").?.object.get("start_nodes").?.array.items[0].string);
    try std.testing.expect(query.object.get("merge_config").?.object.get("weights").?.object.contains("g2"));
}

test "alias receipt admission is bounded without evicting retriable outcomes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ready = try std.json.parseFromSliceLeaky(V, a, "{\"complete\":true}", .{});
    var bytes: []const u8 = "{\"a\":{\"type\":\"full_text\"},\"b\":{\"type\":\"full_text\"}}";
    var previous: ?[]const u8 = null;
    for (0..max_receipts_per_alias) |i| {
        const target: []const u8 = if (i % 2 == 0) "a" else "b";
        bytes = try put(a, bytes, "live", .{ .index = target, .expected_index = previous, .idempotency_key = try std.fmt.allocPrint(a, "key-{d}", .{i}) }, ready, i);
        previous = target;
    }
    const next: Request = .{ .index = "a", .expected_index = previous, .idempotency_key = "next" };
    try std.testing.expectError(error.IndexAliasReceiptCapacity, put(a, bytes, "live", next, ready, max_receipts_per_alias));
    const advanced = try put(a, bytes, "live", next, ready, receipt_lifetime_ms + 1000);
    const root = try std.json.parseFromSliceLeaky(V, a, advanced, .{});
    try std.testing.expectEqual(@as(usize, 1), root.object.get(receipts_key).?.object.get("live").?.array.items.len);
}

test "full text aliases and nullable optional query fields preserve public semantics" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a, "{\"text2\":{\"type\":\"full_text\"},\"_index_aliases\":{\"live\":{\"index\":\"text2\"}}}", .{});
    var query = try std.json.parseFromSliceLeaky(V, a, "{\"full_text_index\":\"live\",\"indexes\":null,\"graph_queries\":null,\"embeddings\":null,\"merge_config\":null,\"graph_metric\":null}", .{});
    try bindQuery(a, root, &query);
    try std.testing.expectEqualStrings("text2", query.object.get("full_text_index").?.string);
    try std.testing.expect(query.object.get("indexes").? == .null);
}

test "index alias structural detection handles escaped keys and ignores user values" {
    const a = std.testing.allocator;
    try std.testing.expect(try uses(a, "{\"\\u005findex_aliases\":{}}"));
    try std.testing.expect(try uses(a, "{\"\\u005findex_alias_receipts\":{}}"));
    try std.testing.expect(!try uses(a, "{\"description\":\"_index_aliases\"}"));
    const compact = try queryProjection(a, "{\"a\":{\"type\":\"graph\"},\"_index_aliases\":{\"live\":{\"index\":\"a\",\"readiness\":{\"complete\":true}}},\"_index_alias_receipts\":{\"live\":[]}}");
    defer a.free(compact);
    try std.testing.expect(std.mem.indexOf(u8, compact, "readiness") == null);
    try std.testing.expect(std.mem.indexOf(u8, compact, receipts_key) == null);
}

test "index alias admission globally reclaims expired history and bounds retained bytes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ready = try std.json.parseFromSliceLeaky(V, a, "{\"complete\":true}", .{});
    const first = try put(a, "{\"a\":{\"type\":\"full_text\"}}", "old", .{ .index = "a", .idempotency_key = "old" }, ready, 1);
    const second = try put(a, first, "new", .{ .index = "a", .idempotency_key = "new" }, ready, receipt_lifetime_ms + 2);
    const root = try std.json.parseFromSliceLeaky(V, a, second, .{});
    try std.testing.expectEqual(@as(usize, 0), root.object.get(receipts_key).?.object.get("old").?.array.items.len);
    var huge = ready;
    try huge.object.put(a, "evidence", .{ .string = try a.alloc(u8, max_control_bytes) });
    @memset(@constCast(huge.object.get("evidence").?.string), 'x');
    try std.testing.expectError(error.IndexAliasReceiptCapacity, put(a, "{\"a\":{\"type\":\"full_text\"}}", "live", .{ .index = "a", .idempotency_key = "1" }, huge, 1));
}

test "index alias dependency recipes remain immutable across swaps until consumer incarnation retires" {
    const a = std.testing.allocator;
    const before =
        \\{"P":{"type":"embeddings","_index_incarnation":1,"embedder":{"model":"A"},"sources":[{"artifact":"X"}]},"C":{"type":"embeddings","_index_incarnation":2,"sources":[{"artifact":"X"}]},"D":{"type":"embeddings","_index_incarnation":3},"_index_aliases":{"live":{"index":"C"}}}
    ;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    var root = try std.json.parseFromSliceLeaky(V, sa, before, .{});
    try root.object.getPtr(key).?.object.getPtr("live").?.object.put(sa, "index", .{ .string = "D" });
    const swapped = try std.json.Stringify.valueAlloc(sa, root, .{});
    try validateDependencyMutation(a, before, swapped);
    try root.object.getPtr("P").?.object.getPtr("embedder").?.object.put(sa, "model", .{ .string = "B" });
    try root.object.getPtr("P").?.object.put(sa, "_index_incarnation", .{ .integer = 4 });
    const changed = try std.json.Stringify.valueAlloc(sa, root, .{});
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, changed));
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, swapped, changed));
    // Rebuilding the entire dependency closure makes every old fence stale.
    try root.object.getPtr("C").?.object.put(sa, "_index_incarnation", .{ .integer = 5 });
    try validateDependencyMutation(a, swapped, try std.json.Stringify.valueAlloc(sa, root, .{}));
}

test "index alias dependency recipes include transitive inline enrichments and ignore owner credentials" {
    const a = std.testing.allocator;
    const before =
        \\{"P":{"type":"embeddings","_index_incarnation":1,"embedder":{"model":"A","api_key":"old"},"semantic_producer":"stable","sources":[{"artifact":"X"}],"enrichments":[{"name":"X","source_artifact_name":"units"}]},"C":{"type":"embeddings","_index_incarnation":2,"sources":[{"artifact":"X"}]},"enrichments":[{"name":"units","kind":"asset","field":"url"}]}
    ;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    var root = try std.json.parseFromSliceLeaky(V, sa, before, .{});
    try root.object.getPtr("P").?.object.getPtr("embedder").?.object.put(sa, "api_key", .{ .string = "new" });
    try validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(sa, root, .{}));
    try root.object.getPtr("enrichments").?.array.items[0].object.put(sa, "field", .{ .string = "other" });
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(sa, root, .{})));
    // Inline edits must also fail even though index runtime hashes omit them.
    try root.object.getPtr("P").?.object.getPtr("enrichments").?.array.items[0].object.put(sa, "source_artifact_name", .{ .string = "other" });
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(sa, root, .{})));
}

test "index alias dependency recipes resolve inline-only executable owners" {
    const before =
        \\{"P":{"type":"embeddings","_index_incarnation":1,"embedder":{"model":"A"},"enrichments":[{"name":"X","kind":"embedding","field":"body"}]},"C":{"type":"embeddings","_index_incarnation":2,"sources":[{"artifact":"X"}]}}
    ;
    const after =
        \\{"P":{"type":"embeddings","_index_incarnation":3,"embedder":{"model":"B"},"enrichments":[{"name":"X","kind":"embedding","field":"body"}]},"C":{"type":"embeddings","_index_incarnation":2,"sources":[{"artifact":"X"}]}}
    ;
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(std.testing.allocator, before, after));
}

test "index alias classification propagates allocation failures without changing membership" {
    const Check = struct {
        fn run(a: A, bytes: []const u8, present: bool) !void {
            try std.testing.expectEqual(present, try uses(a, bytes));
        }
        fn envelope(a: A, bytes: []const u8, present: bool) !void {
            try std.testing.expectEqual(present, try usesEnvelope(a, bytes));
        }
    };
    const plain = "{\"a\":{\"type\":\"full_text\",\"description\":\"line\\nnext\"}}";
    const aliased = "{\"a\":{\"type\":\"full_text\"},\"\\u005findex_aliases\":{}}";
    inline for (.{ .{ plain, false }, .{ aliased, true } }) |case| {
        try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{ case[0], case[1] });
    }
    const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .table = .{ .indexes_json = plain } }, .{});
    defer std.testing.allocator.free(encoded);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.envelope, .{ encoded, false });
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expect(!try uses(failing.allocator(), "{\"a\":{\"type\":\"full_text\"}}"));
    try std.testing.expectError(error.OutOfMemory, uses(failing.allocator(), plain));
    try std.testing.expectError(error.OutOfMemory, usesEnvelope(failing.allocator(), encoded));
}

test "index alias admission distinguishes physical and reserved default text names" {
    const a = std.testing.allocator;
    const chunks =
        \\,"enrichments":[{"kind":"chunk","name":"parts","full_text_index":true}]}
    ;
    inline for (.{
        \\{"_text":{"type":"full_text"}
        ,
        \\{"legacy":{}
        ,
    }) |prefix| {
        try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a, prefix ++ chunks, prefix ++ "}"));
    }
    inline for (.{
        \\{"_privacy":{"type":"full_text"}
        ,
        \\{"_index_aliases":{}
        ,
        \\{"rollup":{"schema_version":1,"group_fields":["id"]}
        ,
    }) |prefix| {
        try validateDefaultTextMutation(a, prefix ++ chunks, prefix ++ "}");
    }
}

test "index alias admission follows stored index lists and nested source selection" {
    const a = std.testing.allocator;
    const list =
        \\{"indexes":[{"name":"text","type":"full_text","config":{"_index_incarnation":1}}],"enrichments":[{"kind":"chunk","name":"parts","full_text_index":true}]}
    ;
    try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a, list,
        \\{"indexes":[{"name":"text","type":"full_text","config":{"_index_incarnation":1}}]}
    ));
    try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a, list,
        \\{"text":{"type":"full_text","_index_incarnation":1}}
    ));
    try validateDefaultTextMutation(a, list,
        \\{"indexes":[{"name":"text","type":"full_text","config":{"_index_incarnation":2}}]}
    );
    try validateDefaultTextMutation(a,
        \\{"indexes":[{"name":"selected","type":"full_text","config":{"sources":[{"artifact":"other"}]}}],"enrichments":[{"kind":"chunk","name":"parts","full_text_index":true}]}
    ,
        \\{"indexes":[{"name":"selected","type":"full_text","config":{"sources":[{"artifact":"other"}]}}]}
    );
}

test "index alias admission tracks embedding chunk producers in public and stored catalogs" {
    const a = std.testing.allocator;
    const plain =
        \\{"text":{"type":"full_text"}}
    ;
    const dense =
        \\{"text":{"type":"full_text"},"semantic":{"type":"embeddings","template":"{{title}}","chunker":{"provider":"antfly","full_text_index":{}}}}
    ;
    const sparse =
        \\{"text":{"type":"full_text"},"semantic":{"type":"embeddings","sparse":true,"field":"body","chunker":{"full_text_index":{}}}}
    ;
    const stored =
        \\{"indexes":[{"name":"text","type":"full_text","config":{}},{"name":"semantic","type":"embeddings","config":{"generator":{"kind":"dense_embedding","source_field":"body","artifact_name":"semantic_chunks","chunker":{"full_text_index":{}}}}}]}
    ;
    const explicit =
        \\{"text":{"type":"full_text"},"enrichments":[{"name":"semantic_chunks","kind":"chunk","full_text_index":true}]}
    ;
    const disabled =
        \\{"text":{"type":"full_text"},"semantic":{"type":"embeddings","field":"body","chunker":{"provider":"antfly"}}}
    ;
    for ([_][]const u8{ dense, sparse, stored }) |before| {
        try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a, before, plain));
        try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a, before, disabled));
        try validateDefaultTextMutation(a, before, explicit);
        try validateDefaultTextMutation(a, explicit, before);
        try validateDefaultTextMutation(a, before, "{}");
    }
    try validateDefaultTextMutation(a, disabled, plain);
    try validateDefaultTextMutation(a,
        \\{"text":{"type":"full_text"},"semantic":{"type":"embeddings","external":true,"chunker":{"full_text_index":{}}}}
    , plain);
    const Check = struct {
        fn run(alloc: A) !void {
            try validateDefaultTextMutation(alloc, dense, stored);
            try validateDefaultTextMutation(alloc, stored, sparse);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{});
}

test "index alias admission protects implicit group and legacy inline producer routes" {
    const a = std.testing.allocator;
    const after =
        \\{"text":{"type":"full_text"}}
    ;
    try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a,
        \\{"text":{"type":"full_text"},"enrichments":[{"name":"events","kind":"group","full_text_index":true}]}
    , after));
    try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a,
        \\{"text":{"type":"full_text"},"other":{"enrichments":[{"name":"parts","kind":"chunk","full_text_index":true}]}}
    , after));
    try validateDefaultTextMutation(a,
        \\{"text":{"type":"full_text"},"_privacy":{"type":"full_text","enrichments":[{"name":"parts","kind":"chunk","full_text_index":true}]}}
    , after);
}

test "index alias dependency admission protects default text routes without changing replay" {
    const a = std.testing.allocator;
    const plain =
        \\{"text":{"type":"full_text","_index_incarnation":1}}
    ;
    const enabled =
        \\{"text":{"type":"full_text","_index_incarnation":1},"enrichments":[{"name":"parts","kind":"chunk","field":"body","full_text_index":true}]}
    ;
    const inline_route =
        \\{"text":{"type":"full_text","_index_incarnation":1},"enrichments":[{"name":"parts","kind":"chunk","field":"body","chunker":{"full_text_index":{}}}]}
    ;
    const legacy =
        \\{"text":{"type":"full_text","_index_incarnation":1},"enrichments":[{"name":"parts","kind":"chunk","chunker_json":"{\"full_text_index\":{}}"}]}
    ;
    try validateDefaultTextMutation(a, plain, enabled);
    try validateDefaultTextMutation(a, enabled, inline_route);
    try validateDefaultTextMutation(a, inline_route, legacy);
    const Check = struct {
        fn run(alloc: A) !void {
            try validateDefaultTextMutation(alloc, legacy, inline_route);
            validateDefaultTextMutation(alloc, legacy, plain) catch |err| switch (err) {
                error.EnrichmentInUse => return,
                else => return err,
            };
            return error.TestExpectedError;
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{});
    for ([_][]const u8{ enabled, inline_route, legacy }) |before| {
        try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a, before, plain));
        try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a, before,
            \\{"text":{"type":"full_text","_index_incarnation":1},"enrichments":[{"name":"parts","kind":"chunk","full_text_index":false}]}
        ));
        try validateDefaultTextMutation(a, before, "{}");
        try validateDefaultTextMutation(a, before,
            \\{"text":{"type":"full_text","_index_incarnation":2}}
        );
        try validateDependencyMutation(a, before, plain);
    }
    try std.testing.expectError(error.EnrichmentInUse, validateDefaultTextMutation(a,
        \\{"full_text_index_v0":{},"enrichments":[{"kind":"asset","name":"pages","full_text_\u0069ndex":true}]}
    ,
        \\{"full_text_index_v0":{}}
    ));
    try validateDefaultTextMutation(a,
        \\{"selected":{"type":"full_text","sources":[{"artifact":"other"}]},"enrichments":[{"kind":"asset","name":"pages","full_text_index":true}]}
    ,
        \\{"selected":{"type":"full_text","sources":[{"artifact":"other"}]}}
    );
}

test "index alias admission fences transitive group identity on retained graph inputs" {
    const a = std.testing.allocator;
    const inputs =
        \\{"facts":{"type":"graph","_index_incarnation":4,"source":{"artifact":"edges"},
        \\ "enrichments":[{"name":"edges","kind":"asset","source_artifact_name":"summary"}]},
        \\ "enrichments":[
        \\ {"kind":"group","name":"A","source":{"group_by":"thread","order_by":"seq","field":"body"}},
        \\ {"kind":"group","name":"B","source":{"group_by":"thread","order_by":"seq","field":"body"}},
    ;
    const first = inputs ++
        \\{"kind":"asset","name":"summary","source_artifact_name":"A"}]}
    ;
    const second = inputs ++
        \\{"kind":"asset","name":"summary","source_artifact_name":"B"}]}
    ;
    const ordinary = inputs ++
        \\{"kind":"asset","name":"summary","field":"body"}]}
    ;
    try std.testing.expectError(error.EnrichmentInUse, validateSourceMutation(a, first, second));
    try std.testing.expectError(error.EnrichmentInUse, validateSourceMutation(a, first, ordinary));
    try std.testing.expectError(error.EnrichmentInUse, validateSourceMutation(a, ordinary, first));
    try validateSourceMutation(a, first, inputs ++
        \\{"kind":"asset","name":"summary","source_artifact_name":"A","execution":{"batch_items":4}}]}
    );
    try validateSourceMutation(a, ordinary, inputs ++
        \\{"kind":"asset","name":"summary","field":"title"}]}
    );
    try validateSourceMutation(a, first, "{}");
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var fresh = try std.json.parseFromSliceLeaky(V, scratch, second, .{});
    try fresh.object.getPtr("facts").?.object.put(scratch, "_index_incarnation", .{ .integer = 5 });
    try validateSourceMutation(a, first, try std.json.Stringify.valueAlloc(scratch, fresh, .{}));
}

test "index alias admission binds grouped inputs across storage layouts and default text" {
    const a = std.testing.allocator;
    const original =
        \\,"enrichments":[{"kind":"group","name":"A","source":{"group_by":"thread","order_by":"seq","field":"body"}},
        \\{"kind":"embedding","name":"vectors","source_artifact_name":"A","expected_dims":4},
        \\{"kind":"asset","name":"summary","source_artifact_name":"A","full_text_index":true}]}
    ;
    const changed =
        \\,"enrichments":[{"kind":"group","name":"A","source":{"group_\u0062y":"topic","order_by":"seq","field":"body"}},
        \\{"kind":"embedding","name":"vectors","source_artifact_name":"A","expected_dims":4},
        \\{"kind":"asset","name":"summary","source_artifact_name":"A","full_text_index":true}]}
    ;
    const stored =
        \\{"indexes":[{"name":"mixed","type":"graph","config":{"_coverage_incarnation":2,"sources":[{"artifact":"direct"},{"artifact":"summary"}]}}]
    ;
    const current =
        \\{"mixed":{"type":"graph","_index_incarnation":2,"sources":[{"artifact":"direct"},{"artifact":"summary"}]}
    ;
    try std.testing.expectError(error.EnrichmentInUse, validateSourceMutation(a, stored ++ original, current ++ changed));
    try validateSourceMutation(a, stored ++ original, current ++ original);
    inline for (.{
        \\{"text":{"type":"full_text"}
        ,
        \\{"text":{"type":"full_text","artifact_name":"summary"}
        ,
        \\{"vector":{"type":"embeddings","embedding_name":"vectors"}
        ,
        \\{"indexes":[{"name":"vector","type":"embeddings","config":{"field":"embedding","dims":4,"generator":{"kind":"dense_embedding","source_field":"body","embedding_name":"vectors"}}}]
        ,
        \\{"indexes":[{"name":"vectors","type":"embeddings","config":{"field":"embedding","dims":4,"generator":{"kind":"dense_embedding","source_field":"body"}}}]
    }) |index| {
        try std.testing.expectError(error.EnrichmentInUse, validateSourceMutation(a, index ++ original, index ++ changed));
    }
    inline for (.{
        \\{"text":{"type":"full_text","sources":[{"artifact":"body"}]}
        ,
        \\{"vectors":{"type":"embeddings","field":"array","dimension":4,"coverage_policy":"strict"}
        ,
        \\{"indexes":[{"name":"vectors","type":"embeddings","config":{"field":"embedding","dims":4,"external":true,"embedding_name":"vectors"}}]
    }) |unrelated| {
        try validateSourceMutation(a, unrelated ++ original, unrelated ++ changed);
    }
}

test "index alias legacy incarnation canonicalization retains fences and explicit replacement retires implicit generations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const before = "{\"P\":{\"type\":\"embeddings\",\"_index_incarnation\":1,\"embedder\":{\"model\":\"A\"},\"enrichments\":[{\"name\":\"X\",\"kind\":\"embedding\",\"field\":\"body\"}]},\"C\":{\"type\":\"embeddings\",\"sources\":[{\"artifact\":\"X\"}]}}";
    var root = (try std.json.parseFromSlice(V, a, before, .{})).value;
    try root.object.getPtr("P").?.object.put(a, "embedder", (try std.json.parseFromSlice(V, a, "{\"model\":\"B\"}", .{})).value);
    try root.object.getPtr("P").?.object.put(a, "_index_incarnation", .{ .integer = 3 });
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(a, root, .{})));
    try root.object.getPtr("C").?.object.put(a, "_index_incarnation", .{ .integer = 4 });
    try validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(a, root, .{}));
    const legacy = "{\"C\":{\"type\":\"embeddings\",\"_coverage_incarnation\":42},\"_index_aliases\":{\"search\":{\"index\":\"C\"}}}";
    root = (try std.json.parseFromSlice(V, a, legacy, .{})).value;
    _ = root.object.getPtr("C").?.object.swapRemove("_coverage_incarnation");
    try root.object.getPtr("C").?.object.put(a, "_index_incarnation", .{ .integer = 42 });
    try validateDependencyMutation(a, legacy, try std.json.Stringify.valueAlloc(a, root, .{}));
    try root.object.getPtr("C").?.object.put(a, "_index_incarnation", .{ .integer = 43 });
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, legacy, try std.json.Stringify.valueAlloc(a, root, .{})));
}

test "index alias conditional deletion preserves receipts and rejects stale ABA validators" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ready = (try std.json.parseFromSlice(V, a, "{\"complete\":true}", .{})).value;
    const request: Request = .{ .index = "a", .idempotency_key = "first" };
    const initial = try put(a, "{\"a\":{\"type\":\"full_text\",\"_index_incarnation\":1}}", "search", request, ready, 1);
    const root = (try parse(a, initial)).value;
    const tag = try resourceEtag(a, try std.json.Stringify.valueAlloc(a, root.object.get(key).?.object.get("search").?, .{}));
    try std.testing.expectError(error.IndexAliasPreconditionRequired, remove(a, initial, "search", null));
    try std.testing.expectError(error.IndexAliasPreconditionFailed, remove(a, initial, "search", "*"));
    const removed = try remove(a, initial, "search", tag);
    try validateDependencyMutation(a, initial, removed);
    const deleted = (try parse(a, removed)).value;
    try std.testing.expect(deleted.object.contains("a"));
    try std.testing.expect(!deleted.object.get(key).?.object.contains("search"));
    try std.testing.expect(try replay(a, deleted, "search", request) != null);
    try std.testing.expectEqualStrings(removed, try put(a, removed, "search", request, ready, 2));
    try std.testing.expectError(error.IndexAliasNotFound, remove(a, removed, "search", tag));
    const recreated = try put(a, removed, "search", .{ .index = "a", .idempotency_key = "second" }, ready, 3);
    try std.testing.expectError(error.IndexAliasPreconditionFailed, remove(a, recreated, "search", tag));
}

test "alias deletion rejects validators from every prior restore while retaining receipts" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ready = try std.json.parseFromSliceLeaky(V, a, "{\"complete\":true}", .{});
    const original = try put(a, "{\"text\":{\"type\":\"full_text\"}}", "live", .{ .index = "text", .idempotency_key = "1" }, ready, 1);
    const old = try std.json.parseFromSliceLeaky(V, a, original, .{});
    const old_tag = try catalogResourceEtag(a, old, old.object.get(key).?.object.get("live").?);
    const restored = try renewRestoreEpoch(a, original, "first-restore");
    try std.testing.expectError(error.IndexAliasPreconditionFailed, remove(a, restored, "live", old_tag));
    const root = try std.json.parseFromSliceLeaky(V, a, restored, .{});
    const tag = try catalogResourceEtag(a, root, root.object.get(key).?.object.get("live").?);
    const second = try renewRestoreEpoch(a, restored, "second-restore");
    try std.testing.expectError(error.IndexAliasPreconditionFailed, remove(a, second, "live", tag));
    _ = try remove(a, restored, "live", tag);
    const receipt = (try replay(a, root, "live", .{ .index = "text", .idempotency_key = "1" })).?;
    try std.testing.expectEqual(@as(u64, 1), receipt.swapped_at_ms);
}

test "index alias lifecycle controls never change physical or query projections" {
    const a = std.testing.allocator;
    const legacy = "{\"text\":{\"type\":\"full_text\"},\"_index_aliases\":{\"live\":{\"index\":\"text\"}}}";
    const scoped = try renewRestoreEpoch(a, legacy, "one");
    defer a.free(scoped);
    const left = try physicalProjection(a, legacy);
    defer a.free(left);
    const right = try physicalProjection(a, scoped);
    defer a.free(right);
    try std.testing.expectEqualStrings(left, right);
    const old_query = try queryProjection(a, legacy);
    defer a.free(old_query);
    const new_query = try queryProjection(a, scoped);
    defer a.free(new_query);
    try std.testing.expectEqualStrings(old_query, new_query);
    try std.testing.expectEqual(@as(u16, 3), try requiredStoreProtocol(a, legacy));
    try std.testing.expectEqual(@as(u16, 4), try requiredStoreProtocol(a, scoped));
}

test "index alias physical configuration equality ignores lifecycle epochs" {
    const a = std.testing.allocator;
    const physical = "{\"a\":{\"type\":\"full_text\"}}";
    const aliased = "{\"a\":{\"type\":\"full_text\"},\"_index_aliases\":{\"live\":{\"index\":\"a\"}},\"_index_alias_receipts\":{},\"_index_alias_epoch\":\"fresh\"}";
    try std.testing.expect(try configurationEqual(a, physical, aliased));
    try std.testing.expect(try configurationEqual(a, aliased, physical));
    try std.testing.expect(!try configurationEqual(a, aliased, "{\"b\":{\"type\":\"full_text\"}}"));
}

test "index alias dependency recipes preserve inherited embedding identity registration" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const identity_json = "{\"version\":2,\"model\":\"A\"}";
    const before = try std.json.Stringify.valueAlloc(scratch, .{
        .P = .{ .type = "embeddings", ._index_incarnation = @as(u64, 1), .embedder = .{ .model = "A" }, .semantic_producer = identity_json, .enrichments = .{.{ .name = "X", .kind = "embedding", .field = "body", .expected_dims = @as(u32, 3) }} },
        .C = .{ .type = "embeddings", ._index_incarnation = @as(u64, 2), .sources = .{.{ .artifact = "X" }} },
        ._index_aliases = .{ .live = .{ .index = "P" } },
    }, .{});
    var next = try std.json.parseFromSliceLeaky(V, scratch, before, .{});
    const definition = &next.object.getPtr("P").?.object.getPtr("enrichments").?.array.items[0];
    // JSON formatting and key order do not change a durable producer identity.
    try definition.object.put(scratch, "producer_json", .{ .string = " { \"model\": \"A\", \"version\": 2 } " });
    const registered = try std.json.Stringify.valueAlloc(scratch, next, .{});
    try validateDependencyMutation(a, before, registered);
    try validateDependencyMutation(a, registered, before);
    try definition.object.put(scratch, "field", .{ .string = "other" });
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(scratch, next, .{})));
    try definition.object.put(scratch, "field", .{ .string = "body" });
    try definition.object.put(scratch, "producer_json", .{ .string = "{\"version\":2,\"model\":\"B\"}" });
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(scratch, next, .{})));
}

test "index alias dependency recipes permit only declaration execution policy changes" {
    const a = std.testing.allocator;
    const catalogs = [_][]const u8{
        \\{"text":{"type":"full_text","_index_incarnation":1,"sources":[{"artifact":"units"}],"execution":{"batch_items":2}},"enrichments":[{"name":"units","kind":"asset","field":"url","execution":{"max_output_tokens_per_item":4096},"producer":{"type":"generator","config":{"model":"A","execution":{"meaning":"semantic"}}}}],"_index_aliases":{"live":{"index":"text"}}}
        ,
        \\{"text":{"type":"full_text","_index_incarnation":1,"sources":[{"artifact":"chunks"}],"enrichments":[{"name":"units","kind":"asset","field":"url","producer":{"type":"generator","config":{"model":"A","execution":{"meaning":"semantic"}}}},{"name":"chunks","kind":"chunk","source_artifact_name":"units"}]},"_index_aliases":{"live":{"index":"text"}}}
    };
    for (catalogs) |catalog| for ([_]bool{ false, true }) |aliased| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const s = arena.allocator();
        var root = try std.json.parseFromSliceLeaky(V, s, catalog, .{});
        if (!aliased) _ = root.object.swapRemove(key);
        const before = try std.json.Stringify.valueAlloc(s, root, .{});
        const definitions = root.object.getPtr("enrichments") orelse root.object.getPtr("text").?.object.getPtr("enrichments").?;
        const declaration = &definitions.array.items[0];
        try declaration.object.put(s, "execution", try std.json.parseFromSliceLeaky(V, s, "{\"max_output_tokens_per_item\":8192}", .{}));
        try root.object.getPtr("text").?.object.put(s, "execution", try std.json.parseFromSliceLeaky(V, s, "{\"batch_items\":8}", .{}));
        try validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(s, root, .{}));
        // A same-named provider field remains part of the recipe. Stripping
        // execution recursively would silently authorize different output.
        try declaration.object.getPtr("producer").?.object.getPtr("config").?.object.getPtr("execution").?.object.put(s, "meaning", .{ .string = "changed" });
        try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(s, root, .{})));
    };
}

test "index alias dependency execution normalization retains same-named alias fences" {
    const a = std.testing.allocator;
    const before =
        \\{"A":{"type":"full_text","_index_incarnation":1,"field":"body","execution":{"batch_items":1}},"B":{"type":"full_text","_index_incarnation":2,"field":"other"},"_index_aliases":{"type":{"index":"B"},"execution":{"index":"A"}}}
    ;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const s = arena.allocator();
    var root = try std.json.parseFromSliceLeaky(V, s, before, .{});
    try root.object.getPtr("A").?.object.getPtr("execution").?.object.put(s, "batch_items", .{ .integer = 8 });
    try validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(s, root, .{}));
    try root.object.getPtr("A").?.object.put(s, "field", .{ .string = "changed" });
    try std.testing.expectError(error.IndexReferencedByAlias, validateDependencyMutation(a, before, try std.json.Stringify.valueAlloc(s, root, .{})));
}

test "index alias physical configuration equality ignores only declaration execution policies" {
    const a = std.testing.allocator;
    const stable =
        \\{"text":{"type":"full_text","field":"body","enrichments":[{"name":"chunks","kind":"chunk","source_artifact_name":"units","field":"text"}]},"enrichments":[{"name":"units","kind":"asset","field":"url","producer":{"config":{"execution":{"meaning":"semantic"}}}}]}
    ;
    const tuned =
        \\{"text":{"type":"full_text","execution":{"batch_items":8},"field":"body","enrichments":[{"name":"chunks","execution":{"batch_items":4},"kind":"chunk","source_artifact_name":"units","field":"text"}]},"enrichments":[{"name":"units","execution":{"max_output_tokens_per_item":8192},"kind":"asset","field":"url","producer":{"config":{"execution":{"meaning":"semantic"}}}}]}
    ;
    try std.testing.expect(try configurationEqual(a, stable, tuned));
    try std.testing.expect(try configurationEqual(a, tuned, stable));
    var parsed = try std.json.parseFromSlice(V, a, tuned, .{});
    defer parsed.deinit();
    const producer = parsed.value.object.getPtr("enrichments").?.array.items[0].object.getPtr("producer").?;
    try producer.object.getPtr("config").?.object.getPtr("execution").?.object.put(parsed.arena.allocator(), "meaning", .{ .string = "changed" });
    const changed = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(changed);
    try std.testing.expect(!try configurationEqual(a, stable, changed));
}

test "index alias binding preserves unrelated text filters and weights alongside bounded vectors" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a,
        \\{"v":{"type":"embeddings"},"_index_aliases":{"live":{"index":"v"},"frames":{"index":"v"},"full_text":{"index":"v"}}}
    , .{});
    const bound = try parseBoundQuery(a, root,
        \\{"indexes":["frames"],"_full_text_queries":[{"name":"live"},{"name":"body"}],
        \\ "_list_filters":{"live":{"doc_id":["b"]},"frames":{"doc_id":["a"]}},
        \\ "index_distance_bounds":{"frames":{"max_distance":0.3}},"_embedding_limits":{"frames":8},
        \\ "merge_config":{"weights":{"live":1,"frames":0.5}}}
    );
    for ([_][]const u8{ "index_distance_bounds", "_embedding_limits", "_list_filters" }) |key_name| {
        const map = bound.object.get(key_name).?.object;
        try std.testing.expect(map.contains("v") and !map.contains("frames"));
    }
    try std.testing.expect(bound.object.get("_list_filters").?.object.contains("live"));
    const weights = bound.object.get("merge_config").?.object.get("weights").?.object;
    try std.testing.expect(weights.contains("v") and weights.contains("live"));

    const single = try parseBoundQuery(a, root,
        \\{"indexes":["full_text"],"full_text_search":{"query":"water"},
        \\ "_list_filters":{"full_text":{"doc_id":["a"]}},"merge_config":{"weights":{"full_text":1}}}
    );
    try std.testing.expect(single.object.get("_list_filters").?.object.contains("v"));
    try std.testing.expect(single.object.get("merge_config").?.object.get("weights").?.object.contains("full_text"));
}
