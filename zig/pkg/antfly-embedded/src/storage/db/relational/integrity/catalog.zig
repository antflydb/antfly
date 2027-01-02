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

//! Durable constraint identities, separate from mutable activation coverage.
//! The table incarnation is replicated metadata, never locally random. A
//! monotonically increasing allocation counter prevents drop/readd from
//! reviving old globally routed claims or child references.
const std = @import("std");
const stable_sort = @import("../../../../common/stable_sort.zig");
const integrity = @import("contract.zig");
const Allocator = std.mem.Allocator;
pub const key = "\x00\x00__metadata__:relational_integrity_catalog";
pub const max_definitions = 1024;
pub const max_catalog_bytes = 1024 * 1024;
pub const Kind = enum(u8) { unique = 1, foreign_key = 2 };
pub const Definition = struct { kind: Kind, name: []const u8, fingerprint: integrity.Digest, payload: []const u8 = "" };
pub const Binding = struct {
    definition: Definition,
    generation: integrity.Generation,
    allocation: u64,
    retired: bool = false,
};

pub fn incarnationFromTableId(table_id: u64) !integrity.Generation {
    if (table_id == 0) return error.CoordinatedConstraintsRequireTableIdentity;
    var result: integrity.Generation = undefined;
    @memcpy(result[0..8], "AFTABLE1");
    std.mem.writeInt(u64, result[8..16], table_id, .little);
    return result;
}

pub const Catalog = struct {
    arena: std.heap.ArenaAllocator,
    incarnation: integrity.Generation,
    schema_version: u32,
    schema_digest: integrity.Digest,
    /// CHECKs have no routed claims/references or retirement records. Their
    /// logical identity still participates in the shared activation fence.
    checks_digest: integrity.Digest = @splat(0),
    next_generation: u64,
    bindings: []const Binding,
    pub fn deinit(self: *Catalog) void {
        self.arena.deinit();
        self.* = undefined;
    }
    pub fn find(self: Catalog, kind: Kind, name: []const u8) ?Binding {
        var lo: usize = 0;
        var hi = self.bindings.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const entry = self.bindings[mid];
            const order = if (entry.definition.kind == kind) std.mem.order(u8, entry.definition.name, name) else std.math.order(@backingInt(entry.definition.kind), @backingInt(kind));
            switch (order) {
                .lt => lo = mid + 1,
                .gt => hi = mid,
                .eq => hi = mid,
            }
        }
        if (lo == self.bindings.len) return null;
        const entry = self.bindings[lo];
        return if (!entry.retired and entry.definition.kind == kind and std.mem.eql(u8, entry.definition.name, name)) entry else null;
    }
    /// Historical descriptors stay pinned by generation until distributed
    /// retirement proves that no references, claims or action jobs need them.
    pub fn findGeneration(self: Catalog, id: integrity.Generation) ?Binding {
        for (self.bindings) |entry| if (std.mem.eql(u8, &entry.generation, &id)) return entry;
        return null;
    }
};

fn digest(bytes: []const u8) integrity.Digest {
    var result: integrity.Digest = undefined;
    std.crypto.hash.Blake3.hash(bytes, &result, .{});
    return result;
}

fn generation(incarnation: integrity.Generation, allocation: u64) integrity.Generation {
    var state = std.crypto.hash.Blake3.init(.{});
    state.update("antfly constraint generation v1");
    state.update(&incarnation);
    var count: [8]u8 = undefined;
    std.mem.writeInt(u64, &count, allocation, .little);
    state.update(&count);
    var result: integrity.Digest = undefined;
    state.final(&result);
    return result[0..16].*;
}

const header_len = 100;
const entry_header_len = 64;

pub const PrivateIndexAllocation = struct { allocation: u64, generation: integrity.Generation };

/// Extract the one allocation burned by an exact private index reservation.
/// This verifies bounded catalog metadata without allocating or decoding its
/// definitions. It is not publication or
/// retirement authority. Caller must independently require the durable owner
/// job, reserved catalogs and source fence in the committing snapshot.
pub fn privateIndexAllocationFromReservation(bytes: []const u8, expected: integrity.Digest, table_id: u64) !PrivateIndexAllocation {
    if (bytes.len < header_len + 32 or bytes.len > max_catalog_bytes or
        !std.mem.eql(u8, bytes[0..4], "AIC2") or !std.mem.eql(u8, &digest(bytes), &expected)) return error.IntegrityCatalogChanged;
    const incarnation = try incarnationFromTableId(table_id);
    if (!std.mem.eql(u8, bytes[4..20], &incarnation) or
        !std.mem.eql(u8, bytes[bytes.len - 32 ..], &digest(bytes[0 .. bytes.len - 32])) or
        std.mem.readInt(u32, bytes[64..68], .little) > max_definitions) return error.InvalidIntegrityCatalog;
    const next = std.mem.readInt(u64, bytes[56..64], .little);
    if (next <= 1) return error.InvalidIntegrityCatalog;
    return .{ .allocation = next - 1, .generation = generation(incarnation, next - 1) };
}

pub fn privateIndexGeneration(table_id: u64, allocation: u64) !integrity.Generation {
    if (allocation == 0) return error.InvalidIntegrityCatalog;
    return generation(try incarnationFromTableId(table_id), allocation);
}

/// Read a schema identity only after binding the complete canonical catalog
/// bytes to an independently admitted digest. No definition allocation or
/// schema compilation belongs in the install transaction's fixed read set.
pub fn boundSchemaIdentity(bytes: []const u8, expected: integrity.Digest) !struct { version: u32, digest: integrity.Digest } {
    if (bytes.len < header_len + 32 or bytes.len > max_catalog_bytes or
        !std.mem.eql(u8, bytes[0..4], "AIC2") or !std.mem.eql(u8, &digest(bytes), &expected)) return error.IntegrityCatalogChanged;
    return .{ .version = std.mem.readInt(u32, bytes[20..24], .little), .digest = bytes[24..56].* };
}

pub fn decode(alloc: Allocator, bytes: []const u8) !Catalog {
    if (bytes.len < header_len + 32 or bytes.len > max_catalog_bytes or !std.mem.eql(u8, bytes[0..4], "AIC2") or
        !std.mem.eql(u8, bytes[bytes.len - 32 ..], &digest(bytes[0 .. bytes.len - 32]))) return error.InvalidIntegrityCatalog;
    const count = std.mem.readInt(u32, bytes[64..68], .little);
    const next_generation = std.mem.readInt(u64, bytes[56..64], .little);
    const incarnation = bytes[4..20].*;
    if (count > max_definitions or next_generation == 0 or std.mem.allEqual(u8, &incarnation, 0)) return error.InvalidIntegrityCatalog;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    const bindings = try owned.alloc(Binding, count);
    var offset: usize = header_len;
    const end = bytes.len - 32;
    var allocations = std.AutoHashMapUnmanaged(u64, void).empty;
    defer allocations.deinit(alloc);
    for (bindings, 0..) |*binding, index| {
        if (end - offset < entry_header_len) return error.InvalidIntegrityCatalog;
        const body = bytes[offset..][0..entry_header_len];
        const kind: Kind = switch (body[0]) {
            1 => .unique,
            2 => .foreign_key,
            else => return error.InvalidIntegrityCatalog,
        };
        const name_len = std.mem.readInt(u16, body[1..3], .little);
        const allocation = std.mem.readInt(u64, body[3..11], .little);
        const payload_len = std.mem.readInt(u32, body[60..64], .little);
        if (name_len == 0 or name_len > 256 or allocation == 0 or allocation >= next_generation) return error.InvalidIntegrityCatalog;
        if (count <= 64) {
            for (bindings[0..index]) |previous| if (previous.allocation == allocation) return error.InvalidIntegrityCatalog;
        } else if ((try allocations.getOrPut(alloc, allocation)).found_existing) return error.InvalidIntegrityCatalog;
        offset += entry_header_len;
        if (name_len > end - offset or payload_len > end - offset - name_len or body[59] > 1) return error.InvalidIntegrityCatalog;
        const name = bytes[offset..][0..name_len];
        if (!std.unicode.utf8ValidateSlice(name)) return error.InvalidIntegrityCatalog;
        binding.* = .{ .definition = .{ .kind = kind, .name = try owned.dupe(u8, name), .fingerprint = body[27..59].*, .payload = try owned.dupe(u8, bytes[offset + name_len ..][0..payload_len]) }, .allocation = allocation, .generation = body[11..27].*, .retired = body[59] != 0 };
        if (!std.mem.eql(u8, &binding.generation, &generation(incarnation, allocation))) return error.InvalidIntegrityCatalog;
        if (index != 0 and !lessThan({}, bindings[index - 1], binding.*)) return error.InvalidIntegrityCatalog;
        if (index != 0 and !binding.retired and !bindings[index - 1].retired and binding.definition.kind == bindings[index - 1].definition.kind and std.mem.eql(u8, binding.definition.name, bindings[index - 1].definition.name)) return error.InvalidIntegrityCatalog;
        offset += name_len + payload_len;
    }
    if (offset != end) return error.InvalidIntegrityCatalog;
    return .{ .arena = arena, .incarnation = incarnation, .schema_version = std.mem.readInt(u32, bytes[20..24], .little), .schema_digest = bytes[24..56].*, .checks_digest = bytes[68..100].*, .next_generation = next_generation, .bindings = bindings };
}

fn lessThan(_: void, left: Binding, right: Binding) bool {
    if (left.definition.kind != right.definition.kind) return @backingInt(left.definition.kind) < @backingInt(right.definition.kind);
    switch (std.mem.order(u8, left.definition.name, right.definition.name)) {
        .lt => return true,
        .gt => return false,
        .eq => {},
    }
    if (left.retired != right.retired) return !left.retired;
    return left.allocation < right.allocation;
}

/// An index-only candidate may add exactly one UNIQUE generation, preserving
/// every active and retired predecessor binding. The returned binding borrows
/// the successor. Inputs must already have passed catalog decode/prepare.
/// This linear, allocation-free check is independent of the candidate builder.
pub fn indexAddition(before: Catalog, after: Catalog, name: []const u8) !Binding {
    if (!std.mem.eql(u8, &before.incarnation, &after.incarnation) or
        after.schema_version != (std.math.add(u32, before.schema_version, 1) catch return error.InvalidIntegrityDefinition) or
        after.next_generation != (std.math.add(u64, before.next_generation, 1) catch return error.InvalidIntegrityDefinition) or
        !std.mem.eql(u8, &before.checks_digest, &after.checks_digest) or
        after.bindings.len != before.bindings.len + 1 or
        before.find(.unique, name) != null) return error.InvalidIntegrityDefinition;
    const added = after.find(.unique, name) orelse return error.InvalidIntegrityDefinition;
    if (added.allocation != before.next_generation or
        !std.mem.eql(u8, &added.generation, &generation(before.incarnation, added.allocation))) return error.InvalidIntegrityDefinition;
    var old_index: usize = 0;
    for (after.bindings) |entry| {
        if (std.mem.eql(u8, &entry.generation, &added.generation)) continue;
        if (old_index == before.bindings.len) return error.InvalidIntegrityDefinition;
        const old = before.bindings[old_index];
        if (entry.retired != old.retired or entry.allocation != old.allocation or entry.definition.kind != old.definition.kind or
            !std.mem.eql(u8, &entry.generation, &old.generation) or
            !std.mem.eql(u8, entry.definition.name, old.definition.name) or
            !std.mem.eql(u8, &entry.definition.fingerprint, &old.definition.fingerprint) or
            !std.mem.eql(u8, entry.definition.payload, old.definition.payload)) return error.InvalidIntegrityDefinition;
        old_index += 1;
    }
    if (old_index != before.bindings.len) return error.InvalidIntegrityDefinition;
    return added;
}

pub const Withdrawal = union(enum) {
    dependent_foreign_keys,
    temporary_unique: []const integrity.Generation,
};

/// Retiring the newest allocation can reorder historical bindings of the
/// same name. Compare by allocation, visiting live predecessors in the
/// canonical order used to admit the owner's retirement job.
pub fn matchesWithdrawal(a: Allocator, before: Catalog, after: Catalog, withdrawal: Withdrawal) !bool {
    if (!std.mem.eql(u8, &before.incarnation, &after.incarnation) or !std.mem.eql(u8, &before.checks_digest, &after.checks_digest) or
        before.next_generation != after.next_generation or before.bindings.len != after.bindings.len) return false;
    var allocations: std.AutoHashMapUnmanaged(u64, *const Binding) = .empty;
    defer allocations.deinit(a);
    try allocations.ensureTotalCapacity(a, @intCast(after.bindings.len));
    for (after.bindings) |*binding| {
        const result = allocations.getOrPutAssumeCapacity(binding.allocation);
        if (result.found_existing) return false;
        result.value_ptr.* = binding;
    }
    var removed: usize = 0;
    for (before.bindings) |previous| {
        const next = (allocations.fetchRemove(previous.allocation) orelse return false).value;
        if (!std.mem.eql(u8, &previous.generation, &next.generation) or previous.definition.kind != next.definition.kind or
            !std.mem.eql(u8, previous.definition.name, next.definition.name) or !std.mem.eql(u8, &previous.definition.fingerprint, &next.definition.fingerprint) or
            !std.mem.eql(u8, previous.definition.payload, next.definition.payload) or (previous.retired and !next.retired)) return false;
        if (previous.retired == next.retired) continue;
        switch (withdrawal) {
            .dependent_foreign_keys => if (previous.definition.kind != .foreign_key) return false,
            .temporary_unique => |selected| if (previous.definition.kind != .unique or removed >= selected.len or
                !std.mem.eql(u8, &previous.generation, &selected[removed])) return false,
        }
        removed += 1;
    }
    return switch (withdrawal) {
        .dependent_foreign_keys => true,
        .temporary_unique => |selected| removed != 0 and removed == selected.len,
    };
}

fn accountDefinition(length: usize, definition: Definition) !usize {
    var next = std.math.add(usize, length, entry_header_len) catch return error.IntegrityCatalogTooLarge;
    next = std.math.add(usize, next, definition.name.len) catch return error.IntegrityCatalogTooLarge;
    next = std.math.add(usize, next, definition.payload.len) catch return error.IntegrityCatalogTooLarge;
    if (next > max_catalog_bytes) return error.IntegrityCatalogTooLarge;
    return next;
}

fn encode(alloc: Allocator, catalog: Catalog) ![]u8 {
    var length: usize = header_len + 32;
    for (catalog.bindings) |binding| length = try accountDefinition(length, binding.definition);
    const bytes = try alloc.alloc(u8, length);
    @memcpy(bytes[0..4], "AIC2");
    @memcpy(bytes[4..20], &catalog.incarnation);
    std.mem.writeInt(u32, bytes[20..24], catalog.schema_version, .little);
    @memcpy(bytes[24..56], &catalog.schema_digest);
    std.mem.writeInt(u64, bytes[56..64], catalog.next_generation, .little);
    std.mem.writeInt(u32, bytes[64..68], @intCast(catalog.bindings.len), .little);
    @memcpy(bytes[68..100], &catalog.checks_digest);
    var offset: usize = header_len;
    for (catalog.bindings) |binding| {
        bytes[offset] = @backingInt(binding.definition.kind);
        std.mem.writeInt(u16, bytes[offset + 1 ..][0..2], @intCast(binding.definition.name.len), .little);
        std.mem.writeInt(u64, bytes[offset + 3 ..][0..8], binding.allocation, .little);
        @memcpy(bytes[offset + 11 ..][0..16], &binding.generation);
        @memcpy(bytes[offset + 27 ..][0..32], &binding.definition.fingerprint);
        bytes[offset + 59] = @intFromBool(binding.retired);
        std.mem.writeInt(u32, bytes[offset + 60 ..][0..4], @intCast(binding.definition.payload.len), .little);
        @memcpy(bytes[offset + entry_header_len ..][0..binding.definition.name.len], binding.definition.name);
        @memcpy(bytes[offset + entry_header_len + binding.definition.name.len ..][0..binding.definition.payload.len], binding.definition.payload);
        offset += entry_header_len + binding.definition.name.len + binding.definition.payload.len;
    }
    @memcpy(bytes[offset..], &digest(bytes[0..offset]));
    return bytes;
}

/// Embedded SQL binds constraint catalogs to the current canonical schema
/// encoding. A released image can instead bind the exact older ASCH bytes.
/// Only normalize a verified binding in an unpublished, validated image.
/// Definition fingerprints, generation IDs and activation remain unchanged.
pub fn normalizeEmbeddedSchema(alloc: Allocator, store: anytype, table_id: u64) !void {
    const schema = @import("../../../schema.zig");
    const raw = store.get(alloc, key) catch |err| {
        if (err == error.NotFound) return;
        return err;
    };
    defer alloc.free(raw);
    const frame = try store.get(alloc, schema.schema_key);
    defer alloc.free(frame);
    const updated = try normalizedBinding(alloc, raw, frame, table_id) orelse return;
    defer alloc.free(updated);
    try store.putBatch(&.{.{ .key = key, .value = updated }}, &.{});
}

/// Check the binding before converting the first released mutation record.
/// Only an exclusively held directory can publish the prepared change.
pub fn prepareDirectoryUpgrade(alloc: Allocator, store: anytype, table_id: u64) !?[]u8 {
    const schema = @import("../../../schema.zig");
    var read = try store.beginReadTxn();
    defer read.abort();
    const frame = read.get(schema.schema_key) catch |err| switch (err) {
        error.NotFound => {
            // A document directory may be schema-less. A constraint
            // catalog without its schema can never be safely rebound.
            _ = read.get(key) catch |catalog_err| switch (catalog_err) {
                error.NotFound => return null,
                else => return catalog_err,
            };
            return error.InvalidBackupRequest;
        },
        else => return err,
    };
    // Check the entire frame before allowing any permanent writer fence.
    // Only the released encoding needs a binding rewrite.
    try schema.validateSerializedSchema(frame);
    if (std.mem.readInt(u32, frame[4..8], .little) != schema.released_restore_schema_version) return null;
    // A second point read can invalidate the first borrowed value.
    const original = try alloc.dupe(u8, frame);
    defer alloc.free(original);
    const raw = read.get(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return normalizedBinding(alloc, raw, original, table_id);
}

fn normalizedBinding(alloc: Allocator, raw: []const u8, frame: []const u8, table_id: u64) !?[]u8 {
    const schema = @import("../../../schema.zig");
    const stored = try schema.deserializeSchema(alloc, frame);
    defer schema.freeSchema(alloc, stored);
    if (stored.decoded_format_version == schema.storage_format_version) return null;
    var catalog = try decode(alloc, raw);
    defer catalog.deinit();
    if (catalog.schema_version != stored.version or
        !std.mem.eql(u8, &catalog.incarnation, &try incarnationFromTableId(table_id))) return error.InvalidBackupRequest;
    const canonical = try schema.serializeSchema(alloc, stored);
    defer alloc.free(canonical);
    const expected = digest(canonical);
    if (std.mem.eql(u8, &catalog.schema_digest, &expected)) return null;
    if (!std.mem.eql(u8, &catalog.schema_digest, &digest(frame))) return error.InvalidBackupRequest;
    catalog.schema_digest = expected;
    return try encode(alloc, catalog);
}

pub const Update = struct {
    catalog: Catalog,
    expected: ?[]const u8,
    value: []const u8,
    changed: bool,
    pub fn deinit(self: *Update) void {
        self.catalog.deinit();
        self.* = undefined;
    }
    /// Caller stages schema, outbox and this CAS in ONE transaction, then
    /// publishes the new immutable schema view only after durable commit.
    pub fn stage(self: Update, txn: anytype) !void {
        const current = txn.get(key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (self.expected) |old| {
            if (!std.mem.eql(u8, current orelse return error.IntegrityCatalogChanged, old)) return error.IntegrityCatalogChanged;
        } else if (current != null) return error.IntegrityCatalogChanged;
        if (self.changed) try txn.put(key, self.value);
    }
};

/// Burn a private candidate's allocation without publishing its schema or
/// binding. The owner must first fence ordinary writes and drain predecessor
/// participants, then stage this with its job binding and outbox in one
/// transaction. Cancellation retains the burn, including on owners which
/// did not receive begin; it must never restore the old allocation counter.
pub fn prepareIndexReservation(alloc: Allocator, previous: []const u8, candidate: Catalog, name: []const u8) !Update {
    var before = try decode(alloc, previous);
    errdefer before.deinit();
    _ = try indexAddition(before, candidate, name);
    before.next_generation = candidate.next_generation;
    const owned = before.arena.allocator();
    const value = try encode(owned, before);
    const expected = try owned.dupe(u8, previous);
    return .{ .catalog = before, .expected = expected, .value = value, .changed = true };
}

/// Prepare installation only against the exact reserved predecessor. This is
/// not publication authority: the receiving owner must independently verify
/// the metadata decision, complete validation receipts and its live job fence
/// before staging this with schema, activation and outbox in one transaction.
pub fn prepareIndexPublication(alloc: Allocator, predecessor: []const u8, reserved: []const u8, candidate: []const u8, name: []const u8) !Update {
    var before = try decode(alloc, predecessor);
    defer before.deinit();
    var after = try decode(alloc, candidate);
    errdefer after.deinit();
    _ = try indexAddition(before, after, name);
    before.next_generation = after.next_generation;
    const owned = after.arena.allocator();
    const expected = try encode(owned, before);
    if (!std.mem.eql(u8, expected, reserved)) return error.IntegrityCatalogChanged;
    const value = try owned.dupe(u8, candidate);
    return .{ .catalog = after, .expected = expected, .value = value, .changed = true };
}

pub fn prepare(alloc: Allocator, previous: ?[]const u8, incarnation: integrity.Generation, schema_version: u32, schema_digest: integrity.Digest, definitions: []const Definition) !Update {
    return prepareWithChecks(alloc, previous, incarnation, schema_version, schema_digest, definitions, @splat(0));
}

pub fn prepareWithChecks(alloc: Allocator, previous: ?[]const u8, incarnation: integrity.Generation, schema_version: u32, schema_digest: integrity.Digest, definitions: []const Definition, checks_digest: integrity.Digest) !Update {
    if (definitions.len > max_definitions or std.mem.allEqual(u8, &incarnation, 0)) return error.InvalidIntegrityCatalog;
    // Reject an oversized candidate before decoding its predecessor or cloning
    // payloads. Per-definition limits alone allow allocation amplification.
    var encoded_length: usize = header_len + 32;
    for (definitions) |definition| {
        if (definition.name.len == 0 or definition.name.len > 256 or definition.payload.len > max_catalog_bytes or !std.unicode.utf8ValidateSlice(definition.name)) return error.InvalidIntegrityDefinition;
        encoded_length = try accountDefinition(encoded_length, definition);
    }
    var prior: ?Catalog = if (previous) |bytes| try decode(alloc, bytes) else null;
    defer if (prior) |*catalog| catalog.deinit();
    if (prior) |catalog| if (!std.mem.eql(u8, &catalog.incarnation, &incarnation)) return error.IntegrityCatalogIncarnationMismatch;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    var bindings: std.ArrayList(Binding) = .empty;
    // Temporary membership indexes never become part of the immutable result.
    var names: [2]std.StringHashMapUnmanaged(void) = .{ .{}, .{} };
    defer for (&names) |*set| set.deinit(alloc);
    var retained_allocations: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer retained_allocations.deinit(alloc);
    const linear_names = definitions.len <= 64;
    const linear_retirement = linear_names and (if (prior) |catalog| catalog.bindings.len <= 64 else true);
    var next = if (prior) |catalog| catalog.next_generation else 1;
    for (definitions) |definition| {
        if (linear_names) {
            for (bindings.items) |binding| if (binding.definition.kind == definition.kind and std.mem.eql(u8, binding.definition.name, definition.name)) return error.InvalidIntegrityDefinition;
        } else if ((try names[@backingInt(definition.kind) - 1].getOrPut(alloc, definition.name)).found_existing) return error.InvalidIntegrityDefinition;
        const old: ?Binding = if (prior) |catalog| catalog.find(definition.kind, definition.name) else null;
        const allocation = if (old != null and std.mem.eql(u8, &old.?.definition.fingerprint, &definition.fingerprint)) old.?.allocation else blk: {
            const allocated = next;
            next = std.math.add(u64, next, 1) catch return error.IntegrityGenerationExhausted;
            break :blk allocated;
        };
        if (prior != null and !linear_retirement) try retained_allocations.put(alloc, allocation, {});
        try bindings.append(owned, .{ .definition = .{ .kind = definition.kind, .name = try owned.dupe(u8, definition.name), .fingerprint = definition.fingerprint, .payload = try owned.dupe(u8, definition.payload) }, .allocation = allocation, .generation = generation(incarnation, allocation) });
    }
    if (prior) |catalog| for (catalog.bindings) |old| {
        if (linear_retirement) {
            var retained = false;
            for (bindings.items) |binding| if (binding.allocation == old.allocation) {
                retained = true;
                break;
            };
            if (retained) continue;
        } else if (retained_allocations.contains(old.allocation)) continue;
        if (bindings.items.len == max_definitions) return error.IntegrityRetirementBacklogFull;
        encoded_length = try accountDefinition(encoded_length, old.definition);
        try bindings.append(owned, .{ .definition = .{ .kind = old.definition.kind, .name = try owned.dupe(u8, old.definition.name), .fingerprint = old.definition.fingerprint, .payload = try owned.dupe(u8, old.definition.payload) }, .allocation = old.allocation, .generation = old.generation, .retired = true });
    };
    stable_sort.sort(Binding, bindings.items, {}, lessThan);
    const binding_items = try bindings.toOwnedSlice(owned);
    var catalog: Catalog = .{ .arena = undefined, .incarnation = incarnation, .schema_version = schema_version, .schema_digest = schema_digest, .checks_digest = checks_digest, .next_generation = next, .bindings = binding_items };
    const value = try encode(owned, catalog);
    const expected = if (previous) |bytes| try owned.dupe(u8, bytes) else null;
    catalog.arena = arena;
    return .{ .catalog = catalog, .expected = expected, .value = value, .changed = if (previous) |bytes| !std.mem.eql(u8, bytes, value) else true };
}

test "relational integrity catalog retains unchanged identities and never revives dropped generations" {
    const alloc = std.testing.allocator;
    const definition: Definition = .{ .kind = .unique, .name = "parent_id", .fingerprint = @splat(4) };
    var first = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{definition});
    defer first.deinit();
    const first_id = first.catalog.bindings[0].generation;
    var unchanged = try prepare(alloc, first.value, @splat(1), 2, @splat(3), &.{definition});
    defer unchanged.deinit();
    try std.testing.expectEqual(first_id, unchanged.catalog.bindings[0].generation);
    var dropped = try prepare(alloc, unchanged.value, @splat(1), 3, @splat(4), &.{});
    defer dropped.deinit();
    var added = try prepare(alloc, dropped.value, @splat(1), 4, @splat(5), &.{definition});
    defer added.deinit();
    try std.testing.expect(!std.mem.eql(u8, &first_id, &added.catalog.bindings[0].generation));
    var decoded = try decode(alloc, added.value);
    defer decoded.deinit();
    try std.testing.expectEqual(added.catalog.bindings[0].generation, decoded.find(.unique, "parent_id").?.generation);
    try std.testing.expectError(error.IntegrityCatalogIncarnationMismatch, prepare(alloc, added.value, @splat(9), 5, @splat(6), &.{definition}));
    const retired = decoded.findGeneration(first_id).?;
    try std.testing.expect(retired.retired);
    try std.testing.expectEqual(@as(usize, 2), decoded.bindings.len);
}

test "relational index catalog private claim allocation verifies exact bounded reservation" {
    const alloc = std.testing.allocator;
    var value = try prepare(alloc, null, try incarnationFromTableId(101), 1, @splat(2), &.{});
    defer value.deinit();
    try std.testing.expectError(error.InvalidIntegrityCatalog, privateIndexAllocationFromReservation(value.value, digest(value.value), 101));
    // The extractor is allocation-free, but is not authority: these header
    // fixtures deliberately do not constitute a real reserved owner job.
    value.catalog.next_generation = 2;
    const reserved = try encode(alloc, value.catalog);
    defer alloc.free(reserved);
    const scope = try privateIndexAllocationFromReservation(reserved, digest(reserved), 101);
    try std.testing.expectEqual(@as(u64, 1), scope.allocation);
    try std.testing.expectEqual(try privateIndexGeneration(101, 1), scope.generation);
    try std.testing.expectError(error.InvalidIntegrityCatalog, privateIndexGeneration(101, 0));
    try std.testing.expectError(error.InvalidIntegrityCatalog, privateIndexAllocationFromReservation(reserved, digest(reserved), 102));
    try std.testing.expectError(error.IntegrityCatalogChanged, privateIndexAllocationFromReservation(reserved, @splat(0), 101));
    for (0..reserved.len) |length| try std.testing.expectError(error.IntegrityCatalogChanged, privateIndexAllocationFromReservation(reserved[0..length], digest(reserved), 101));
    const corrupt = try alloc.dupe(u8, reserved);
    defer alloc.free(corrupt);
    corrupt[corrupt.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidIntegrityCatalog, privateIndexAllocationFromReservation(corrupt, digest(corrupt), 101));
    @memcpy(corrupt, reserved);
    std.mem.writeInt(u32, corrupt[64..68], max_definitions + 1, .little);
    @memcpy(corrupt[corrupt.len - 32 ..], &digest(corrupt[0 .. corrupt.len - 32]));
    try std.testing.expectError(error.InvalidIntegrityCatalog, privateIndexAllocationFromReservation(corrupt, digest(corrupt), 101));
    value.catalog.next_generation = std.math.maxInt(u64);
    const last = try encode(alloc, value.catalog);
    defer alloc.free(last);
    try std.testing.expectEqual(std.math.maxInt(u64) - 1, (try privateIndexAllocationFromReservation(last, digest(last), 101)).allocation);
}

test "index-only publication preserves active and retired bindings and rejects unrelated changes" {
    const alloc = std.testing.allocator;
    const pk: Definition = .{ .kind = .unique, .name = "id", .fingerprint = @splat(4), .payload = "id-key" };
    const retired: Definition = .{ .kind = .unique, .name = "old", .fingerprint = @splat(5) };
    const fk: Definition = .{ .kind = .foreign_key, .name = "parent", .fingerprint = @splat(6), .payload = "parent-binding" };
    const email: Definition = .{ .kind = .unique, .name = "email", .fingerprint = @splat(7), .payload = "email-key" };
    var original = try prepareWithChecks(alloc, null, @splat(1), 1, @splat(2), &.{ pk, retired, fk }, @splat(8));
    defer original.deinit();
    var before = try prepareWithChecks(alloc, original.value, @splat(1), 2, @splat(3), &.{ pk, fk }, @splat(8));
    defer before.deinit();
    var after = try prepareWithChecks(alloc, before.value, @splat(1), 3, @splat(9), &.{ pk, email, fk }, @splat(8));
    defer after.deinit();
    const added = try indexAddition(before.catalog, after.catalog, "email");
    try std.testing.expectEqualStrings("email-key", added.definition.payload);
    try std.testing.expectEqual(before.catalog.next_generation, added.allocation);
    try std.testing.expect(after.catalog.findGeneration(original.catalog.find(.unique, "old").?.generation).?.retired);
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, after.catalog, "id"));
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, after.catalog, "missing"));
    var changed = after.catalog;
    changed.schema_version += 1;
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, changed, "email"));
    changed = after.catalog;
    changed.next_generation += 1;
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, changed, "email"));
    changed = after.catalog;
    changed.incarnation[0] ^= 1;
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, changed, "email"));
    changed = after.catalog;
    changed.checks_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, changed, "email"));
    // Do not rely on a caller's fingerprint to conceal a changed FK payload.
    var changed_fk = fk;
    changed_fk.payload = "different-parent-binding";
    var altered = try prepareWithChecks(alloc, before.value, @splat(1), 3, @splat(9), &.{ pk, email, changed_fk }, @splat(8));
    defer altered.deinit();
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, altered.catalog, "email"));
    var dropped = try prepareWithChecks(alloc, before.value, @splat(1), 3, @splat(9), &.{ pk, email }, @splat(8));
    defer dropped.deinit();
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, dropped.catalog, "email"));
    const copies = try alloc.dupe(Binding, after.catalog.bindings);
    defer alloc.free(copies);
    for (copies) |*binding| if (binding.retired) {
        binding.definition.payload = "changed-retired-payload";
    };
    changed = after.catalog;
    changed.bindings = copies;
    try std.testing.expectError(error.InvalidIntegrityDefinition, indexAddition(before.catalog, changed, "email"));
}

test "index-only publication reuses a retired name without reviving its generation" {
    const alloc = std.testing.allocator;
    const rule: Definition = .{ .kind = .unique, .name = "email", .fingerprint = @splat(4) };
    var original = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{rule});
    defer original.deinit();
    var before = try prepare(alloc, original.value, @splat(1), 2, @splat(3), &.{});
    defer before.deinit();
    var after = try prepare(alloc, before.value, @splat(1), 3, @splat(5), &.{rule});
    defer after.deinit();
    const addition = try indexAddition(before.catalog, after.catalog, "email");
    try std.testing.expect(!std.mem.eql(u8, &addition.generation, &original.catalog.bindings[0].generation));
}

test "index-only reservation leaves active catalog unchanged and prevents canceled generation reuse" {
    const alloc = std.testing.allocator;
    const pk: Definition = .{ .kind = .unique, .name = "id", .fingerprint = @splat(4) };
    const email: Definition = .{ .kind = .unique, .name = "email", .fingerprint = @splat(5) };
    var before = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{pk});
    defer before.deinit();
    var candidate = try prepare(alloc, before.value, @splat(1), 2, @splat(3), &.{ pk, email });
    defer candidate.deinit();
    var reserved = try prepareIndexReservation(alloc, before.value, candidate.catalog, "email");
    defer reserved.deinit();
    try std.testing.expectEqual(before.catalog.schema_version, reserved.catalog.schema_version);
    try std.testing.expectEqual(before.catalog.schema_digest, reserved.catalog.schema_digest);
    try std.testing.expectEqual(before.catalog.checks_digest, reserved.catalog.checks_digest);
    try std.testing.expectEqual(before.catalog.find(.unique, "id").?.generation, reserved.catalog.find(.unique, "id").?.generation);
    try std.testing.expect(reserved.catalog.find(.unique, "email") == null);
    try std.testing.expectEqual(candidate.catalog.next_generation, reserved.catalog.next_generation);
    // A canceled build leaves this reservation in place. An explicit repaired
    // submission gets a different generation, even with the same index name.
    var repaired = try prepare(alloc, reserved.value, @splat(1), 2, @splat(3), &.{ pk, email });
    defer repaired.deinit();
    try std.testing.expect(!std.mem.eql(u8, &candidate.catalog.find(.unique, "email").?.generation, &repaired.catalog.find(.unique, "email").?.generation));
    var publication = try prepareIndexPublication(alloc, before.value, reserved.value, candidate.value, "email");
    defer publication.deinit();
    try std.testing.expectEqualStrings(candidate.value, publication.value);
    try std.testing.expectEqualStrings(reserved.value, publication.expected.?);
    try std.testing.expectError(error.IntegrityCatalogChanged, prepareIndexPublication(alloc, before.value, before.value, candidate.value, "email"));
}

test "index-only reservation and installation CAS cannot overwrite a concurrent publication" {
    const alloc = std.testing.allocator;
    const pk: Definition = .{ .kind = .unique, .name = "id", .fingerprint = @splat(4) };
    const email: Definition = .{ .kind = .unique, .name = "email", .fingerprint = @splat(5) };
    var before = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{pk});
    defer before.deinit();
    var candidate = try prepare(alloc, before.value, @splat(1), 2, @splat(3), &.{ pk, email });
    defer candidate.deinit();
    var reserved = try prepareIndexReservation(alloc, before.value, candidate.catalog, "email");
    defer reserved.deinit();
    var publication = try prepareIndexPublication(alloc, before.value, reserved.value, candidate.value, "email");
    defer publication.deinit();
    const Txn = struct {
        value: []const u8,
        puts: usize = 0,
        pub fn get(self: *@This(), physical_key: []const u8) anyerror![]const u8 {
            try std.testing.expectEqualStrings(key, physical_key);
            return self.value;
        }
        pub fn put(self: *@This(), physical_key: []const u8, value: []const u8) !void {
            try std.testing.expectEqualStrings(key, physical_key);
            self.value = value;
            self.puts += 1;
        }
    };
    var txn: Txn = .{ .value = before.value };
    try std.testing.expectError(error.IntegrityCatalogChanged, publication.stage(&txn));
    try std.testing.expectEqual(@as(usize, 0), txn.puts);
    try reserved.stage(&txn);
    try std.testing.expectError(error.IntegrityCatalogChanged, reserved.stage(&txn));
    try publication.stage(&txn);
    try std.testing.expectEqualStrings(candidate.value, txn.value);
    try std.testing.expectEqual(@as(usize, 2), txn.puts);
    try std.testing.expectError(error.IntegrityCatalogChanged, reserved.stage(&txn));
    try std.testing.expectError(error.IntegrityCatalogChanged, publication.stage(&txn));
    try std.testing.expectEqualStrings(candidate.value, txn.value);
}

test "relational catalog membership indexes preserve kind-scoped duplicate checks at both size boundaries" {
    const alloc = std.testing.allocator;
    for ([_]usize{ 2, 65 }) |count| {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const temporary = arena.allocator();
        const definitions = try temporary.alloc(Definition, count);
        for (definitions, 0..) |*definition, i| definition.* = .{ .kind = .unique, .name = try std.fmt.allocPrint(temporary, "key-{d}", .{i}), .fingerprint = @splat(4) };
        definitions[count - 1].name = definitions[0].name;
        definitions[count - 1].kind = .foreign_key;
        var accepted = try prepare(alloc, null, @splat(1), 1, @splat(2), definitions);
        defer accepted.deinit();
        try std.testing.expectEqual(count, accepted.catalog.bindings.len);
        definitions[count - 1].kind = .unique;
        try std.testing.expectError(error.InvalidIntegrityDefinition, prepare(alloc, null, @splat(1), 1, @splat(2), definitions));
    }
}

test "relational catalog decoder rejects duplicated generation allocations on both membership paths" {
    const alloc = std.testing.allocator;
    for ([_]usize{ 2, 65 }) |count| {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const temporary = arena.allocator();
        const definitions = try temporary.alloc(Definition, count);
        for (definitions, 0..) |*definition, i| definition.* = .{ .kind = .unique, .name = try std.fmt.allocPrint(temporary, "key-{d:0>3}", .{i}), .fingerprint = @splat(4) };
        var valid = try prepare(alloc, null, @splat(1), 1, @splat(2), definitions);
        defer valid.deinit();
        const copies = try temporary.dupe(Binding, valid.catalog.bindings);
        copies[1].allocation = copies[0].allocation;
        copies[1].generation = copies[0].generation;
        var invalid = valid.catalog;
        invalid.bindings = copies;
        const encoded = try encode(alloc, invalid);
        defer alloc.free(encoded);
        // encode recomputes a valid physical checksum; structural generation
        // uniqueness must still fail, not be delegated to checksum checking.
        try std.testing.expectError(error.InvalidIntegrityCatalog, decode(alloc, encoded));
    }
}

test "index-only publication scratch indexes release ownership on every allocation failure" {
    const Harness = struct {
        fn run(alloc: Allocator) !void {
            var names_arena = std.heap.ArenaAllocator.init(alloc);
            defer names_arena.deinit();
            const temporary = names_arena.allocator();
            const definitions = try temporary.alloc(Definition, 66);
            for (definitions, 0..) |*definition, i| definition.* = .{ .kind = .unique, .name = try std.fmt.allocPrint(temporary, "key-{d:0>3}", .{i}), .fingerprint = @splat(4) };
            var before = try prepare(alloc, null, @splat(1), 1, @splat(2), definitions[0..65]);
            defer before.deinit();
            var after = try prepare(alloc, before.value, @splat(1), 2, @splat(3), definitions);
            defer after.deinit();
            _ = try indexAddition(before.catalog, after.catalog, definitions[65].name);
            var reserved = try prepareIndexReservation(alloc, before.value, after.catalog, definitions[65].name);
            defer reserved.deinit();
            var publication = try prepareIndexPublication(alloc, before.value, reserved.value, after.value, definitions[65].name);
            defer publication.deinit();
            var removed = try prepare(alloc, after.value, @splat(1), 3, @splat(5), definitions[0..33]);
            defer removed.deinit();
            try std.testing.expectEqual(@as(usize, 66), removed.catalog.bindings.len);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "catalog preparation rejects oversized candidates before any owned allocation and accounts for retired payloads" {
    const alloc = std.testing.allocator;
    const payload = try alloc.alloc(u8, max_catalog_bytes);
    defer alloc.free(payload);
    @memset(payload, 0);
    const rule: Definition = .{ .kind = .unique, .name = "key", .fingerprint = @splat(4), .payload = payload };
    var predecessor = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{});
    defer predecessor.deinit();
    for ([_]?[]const u8{ null, predecessor.value }) |previous| {
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        try std.testing.expectError(error.IntegrityCatalogTooLarge, prepare(failing.allocator(), previous, @splat(1), 2, @splat(3), &.{rule}));
        try std.testing.expect(!failing.has_induced_failure);
    }
    var exact_rule = rule;
    exact_rule.payload = payload[0 .. max_catalog_bytes - header_len - 32 - entry_header_len - rule.name.len];
    var exact = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{exact_rule});
    defer exact.deinit();
    try std.testing.expectEqual(@as(usize, max_catalog_bytes), exact.value.len);
    var half = rule;
    half.payload = payload[0 .. max_catalog_bytes / 2];
    var original = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{half});
    defer original.deinit();
    half.name = "new";
    // Each payload fits alone, but the retired predecessor also occupies the
    // immutable catalog. Reject before cloning that extra retired descriptor.
    try std.testing.expectError(error.IntegrityCatalogTooLarge, prepare(alloc, original.value, @splat(1), 2, @splat(3), &.{half}));
}

test "relational integrity catalog releases ownership on every allocation failure" {
    const Harness = struct {
        fn run(alloc: Allocator) !void {
            const definition: Definition = .{ .kind = .foreign_key, .name = "parent", .fingerprint = @splat(4), .payload = "immutable descriptor" };
            var original = try prepare(alloc, null, @splat(1), 1, @splat(2), &.{definition});
            defer original.deinit();
            var removed = try prepare(alloc, original.value, @splat(1), 2, @splat(3), &.{});
            defer removed.deinit();
            var decoded = try decode(alloc, removed.value);
            defer decoded.deinit();
            try std.testing.expectEqualStrings("immutable descriptor", decoded.bindings[0].definition.payload);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

/// Prepare a validity-only successor while retaining every claim/reference
/// generation and allocation. This constructs immutable bytes, not validation
/// or publication authority. The accepting owner must independently prove the
/// exact schema delta, frozen child cover, parent coverage and install decision.
/// Ordinary prepareWithChecks intentionally continues to allocate a new
/// generation when a declaration fingerprint changes.
pub fn prepareForeignKeyValidation(alloc: Allocator, previous: []const u8, incarnation: integrity.Generation, schema_version: u32, schema_digest: integrity.Digest, definitions: []const Definition, names: []const []const u8, checks_digest: integrity.Digest) !Update {
    if (names.len == 0 or names.len > 256 or definitions.len > max_definitions or std.mem.allEqual(u8, &schema_digest, 0)) return error.InvalidIntegrityDefinition;
    for (names, 0..) |name, i| {
        if (name.len == 0 or name.len > 256) return error.InvalidIntegrityDefinition;
        for (names[0..i]) |prior| if (std.mem.eql(u8, name, prior)) return error.InvalidIntegrityDefinition;
    }
    var before = try decode(alloc, previous);
    errdefer before.deinit();
    if (!std.mem.eql(u8, &before.incarnation, &incarnation) or
        schema_version != (std.math.add(u32, before.schema_version, 1) catch return error.InvalidIntegrityDefinition) or
        !std.mem.eql(u8, &before.checks_digest, &checks_digest)) return error.InvalidIntegrityDefinition;
    var active: usize = 0;
    for (before.bindings) |binding| if (!binding.retired) {
        active += 1;
    };
    if (active != definitions.len) return error.InvalidIntegrityDefinition;
    const owned = before.arena.allocator();
    const bindings = try owned.dupe(Binding, before.bindings);
    var promoted: usize = 0;
    var encoded_length: usize = header_len + 32;
    for (definitions, 0..) |definition, i| {
        encoded_length = try accountDefinition(encoded_length, definition);
        for (definitions[0..i]) |prior| if (prior.kind == definition.kind and std.mem.eql(u8, prior.name, definition.name)) return error.InvalidIntegrityDefinition;
        const old = before.find(definition.kind, definition.name) orelse return error.InvalidIntegrityDefinition;
        const selected = definition.kind == .foreign_key and for (names) |name| {
            if (std.mem.eql(u8, name, definition.name)) break true;
        } else false;
        if (!selected) {
            if (!std.mem.eql(u8, &old.definition.fingerprint, &definition.fingerprint) or
                !std.mem.eql(u8, old.definition.payload, definition.payload)) return error.InvalidIntegrityDefinition;
            continue;
        }
        // These payloads come from the shared canonical declaration compiler.
        // Its only NOT VALID extension is a trailing field. Compare the exact
        // remaining bytes: a parent, action, type or MATCH change cannot reuse
        // a generation through this privileged candidate constructor.
        const suffix = ",\"not_valid\":true}";
        if (!std.mem.endsWith(u8, old.definition.payload, suffix) or !std.mem.endsWith(u8, definition.payload, "}") or
            !std.mem.eql(u8, old.definition.payload[0 .. old.definition.payload.len - suffix.len], definition.payload[0 .. definition.payload.len - 1]) or
            !std.mem.eql(u8, &old.definition.fingerprint, &digest(old.definition.payload)) or
            !std.mem.eql(u8, &definition.fingerprint, &digest(definition.payload))) return error.InvalidIntegrityDefinition;
        for (bindings) |*binding| if (binding.allocation == old.allocation) {
            binding.definition = .{ .kind = .foreign_key, .name = try owned.dupe(u8, definition.name), .fingerprint = definition.fingerprint, .payload = try owned.dupe(u8, definition.payload) };
            break;
        };
        promoted += 1;
    }
    if (promoted != names.len) return error.InvalidIntegrityDefinition;
    before.bindings = bindings;
    before.schema_version = schema_version;
    before.schema_digest = schema_digest;
    const expected = try owned.dupe(u8, previous);
    const value = try encode(owned, before);
    return .{ .catalog = before, .expected = expected, .value = value, .changed = true };
}

test "foreign key validation catalog successor retains generations and cannot redefine declaration semantics" {
    const a = std.testing.allocator;
    const fk_before = "{\"domain\":\"antfly foreign key declaration v1\",\"name\":\"fk\",\"parent_table\":\"parent\",\"not_valid\":true}";
    const fk_after = "{\"domain\":\"antfly foreign key declaration v1\",\"name\":\"fk\",\"parent_table\":\"parent\"}";
    const unique: Definition = .{ .kind = .unique, .name = "pk", .fingerprint = @splat(7) };
    const old_fk: Definition = .{ .kind = .foreign_key, .name = "fk", .fingerprint = digest(fk_before), .payload = fk_before };
    const new_fk: Definition = .{ .kind = .foreign_key, .name = "fk", .fingerprint = digest(fk_after), .payload = fk_after };
    var old = try prepare(a, null, @splat(1), 1, @splat(2), &.{ unique, old_fk });
    defer old.deinit();
    var next = try prepareForeignKeyValidation(a, old.value, @splat(1), 2, @splat(3), &.{ unique, new_fk }, &.{"fk"}, @splat(0));
    defer next.deinit();
    try std.testing.expectEqual(old.catalog.next_generation, next.catalog.next_generation);
    try std.testing.expectEqualSlices(u8, &old.catalog.find(.foreign_key, "fk").?.generation, &next.catalog.find(.foreign_key, "fk").?.generation);
    try std.testing.expectEqualSlices(u8, &old.catalog.find(.unique, "pk").?.generation, &next.catalog.find(.unique, "pk").?.generation);
    try std.testing.expectEqual(old.catalog.bindings.len, next.catalog.bindings.len);
    var subsequent = try prepare(a, next.value, @splat(1), 3, @splat(4), &.{ unique, new_fk });
    defer subsequent.deinit();
    try std.testing.expectEqual(next.catalog.next_generation, subsequent.catalog.next_generation);
    try std.testing.expectEqualSlices(u8, &next.catalog.find(.foreign_key, "fk").?.generation, &subsequent.catalog.find(.foreign_key, "fk").?.generation);
    var ordinary = try prepare(a, old.value, @splat(1), 2, @splat(3), &.{ unique, new_fk });
    defer ordinary.deinit();
    try std.testing.expect(!std.mem.eql(u8, &old.catalog.find(.foreign_key, "fk").?.generation, &ordinary.catalog.find(.foreign_key, "fk").?.generation));
    const wrong = "{\"domain\":\"antfly foreign key declaration v1\",\"name\":\"fk\",\"parent_table\":\"other\"}";
    try std.testing.expectError(error.InvalidIntegrityDefinition, prepareForeignKeyValidation(a, old.value, @splat(1), 2, @splat(3), &.{ unique, .{ .kind = .foreign_key, .name = "fk", .fingerprint = digest(wrong), .payload = wrong } }, &.{"fk"}, @splat(0)));
    try std.testing.expectError(error.InvalidIntegrityDefinition, prepareForeignKeyValidation(a, old.value, @splat(1), 2, @splat(3), &.{ unique, new_fk }, &.{ "fk", "fk" }, @splat(0)));
    try std.testing.expectError(error.InvalidIntegrityDefinition, prepareForeignKeyValidation(a, old.value, @splat(1), 2, @splat(3), &.{ unique, new_fk }, &.{"missing"}, @splat(0)));
    try std.testing.expectError(error.InvalidIntegrityDefinition, prepareForeignKeyValidation(a, old.value, @splat(1), 2, @splat(3), &.{ unique, new_fk }, &.{"fk"}, @splat(1)));
}

fn foreignValidationAllocationCase(a: Allocator) !void {
    const before_payload = "{\"name\":\"fk\",\"not_valid\":true}";
    const after_payload = "{\"name\":\"fk\"}";
    const active: Definition = .{ .kind = .foreign_key, .name = "fk", .fingerprint = digest(before_payload), .payload = before_payload };
    const next: Definition = .{ .kind = .foreign_key, .name = "fk", .fingerprint = digest(after_payload), .payload = after_payload };
    var original = try prepare(std.testing.allocator, null, @splat(1), 1, @splat(2), &.{ active, .{ .kind = .unique, .name = "retired", .fingerprint = @splat(3) } });
    defer original.deinit();
    const retired = original.catalog.find(.unique, "retired").?.generation;
    var before = try prepare(std.testing.allocator, original.value, @splat(1), 2, @splat(4), &.{active});
    defer before.deinit();
    var result = try prepareForeignKeyValidation(a, before.value, @splat(1), 3, @splat(5), &.{next}, &.{"fk"}, @splat(0));
    defer result.deinit();
    try std.testing.expect(result.catalog.findGeneration(retired).?.retired);
    try std.testing.expectEqual(before.catalog.next_generation, result.catalog.next_generation);
    try std.testing.expectEqual(before.catalog.bindings.len, result.catalog.bindings.len);
}

test "foreign key validation catalog preserves retired generations through every allocation failure" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, foreignValidationAllocationCase, .{});
}

test "foreign key validation catalog shares atomic LSM rollback commit and cold reopen" {
    const a = std.testing.allocator;
    const before_payload = "{\"name\":\"fk\",\"not_valid\":true}";
    const after_payload = "{\"name\":\"fk\"}";
    const active: Definition = .{ .kind = .foreign_key, .name = "fk", .fingerprint = digest(before_payload), .payload = before_payload };
    const next: Definition = .{ .kind = .foreign_key, .name = "fk", .fingerprint = digest(after_payload), .payload = after_payload };
    var before = try prepare(a, null, @splat(1), 1, @splat(2), &.{active});
    defer before.deinit();
    var after = try prepareForeignKeyValidation(a, before.value, @splat(1), 2, @splat(3), &.{next}, &.{"fk"}, @splat(0));
    defer after.deinit();
    var directory = try @import("../../../../common/test_directory.zig").TestDirectory.init("fk-validation-catalog");
    defer directory.cleanup();
    const lsm = @import("../../../lsm_backend.zig");
    const DocStore = @import("../../../docstore.zig").DocStore;
    const companion = "\x00\x00__metadata__:fk_validation_test:companion";
    for (0..2) |epoch| {
        var backend = try lsm.Backend.open(a, directory.path(), .{});
        defer backend.close();
        var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
        defer store.close();
        if (epoch == 0) {
            try store.put(key, before.value);
            {
                var txn = try store.beginWriteTxn();
                defer txn.abort();
                try after.stage(&txn);
                try txn.put(companion, "rollback");
            }
            const unchanged = try store.get(a, key);
            defer a.free(unchanged);
            try std.testing.expectEqualSlices(u8, before.value, unchanged);
            try std.testing.expectError(error.NotFound, store.get(a, companion));
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try after.stage(&txn);
            try txn.put(companion, "committed");
            try txn.commit();
        } else {
            const persisted = try store.get(a, key);
            defer a.free(persisted);
            try std.testing.expectEqualSlices(u8, after.value, persisted);
            const marker = try store.get(a, companion);
            defer a.free(marker);
            try std.testing.expectEqualStrings("committed", marker);
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            try std.testing.expectError(error.IntegrityCatalogChanged, after.stage(&txn));
        }
    }
}

/// Explicit rename is a schema-only identity handoff. It cannot allocate,
/// retire, revive or change the semantics of any claim/reference generation.
pub fn prepareObjectRenames(a: Allocator, previous: []const u8, incarnation: integrity.Generation, version: u32, schema_digest: integrity.Digest, definitions: []const Definition, renames: []const @import("../../../../system_catalog/object_annotations.zig").Rename, checks: integrity.Digest) !Update {
    const objects = @import("../../../../system_catalog/object_annotations.zig");
    try objects.validateSingleRename(renames);
    if (definitions.len > max_definitions) return error.InvalidIntegrityDefinition;
    var before = try decode(a, previous);
    defer before.deinit();
    if (version != (std.math.add(u32, before.schema_version, 1) catch return error.InvalidIntegrityDefinition) or
        !std.mem.eql(u8, &before.incarnation, &incarnation) or !std.mem.eql(u8, &before.checks_digest, &checks)) return error.InvalidIntegrityDefinition;
    const owned = before.arena.allocator();
    const bindings = try owned.dupe(Binding, before.bindings);
    for (renames) |rename| {
        if (rename.kind != .constraint) continue;
        var found = false;
        for (bindings) |*binding| {
            if (binding.retired or !std.mem.eql(u8, binding.definition.name, rename.from)) continue;
            if (found or before.find(binding.definition.kind, rename.to) != null) return error.InvalidIntegrityDefinition;
            const next = for (definitions) |definition| {
                if (definition.kind == binding.definition.kind and std.mem.eql(u8, definition.name, rename.to)) break definition;
            } else return error.InvalidIntegrityDefinition;
            var old_json = try std.json.parseFromSliceLeaky(std.json.Value, owned, binding.definition.payload, .{ .parse_numbers = false });
            const next_json = try std.json.parseFromSliceLeaky(std.json.Value, owned, next.payload, .{ .parse_numbers = false });
            if (old_json != .object or next_json != .object or !std.mem.eql(u8, old_json.object.get("name").?.string, rename.from) or
                !std.mem.eql(u8, next_json.object.get("name").?.string, rename.to) or
                !std.mem.eql(u8, &digest(binding.definition.payload), &binding.definition.fingerprint) or !std.mem.eql(u8, &digest(next.payload), &next.fingerprint)) return error.InvalidIntegrityDefinition;
            try old_json.object.put(owned, "name", .{ .string = rename.to });
            const canonical = @import("../../document_content_hash.zig").canonicalJsonValueAlloc;
            if (!std.mem.eql(u8, try canonical(owned, old_json), try canonical(owned, next_json))) return error.InvalidIntegrityDefinition;
            binding.definition = .{ .kind = next.kind, .name = try owned.dupe(u8, next.name), .fingerprint = next.fingerprint, .payload = try owned.dupe(u8, next.payload) };
            found = true;
        }
        if (!found) return error.InvalidIntegrityDefinition;
    }
    before.bindings = bindings;
    stable_sort.sort(Binding, bindings, {}, lessThan);
    const renamed = try encode(a, before);
    defer a.free(renamed);
    var result = try prepareWithChecks(a, renamed, incarnation, version, schema_digest, definitions, checks);
    errdefer result.deinit();
    if (result.catalog.next_generation != before.next_generation or result.catalog.bindings.len != before.bindings.len) return error.InvalidIntegrityDefinition;
    var by_allocation: std.AutoHashMapUnmanaged(u64, Binding) = .empty;
    defer by_allocation.deinit(a);
    try by_allocation.ensureTotalCapacity(a, @intCast(result.catalog.bindings.len));
    for (result.catalog.bindings) |binding| by_allocation.putAssumeCapacity(binding.allocation, binding);
    for (before.bindings) |old| {
        const next = by_allocation.get(old.allocation) orelse return error.InvalidIntegrityDefinition;
        if (old.retired != next.retired or !std.mem.eql(u8, old.definition.name, next.definition.name) or !std.mem.eql(u8, &old.definition.fingerprint, &next.definition.fingerprint)) return error.InvalidIntegrityDefinition;
    }
    // CAS against the actual predecessor, never the synthetic relabeling.
    result.catalog.arena.allocator().free(result.expected.?);
    result.expected = try result.catalog.arena.allocator().dupe(u8, previous);
    return result;
}

test "catalog object rename native successor retains allocations live references and historical generations without permitting semantic replacement" {
    const a = std.testing.allocator;
    const before_payload = "{\"domain\":\"unique\",\"name\":\"old\",\"columns\":[\"id\"]}";
    const after_payload = "{\"domain\":\"unique\",\"name\":\"new\",\"columns\":[\"id\"]}";
    const old: Definition = .{ .kind = .unique, .name = "old", .fingerprint = digest(before_payload), .payload = before_payload };
    const next: Definition = .{ .kind = .unique, .name = "new", .fingerprint = digest(after_payload), .payload = after_payload };
    const retired: Definition = .{ .kind = .unique, .name = "retired", .fingerprint = @splat(4) };
    var original = try prepare(a, null, @splat(1), 0, @splat(1), &.{ old, retired });
    defer original.deinit();
    var source = try prepare(a, original.value, @splat(1), 1, @splat(2), &.{old});
    defer source.deinit();
    const hints = [_]@import("../../../../system_catalog/object_annotations.zig").Rename{ .{ .kind = .constraint, .from = "old", .to = "new" }, .{ .kind = .index, .from = "old", .to = "new" } };
    var renamed = try prepareObjectRenames(a, source.value, @splat(1), 2, @splat(3), &.{next}, &hints, @splat(0));
    defer renamed.deinit();
    try std.testing.expectEqualSlices(u8, source.value, renamed.expected.?);
    try std.testing.expectEqual(source.catalog.next_generation, renamed.catalog.next_generation);
    try std.testing.expectEqual(source.catalog.bindings.len, renamed.catalog.bindings.len);
    try std.testing.expectEqualSlices(u8, &source.catalog.find(.unique, "old").?.generation, &renamed.catalog.find(.unique, "new").?.generation);
    try std.testing.expect(renamed.catalog.find(.unique, "old") == null);
    for (source.catalog.bindings) |binding| {
        const kept = renamed.catalog.findGeneration(binding.generation).?;
        try std.testing.expectEqual(binding.retired, kept.retired);
    }
    const forged_payload = "{\"domain\":\"unique\",\"name\":\"new\",\"columns\":[\"changed\"]}";
    const forged: Definition = .{ .kind = .unique, .name = "new", .fingerprint = digest(forged_payload), .payload = forged_payload };
    try std.testing.expectError(error.InvalidIntegrityDefinition, prepareObjectRenames(a, source.value, @splat(1), 2, @splat(3), &.{forged}, &hints, @splat(0)));
}
