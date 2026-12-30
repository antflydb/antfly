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

//! A superseding native Boot may settle metadata work on a lost TEMP or
//! UNLOGGED image. No successful index receipt or deletion proof is issued.
//! The namespace retirement and reset protocols retain exclusive custody of
//! physical loss, participant drainage and the Boot recovery cursor.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const boots = @import("boots.zig");
const binding = @import("attestation.zig");
const wire = @import("boot_wire.zig");
const tables = @import("../../table_manager.zig");
const retirement = @import("../../relational_retirement.zig");
const sources = @import("../../../system_catalog/temporary_source_binding.zig");
const index = @import("../../relational_index/publication.zig");
const delivery = @import("../../relational_index/delivery_journal.zig");
const lifecycle = @import("../../table_lifecycle_lock.zig");
const progress = local.storage_db_relational_index_publication_progress;
const A = std.mem.Allocator;
pub const Digest = [32]u8;

pub const Origin = union(enum) {
    temporary,
    unlogged: struct { catalog_revision: u64 },
};

pub const Request = struct {
    origin: Origin,
    expected: boots.Record,
    before: binding.SignedBinding,
    namespace_id: u64,
    owner_group: u64,
    work: enum { publication, retirement, drop_preparation },
    cut_digest: Digest,

    pub fn validate(self: *const Request) !void {
        try self.expected.validate();
        try self.before.verify();
        const old = self.before.binding;
        const boot = self.expected;
        if (boot.phase != .recovering or self.before.boot_generation >= boot.generation or
            old.descriptor.owner_node_id != boot.node_id or
            !std.mem.eql(u8, &self.before.identity.metadata_incarnation, &boot.identity.metadata_incarnation) or
            std.mem.eql(u8, &old.native_instance, &boot.instance) or self.owner_group == 0 or self.namespace_id == 0 or
            std.mem.allEqual(u8, &self.cut_digest, 0)) return error.InvalidSqlRelationPersistence;
        switch (self.origin) {
            .temporary => if (self.work == .drop_preparation or old.descriptor.kind != .temporary or old.descriptor.owner == null or old.descriptor.owner_store_id != boot.identity.store_id or
                !std.mem.eql(u8, &old.native_instance, &old.descriptor.generation_instance)) return error.InvalidSqlRelationPersistence,
            .unlogged => |reset| {
                // A clean adoption can move a physical pin across process
                // epochs. Only its last observation can prove the next loss.
                const guard = @import("recovery.zig").Guard{
                    .before = self.before,
                    .source_group_id = self.owner_group,
                    .lost_boot_generation = boot.generation,
                    .lost_native_instance = boot.instance,
                    .catalog_revision = reset.catalog_revision,
                };
                try guard.requireLostBoot(boot);
            },
        }
    }

    pub fn requireSubject(self: *const Request, group: u64, boot: boots.Record, entry: @import("lifetimes.zig").Entry) !void {
        try self.validate();
        try entry.validate();
        if (group != self.before.metadata_group_id or !std.meta.eql(self.expected, boot) or entry.initialized == null or
            !std.meta.eql(entry.initialized.?, self.before)) return error.SqlRelationOwnerChanged;
    }
};

fn optional(reader: anytype, key: []const u8) !?[]const u8 {
    return reader.get(key) catch |err| return if (err == error.NotFound) null else err;
}

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:system_catalog:{d}:sql_native_settlement:", .{group});
}

// Address receipts by the immutable binding instead of a reusable table slot.
// Separate image and job records keep the largest value bounded by a single
// existing metadata record even for a multi-megabyte publication.
fn archiveKey(buf: []u8, group: u64, subject: Digest, part: usize) ![]const u8 {
    var base: [128]u8 = undefined;
    return std.fmt.bufPrint(buf, "{s}{s}:{x:0>2}", .{ try prefix(&base, group), std.fmt.bytesToHex(subject, .lower), part });
}

const slots = 10 + std.meta.tags(progress.Action).len;
const lock_slot = 7;
fn publicationKey(buf: []u8, group: u64, table: u64, owner: u64, part: usize) ![]const u8 {
    return switch (part) {
        0 => index.planKey(buf, group, table),
        1 => index.headKey(buf, group, table),
        2 => index.activeKey(buf, group, table),
        3 => index.inputsKey(buf, group, table),
        4 => index.ownerKey(buf, group, table, 0),
        5 => index.ownerGroupKey(buf, group, table, owner),
        6 => index.dispatchKey(buf, group, table, 0),
        lock_slot => lifecycle.key(buf, group, table),
        8 => delivery.sourceKey(buf, group, table, 0),
        9 => delivery.targetKey(buf, group, table, 0),
        else => index.proofKey(buf, group, table, 0, @fromBackingInt(@intCast(part - 10))),
    };
}

const Image = struct {
    table: tables.TableRecord,
    range: tables.RangeRecord,
    source: ?sources.Binding,
};

pub const Cut = struct {
    request: Request,
    image: []const u8,
    job: [slots]?[]const u8 = @splat(null),

    fn fingerprint(self: *const Cut) Digest {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/sql-relation-boot/lost-native-cut/v1\x00");
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, self.image.len, .little);
        hash.update(&length);
        hash.update(self.image);
        for (self.job) |value| {
            std.mem.writeInt(u64, &length, if (value) |bytes| bytes.len else std.math.maxInt(u64), .little);
            hash.update(&length);
            if (value) |bytes| hash.update(bytes);
        }
        var digest: Digest = undefined;
        hash.final(&digest);
        return digest;
    }

    /// Replay the normal canonical plan, delivery and signed receipt verifier
    /// over the archived keys. A subsequent occupant cannot supply a missing
    /// key. Only historical enrollment lookups are delegated to the catalog.
    fn Reader(comptime Underlying: type) type {
        return struct {
            cut: *const Cut,
            reader: Underlying,
            pub fn get(self: *@This(), key: []const u8) ![]const u8 {
                const req = self.cut.request;
                var buf: [256]u8 = undefined;
                if (std.mem.startsWith(u8, key, index.allGroupsPrefix()) or
                    std.mem.startsWith(u8, key, delivery.allGroupsPrefix()) or
                    std.mem.startsWith(u8, key, lifecycle.allGroupsPrefix()))
                {
                    for (self.cut.job, 0..) |bytes, i| {
                        if (std.mem.eql(u8, key, try publicationKey(&buf, req.before.metadata_group_id, req.before.binding.table_id, req.owner_group, i)))
                            return bytes orelse error.NotFound;
                    }
                    return error.InvalidCatalogRecord;
                }
                return self.reader.get(key);
            }
        };
    }

    fn verify(self: *const Cut, a: A, reader: anytype, group: u64) !Image {
        const req = self.request;
        try req.validate();
        if (req.before.metadata_group_id != group or !std.mem.eql(u8, &req.cut_digest, &self.fingerprint())) return error.InvalidCatalogRecord;
        try req.before.verifyRetainedPq(reader, group);
        const view = try record_reader.parseFromSliceLeaky(Image, a, self.image, .{});
        const table = view.table;
        const range = view.range;
        const physical = req.before.binding;
        if (table.table_id != physical.table_id or table.sql_persistence == null or !table.sql_persistence.?.eql(physical.descriptor) or
            table.storage_migration != null or table.restore_backup_id.len != 0 or
            range.restore_backup_id.len != 0 or range.table_id != table.table_id or range.group_id != req.owner_group or
            range.start_key.len != 0 or (range.end_key != null and range.end_key.?.len != 0) or
            tables.rangeDocIdentityRangeId(range) != physical.range_id or tables.rangeDocIdentityShardId(range) != physical.shard_id)
            return error.InvalidCatalogRecord;
        if ((req.origin == .temporary) != (view.source != null)) return error.InvalidCatalogRecord;
        if (view.source) |source| {
            try source.validate();
            if (source.group != group or source.namespace.namespace_id != req.namespace_id or
                !source.namespace.owner.eql(physical.descriptor.owner.?) or
                !std.mem.eql(u8, &std.fmt.bytesToHex(source.backend.incarnation, .lower), &req.expected.identity.metadata_incarnation))
                return error.InvalidCatalogRecord;
        }
        switch (req.work) {
            .publication => {
                if (table.relational_retirement_json.len != 0) return error.InvalidCatalogRecord;
                var archived: Reader(@TypeOf(reader)) = .{ .cut = self, .reader = reader };
                var verified = try index.verifyOwned(a, &archived, group, table.table_id);
                defer verified.deinit();
                const plan = verified.plan.value;
                const head = verified.head;
                if (head.owner_count != 1 or plan.owners.len != 1 or plan.namespace_id != req.namespace_id or
                    plan.owners[0].receipt_authority != .native or !tables.rangeRecordsEqual(plan.owners[0].range, range) or
                    !std.mem.eql(u8, &std.fmt.bytesToHex(plan.table_guard.incarnation, .lower), &req.expected.identity.metadata_incarnation) or
                    head.phase == .canceled or (head.phase == .published and table.read_schema_json.len == 0)) return error.InvalidCatalogRecord;
                if (view.source) |source| if (plan.index_command_fence) |fence| {
                    if (!source.ownsCommand(fence)) return error.InvalidCatalogRecord;
                };
                const expected = switch (head.phase) {
                    .installing, .releasing, .published => plan.after,
                    else => plan.before,
                };
                if (!tables.tableDefinitionsEqual(expected, table)) return error.InvalidCatalogRecord;
                var count: usize = 0;
                for (self.job[10..]) |proof| if (proof != null) {
                    count += 1;
                };
                if (count != verified.receipt_count or verified.delivery_counts[0] != @intFromBool(self.job[8] != null) or
                    verified.delivery_counts[1] != @intFromBool(self.job[9] != null)) return error.InvalidCatalogRecord;
            },
            .retirement, .drop_preparation => {
                for (self.job) |slot| if (slot != null) return error.InvalidCatalogRecord;
                var parsed = try retirement.parse(a, table.relational_retirement_json);
                defer parsed.deinit();
                const job = parsed.value;
                if (job.drop != (req.work == .drop_preparation) or (job.drop and job.phase == .published) or
                    job.owners.len != 1 or job.owners[0].group_id != range.group_id or job.owners[0].range_id != range.range_id or
                    !std.mem.eql(u8, &job.id, &retirement.jobIdentity(job.generation_set, job.target_schema_digest)) or
                    !std.mem.eql(u8, &job.target_schema_digest, &try @import("../../restore_staging.zig").runtimeSchemaDigestForTable(a, job.target_schema_json))) return error.InvalidCatalogRecord;
                if (job.phase == .published) {
                    if (!std.mem.eql(u8, table.schema_json, job.target_schema_json) or
                        (table.read_schema_json.len != 0 and !std.mem.eql(u8, &job.source_schema_digest, &retirement.digest(table.read_schema_json)))) return error.InvalidCatalogRecord;
                } else if (table.read_schema_json.len != 0 or !std.mem.eql(u8, &job.source_schema_digest, &retirement.digest(table.schema_json)))
                    return error.InvalidCatalogRecord;
                if (job.drop) a.free(try freshDrop(a, table, table, range, job.target_schema_json));
            },
        }
        return view;
    }

    /// All slices are owned by the transaction-local arena.
    pub fn capture(a: A, reader: anytype, group: u64, boot: boots.Record, before: binding.SignedBinding, origin: Origin, namespace_id: u64, source: ?sources.Binding, table: tables.TableRecord, range: tables.RangeRecord, drop: bool) !Cut {
        var self: Cut = .{
            .request = .{
                .before = before,
                .expected = boot,
                .origin = origin,
                .namespace_id = namespace_id,
                .owner_group = range.group_id,
                .work = if (drop) .drop_preparation else if (table.relational_retirement_json.len != 0) .retirement else .publication,
                .cut_digest = undefined,
            },
            .image = try std.json.Stringify.valueAlloc(a, Image{ .table = table, .range = range, .source = source }, .{}),
        };
        if (self.request.work == .publication) {
            var buf: [256]u8 = undefined;
            for (&self.job, 0..) |*slot, i| {
                const key = try publicationKey(&buf, group, table.table_id, range.group_id, i);
                if (try optional(reader, key)) |value| slot.* = try a.dupe(u8, value);
            }
        }
        self.request.cut_digest = self.fingerprint();
        _ = try self.verify(a, reader, group);
        return self;
    }

    /// Caller has rejoined the Boot, binding, namespace and exact table cut
    /// inside the same metadata writer. Never publish a synthetic terminal ACK.
    pub fn stage(self: *const Cut, txn: anytype, encoded: []const u8) !void {
        const group = self.request.before.metadata_group_id;
        const table = self.request.before.binding.table_id;
        const subject = try self.request.before.digest();
        var buf: [256]u8 = undefined;
        for (0..slots + 2) |i| {
            if (try optional(txn, try archiveKey(&buf, group, subject, i)) != null) return error.InvalidCatalogRecord;
        }
        try txn.put(try archiveKey(&buf, group, subject, 0), encoded);
        try txn.put(try archiveKey(&buf, group, subject, 1), self.image);
        for (self.job, 0..) |slot, i| if (slot) |bytes| {
            try txn.put(try archiveKey(&buf, group, subject, i + 2), bytes);
            if (i == lock_slot) {
                const lock = try lifecycle.Lock.decode(bytes);
                if (lock.kind != .index_build) return error.InvalidCatalogRecord;
                try lifecycle.release(txn, group, table, lock);
            } else {
                try txn.delete(try publicationKey(&buf, group, table, self.request.owner_group, i));
            }
        };
    }
};

// The current schema is unchanged on a lost image. In particular, neither
// an uninstalled candidate nor an in-progress retirement target is published.
pub fn finishMetadata(a: A, table: *tables.TableRecord) !void {
    if (table.read_schema_json.len != 0) try @import("../../schema_migration_finalization.zig").apply(a, table);
    table.relational_retirement_json = "";
}

const Observation = struct { digest: Digest, rows: usize, request: Request, before: tables.TableRecord, source: ?sources.Binding };

fn read(a: A, reader: anytype, group: u64, subject: Digest) !?Observation {
    var buf: [256]u8 = undefined;
    const bytes = (try optional(reader, try archiveKey(&buf, group, subject, 0))) orelse return null;
    var parsed = try wire.Request.parseSubmission(a, bytes);
    defer parsed.deinit();
    const signed = &parsed.value;
    if (signed.command != .settle_lost_native or signed.metadata_group_id != group or
        !std.mem.eql(u8, bytes, try std.json.Stringify.valueAlloc(a, signed.*, .{}))) return error.InvalidCatalogRecord;
    const request = signed.command.settle_lost_native;
    if (!std.mem.eql(u8, &subject, &try request.before.digest())) return error.InvalidCatalogRecord;
    const verifier = (try @import("../../hybrid_proof.zig").retainedRootVerifier(a, reader, group, signed.identity, true)) orelse return error.InvalidCatalogRecord;
    try signed.verifyBootPq(verifier);
    var cut: Cut = .{
        .request = request,
        .image = try a.dupe(u8, try reader.get(try archiveKey(&buf, group, subject, 1))),
    };
    var count: usize = 2;
    for (&cut.job, 0..) |*slot, i| {
        if (try optional(reader, try archiveKey(&buf, group, subject, i + 2))) |value| {
            slot.* = try a.dupe(u8, value);
            count += 1;
        }
    }
    const image = try cut.verify(a, reader, group);
    return .{ .digest = try signed.digest(), .rows = count, .request = request, .before = image.table, .source = image.source };
}

pub fn observed(backing: A, reader: anytype, group: u64, subject: Digest) !?Digest {
    var arena = std.heap.ArenaAllocator.init(backing);
    defer arena.deinit();
    const result = (try read(arena.allocator(), reader, group, subject)) orelse return null;
    return result.digest;
}

/// A DROP retirement is preparation for a separate authorized DELETE.
/// Retain that intent across reset. The fresh image must acquire its own
/// fences, retire its own UNIQUE generations and earn its own ready state.
pub const PendingDrop = struct {
    settlement: Digest,
    target_schema_json: []const u8,
};

pub fn pendingDrop(backing: A, reader: anytype, group: u64, before: binding.SignedBinding, table: tables.TableRecord) !?PendingDrop {
    var region = std.heap.ArenaAllocator.init(backing);
    defer region.deinit();
    const a = region.allocator();
    const prior = (try read(a, reader, group, try before.digest())) orelse return null;
    if (prior.request.work != .drop_preparation) return null;
    var expected = prior.before;
    expected.relational_retirement_json = "";
    if (!std.meta.eql(before, prior.request.before) or !tables.tableDefinitionsEqual(expected, table)) return error.SqlRelationOwnerChanged;
    const job = try record_reader.parseFromSliceLeaky(retirement.Job, a, prior.before.relational_retirement_json, .{});
    return .{ .settlement = prior.digest, .target_schema_json = try backing.dupe(u8, job.target_schema_json) };
}

// Only sequence and trigger identities may have changed at the generation
// handoff. The plan validates those substitutions independently. Copy the
// approved retirement delta onto the successor without reviving old IDs.
fn successorDropSchema(a: A, predecessor: []const u8, successor: []const u8, requested: []const u8) ![]const u8 {
    if (std.mem.eql(u8, predecessor, successor)) return requested;
    const delta = try std.json.parseFromSliceLeaky(std.json.Value, a, requested, .{ .parse_numbers = false });
    var current = try std.json.parseFromSliceLeaky(std.json.Value, a, successor, .{ .parse_numbers = false });
    if (delta != .object or current != .object) return error.InvalidConstraintRetirement;
    for ([_][]const u8{ "version", "unique_constraints", "foreign_keys", "relational_indexes" }) |key| {
        if (delta.object.get(key)) |value| {
            try current.object.put(a, key, value);
        } else _ = current.object.swapRemove(key);
    }
    return std.json.Stringify.valueAlloc(a, current, .{});
}

/// The target schema specifies which constraints to retire. It is never
/// published, and no proof, range or generation from the old job is copied.
pub fn freshDrop(a: A, before: tables.TableRecord, table: tables.TableRecord, range: tables.RangeRecord, requested: []const u8) ![]const u8 {
    const worker = @import("../../../api/relational_retirement_worker.zig");
    if (before.sql_persistence == null or before.sql_persistence.?.kind != .unlogged or
        table.sql_persistence == null or table.sql_persistence.?.kind != .unlogged or
        table.read_schema_json.len != 0 or range.table_id != table.table_id or
        range.start_key.len != 0 or (range.end_key != null and range.end_key.?.len != 0)) return error.InvalidConstraintRetirement;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const schema = try local.schema_mod.parseValidatedTableSchema(scratch, table.schema_json);
    const target_schema_json = try successorDropSchema(scratch, before.schema_json, table.schema_json, requested);
    var fresh = try local.schema_relational_declarations.compileCatalog(scratch, schema, table.table_id, null);
    defer fresh.deinit();
    const target = try local.schema_mod.parseValidatedTableSchema(scratch, target_schema_json);
    if (!try worker.retainedSchemaEqual(scratch, before.schema_json, requested) or
        (!std.mem.eql(u8, before.schema_json, table.schema_json) and
            !try worker.retainedSchemaEqual(scratch, table.schema_json, target_schema_json))) return error.InvalidConstraintRetirement;
    const typed = try local.schema_mod.deriveRuntimeTableSchema(scratch, target);
    if (typed.version != (std.math.add(u32, fresh.catalog.schema_version, 1) catch return error.InvalidConstraintRetirement)) return error.InvalidConstraintRetirement;
    const target_digest = retirement.digest(try local.storage_schema.serializeSchema(scratch, typed));
    const definitions = try local.schema_relational_declarations.definitionFingerprints(scratch, target, typed);
    if (definitions.len != 0) return error.InvalidConstraintRetirement;
    const generations = try worker.selectedGenerations(scratch, fresh.catalog, definitions, true);
    const generation_set = local.storage_db_relational_integrity_activation_contract.generationSet(fresh.catalog);
    const job: retirement.Job = .{
        .id = retirement.jobIdentity(generation_set, target_digest),
        .drop = true,
        .phase = .fencing,
        .generation_set = generation_set,
        .generations = generations,
        .source_schema_digest = retirement.digest(table.schema_json),
        .target_schema_digest = target_digest,
        .target_schema_json = target_schema_json,
        .owners = &.{.{ .range_id = range.range_id, .group_id = range.group_id, .start = "", .end = "" }},
    };
    try job.validate();
    return std.json.Stringify.valueAlloc(a, job, .{});
}

/// Structural check for the immutable plan. The catalog receiver also joins
/// this target back to its exact signed archive before reservation.
pub fn validateDrop(a: A, target: anytype) !void {
    const digest = target.native_drop_settlement orelse return error.InvalidRestoreStaging;
    if (target.replace == null or target.native_reset == null or std.mem.allEqual(u8, &digest, 0) or target.ranges.len != 1) return error.InvalidRestoreStaging;
    var parsed = try retirement.parse(a, target.table.relational_retirement_json);
    defer parsed.deinit();
    const expected = try freshDrop(a, target.table, target.table, target.ranges[0], parsed.value.target_schema_json);
    defer a.free(expected);
    if (!std.mem.eql(u8, expected, target.table.relational_retirement_json)) return error.InvalidRestoreStaging;
}

pub fn requireResetDrop(a: A, reader: anytype, group: u64, target: anytype) !void {
    const guard = target.native_reset orelse return error.InvalidRestoreStaging;
    const previous = target.replace orelse return error.InvalidRestoreStaging;
    const pending = try pendingDrop(a, reader, group, guard.before, previous.table);
    if (pending) |intent| {
        defer a.free(intent.target_schema_json);
        const digest = target.native_drop_settlement orelse return error.SqlRelationOwnerChanged;
        if (!std.mem.eql(u8, &intent.settlement, &digest) or target.ranges.len != 1) return error.SqlRelationOwnerChanged;
        const expected = try freshDrop(a, previous.table, target.table, target.ranges[0], intent.target_schema_json);
        defer a.free(expected);
        if (!std.mem.eql(u8, expected, target.table.relational_retirement_json)) return error.SqlRelationOwnerChanged;
    } else if (target.native_drop_settlement != null or target.table.relational_retirement_json.len != 0) return error.SqlRelationOwnerChanged;
}

const Part = struct { subject: Digest, ordinal: usize };
fn parsePart(archive_prefix: []const u8, group: u64, key: []const u8) !Part {
    const suffix = key[archive_prefix.len..];
    if (suffix.len != 67 or suffix[64] != ':') return error.InvalidCatalogRecord;
    var subject: Digest = undefined;
    _ = std.fmt.hexToBytes(&subject, suffix[0..64]) catch return error.InvalidCatalogRecord;
    const ordinal = std.fmt.parseInt(usize, suffix[65..], 16) catch return error.InvalidCatalogRecord;
    var canonical: [256]u8 = undefined;
    if (ordinal >= slots + 2 or !std.mem.eql(u8, key, try archiveKey(&canonical, group, subject, ordinal))) return error.InvalidCatalogRecord;
    return .{ .subject = subject, .ordinal = ordinal };
}

/// A single Boot command appends at most one complete archive. Replayed
/// sequence numbers are handled by the enclosing atomic effect protocol.
pub const Standby = struct {
    subject: ?Digest = null,
    seen: [slots + 2]bool = @splat(false),

    pub fn append(self: *Standby, reader: anytype, group: u64, archive_prefix: []const u8, key: []const u8, value: ?[]const u8) !void {
        if (value == null or try optional(reader, key) != null) return error.InvalidCatalogRecord;
        const part = try parsePart(archive_prefix, group, key);
        if (self.subject) |subject| if (!std.mem.eql(u8, &subject, &part.subject)) return error.InvalidCatalogRecord;
        if (self.seen[part.ordinal]) return error.InvalidCatalogRecord;
        self.subject = part.subject;
        self.seen[part.ordinal] = true;
    }

    pub fn verify(self: *const Standby, backing: A, txn: anytype, group: u64, comptime tableKey: anytype, comptime decodeTable: anytype) !void {
        const subject = self.subject orelse return;
        var arena = std.heap.ArenaAllocator.init(backing);
        defer arena.deinit();
        const a = arena.allocator();
        const committed = (try read(a, txn, group, subject)) orelse return error.InvalidCatalogRecord;
        var count: usize = 0;
        for (self.seen) |present| count += @intFromBool(present);
        if (!self.seen[0] or !self.seen[1] or committed.rows != count) return error.InvalidCatalogRecord;
        const req = committed.request;
        const boot = (try boots.read(a, txn, group, req.expected.node_id)) orelse return error.InvalidCatalogRecord;
        const entry = (try @import("lifetimes.zig").read(a, txn, group, req.before.binding.table_id)) orelse return error.InvalidCatalogRecord;
        try req.requireSubject(group, boot, entry);
        if (committed.source) |source| {
            // The same atomic effect must close the original TEMP issuer.
            // Reuse the exact primary-side decision, including the case
            // where the source was already retired before this Boot.
            const active = (try sources.read(a, txn, group, req.namespace_id)) orelse return error.InvalidCatalogRecord;
            if (!std.meta.eql(active, source)) return error.InvalidCatalogRecord;
            const scopes = local.storage_pessimistic_lock_authority;
            const ns: scopes.ledger.Namespace = .{ .home = .metadata, .group = group, .incarnation = source.backend.incarnation };
            if (try scopes.read(a, txn, ns, source.backend)) |registration|
                if (try source.shouldFence(registration)) return error.InvalidCatalogRecord;
        }
        var buf: [256]u8 = undefined;
        var expected = try tables.cloneTable(a, committed.before);
        try finishMetadata(a, &expected);
        const table = try decodeTable(a, try txn.get(try tableKey(&buf, group, entry.table_id)));
        if (!tables.tableDefinitionsEqual(expected, table)) return error.InvalidCatalogRecord;
        if (req.work == .publication) {
            for (0..slots) |i| {
                if (try optional(txn, try publicationKey(&buf, group, entry.table_id, req.owner_group, i)) != null) return error.InvalidCatalogRecord;
            }
        }
    }
};

pub fn verifyDirectory(backing: A, reader: anytype, group: u64, rows: anytype, cancelled: ?*const std.atomic.Value(bool)) !bool {
    var buf: [256]u8 = undefined;
    const base = try prefix(&buf, group);
    try rows.reset();
    var seen: usize = 0;
    var expected: usize = 0;
    while (try rows.next()) |row| {
        if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
        if (!std.mem.startsWith(u8, row.key, base)) continue;
        const part = try parsePart(base, group, row.key);
        seen += 1;
        if (part.ordinal != 0) continue;
        var arena = std.heap.ArenaAllocator.init(backing);
        defer arena.deinit();
        const archived = (try read(arena.allocator(), reader, group, part.subject)) orelse return error.InvalidCatalogRecord;
        expected += archived.rows;
    }
    if (seen != expected) return error.InvalidCatalogRecord;
    return seen != 0;
}
