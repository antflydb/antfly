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

//! Private metadata for a native encrypted table before serving admission.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const metadata = @import("api.zig");
const records = @import("table_manager.zig");
const primary_placement = @import("managed_primary_placement.zig");
const reconciler = @import("../raft/reconciler.zig");
const protocol = @import("topology_protocol.zig");
const readiness = @import("native_primary_readiness.zig");
const tables = @import("../api/tables.zig");
const Sha384 = std.crypto.hash.sha2.Sha384;

pub const max_command_bytes = protocol.max_transition_command_bytes - 16;
pub const max_cut_bytes = 2 * max_command_bytes;

pub const Target = struct {
    node_id: u64,
    store_id: u64,
    root_incarnation: u128,
};

/// The verified repository snapshot reserved for this unpublished destination.
pub const RestoreSource = struct {
    manifest_sha256: [32]u8,
    table_id: u64,
    job_id: ?u64 = null,

    pub fn validate(self: RestoreSource) !void {
        if (self.table_id == 0 or self.job_id == 0 or std.mem.allEqual(u8, &self.manifest_sha256, 0))
            return error.InvalidNativePrimaryReadiness;
    }

    pub fn jsonStringify(self: RestoreSource, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("manifest_sha256");
        try writer.write(self.manifest_sha256);
        try writer.objectField("table_id");
        try writer.write(self.table_id);
        if (self.job_id) |id| {
            try writer.objectField("job_id");
            try writer.write(id);
        }
        try writer.endObject();
    }
};

pub const RestorePlanRequest = struct {
    table: records.TableRecord,
    source: RestoreSource,
};

pub const RestorePublicationRequest = struct {
    table_id: u64,
    source: RestoreSource,
};

pub const RestorePublicationLookup = struct {
    name: []const u8,
    source: RestoreSource,
    destination_policy_id: [16]u8,
};

/// The proposer supplies the completion time so every metadata voter
/// persists the same terminal job record when it publishes the table.
pub const RestorePublish = struct {
    publication: Publication,
    completed_at_ms: u64,

    const encoded_size = Publication.encoded_size + 8;

    pub fn validate(self: RestorePublish) !void {
        try self.publication.validate();
        if (self.completed_at_ms == 0 or self.completed_at_ms > std.math.maxInt(i64))
            return error.InvalidNativePrimaryReadiness;
    }

    pub fn encode(self: RestorePublish) [encoded_size]u8 {
        var bytes: [encoded_size]u8 = undefined;
        bytes[0..Publication.encoded_size].* = self.publication.encode();
        std.mem.writeInt(u64, bytes[Publication.encoded_size..][0..8], self.completed_at_ms, .big);
        return bytes;
    }

    pub fn decode(bytes: []const u8) !RestorePublish {
        if (bytes.len != encoded_size) return error.InvalidNativePrimaryReadiness;
        const command: RestorePublish = .{
            .publication = try Publication.decode(bytes[0..Publication.encoded_size]),
            .completed_at_ms = std.mem.readInt(u64, bytes[Publication.encoded_size..][0..8], .big),
        };
        try command.validate();
        return command;
    }
};

pub const RestoreRouteRequest = struct {
    table_id: u64,
    ordinal: u32,
    source: RestoreSource,

    pub fn validate(self: RestoreRouteRequest) !void {
        try self.source.validate();
        if (self.table_id == 0 or self.ordinal >= protocol.max_initial_ranges)
            return error.InvalidNativePrimaryReadiness;
    }
};

/// The current replay destination for one archived range. The reservation
/// stays private, and the mount's leader can change after this observation.
pub const RestoreRoute = struct {
    request: RestoreRouteRequest,
    authority: primary_placement.Authority,
    reservation: readiness.Digest,
    transition_generation: u64,
    table: []const u8,
    range: BackupPlan.Range,
    mounted: readiness.MountPosition,
    endpoints: []const PointRoute.Endpoint,

    pub const max_encoded_bytes = PointRoute.max_encoded_bytes + 1024;

    pub const Binding = struct {
        request: RestoreRouteRequest,
        authority: primary_placement.Authority,
        reservation: readiness.Digest,
        transition_generation: u64,
        group_id: u64,
        range_id: u64,
        plan: readiness.Digest,
    };

    pub fn binding(self: RestoreRoute) Binding {
        return .{
            .request = self.request,
            .authority = self.authority,
            .reservation = self.reservation,
            .transition_generation = self.transition_generation,
            .group_id = self.range.group_id,
            .range_id = self.range.range_id,
            .plan = self.range.plan,
        };
    }
};

pub const RestoreArchiveShard = struct {
    source_group_id: u64,
    source_range_id: u64,
    ciphertext_sha256: [32]u8,
    row_count: u64,
    version_floor: u64,
    logical_digest: [32]u8,

    pub fn planDigest(reservation: readiness.Digest, admitted_plan: readiness.Digest) [32]u8 {
        var plan = std.crypto.hash.sha2.Sha256.init(.{});
        plan.update("antfly/native-restore-range-plan/v1");
        plan.update(&reservation);
        plan.update(&admitted_plan);
        return plan.finalResult();
    }

    pub fn scope(self: RestoreArchiveShard, binding: RestoreRoute.Binding, schema_digest: [32]u8) local.storage_db_restore_staging_contract.Scope {
        const plan_digest = planDigest(binding.reservation, binding.plan);
        var source = std.crypto.hash.sha2.Sha256.init(.{});
        source.update("antfly/native-restore-range-source/v1");
        source.update(&binding.request.source.manifest_sha256);
        source.update(&self.ciphertext_sha256);
        source.update(&self.logical_digest);
        for ([_]u64{ binding.request.ordinal, self.row_count, self.version_floor }) |value| {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, value, .big);
            source.update(&bytes);
        }
        return .{
            .plan_id = plan_digest[0..16].*,
            .plan_digest = plan_digest,
            .source_artifact_digest = self.ciphertext_sha256,
            .source_descriptor_digest = source.finalResult(),
            .source_namespace = .{ .table_id = binding.request.source.table_id, .shard_id = self.source_group_id, .range_id = self.source_range_id },
            .target_namespace = .{ .table_id = binding.request.table_id, .shard_id = binding.group_id, .range_id = binding.range_id },
            .target_schema_digest = schema_digest,
        };
    }

    pub fn matchesReceipt(self: RestoreArchiveShard, binding: RestoreRoute.Binding, receipt: readiness.RestoreCompletionBinding) bool {
        return std.mem.eql(u8, &receipt.reservation, &binding.reservation) and
            std.mem.eql(u8, &receipt.manifest_sha256, &binding.request.source.manifest_sha256) and
            std.mem.eql(u8, &receipt.shard_sha256, &self.ciphertext_sha256) and
            std.mem.eql(u8, &receipt.logical_digest, &self.logical_digest) and
            receipt.rows == self.row_count and receipt.version_floor == self.version_floor;
    }
};

pub fn restoreSchemaDigest(a: std.mem.Allocator, parsed: local.schema_mod.ParsedTableSchema) ![32]u8 {
    const schema = try local.schema_mod.deriveRuntimeTableSchema(a, parsed);
    defer local.storage_schema.freeSchema(a, schema);
    const encoded = try local.storage_schema.serializeSchema(a, schema);
    defer a.free(encoded);
    return local.storage_db_restore_staging_contract.digest(encoded);
}

/// One command per range bounds Raft entry size independently of the
/// number of shards. The caller supplies the current authoritative plan,
/// schema digest and enrollment reader from the same metadata transaction.
pub const RestoreRangeCompletion = struct {
    expected: RestoreRoute.Binding,
    archive: RestoreArchiveShard,
    binding: readiness.RestoreCompletionBinding,
    receipts: []const readiness.Receipt,

    pub const max_encoded_bytes = readiness.max_mount_command_bytes + 1024;

    pub fn deinit(self: *RestoreRangeCompletion, a: std.mem.Allocator) void {
        a.free(self.receipts);
        self.* = undefined;
    }

    pub fn validate(self: RestoreRangeCompletion) !void {
        try self.expected.request.validate();
        try self.binding.validate();
        if (!local.common_group_ids.isDataGroupId(self.expected.group_id) or self.expected.range_id == 0 or
            !local.common_group_ids.isDataGroupId(self.archive.source_group_id) or self.archive.source_range_id == 0 or
            self.receipts.len == 0 or self.receipts.len > readiness.max_receipts or
            !self.archive.matchesReceipt(self.expected, self.binding))
            return error.InvalidNativePrimaryReadiness;
    }

    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(RestoreRangeCompletion) {
        if (bytes.len == 0 or bytes.len > max_encoded_bytes) return error.InvalidNativePrimaryReadiness;
        const parsed = record_reader.parseFromSlice(RestoreRangeCompletion, a, bytes, .{}) catch |err|
            return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
        errdefer parsed.deinit();
        try parsed.value.validate();
        return parsed;
    }

    pub fn verify(self: RestoreRangeCompletion, a: std.mem.Allocator, reader: anytype, current: RestoreRoute.Binding, schema_digest: [32]u8, plan: *const readiness.Plan) !void {
        try self.validate();
        if (!std.meta.eql(self.expected, current) or !std.mem.eql(u8, &current.plan, &plan.digest))
            return error.CatalogGenerationChanged;
        const scope = self.archive.scope(current, schema_digest).digest();
        if (!std.mem.eql(u8, &self.binding.scope, &scope)) return error.InvalidNativePrimaryReadiness;
        try plan.verifyRestoreCompletion(a, reader, self.binding, self.receipts);
    }
};

/// A compact record of a proof accepted by metadata Raft. Enrollment is
/// retained so publication can detect rotations without replaying signatures.
pub const VerifiedRestoreRange = struct {
    expected: RestoreRoute.Binding,
    archive: RestoreArchiveShard,
    binding: readiness.RestoreCompletionBinding,
    enrollment: readiness.Digest,

    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !VerifiedRestoreRange {
        if (bytes.len == 0 or bytes.len > 4096) return error.InvalidNativePrimaryReadiness;
        const parsed = try record_reader.parseFromSlice(VerifiedRestoreRange, a, bytes, .{});
        defer parsed.deinit();
        const value = parsed.value;
        try value.expected.request.validate();
        try value.binding.validate();
        if (std.mem.allEqual(u8, &value.enrollment, 0) or !value.archive.matchesReceipt(value.expected, value.binding))
            return error.InvalidNativePrimaryReadiness;
        return value;
    }

    pub fn publicationDigest(self: VerifiedRestoreRange, mount: readiness.MountRecord) readiness.Digest {
        var hash = Sha384.init(.{});
        hash.update("antfly/native-restore-published-range/v1\x00");
        hash.update(&mount.digest());
        hash.update(&self.binding.scope);
        for ([_]u64{ self.binding.term, self.binding.index }) |position| {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, position, .big);
            hash.update(&encoded);
        }
        return hash.finalResult();
    }

    pub fn prefix(buf: []u8, group: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_restore_verified:{d}:", .{group});
    }

    pub fn key(buf: []u8, group: u64, table_id: u64, ordinal: u32) ![]const u8 {
        const head = try VerifiedRestoreRange.prefix(buf, group);
        const suffix = try std.fmt.bufPrint(buf[head.len..], "{d}:{d}", .{ table_id, ordinal });
        return buf[0 .. head.len + suffix.len];
    }
};

pub const Reserve = struct {
    authority: primary_placement.Authority,
    table: records.TableRecord,
    transition_generation: u64,
    /// The ith roster owns the ith initial shard.
    voters: []const []const Target,
    restore_source: ?RestoreSource = null,

    pub fn requiredVersion(self: Reserve) u16 {
        const source = self.restore_source orelse return protocol.native_primary_birth_version;
        return if (source.job_id != null) protocol.native_primary_restore_verification_version else protocol.native_primary_restore_reservation_version;
    }

    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Reserve) {
        if (bytes.len == 0 or bytes.len > max_command_bytes) return error.InvalidNativePrimaryReadiness;
        const parsed = record_reader.parseFromSlice(Reserve, a, bytes, .{}) catch |err|
            return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
        errdefer parsed.deinit();
        const value = parsed.value;
        try validateTable(value.table);
        if (value.restore_source) |source| try source.validate();
        if (value.voters.len != value.table.min_ranges) return error.InvalidNativePrimaryReadiness;
        for (value.voters) |voters| try validateTargets(voters, value.table.desired_replica_count);
        return parsed;
    }

    pub fn jsonStringify(self: Reserve, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("authority");
        try writer.write(self.authority);
        try writer.objectField("table");
        try writer.write(self.table);
        try writer.objectField("transition_generation");
        try writer.write(self.transition_generation);
        try writer.objectField("voters");
        try writer.write(self.voters);
        try writeRestoreSource(writer, self.restore_source);
        try writer.endObject();
    }

    pub fn digest(self: Reserve, a: std.mem.Allocator) !readiness.Digest {
        const canonical = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(canonical);
        var hash = Sha384.init(.{});
        hash.update("antfly/native-primary-birth/v1\x00");
        hash.update(canonical);
        return hash.finalResult();
    }
};

pub const CreateRequest = struct {
    name: []const u8,
    definition: tables.CreateTableRequest,
    protect_public_name: bool = false,
    restore_source: ?RestoreSource = null,

    pub fn jsonStringify(self: CreateRequest, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("name");
        try writer.write(self.name);
        try writer.objectField("definition");
        try writer.write(self.definition);
        if (self.protect_public_name) {
            try writer.objectField("protect_public_name");
            try writer.write(true);
        }
        try writeRestoreSource(writer, self.restore_source);
        try writer.endObject();
    }
};

pub const CreatePlan = union(enum) {
    reserve: Reserve,
    reserved: u64,
};

pub const Candidate = struct {
    target: Target,
    domain: @import("placement_planner.zig").CandidateDomain,
};

/// The placement planner operates on an isolated view of just the new groups.
/// Keep the key policy in the durable table definition returned to Raft.
pub fn chooseVoters(a: std.mem.Allocator, table: records.TableRecord, generation: u64, candidates: []const Candidate) ![]const []const Target {
    if (candidates.len < table.desired_replica_count) return error.StorageOwnerAdmissionPending;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const temp = scratch.allocator();
    const node_ids = try temp.alloc(u64, candidates.len);
    const domains = try temp.alloc(@import("placement_planner.zig").CandidateDomain, candidates.len);
    var by_node: std.AutoHashMapUnmanaged(u64, Target) = .empty;
    for (candidates, node_ids, domains) |candidate, *node_id, *domain| {
        try by_node.putNoClobber(temp, candidate.target.node_id, candidate.target);
        node_id.* = candidate.target.node_id;
        domain.* = candidate.domain;
    }

    const ranges = try tables.deriveInitialRangesForGeneration(temp, table, generation);
    var by_group: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    for (ranges, 0..) |range, ordinal| try by_group.putNoClobber(temp, range.group_id, ordinal);
    var planning_table = table;
    planning_table.storage.primary_key_policy_id = null;
    var manager = records.TableManager.init(temp);
    defer manager.deinit();
    const planner = @import("placement_planner.zig").PlacementPlanner.init(temp);
    const placements = try planner.planAllIntentsWithPrivate(&manager, node_ids, &.{}, domains, &.{}, &.{}, &.{planning_table}, ranges);
    const counts = try temp.alloc(usize, ranges.len);
    @memset(counts, 0);
    const slots = try temp.alloc([]Target, ranges.len);
    for (slots) |*roster| roster.* = try temp.alloc(Target, table.desired_replica_count);
    for (placements) |placement| {
        const ordinal = by_group.get(placement.record.group_id) orelse return error.InvalidCatalogRecord;
        const target = by_node.get(placement.record.local_node_id) orelse return error.InvalidCatalogRecord;
        if (target.store_id != placement.store_id or counts[ordinal] == slots[ordinal].len)
            return error.InvalidCatalogRecord;
        slots[ordinal][counts[ordinal]] = target;
        counts[ordinal] += 1;
    }

    const voters = try a.alloc([]const Target, ranges.len);
    errdefer a.free(voters);
    var completed: usize = 0;
    errdefer for (voters[0..completed]) |roster| a.free(roster);
    for (slots, counts, voters) |roster, count, *target| {
        if (count != roster.len) return error.StorageOwnerAdmissionPending;
        stable_sort.sort(Target, roster, {}, struct {
            fn lessThan(_: void, lhs: Target, rhs: Target) bool {
                return lhs.node_id < rhs.node_id;
            }
        }.lessThan);
        try validateTargets(roster, table.desired_replica_count);
        target.* = try a.dupe(Target, roster);
        completed += 1;
    }
    return voters;
}

pub const Header = struct {
    authority: primary_placement.Authority,
    table: records.TableRecord,
    transition_generation: u64,
    reservation: readiness.Digest,
    restore_source: ?RestoreSource = null,

    pub fn jsonStringify(self: Header, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("authority");
        try writer.write(self.authority);
        try writer.objectField("table");
        try writer.write(self.table);
        try writer.objectField("transition_generation");
        try writer.write(self.transition_generation);
        try writer.objectField("reservation");
        try writer.write(self.reservation);
        try writeRestoreSource(writer, self.restore_source);
        try writer.endObject();
    }
};

fn writeRestoreSource(writer: anytype, source: ?RestoreSource) !void {
    if (source) |value| {
        try writer.objectField("restore_source");
        try writer.write(value);
    }
}

/// The single Raft-committed gate for every initial range of this table.
pub const Publication = struct {
    table_id: u64,
    transition_generation: u64,
    reservation: readiness.Digest,
    mount_plan: readiness.Digest,

    const encoded_size = 112;

    pub fn validate(self: Publication) !void {
        if (self.table_id == 0 or self.transition_generation == std.math.maxInt(u64) or
            std.mem.allEqual(u8, &self.reservation, 0) or std.mem.allEqual(u8, &self.mount_plan, 0))
            return error.InvalidNativePrimaryReadiness;
    }

    pub fn encode(self: Publication) [encoded_size]u8 {
        var bytes: [encoded_size]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.table_id, .big);
        std.mem.writeInt(u64, bytes[8..16], self.transition_generation, .big);
        bytes[16..64].* = self.reservation;
        bytes[64..112].* = self.mount_plan;
        return bytes;
    }

    pub fn decode(bytes: []const u8) !Publication {
        if (bytes.len != encoded_size) return error.InvalidNativePrimaryReadiness;
        const self: Publication = .{
            .table_id = std.mem.readInt(u64, bytes[0..8], .big),
            .transition_generation = std.mem.readInt(u64, bytes[8..16], .big),
            .reservation = bytes[16..64].*,
            .mount_plan = bytes[64..112].*,
        };
        try self.validate();
        return self;
    }

    pub fn matches(self: Publication, header: Header) bool {
        return self.table_id == header.table.table_id and self.transition_generation == header.transition_generation and
            std.crypto.timing_safe.eql(readiness.Digest, self.reservation, header.reservation);
    }

    pub fn prefix(buf: []u8, group: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_publication:{d}:", .{group});
    }

    pub fn key(buf: []u8, group: u64, table_id: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_publication:{d}:{d}", .{ group, table_id });
    }
};

/// Retains the exact hidden owner identity after the public job history
/// expires. Cleanup must still fence and drain the reserved voters.
pub const CanceledRestore = struct {
    authority: primary_placement.Authority,
    table_id: u64,
    transition_generation: u64,
    reservation: readiness.Digest,
    source: RestoreSource,
    destination_policy_id: [16]u8,

    pub const Released = struct {
        table_id: u64,
        successor_table_id: u64,
        reservation: readiness.Digest,

        pub const encoded_size = 16 + @sizeOf(readiness.Digest);

        pub fn successor(canceled: CanceledRestore) u64 {
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update("antfly/native-primary-canceled-restore/successor/v1\x00");
            hash.update(&canceled.reservation);
            const digest = hash.finalResult();
            return std.mem.readInt(u64, digest[0..8], .big);
        }

        pub fn prefix(buf: []u8, group: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore_released:{d}:", .{group});
        }

        pub fn key(buf: []u8, group: u64, table_id: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore_released:{d}:{d}", .{ group, table_id });
        }

        pub fn encode(self: Released) [encoded_size]u8 {
            var bytes: [encoded_size]u8 = undefined;
            std.mem.writeInt(u64, bytes[0..8], self.table_id, .big);
            std.mem.writeInt(u64, bytes[8..16], self.successor_table_id, .big);
            bytes[16..encoded_size].* = self.reservation;
            return bytes;
        }

        pub fn decode(bytes: []const u8) !Released {
            if (bytes.len != encoded_size) return error.InvalidCatalogRecord;
            const released: Released = .{
                .table_id = std.mem.readInt(u64, bytes[0..8], .big),
                .successor_table_id = std.mem.readInt(u64, bytes[8..16], .big),
                .reservation = bytes[16..encoded_size].*,
            };
            if (released.table_id == 0 or released.successor_table_id == 0 or released.table_id == released.successor_table_id or
                std.mem.allEqual(u8, &released.reservation, 0))
                return error.InvalidCatalogRecord;
            return released;
        }
    };

    pub fn fromHeader(header: Header) !CanceledRestore {
        const source = header.restore_source orelse return error.InvalidCatalogRecord;
        if (source.job_id == null) return error.InvalidCatalogRecord;
        try source.validate();
        const policy = header.table.storage.primary_key_policy_id orelse return error.InvalidCatalogRecord;
        return .{
            .authority = header.authority,
            .table_id = header.table.table_id,
            .transition_generation = header.transition_generation,
            .reservation = header.reservation,
            .source = source,
            .destination_policy_id = policy.bytes,
        };
    }

    pub fn prefix(buf: []u8, group: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore:{d}:", .{group});
    }

    pub fn key(buf: []u8, group: u64, table_id: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore:{d}:{d}", .{ group, table_id });
    }
};

/// The cleanup coordinator selects one reserved range at a time. An
/// admitted range requires an ordered fence even if mount confirmation
/// never reached metadata. Every cleanup includes the reserved roots.
pub const CanceledRestoreRange = struct {
    cancellation: CanceledRestore,
    group_id: u64,
    range_id: u64,
    endpoints: []const PointRoute.Endpoint,
    admitted_plan: ?readiness.Digest,
    mount_floor: ?readiness.MountPosition,
    fenced: ?Retirement.FencedRange,
    pending_store_ids: []const u64 = &.{},
    ordinal: u32 = 0,
    intent: [32]u8,

    pub const max_encoded_bytes = 32 * 1024;
    pub const drain_context = @import("hybrid_proof.zig").detached.Family.native_canceled_drain;

    pub const DrainRequest = struct {
        group_id: u64,
        target: Target,
        intent: [32]u8,
        nonce: [32]u8,

        pub const max_encoded_bytes = 2048;

        pub fn validate(self: DrainRequest) !void {
            if (!local.common_group_ids.isDataGroupId(self.group_id) or std.mem.allEqual(u8, &self.nonce, 0) or
                std.mem.allEqual(u8, &self.intent, 0)) return error.InvalidNativePrimaryReadiness;
            try validateTargets(&.{self.target}, 1);
        }
    };

    pub const DrainPort = local.runtime_callback_abi.RequestPort(DrainRequest, local.api_operation.RequestContext, readiness.Receipt);

    pub const DrainProof = struct {
        request: DrainRequest,
        receipt: readiness.Receipt,

        pub const max_encoded_bytes = DrainRequest.max_encoded_bytes + readiness.max_receipt_bytes + 128;

        pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(DrainProof) {
            if (bytes.len == 0 or bytes.len > @This().max_encoded_bytes) return error.CatalogCommandTooLarge;
            const parsed = record_reader.parseFromSlice(DrainProof, a, bytes, .{}) catch |err|
                return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
            errdefer parsed.deinit();
            try parsed.value.request.validate();
            if (parsed.value.request.target.node_id != parsed.value.receipt.node_id) return error.InvalidNativePrimaryReadiness;
            return parsed;
        }
    };

    pub const DrainedVoter = struct {
        group_id: u64,
        target: Target,
        intent: [32]u8,

        pub const encoded_size = 72;

        pub fn prefix(buf: []u8, group: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore_drained:{d}:", .{group});
        }

        pub fn key(buf: []u8, group: u64, data_group: u64, store_id: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore_drained:{d}:{d}:{d}", .{ group, data_group, store_id });
        }

        pub fn encode(self: DrainedVoter) [encoded_size]u8 {
            var bytes: [encoded_size]u8 = undefined;
            std.mem.writeInt(u64, bytes[0..8], self.group_id, .big);
            std.mem.writeInt(u64, bytes[8..16], self.target.node_id, .big);
            std.mem.writeInt(u64, bytes[16..24], self.target.store_id, .big);
            std.mem.writeInt(u128, bytes[24..40], self.target.root_incarnation, .big);
            bytes[40..72].* = self.intent;
            return bytes;
        }

        pub fn decode(bytes: []const u8) !DrainedVoter {
            if (bytes.len != encoded_size) return error.InvalidCatalogRecord;
            const record: DrainedVoter = .{
                .group_id = std.mem.readInt(u64, bytes[0..8], .big),
                .target = .{
                    .node_id = std.mem.readInt(u64, bytes[8..16], .big),
                    .store_id = std.mem.readInt(u64, bytes[16..24], .big),
                    .root_incarnation = std.mem.readInt(u128, bytes[24..40], .big),
                },
                .intent = bytes[40..72].*,
            };
            if (!local.common_group_ids.isDataGroupId(record.group_id) or std.mem.allEqual(u8, &record.intent, 0))
                return error.InvalidCatalogRecord;
            validateTargets(&.{record.target}, 1) catch return error.InvalidCatalogRecord;
            return record;
        }
    };

    pub const WorkCursor = struct { table_id: u64, ordinal: u32 };
    pub const WorkItem = struct { cursor: WorkCursor, data_group: u64 };

    /// A bounded inventory of canceled ranges that still have live custody.
    /// Keep historical cancellation and acknowledgement rows outside the
    /// maintenance queue so a completed restore adds no polling cost.
    pub const Pending = struct {
        const count = protocol.max_initial_ranges;
        pub const encoded_size = (count + 7) / 8;
        bits: [encoded_size]u8 = @splat(0),

        pub fn prefix(buf: []u8, group: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore_pending:{d}:", .{group});
        }

        pub fn key(buf: []u8, group: u64, table_id: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_canceled_restore_pending:{d}:{x:0>16}", .{ group, table_id });
        }

        pub fn decode(bytes: []const u8) !Pending {
            if (bytes.len != encoded_size or std.mem.allEqual(u8, bytes, 0)) return error.InvalidCatalogRecord;
            return .{ .bits = bytes[0..encoded_size].* };
        }

        pub fn set(self: *Pending, ordinal: u32) void {
            std.debug.assert(ordinal < count);
            self.bits[ordinal / 8] |= @as(u8, 1) << @as(u3, @truncate(ordinal));
        }

        pub fn clear(self: *Pending, ordinal: u32) void {
            std.debug.assert(ordinal < count);
            self.bits[ordinal / 8] &= ~(@as(u8, 1) << @as(u3, @truncate(ordinal)));
        }

        pub fn next(self: Pending, start: u32) ?u32 {
            if (start >= count) return null;
            var index = start / 8;
            var word = self.bits[index] & (@as(u8, 255) << @as(u3, @truncate(start)));
            while (word == 0) {
                index += 1;
                if (index == encoded_size) return null;
                word = self.bits[index];
            }
            return index * 8 + @ctz(word);
        }
    };

    pub const ReclaimCut = struct {
        cancellation: CanceledRestore,
        request: Retirement.ReclaimRequest,
        range_id: u64,
        replica_id: u64,
        start_key: []const u8,
        end_key: ?[]const u8,
        schema_json: []const u8,
        intent: [32]u8,
        fence: ?Retirement.FencedRange,

        pub fn validate(self: ReclaimCut, authority: primary_placement.Authority, request: Retirement.ReclaimRequest) !void {
            try request.validate();
            try self.cancellation.source.validate();
            if (!std.meta.eql(self.request, request) or !std.meta.eql(self.cancellation.authority, authority) or
                self.cancellation.source.job_id == null or self.cancellation.table_id == 0 or
                self.cancellation.transition_generation == std.math.maxInt(u64) or self.range_id == 0 or self.replica_id == 0 or
                std.mem.allEqual(u8, &self.cancellation.reservation, 0) or std.mem.allEqual(u8, &self.cancellation.destination_policy_id, 0) or
                self.schema_json.len == 0)
                return error.CatalogGenerationChanged;
            if (self.fence) |record| {
                try record.fence.validate();
                if (record.table_id != self.cancellation.table_id or record.data_group != request.data_group or
                    std.mem.allEqual(u8, &record.plan, 0) or !std.crypto.timing_safe.eql([32]u8, record.fence.intent, self.intent))
                    return error.CatalogGenerationChanged;
            }
            const plan = if (self.fence) |record| record.plan else null;
            const expected = cleanupIntent(self.cancellation, request.data_group, self.range_id, plan);
            if (!std.crypto.timing_safe.eql([32]u8, expected, self.intent))
                return error.CatalogGenerationChanged;
        }
    };

    pub fn drainMessage(self: CanceledRestoreRange, request: DrainRequest, pq_key_id: [32]u8) !readiness.Digest {
        try request.validate();
        if (request.group_id != self.group_id or !std.crypto.timing_safe.eql([32]u8, self.intent, request.intent))
            return error.CatalogGenerationChanged;
        for (self.endpoints) |endpoint| {
            if (std.meta.eql(endpoint.target, request.target)) break;
        } else return error.StoreRootEnrollmentChanged;
        if (self.admitted_plan) |admission| {
            const fence = self.fenced orelse return error.StorageOwnerAdmissionPending;
            try fence.fence.validate();
            if (fence.table_id != self.cancellation.table_id or fence.data_group != self.group_id or
                !std.crypto.timing_safe.eql(readiness.Digest, fence.plan, admission) or
                !std.crypto.timing_safe.eql([32]u8, fence.fence.intent, self.intent))
                return error.CatalogGenerationChanged;
        } else if (self.fenced != null) return error.CatalogGenerationChanged;

        var hash = Sha384.init(.{});
        hash.update(comptime drain_context.context() ++ "\x00");
        hash.update(&request.intent);
        var identity: [32]u8 = undefined;
        std.mem.writeInt(u64, identity[0..8], request.target.node_id, .big);
        std.mem.writeInt(u64, identity[8..16], request.target.store_id, .big);
        std.mem.writeInt(u128, identity[16..32], request.target.root_incarnation, .big);
        hash.update(&identity);
        hash.update(&request.nonce);
        hash.update(&pq_key_id);
        if (self.fenced) |fence| hash.update(&fence.encode());
        return hash.finalResult();
    }

    pub fn fenceScope(self: CanceledRestoreRange) !FenceScope {
        return .{
            .group_id = self.group_id,
            .plan = self.admitted_plan orelse return error.StorageOwnerAdmissionPending,
            .intent = self.intent,
            .endpoints = self.endpoints,
        };
    }

    pub fn cleanupIntent(cancellation: CanceledRestore, data_group: u64, range_id: u64, admitted_plan: ?readiness.Digest) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/native-primary-canceled-restore/v1\x00");
        // The canonical reservation binds the metadata authority, table
        // generation, archived source, destination policy and voter roots.
        hash.update(&cancellation.reservation);
        var numbers: [16]u8 = undefined;
        std.mem.writeInt(u64, numbers[0..8], data_group, .big);
        std.mem.writeInt(u64, numbers[8..16], range_id, .big);
        hash.update(&numbers);
        if (admitted_plan) |digest| {
            hash.update(&.{1});
            hash.update(&digest);
        } else hash.update(&.{0});
        return hash.finalResult();
    }
};

pub const FenceScope = struct {
    group_id: u64,
    plan: readiness.Digest,
    intent: [32]u8,
    endpoints: []const PointRoute.Endpoint,
};

/// Metadata retains the original publication while its ranges retire. The
/// fence intent is derived from that publication and its catalog authority.
pub const Retirement = struct {
    pub fn prefix(buf: []u8, group: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_retirement:{d}:", .{group});
    }

    pub fn key(buf: []u8, group: u64, table_id: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_retirement:{d}:{d}", .{ group, table_id });
    }

    pub fn intent(authority: primary_placement.Authority, publication: Publication) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/native-primary-retirement/v1\x00");
        var group_bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &group_bytes, authority.metadata_group_id, .big);
        hash.update(&group_bytes);
        hash.update(&authority.metadata_incarnation);
        hash.update(&publication.encode());
        return hash.finalResult();
    }

    /// A compact record of the exact fence verified against every voter
    /// during metadata Raft apply. Its plan and intent bind the record to
    /// the retained range admission and retirement publication.
    pub const FencedRange = struct {
        table_id: u64,
        data_group: u64,
        plan: readiness.Digest,
        fence: readiness.RetirementFenceReceipt,

        pub const encoded_size = 112;

        pub fn prefix(buf: []u8, group: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_fenced_range:{d}:", .{group});
        }

        pub fn key(buf: []u8, group: u64, data_group: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_fenced_range:{d}:{d}", .{ group, data_group });
        }

        pub fn encode(self: FencedRange) [encoded_size]u8 {
            var bytes: [encoded_size]u8 = undefined;
            std.mem.writeInt(u64, bytes[0..8], self.table_id, .big);
            std.mem.writeInt(u64, bytes[8..16], self.data_group, .big);
            bytes[16..64].* = self.plan;
            std.mem.writeInt(u64, bytes[64..72], self.fence.term, .big);
            std.mem.writeInt(u64, bytes[72..80], self.fence.index, .big);
            bytes[80..112].* = self.fence.intent;
            return bytes;
        }

        pub fn decode(bytes: []const u8) !FencedRange {
            if (bytes.len != encoded_size) return error.InvalidCatalogRecord;
            const record: FencedRange = .{
                .table_id = std.mem.readInt(u64, bytes[0..8], .big),
                .data_group = std.mem.readInt(u64, bytes[8..16], .big),
                .plan = bytes[16..64].*,
                .fence = .{
                    .term = std.mem.readInt(u64, bytes[64..72], .big),
                    .index = std.mem.readInt(u64, bytes[72..80], .big),
                    .intent = bytes[80..112].*,
                },
            };
            record.fence.validate() catch return error.InvalidCatalogRecord;
            if (record.table_id == 0 or !@import("antfly_local_sources").common_group_ids.isDataGroupId(record.data_group) or
                std.mem.allEqual(u8, &record.plan, 0)) return error.InvalidCatalogRecord;
            return record;
        }
    };

    pub const drain_context = @import("hybrid_proof.zig").detached.Family.native_retirement_drain;

    pub const ReclaimRequest = struct {
        data_group: u64,
        target: Target,

        pub fn validate(self: ReclaimRequest) !void {
            if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(self.data_group))
                return error.InvalidNativePrimaryReadiness;
            try validateTargets(&.{self.target}, 1);
        }
    };

    pub const ReclaimCut = struct {
        authority: primary_placement.Authority,
        publication: Publication,
        request: ReclaimRequest,
        record: FencedRange,
        range_id: u64,
        replica_id: u64,
        policy_id: [16]u8,

        pub const max_encoded_bytes = 4096;

        pub fn validate(self: ReclaimCut, authority: primary_placement.Authority, request: ReclaimRequest) !void {
            try request.validate();
            try self.publication.validate();
            try self.record.fence.validate();
            if (!std.meta.eql(self.authority, authority) or !std.meta.eql(self.request, request) or
                self.range_id == 0 or self.replica_id == 0 or self.record.table_id != self.publication.table_id or
                self.record.data_group != request.data_group or std.mem.allEqual(u8, &self.record.plan, 0) or
                !std.crypto.timing_safe.eql([32]u8, self.record.fence.intent, intent(authority, self.publication)))
                return error.CatalogGenerationChanged;
        }
    };

    pub const DrainRequest = struct {
        publication: Publication,
        target: Target,
        nonce: [32]u8,

        pub const max_encoded_bytes = 1536;

        pub fn validate(self: DrainRequest) !void {
            try self.publication.validate();
            try validateTargets(&.{self.target}, 1);
            if (std.mem.allEqual(u8, &self.nonce, 0)) return error.InvalidNativePrimaryReadiness;
        }
    };

    /// Independent of request challenges and key generations so an exact
    /// store acknowledgement can be observed across retries and rotation.
    pub const DrainCoverage = struct {
        hash: Sha384,
        count: u32 = 0,

        pub fn init(authority: primary_placement.Authority, publication: Publication, target: Target) DrainCoverage {
            var hash = Sha384.init(.{});
            hash.update("antfly/native-primary-retirement/drain-coverage/v1\x00");
            hash.update(&Retirement.intent(authority, publication));
            var identity: [32]u8 = undefined;
            std.mem.writeInt(u64, identity[0..8], target.node_id, .big);
            std.mem.writeInt(u64, identity[8..16], target.store_id, .big);
            std.mem.writeInt(u128, identity[16..32], target.root_incarnation, .big);
            hash.update(&identity);
            return .{ .hash = hash };
        }

        pub fn add(self: *DrainCoverage, record: FencedRange) void {
            self.hash.update(&record.encode());
            self.count += 1;
        }

        pub fn digest(self: DrainCoverage) readiness.Digest {
            var hash = self.hash;
            var count: [4]u8 = undefined;
            std.mem.writeInt(u32, &count, self.count, .big);
            hash.update(&count);
            return hash.finalResult();
        }
    };

    pub const DrainedStore = struct {
        table_id: u64,
        target: Target,
        intent: [32]u8,
        coverage: readiness.Digest,

        pub const encoded_size = 120;

        pub fn prefix(buf: []u8, group: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_drained_store:{d}:", .{group});
        }

        pub fn key(buf: []u8, group: u64, table_id: u64, store_id: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_drained_store:{d}:{d}:{d}", .{ group, table_id, store_id });
        }

        pub fn encode(self: DrainedStore) [encoded_size]u8 {
            var bytes: [encoded_size]u8 = undefined;
            std.mem.writeInt(u64, bytes[0..8], self.table_id, .big);
            std.mem.writeInt(u64, bytes[8..16], self.target.node_id, .big);
            std.mem.writeInt(u64, bytes[16..24], self.target.store_id, .big);
            std.mem.writeInt(u128, bytes[24..40], self.target.root_incarnation, .big);
            bytes[40..72].* = self.intent;
            bytes[72..120].* = self.coverage;
            return bytes;
        }

        pub fn decode(bytes: []const u8) !DrainedStore {
            if (bytes.len != encoded_size) return error.InvalidCatalogRecord;
            const record: DrainedStore = .{
                .table_id = std.mem.readInt(u64, bytes[0..8], .big),
                .target = .{
                    .node_id = std.mem.readInt(u64, bytes[8..16], .big),
                    .store_id = std.mem.readInt(u64, bytes[16..24], .big),
                    .root_incarnation = std.mem.readInt(u128, bytes[24..40], .big),
                },
                .intent = bytes[40..72].*,
                .coverage = bytes[72..120].*,
            };
            validateTargets(&.{record.target}, 1) catch return error.InvalidCatalogRecord;
            if (record.table_id == 0 or std.mem.allEqual(u8, &record.intent, 0) or std.mem.allEqual(u8, &record.coverage, 0))
                return error.InvalidCatalogRecord;
            return record;
        }
    };

    pub const DrainScope = struct {
        authority: primary_placement.Authority,
        request: DrainRequest,
        ranges: []const FencedRange,

        pub const max_encoded_bytes = 1536 + 640 * protocol.max_initial_ranges;

        pub fn drainedStore(self: DrainScope) DrainedStore {
            var coverage = DrainCoverage.init(self.authority, self.request.publication, self.request.target);
            for (self.ranges) |record| coverage.add(record);
            return .{
                .table_id = self.request.publication.table_id,
                .target = self.request.target,
                .intent = Retirement.intent(self.authority, self.request.publication),
                .coverage = coverage.digest(),
            };
        }

        /// Bind the receipt to this physical root and the exact ordered set
        /// of durable fence records selected by metadata for that root.
        pub fn message(self: DrainScope, pq_key_id: [32]u8) readiness.Digest {
            var hash = Sha384.init(.{});
            hash.update(comptime drain_context.context() ++ "\x00");
            hash.update(&Retirement.intent(self.authority, self.request.publication));
            const target = self.request.target;
            var fixed: [40]u8 = undefined;
            std.mem.writeInt(u64, fixed[0..8], target.node_id, .big);
            std.mem.writeInt(u64, fixed[8..16], target.store_id, .big);
            std.mem.writeInt(u128, fixed[16..32], target.root_incarnation, .big);
            std.mem.writeInt(u64, fixed[32..40], @intCast(self.ranges.len), .big);
            hash.update(&fixed);
            hash.update(&self.request.nonce);
            hash.update(&pq_key_id);
            for (self.ranges) |record| hash.update(&record.encode());
            return hash.finalResult();
        }
    };

    pub const DrainProof = struct {
        request: DrainRequest,
        receipt: readiness.Receipt,

        pub const max_encoded_bytes = DrainRequest.max_encoded_bytes + readiness.max_receipt_bytes + 128;

        pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(DrainProof) {
            if (bytes.len == 0 or bytes.len > max_encoded_bytes) return error.CatalogCommandTooLarge;
            const parsed = record_reader.parseFromSlice(DrainProof, a, bytes, .{}) catch |err|
                return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
            errdefer parsed.deinit();
            try parsed.value.request.validate();
            if (parsed.value.request.target.node_id != parsed.value.receipt.node_id) return error.InvalidNativePrimaryReadiness;
            return parsed;
        }
    };

    pub const DrainProgress = struct {
        publication: Publication,
        pending_targets: []const Target,
        pub const max_encoded_bytes = max_cut_bytes;
    };

    pub const DrainPort = local.runtime_callback_abi.RequestPort(DrainRequest, local.api_operation.RequestContext, readiness.Receipt);

    pub const Released = struct {
        publication: Publication,
        successor_table_id: u64,

        pub const encoded_size = Publication.encoded_size + 8;

        pub fn successor(authority: primary_placement.Authority, publication: Publication) u64 {
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update("antfly/native-primary-retirement/successor/v1\x00");
            hash.update(&Retirement.intent(authority, publication));
            const id = hash.finalResult();
            return std.mem.readInt(u64, id[0..8], .big);
        }

        pub fn prefix(buf: []u8, group: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_released:{d}:", .{group});
        }

        pub fn key(buf: []u8, group: u64, table_id: u64) ![]const u8 {
            return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_released:{d}:{d}", .{ group, table_id });
        }

        pub fn encode(self: Released) [encoded_size]u8 {
            var bytes: [encoded_size]u8 = undefined;
            bytes[0..Publication.encoded_size].* = self.publication.encode();
            std.mem.writeInt(u64, bytes[Publication.encoded_size..][0..8], self.successor_table_id, .big);
            return bytes;
        }

        pub fn decode(bytes: []const u8) !Released {
            if (bytes.len != encoded_size) return error.InvalidCatalogRecord;
            const publication = try Publication.decode(bytes[0..Publication.encoded_size]);
            const id = std.mem.readInt(u64, bytes[Publication.encoded_size..][0..8], .big);
            if (id == 0 or id == publication.table_id) return error.InvalidCatalogRecord;
            return .{ .publication = publication, .successor_table_id = id };
        }
    };

    pub const Progress = struct {
        publication: Publication,
        intent: [32]u8,
        retiring: bool,
        pending_groups: []const u64,

        pub const max_encoded_bytes = 1024 + 21 * protocol.max_initial_ranges;
    };

    pub const Route = struct {
        point: PointRoute,
        intent: [32]u8,

        pub const max_encoded_bytes = PointRoute.max_encoded_bytes + 256;

        pub fn fenceScope(self: Route) FenceScope {
            return .{ .group_id = self.point.group_id, .plan = self.point.plan, .intent = self.intent, .endpoints = self.point.endpoints };
        }
    };
};

pub const PointRouteRequest = struct {
    table: []const u8,
    key_hex: []const u8,

    const managed_request = @import("managed_table_birth.zig").PointRouteRequest;
    pub const max_key_bytes = managed_request.max_key_bytes;

    pub fn key(self: PointRouteRequest, scratch: *[max_key_bytes]u8) ![]const u8 {
        try tables.validateInternalTableMutationName(self.table);
        // Use the same binary document-key bounds as managed point routing.
        return managed_request.decodeKey(self.key_hex, scratch);
    }
};

pub const BackupRouteRequest = struct {
    table: []const u8,
    expected: PointRoute.Binding,

    pub fn validate(self: BackupRouteRequest) !void {
        try tables.validateInternalTableMutationName(self.table);
        try self.expected.publication.validate();
        if (self.expected.group_id == 0 or self.expected.range_id == 0 or std.mem.allEqual(u8, &self.expected.plan, 0))
            return error.InvalidNativePrimaryReadiness;
    }
};

pub const BackupPlan = struct {
    authority: primary_placement.Authority,
    publication: Publication,
    table: records.TableRecord,
    ranges: []const Range,

    pub const max_encoded_bytes = max_cut_bytes + protocol.max_initial_ranges * 512;

    pub const Range = struct {
        group_id: u64,
        range_id: u64,
        start_key: []const u8,
        end_key: ?[]const u8,
        plan: readiness.Digest,
    };

    pub fn binding(self: BackupPlan, range: Range) PointRoute.Binding {
        return .{ .authority = self.authority, .publication = self.publication, .group_id = range.group_id, .range_id = range.range_id, .plan = range.plan };
    }

    pub fn routeRequest(self: BackupPlan, range: Range) BackupRouteRequest {
        return .{ .table = self.table.name, .expected = self.binding(range) };
    }

    /// A concurrent collector fills receipt slots in catalog range order.
    /// Require complete coverage of the exact plan before publication.
    pub fn requireCoverage(self: BackupPlan, alloc: std.mem.Allocator, backup_id: []const u8, receipts: []const BackupReceipt) !void {
        try self.publication.validate();
        try validateTable(self.table);
        if (self.publication.table_id != self.table.table_id or self.ranges.len != self.table.min_ranges or receipts.len != self.ranges.len)
            return error.IncompleteBackupInventory;
        var attempt: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(backup_id, &attempt, .{});
        var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer seen.deinit(alloc);
        try seen.ensureTotalCapacity(alloc, self.table.min_ranges);
        var previous_end: ?[]const u8 = "";
        for (self.ranges, receipts) |range, receipt| {
            if (seen.getOrPutAssumeCapacity(range.group_id).found_existing or
                !std.mem.eql(u8, previous_end orelse return error.IncompleteBackupInventory, range.start_key) or
                (range.end_key != null and !std.mem.lessThan(u8, range.start_key, range.end_key.?)))
                return error.IncompleteBackupInventory;
            previous_end = range.end_key;
            try receipt.validate(self.binding(range), attempt, 0);
        }
        if (previous_end != null) return error.IncompleteBackupInventory;
    }
};

pub const BackupReceipt = struct {
    binding: PointRoute.Binding,
    backup_id_sha256: [32]u8,
    barrier_term: u64,
    applied_index: u64,
    document_term: u64,
    document_index: u64,
    artifact_size_bytes: u64,
    artifact_sha256: [32]u8,

    pub fn validate(self: BackupReceipt, expected: PointRoute.Binding, backup_id_sha256: [32]u8, minimum_index: u64) !void {
        if (!std.meta.eql(expected, self.binding) or !std.mem.eql(u8, &backup_id_sha256, &self.backup_id_sha256))
            return error.CatalogGenerationChanged;
        if (self.barrier_term == 0 or self.applied_index == 0 or self.applied_index < minimum_index or
            self.document_index > self.applied_index or self.document_term > self.barrier_term or
            (self.document_term == 0) != (self.document_index == 0) or
            self.artifact_size_bytes == 0 or std.mem.allEqual(u8, &self.artifact_sha256, 0))
            return error.BackupIntegrityFailure;
    }
};

pub const PointRoute = struct {
    publication: Publication,
    authority: primary_placement.Authority,
    group_id: u64,
    range_id: u64,
    plan: readiness.Digest,
    /// The certified leader is a hint. The data router must still establish
    /// leadership with the mounted Raft group's live state before serving.
    mounted: readiness.MountPosition,
    endpoints: []const Endpoint,

    pub const Binding = struct {
        publication: Publication,
        authority: primary_placement.Authority,
        group_id: u64,
        range_id: u64,
        plan: readiness.Digest,
    };

    pub fn binding(self: PointRoute) Binding {
        return .{ .publication = self.publication, .authority = self.authority, .group_id = self.group_id, .range_id = self.range_id, .plan = self.plan };
    }

    pub const max_encoded_bytes = 256 * 1024;

    pub const Endpoint = struct {
        target: Target,
        api_url: ?[]const u8,
    };
};

pub const Shard = struct {
    table_id: u64,
    ordinal: u32,
    targets: []const Target,
};

/// Bounded, authoritative input that a recipient fetches independently.
pub const PreparationCut = struct {
    authority: primary_placement.Authority,
    epoch: u64,
    table: records.TableRecord,
    range: records.RangeRecord,
    stores: []records.StoreRecord,
    placements: []reconciler.PlacementIntent,
    /// Set by the metadata reader only if this cut reproduces a committed
    /// range admission. This is independent of serving publication.
    admitted_plan: ?readiness.Digest = null,
    restore_plan_digest: ?[32]u8 = null,

    /// Only admitted writers and cold cleanup mounts receive this roster.
    writer_pins: []const [32]u8 = &.{},

    pub fn jsonStringify(self: PreparationCut, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(PreparationCut).@"struct".field_names) |field| {
            if (comptime !std.mem.eql(u8, field, "admitted_plan") and !std.mem.eql(u8, field, "restore_plan_digest") and !std.mem.eql(u8, field, "writer_pins")) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        if (self.admitted_plan) |plan| {
            try writer.objectField("admitted_plan");
            try writer.write(plan);
        }
        if (self.writer_pins.len != 0) {
            try writer.objectField("writer_pins");
            try writer.write(self.writer_pins);
        }
        if (self.restore_plan_digest) |plan| {
            try writer.objectField("restore_plan_digest");
            try writer.write(plan);
        }
        try writer.endObject();
    }

    pub fn admittedPlan(self: *PreparationCut, a: std.mem.Allocator, authority: primary_placement.Authority, group: u64) !readiness.Plan {
        const committed = self.admitted_plan orelse return error.StorageOwnerAdmissionPending;
        if (!std.meta.eql(self.authority, authority) or self.range.group_id != group)
            return error.InvalidNativePrimaryReadiness;
        const catalog = self.snapshot();
        var plan = try readiness.Plan.fromCatalog(a, authority, &catalog, group);
        errdefer plan.deinit(a);
        if (!std.crypto.timing_safe.eql(readiness.Digest, plan.digest, committed))
            return error.InvalidNativePrimaryReadiness;
        return plan;
    }

    pub fn snapshot(self: *PreparationCut) metadata.AdminSnapshot {
        return .{
            .status = .{
                .metadata_group_id = self.authority.metadata_group_id,
                .metadata_incarnation = self.authority.metadata_incarnation,
                .metadata_epoch = self.epoch,
                .metrics = .{},
            },
            .tables = (&self.table)[0..1],
            .ranges = (&self.range)[0..1],
            .stores = self.stores,
            .placement_intents = self.placements,
            .split_transitions = &.{},
            .merge_transitions = &.{},
        };
    }
};

pub fn validateTable(table: records.TableRecord) !void {
    tables.validateInternalTableMutationName(table.name) catch return error.InvalidNativePrimaryReadiness;
    if (table.table_id == 0 or table.min_ranges == 0 or table.min_ranges > protocol.max_initial_ranges or
        table.desired_replica_count == 0 or table.desired_replica_count > readiness.max_receipts or
        table.storage.primary_key_policy_id == null or table.storage.engine != .local or
        table.storage.dense_embeddings != .primary_lsm or table.storage_migration != null or
        table.routing_storage_binding != null or table.sql_persistence != null or
        table.restore_backup_id.len != 0 or table.restore_location.len != 0 or
        (table.replication_sources_json.len != 0 and !std.mem.eql(u8, table.replication_sources_json, "[]")) or
        !std.mem.eql(u8, table.placement_role, "data")) return error.InvalidNativePrimaryReadiness;
}

pub fn validateTargets(targets: []const Target, count: u16) !void {
    if (targets.len != count or targets.len == 0 or targets.len > readiness.max_receipts) return error.InvalidNativePrimaryReadiness;
    for (targets, 0..) |target, index| {
        if (target.node_id == 0 or target.store_id == 0 or target.root_incarnation == 0) return error.InvalidNativePrimaryReadiness;
        // Node order fixes the replica ID and canonical retry digest.
        if (index != 0 and targets[index - 1].node_id >= target.node_id) return error.InvalidNativePrimaryReadiness;
        for (targets[0..index]) |earlier| {
            if (earlier.store_id == target.store_id or earlier.root_incarnation == target.root_incarnation)
                return error.InvalidNativePrimaryReadiness;
        }
    }
}

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_birth:{d}:", .{group});
}

fn child(buf: []u8, group: u64, comptime fmt: []const u8, args: anytype) ![]const u8 {
    const head = try prefix(buf, group);
    const suffix = try std.fmt.bufPrint(buf[head.len..], fmt, args);
    return buf[0 .. head.len + suffix.len];
}

pub fn tableKey(buf: []u8, group: u64, table: u64) ![]const u8 {
    return child(buf, group, "table:{d}", .{table});
}

pub fn groupKey(buf: []u8, group: u64, data_group: u64) ![]const u8 {
    return child(buf, group, "range:{d}", .{data_group});
}

pub fn nameKey(buf: []u8, group: u64, name: []const u8) ![]const u8 {
    return child(buf, group, "name:{s}", .{name});
}
