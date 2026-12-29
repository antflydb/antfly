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

const std = @import("std");
const batch_api = @import("antfly_local_sources").api_internal_batch;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const descriptor_contract = @import("../storage/kernel_owner_descriptor.zig");
const internal_batch_forwarding = @import("../api/internal_batch_forwarding.zig");

pub const acknowledge_many_protocol_version = @import("../common/data_raft_protocol.zig").batch_acknowledge_many_protocol_version;
pub const protocol_version = internal_batch_forwarding.raft_batch_protocol_version;
pub const maximum_decodable_protocol_version = @import("../common/data_raft_protocol.zig").maximum_decodable_batch_protocol_version;
pub const index_owner_control_protocol_version = internal_batch_forwarding.raft_batch_index_owner_control_protocol_version;
pub const exact_prepare_protocol_version = @import("../common/data_raft_protocol.zig").batch_exact_prepare_protocol_version;
pub const artifact_catalog_protocol_version = internal_batch_forwarding.raft_batch_artifact_catalog_protocol_version;
pub const timestamp_protocol_version = internal_batch_forwarding.raft_batch_timestamp_protocol_version;
pub const activation_barrier_protocol_version = internal_batch_forwarding.raft_batch_activation_barrier_protocol_version;
pub const merge_transition_protocol_version = internal_batch_forwarding.raft_batch_merge_transition_protocol_version;
pub const split_delta_predecessor_protocol_version = internal_batch_forwarding.raft_batch_split_delta_predecessor_protocol_version;
pub const merge_artifacts_protocol_version = internal_batch_forwarding.raft_batch_merge_artifacts_protocol_version;
pub const merge_copy_attempt_protocol_version = internal_batch_forwarding.raft_batch_merge_copy_attempt_protocol_version;
pub const merge_retirements_protocol_version = internal_batch_forwarding.raft_batch_merge_retirements_protocol_version;
pub const merge_page_protocol_version = internal_batch_forwarding.raft_batch_merge_page_protocol_version;
pub const online_source_protocol_version = internal_batch_forwarding.raft_batch_online_source_protocol_version;
pub const source_pin_protocol_version = internal_batch_forwarding.raft_batch_source_pin_protocol_version;
pub const relational_transfer_protocol_version = internal_batch_forwarding.raft_batch_relational_transfer_protocol_version;
pub const source_scope_protocol_version = internal_batch_forwarding.raft_batch_source_scope_protocol_version;
pub const merge_chunk_protocol_version = internal_batch_forwarding.raft_batch_merge_chunk_protocol_version;
pub const merge_proof_adoption_protocol_version = internal_batch_forwarding.raft_batch_merge_proof_adoption_protocol_version;

pub const OwnedStorageOwnerDescriptor = struct {
    descriptor: descriptor_contract.Descriptor,

    pub fn view(self: *const OwnedStorageOwnerDescriptor) descriptor_contract.Descriptor {
        return self.descriptor;
    }

    pub fn deinit(self: *OwnedStorageOwnerDescriptor, alloc: std.mem.Allocator) void {
        alloc.free(self.descriptor.schema_json);
        alloc.free(self.descriptor.indexes_json);
        alloc.free(self.descriptor.restore_bootstrap_json);
        alloc.free(self.descriptor.initial_child_bootstrap_json);
        descriptor_contract.freeInitialRange(alloc, self.descriptor.initial_range);
        self.* = undefined;
    }
};

pub const OwnedReplicatedBatch = struct {
    table_name: []u8,
    batch: batch_api.OwnedBatchRequest,
    storage_owner_descriptor: ?OwnedStorageOwnerDescriptor = null,
    protocol_barrier_version: ?u16 = null,
    history_commit_time_ns: ?i64 = null,
    exact_prepare: bool = false,

    pub fn deinit(self: *OwnedReplicatedBatch, alloc: std.mem.Allocator) void {
        alloc.free(self.table_name);
        self.batch.deinit(alloc);
        if (self.storage_owner_descriptor) |*descriptor| descriptor.deinit(alloc);
        self.* = undefined;
    }
};

/// A retention command has no document batch, including an empty one. Callers
/// must select its ordered control path explicitly before accessing row work.
pub const OwnedApplyEntry = union(enum) {
    source_legacy_terminal: @import("source_legacy_terminal_entry.zig").Owned,
    batch: OwnedReplicatedBatch,
    history_control: @import("history_control_entry.zig").Owned,
    source_plan: @import("source_plan_entry.zig").Owned,
    source_scope_control: @import("source_scope_entry.zig").Owned,
    source_retirement: @import("source_retirement_entry.zig").Owned,
    source_producer_closure: @import("source_producer_closure_entry.zig").Owned,
    pub fn deinit(self: *OwnedApplyEntry, alloc: std.mem.Allocator) void {
        switch (self.*) {
            .batch => |*value| value.deinit(alloc),
            .history_control => |*value| value.deinit(),
            .source_plan => |*value| value.deinit(),
            .source_scope_control => |*value| value.deinit(),
            .source_retirement => |*value| value.deinit(),
            .source_producer_closure => |*value| value.deinit(),
            .source_legacy_terminal => |*value| value.deinit(),
        }
        self.* = undefined;
    }
};

/// Encodes an irreversible Raft log-format activation point. `batch` is
/// intentionally null: binaries that predate protocol barriers reject the
/// entry and stop applying instead of silently continuing past a format they
/// cannot interpret. Binaries that understand the barrier handle it before
/// parsing the batch payload.
pub fn encodeProtocolBarrier(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    version: u16,
) ![]u8 {
    if (!@import("../common/data_raft_protocol.zig").validBatchBarrier(version)) return error.UnsupportedRaftBatchProtocolVersion;
    return try std.fmt.allocPrint(
        alloc,
        "{{\"table\":{f},\"protocol_barrier\":{d},\"batch\":null}}",
        .{ std.json.fmt(table_name, .{}), version },
    );
}

/// Canonical client payload used for stable identities across engines.
pub fn encodeIdentifiedRows(alloc: std.mem.Allocator, table: []const u8, incoming: db_mod.types.BatchRequest) ![]u8 {
    var request = incoming;
    request.seed_report = null;
    if (request.commit_requires == .direct_enrichments) request.prepared_enrichments_json = null;
    return encodeEnvelope(alloc, table, request, null, .identity);
}

pub fn encode(alloc: std.mem.Allocator, table_name: []const u8, req: db_mod.types.BatchRequest) ![]u8 {
    return try encodeWithStorageOwnerDescriptor(alloc, table_name, req, null);
}

pub fn isFrozenPrepare(req: db_mod.types.BatchRequest) bool {
    const mutation = req.transaction orelse return false;
    return mutation == .prepare and mutation.prepare.completion_owner != null;
}

pub fn encodeWithStorageOwnerDescriptor(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    req: db_mod.types.BatchRequest,
    descriptor: ?descriptor_contract.Descriptor,
) ![]u8 {
    return encodeEnvelope(alloc, table_name, req, descriptor, .proposal);
}

const EnvelopePurpose = enum { proposal, identity };

fn encodeEnvelope(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    req: db_mod.types.BatchRequest,
    descriptor: ?descriptor_contract.Descriptor,
    purpose: EnvelopePurpose,
) ![]u8 {
    return encodeWithStorageOwnerDescriptorOwned(alloc, table_name, req, descriptor, purpose) catch |err| switch (err) {
        // This writer has no external I/O: WriteFailed means its allocator
        // exhausted memory, not an ambiguous replicated mutation outcome.
        error.WriteFailed => error.OutOfMemory,
        else => err,
    };
}

// Released apply owners strictly decode this object. Keep the historical
// field order and omit absent SQL-only fields, even when the current
// in-process descriptor grows. Reset authority must never enter the log.
const ReplicatedOwner = struct {
    value: descriptor_contract.Descriptor,

    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try stream.beginObject();
        inline for (@typeInfo(descriptor_contract.Descriptor).@"struct".field_names) |name| {
            if (comptime std.mem.eql(u8, name, "native_reset_source")) continue;
            if (!std.mem.eql(u8, name, "sql_persistence") or self.value.sql_persistence != null) {
                try stream.objectField(name);
                try stream.write(@field(self.value, name));
            }
        }
        try stream.endObject();
    }
};

fn encodeWithStorageOwnerDescriptorOwned(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    req: db_mod.types.BatchRequest,
    descriptor: ?descriptor_contract.Descriptor,
    purpose: EnvelopePurpose,
) ![]u8 {
    // Only statement_entry.MergeCopy can bind donor-local data to a
    // receiver namespace and an authorized, ordered copy attempt.
    if (req.timeline_merge_timestamps.len != 0 or req.timeline_merge_vectors.len != 0) return error.InvalidBatchRequest;
    if (descriptor) |owner| if (owner.table_storage) |settings| try settings.requireServerPrimaryAvailable();
    if (internal_batch_forwarding.graphTransactionProtocol(req)) |required| {
        if (protocol_version < required) return error.UnsupportedRaftBatchProtocolVersion;
    }
    if (@import("../common/data_raft_protocol.zig").contextArtifactProtocolVersion(req)) |required| {
        if (protocol_version < required) return error.UnsupportedRaftBatchProtocolVersion;
    }
    if (@import("../common/data_raft_protocol.zig").replicationSourceProtocol(req)) |required| {
        if (protocol_version < required) return error.UnsupportedRaftBatchProtocolVersion;
    }
    if (try @import("../common/data_raft_protocol.zig").completionProtocolVersion(alloc, req)) |required| {
        if (protocol_version < required) return error.UnsupportedRaftBatchProtocolVersion;
    }
    if (purpose == .proposal and req.commit_requires == .direct_enrichments and req.prepared_enrichments_json == null)
        return error.InvalidBatchRequest;
    const batch_json = try batch_api.encodeBatchRequest(alloc, req);
    defer alloc.free(batch_json);

    var out: std.Io.Writer.Allocating = .init(alloc);
    errdefer out.deinit();
    const writer = &out.writer;
    try writer.print("{{\"table\":{f}", .{std.json.fmt(table_name, .{})});
    if (descriptor) |value| {
        if (value.native_reset_source != null) return error.InvalidReplicatedBatch;
        try writer.print(",\"storage_owner\":{f}", .{std.json.fmt(ReplicatedOwner{ .value = value }, .{})});
    }
    try writer.writeAll(",\"batch\":");
    // A JSON string preserves decimal tokens through the outer envelope's
    // generic JSON decoder. Older replicas reject this batch shape.
    if (isFrozenPrepare(req))
        try writer.print("{f}", .{std.json.fmt(batch_json, .{})})
    else
        try writer.writeAll(batch_json);
    try writer.writeByte('}');
    return try out.toOwnedSlice();
}

pub fn looksLikeEnvelope(payload: []const u8) bool {
    const trimmed = std.mem.trim(u8, payload, " \t\r\n");
    if (!std.mem.startsWith(u8, trimmed, "{")) return false;
    return std.mem.indexOf(u8, trimmed, "\"table\"") != null and
        (std.mem.indexOf(u8, trimmed, "\"batch\"") != null or
            std.mem.indexOf(u8, trimmed, "\"history_commit_time_ns\"") != null or
            std.mem.indexOf(u8, trimmed, "\"row_batch_json\"") != null);
}

fn cloneStorageOwnerDescriptor(
    alloc: std.mem.Allocator,
    descriptor: descriptor_contract.Descriptor,
) !OwnedStorageOwnerDescriptor {
    if (descriptor.table_storage) |settings| try settings.requireServerPrimaryAvailable();
    const schema_json = try alloc.dupe(u8, descriptor.schema_json);
    errdefer alloc.free(schema_json);
    const indexes_json = try alloc.dupe(u8, descriptor.indexes_json);
    errdefer alloc.free(indexes_json);
    const restore_bootstrap_json = try alloc.dupe(u8, descriptor.restore_bootstrap_json);
    errdefer alloc.free(restore_bootstrap_json);
    const initial_child_bootstrap_json = try alloc.dupe(u8, descriptor.initial_child_bootstrap_json);
    errdefer alloc.free(initial_child_bootstrap_json);
    const initial_range = try descriptor_contract.cloneInitialRange(alloc, descriptor.initial_range);
    return .{ .descriptor = .{
        .lsm_root_generation = descriptor.lsm_root_generation,
        .identity = descriptor.identity,
        .table_storage = descriptor.table_storage,
        .schema_json = schema_json,
        .indexes_json = indexes_json,
        .restore_bootstrap_json = restore_bootstrap_json,
        .initial_child_bootstrap_json = initial_child_bootstrap_json,
        .initial_range = initial_range,
        .restore_cancel_recovery = descriptor.restore_cancel_recovery,
        .restore_ha_replay = descriptor.restore_ha_replay,
    } };
}

/// Only descriptor-pinned ordinary writes may carry a returned Raft key.
pub fn decodeReturnedRows(alloc: std.mem.Allocator, payload: []const u8) !OwnedReplicatedBatch {
    var entry = try decodeForApply(alloc, payload);
    errdefer entry.deinit(alloc);
    if (entry != .batch or entry.batch.storage_owner_descriptor == null or entry.batch.protocol_barrier_version != null or
        entry.batch.batch.req.sync_level != .write or !entry.batch.batch.req.hasOnlyOrdinaryDocumentEffects())
        return error.InvalidReplicatedBatch;
    return entry.batch;
}

pub fn decode(alloc: std.mem.Allocator, payload: []const u8) !OwnedReplicatedBatch {
    // The envelope owns routing, not numeric semantics. Preserve exact tokens
    // through the shared batch decoder; f64 conversion here irreversibly loses
    // JSONB display scale and wide integer precision before row preparation.
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, payload, batch_api.internal_json_options);
    defer parsed.deinit();
    return decodeBatchValue(alloc, parsed.value);
}

/// Applying owners must handle history_control before considering row work.
/// Ordinary callers retain the fail-closed decoder above.
pub fn decodeForApply(alloc: std.mem.Allocator, payload: []const u8) !OwnedApplyEntry {
    var options = batch_api.internal_json_options;
    options.duplicate_field_behavior = .@"error";
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, payload, options);
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidReplicatedBatch;
    // A timeline entry requires authenticated range dispatch. It cannot
    // be projected, replayed or downgraded as a legacy row or barrier.
    if (parsed.value.object.contains("statement_v1") or parsed.value.object.contains("statement_rows"))
        return error.UnsupportedRaftBatchProtocolVersion;
    if (parsed.value.object.contains("history_commit_time_ns") or parsed.value.object.contains("row_batch_json")) {
        const clock = @import("history_clock_entry.zig");
        if (payload.len > clock.max_bytes) return error.InvalidReplicatedBatch;
        // QuePaxa attaches its validated request fingerprint outside the
        // timestamped row envelope. Keep the clock decoder strict.
        if (try @import("../replication/request_identity.zig").fromAdmitted(payload) != null)
            _ = parsed.value.object.orderedRemove("request_digest");
        var entry = try clock.decodeValue(alloc, parsed.value);
        defer entry.deinit();
        var batch = try entry.value.rowBatch(alloc);
        errdefer batch.deinit(alloc);
        const table = try alloc.dupe(u8, entry.value.table);
        errdefer alloc.free(table);
        return .{ .batch = .{
            .table_name = table,
            .batch = batch,
            .storage_owner_descriptor = try cloneStorageOwnerDescriptor(alloc, entry.value.storage_owner),
            .history_commit_time_ns = entry.value.history_commit_time_ns,
        } };
    }
    if (parsed.value.object.contains("source_legacy_terminal")) {
        const legacy = @import("source_legacy_terminal_entry.zig");
        if (payload.len > legacy.max_bytes) return error.InvalidReplicatedBatch;
        return .{ .source_legacy_terminal = try legacy.decodeValue(alloc, parsed.value) };
    }
    if (try decodeOwnerControlValue(alloc, payload.len, parsed.value)) |control| {
        return switch (control) {
            inline else => |owned, tag| @unionInit(OwnedApplyEntry, @tagName(tag), owned),
        };
    }
    return .{ .batch = try decodeBatchValue(alloc, parsed.value) };
}

/// A control decoder never needs the inline storage for every prepared
/// row handoff in OwnedBatchRequest. Keep its stack footprint independent
/// of that much larger type through validation, stamping and replay.
pub const OwnedControl = union(enum) {
    history_control: @FieldType(OwnedApplyEntry, "history_control"),
    source_plan: @FieldType(OwnedApplyEntry, "source_plan"),
    source_scope_control: @FieldType(OwnedApplyEntry, "source_scope_control"),
    source_retirement: @FieldType(OwnedApplyEntry, "source_retirement"),
    source_producer_closure: @FieldType(OwnedApplyEntry, "source_producer_closure"),

    pub fn deinit(self: *OwnedControl) void {
        switch (self.*) {
            inline else => |*value| value.deinit(),
        }
        self.* = undefined;
    }
};

/// A stamped control is a closed subset of the replication protocol. A
/// legacy terminal can resolve rows and must not pass as metadata.
pub fn decodeOwnerControl(alloc: std.mem.Allocator, payload: []const u8) !OwnedControl {
    var options = batch_api.internal_json_options;
    options.duplicate_field_behavior = .@"error";
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, payload, options);
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidReplicatedBatch;
    return try decodeOwnerControlValue(alloc, payload.len, parsed.value) orelse error.UnsupportedTimelineEffect;
}

fn decodeOwnerControlValue(alloc: std.mem.Allocator, length: usize, value: std.json.Value) !?OwnedControl {
    if (value.object.contains("source_producer_closure")) {
        const closure = @import("source_producer_closure_entry.zig");
        if (length > closure.max_bytes) return error.InvalidReplicatedBatch;
        return .{ .source_producer_closure = try closure.decodeValue(alloc, value) };
    }
    if (value.object.contains("source_retirement")) {
        const retirement = @import("source_retirement_entry.zig");
        if (length > retirement.max_bytes) return error.InvalidReplicatedBatch;
        return .{ .source_retirement = try retirement.decodeValue(alloc, value) };
    }
    if (value.object.contains("source_scope_control")) {
        const scope = @import("source_scope_entry.zig");
        if (length > scope.max_bytes) return error.InvalidReplicatedBatch;
        return .{ .source_scope_control = try scope.decodeValue(alloc, value) };
    }
    if (value.object.contains("source_plan")) {
        const plan = @import("source_plan_entry.zig");
        if (length > plan.max_bytes) return error.InvalidReplicatedBatch;
        return .{ .source_plan = try plan.decodeValue(alloc, value) };
    }
    if (value.object.contains("history_control")) {
        const history = @import("history_control_entry.zig");
        if (length > history.max_bytes) return error.InvalidReplicatedBatch;
        return .{ .history_control = try history.decodeValue(alloc, value) };
    }
    return null;
}

fn decodeBatchValue(alloc: std.mem.Allocator, value: std.json.Value) !OwnedReplicatedBatch {
    if (value != .object) return error.InvalidReplicatedBatch;
    const root = value.object;
    if (root.contains("statement_v1") or root.contains("statement_rows")) return error.UnsupportedRaftBatchProtocolVersion;
    if (root.contains("source_owner")) return error.UnsupportedRaftBatchProtocolVersion;
    if (root.contains("history_commit_time_ns") or root.contains("row_batch_json") or root.contains("source_legacy_terminal") or root.contains("history_control") or root.contains("source_plan") or root.contains("source_scope_control") or root.contains("source_retirement") or root.contains("source_producer_closure")) return error.UnsupportedRaftBatchProtocolVersion;
    const table_value = root.get("table") orelse return error.InvalidReplicatedBatch;
    if (table_value != .string) return error.InvalidReplicatedBatch;
    const batch_value = root.get("batch") orelse return error.InvalidReplicatedBatch;

    const table_name = try alloc.dupe(u8, table_value.string);
    errdefer alloc.free(table_name);
    if (root.get("protocol_barrier")) |barrier_value| {
        if (barrier_value != .number_string) return error.InvalidReplicatedBatch;
        const version = std.fmt.parseUnsigned(u16, barrier_value.number_string, 10) catch return error.InvalidReplicatedBatch;
        if (version == 0) return error.InvalidReplicatedBatch;
        if (!@import("../common/data_raft_protocol.zig").validBatchBarrier(version)) return error.UnsupportedRaftBatchProtocolVersion;
        if (batch_value != .null) return error.InvalidReplicatedBatch;
        return .{
            .table_name = table_name,
            .batch = .{},
            .protocol_barrier_version = version,
        };
    }
    const exact_prepare = batch_value == .string;
    var batch = if (exact_prepare)
        try batch_api.parseInternalBatchRequest(alloc, batch_value.string)
    else
        try batch_api.parseInternalBatchValue(alloc, batch_value);
    errdefer batch.deinit(alloc);
    if (exact_prepare and !isFrozenPrepare(batch.req)) return error.InvalidReplicatedBatch;
    if (@import("../common/data_raft_protocol.zig").contextArtifactProtocolVersion(batch.req)) |required| {
        if (protocol_version < required) return error.UnsupportedRaftBatchProtocolVersion;
    }
    if (try @import("../common/data_raft_protocol.zig").completionProtocolVersion(alloc, batch.req)) |required| if (protocol_version < required)
        return error.UnsupportedRaftBatchProtocolVersion;
    if (internal_batch_forwarding.graphTransactionProtocol(batch.req)) |required| {
        if (protocol_version < required) return error.UnsupportedRaftBatchProtocolVersion;
    }
    if (@import("../common/data_raft_protocol.zig").replicationSourceProtocol(batch.req)) |required| {
        if (protocol_version < required) return error.UnsupportedRaftBatchProtocolVersion;
    }
    if (batch.req.transaction) |transaction| {
        if (transaction == .prepare and transaction.prepare.publication_capture != null and protocol_version < @import("../common/data_raft_protocol.zig").batch_publication_capture_protocol_version)
            return error.UnsupportedRaftBatchProtocolVersion;
    }

    var storage_owner_descriptor: ?OwnedStorageOwnerDescriptor = null;
    errdefer if (storage_owner_descriptor) |*descriptor| descriptor.deinit(alloc);
    if (root.get("storage_owner")) |descriptor_value| {
        var parsed_descriptor = try std.json.parseFromValue(
            descriptor_contract.Descriptor,
            alloc,
            descriptor_value,
            .{},
        );
        defer parsed_descriptor.deinit();
        storage_owner_descriptor = try cloneStorageOwnerDescriptor(alloc, parsed_descriptor.value);
    }

    return .{
        .table_name = table_name,
        .batch = batch,
        .storage_owner_descriptor = storage_owner_descriptor,
        .exact_prepare = exact_prepare,
    };
}

pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "graph transaction protocol internal producer transport preserves tuple and explicit ownership" {
            const a = std.testing.allocator;
            const request: db_mod.types.BatchRequest = .{ .graph_writes = &.{
                .{ .index_name = "g", .source = "root", .target = "tuple", .edge_type = "R", .owner = "fact:tuple" },
                .{ .index_name = "g", .source = "root", .target = "explicit", .edge_type = "R", .edge_id = "relationship", .owner_document = "fact:explicit" },
            } };
            const encoded = try encode(a, "docs", request);
            var encoded_live = true;
            defer if (encoded_live) a.free(encoded);
            var decoded = try decode(a, encoded);
            defer decoded.deinit(a);
            a.free(encoded);
            encoded_live = false;
            try std.testing.expectEqualStrings("docs", decoded.table_name);
            try std.testing.expectEqualDeep(request.graph_writes, decoded.batch.req.graph_writes);
            // Decoded fields remain valid after the first transport is gone.
            const replay = try encode(a, decoded.table_name, decoded.batch.req);
            defer a.free(replay);
            var replayed = try decode(a, replay);
            defer replayed.deinit(a);
            try std.testing.expectEqualDeep(request.graph_writes, replayed.batch.req.graph_writes);
        }

        test "graph transaction protocol rejects unsupported active writers and decoders while preserving ordinary wire bytes" {
            const alloc = std.testing.allocator;
            const types = db_mod.types;
            var req: types.BatchRequest = .{ .graph_writes = &.{.{ .index_name = "g", .source = "a", .target = "b", .edge_type = "R" }} };
            const ordinary = try encode(alloc, "docs", req);
            defer alloc.free(ordinary);
            var legacy = try decode(alloc, ordinary);
            defer legacy.deinit(alloc);
            try std.testing.expectEqual(@as(usize, 1), legacy.batch.req.graph_writes.len);
            req.transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1 } };
            const required = @import("../common/data_raft_protocol.zig").batch_graph_transaction_protocol_version;
            if (protocol_version < required) {
                try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, encode(alloc, "docs", req));
                const raw = try batch_api.encodeBatchRequest(alloc, req);
                defer alloc.free(raw);
                const forged = try std.fmt.allocPrint(alloc, "{{\"table\":\"docs\",\"batch\":{s}}}", .{raw});
                defer alloc.free(forged);
                try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, decode(alloc, forged));
            } else {
                const encoded = try encode(alloc, "docs", req);
                defer alloc.free(encoded);
                var decoded = try decode(alloc, encoded);
                defer decoded.deinit(alloc);
                try std.testing.expectEqual(@as(?u16, required), internal_batch_forwarding.graphTransactionProtocol(decoded.batch.req));
            }
            const barrier_bytes = try encodeProtocolBarrier(alloc, "docs", required);
            defer alloc.free(barrier_bytes);
            var barrier = try decode(alloc, barrier_bytes);
            defer barrier.deinit(alloc);
            try std.testing.expectEqual(@as(?u16, required), barrier.protocol_barrier_version);
            const future = try std.fmt.allocPrint(alloc, "{{\"table\":\"docs\",\"protocol_barrier\":{d},\"batch\":null}}", .{maximum_decodable_protocol_version + 1});
            defer alloc.free(future);
            try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, decode(alloc, future));
        }

        test "raft batch round trips table batch payload exact numbers without envelope reparse" {
            const Check = struct {
                fn run(alloc: std.mem.Allocator) !void {
                    const row = "{\"j\":{\"n\":1.2300e2,\"wide\":9007199254740993.2500,\"tiny\":1e-1000},\"null\":null}";
                    const encoded = try encode(alloc, "docs", .{
                        .writes = &.{.{ .key = "row", .value = row, .json_null_fields = &.{"null"} }},
                        .timestamp_ns = 9007199254740993,
                        .transforms = &.{.{ .key = "other", .operations = &.{.{ .op = .set, .path = "j", .value_json = "{\"n\":1.2300e2}" }} }},
                    });
                    var encoded_owned = true;
                    defer if (encoded_owned) alloc.free(encoded);
                    var decoded = try decode(alloc, encoded);
                    defer decoded.deinit(alloc);
                    // All nested data must outlive the envelope allocation.
                    alloc.free(encoded);
                    encoded_owned = false;
                    try std.testing.expectEqualStrings(row, decoded.batch.req.writes[0].value);
                    try std.testing.expectEqualStrings("null", decoded.batch.req.writes[0].json_null_fields[0]);
                    try std.testing.expectEqual(@as(u64, 9007199254740993), decoded.batch.req.timestamp_ns);
                    try std.testing.expectEqualStrings("{\"n\":1.2300e2}", decoded.batch.req.transforms[0].operations[0].value_json.?);
                }
            };
            try Check.run(std.testing.allocator);
            try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
        }

        test "raft batch preserves frozen decimal PREPARE inputs" {
            const alloc = std.testing.allocator;
            const owner: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire.completion.RoutedOwner = .{
                .metadata_group_id = 1,
                .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                .namespace = @splat(1),
                .table_binding = @splat(2),
                .root_generation = 0,
                .group_id = 7,
                .topology_epoch = 3,
            };
            const request: db_mod.types.BatchRequest = .{
                .sync_level = .write,
                .timestamp_ns = 10,
                .document_version_scheme = .revision_v1,
                .transaction = .{ .prepare = .{ .txn_id = @splat(4), .topology_epoch = 3, .completion_owner = owner } },
                .writes = &.{.{ .key = "row", .value = "{\"amount\":12345678901234567890.12345678,\"fraction\":2.50000000}" }},
            };
            const frozen = try batch_api.completionPrepareInput(alloc, request);
            defer alloc.free(frozen);
            const entry = try encode(alloc, "docs", request);
            defer alloc.free(entry);
            var decoded = try decodeForApply(alloc, entry);
            defer decoded.deinit(alloc);
            try std.testing.expect(decoded.batch.exact_prepare);
            const received = try batch_api.completionPrepareInput(alloc, decoded.batch.batch.req);
            defer alloc.free(received);
            try std.testing.expectEqualStrings(frozen, received);

            var gated = request;
            gated.commit_requires = .direct_enrichments;
            const gated_input = try batch_api.completionPrepareInput(alloc, gated);
            defer alloc.free(gated_input);
            gated.prepared_enrichments_json = "{}";
            const gated_entry = try encode(alloc, "docs", gated);
            defer alloc.free(gated_entry);
            var gated_decoded = try decodeForApply(alloc, gated_entry);
            defer gated_decoded.deinit(alloc);
            const gated_replay = gated_decoded.batch.batch.req;
            try std.testing.expectEqualStrings("{}", gated_replay.prepared_enrichments_json.?);
            try std.testing.expectEqual(.revision_v1, gated_replay.document_version_scheme);
            const gated_received = try batch_api.completionPrepareInput(alloc, gated_replay);
            defer alloc.free(gated_received);
            try std.testing.expectEqualStrings(gated_input, gated_received);

            // A seed preparation joins an ordinary PREPARE after admission
            // froze its input, so it may not change the frozen bytes.
            var seeded = request;
            seeded.prepared_enrichments_json = "{\"request_digest\":[],\"mode\":\"seeds\"}";
            const seeded_entry = try encode(alloc, "docs", seeded);
            defer alloc.free(seeded_entry);
            var seeded_decoded = try decodeForApply(alloc, seeded_entry);
            defer seeded_decoded.deinit(alloc);
            const seeded_replay = seeded_decoded.batch.batch.req;
            try std.testing.expectEqualStrings(seeded.prepared_enrichments_json.?, seeded_replay.prepared_enrichments_json.?);
            const seeded_received = try batch_api.completionPrepareInput(alloc, seeded_replay);
            defer alloc.free(seeded_received);
            try std.testing.expectEqualStrings(frozen, seeded_received);
        }

        test "ordered artifact merge adoption uses private raft batch encoding" {
            const alloc = std.testing.allocator;
            const request: db_mod.types.BatchRequest = .{ .merge_proof_adoption = .{
                .transition_id = 7,
                .attempt = .{ .donor_term = 3, .sequence = 4 },
                .source_pin = @splat(1),
                .proof_digest = @splat(2),
                .record_digest = @splat(3),
            } };
            const batch_json = try batch_api.encodeBatchRequest(alloc, request);
            defer alloc.free(batch_json);
            try std.testing.expectError(error.InvalidBatchRequest, batch_api.parseBatchRequest(alloc, batch_json));
            const encoded = try encode(alloc, "docs", request);
            defer alloc.free(encoded);
            var decoded = try decode(alloc, encoded);
            defer decoded.deinit(alloc);
            try std.testing.expectEqualDeep(request.merge_proof_adoption.?, decoded.batch.req.merge_proof_adoption.?);
            try std.testing.expectError(error.InvalidBatchRequest, encode(alloc, "docs", .{
                .merge_proof_adoption = request.merge_proof_adoption,
                .deletes = &.{"doc"},
            }));
        }

        test "raft protocol barrier is fail closed for legacy batch parsers" {
            try std.testing.expect(activation_barrier_protocol_version > timestamp_protocol_version);
            try std.testing.expect(merge_transition_protocol_version > activation_barrier_protocol_version);
            try std.testing.expect(split_delta_predecessor_protocol_version > merge_transition_protocol_version);
            try std.testing.expect(merge_artifacts_protocol_version > split_delta_predecessor_protocol_version);
            try std.testing.expect(merge_copy_attempt_protocol_version > merge_artifacts_protocol_version);
            try std.testing.expect(merge_retirements_protocol_version > merge_copy_attempt_protocol_version);
            try std.testing.expect(merge_page_protocol_version > merge_copy_attempt_protocol_version);
            try std.testing.expect(source_scope_protocol_version > relational_transfer_protocol_version);
            // artifact_catalog was the newest feature when this was written;
            // later versions (acknowledge_many, row_semantics, ...) have
            // since advanced protocol_version past it, same as the next check.
            try std.testing.expect(protocol_version >= artifact_catalog_protocol_version);
            try std.testing.expect(protocol_version >= acknowledge_many_protocol_version);
            try std.testing.expect(acknowledge_many_protocol_version > source_scope_protocol_version);
            try std.testing.expectEqual(source_scope_protocol_version, source_pin_protocol_version);
            const encoded = try encodeProtocolBarrier(std.testing.allocator, "docs", timestamp_protocol_version);
            defer std.testing.allocator.free(encoded);

            var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
            defer parsed.deinit();
            const batch_value = parsed.value.object.get("batch") orelse return error.TestExpectedEqual;
            const batch_json = try std.fmt.allocPrint(std.testing.allocator, "{f}", .{std.json.fmt(batch_value, .{})});
            defer std.testing.allocator.free(batch_json);
            try std.testing.expectError(
                error.InvalidBatchRequest,
                batch_api.parseInternalBatchRequest(std.testing.allocator, batch_json),
            );

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            try std.testing.expectEqual(timestamp_protocol_version, decoded.protocol_barrier_version.?);
            try std.testing.expectEqual(@as(usize, 0), decoded.batch.req.writes.len);

            var applying = try decodeForApply(std.testing.allocator, encoded);
            defer applying.deinit(std.testing.allocator);
            try std.testing.expectEqual(timestamp_protocol_version, applying.batch.protocol_barrier_version.?);

            // Feature activation versions are persisted independently of the
            // latest advertised decoder version. Keep older barriers readable
            // as new features advance that maximum.
            for ([_]u16{ artifact_catalog_protocol_version, merge_proof_adoption_protocol_version, protocol_version }) |version| {
                const barrier = try encodeProtocolBarrier(std.testing.allocator, "docs", version);
                defer std.testing.allocator.free(barrier);
                var feature = try decode(std.testing.allocator, barrier);
                defer feature.deinit(std.testing.allocator);
                try std.testing.expectEqual(version, feature.protocol_barrier_version.?);
            }
        }

        test "raft protocol barrier rejects unsupported future versions" {
            const encoded = try std.fmt.allocPrint(
                std.testing.allocator,
                "{{\"table\":\"docs\",\"protocol_barrier\":{d},\"batch\":null}}",
                .{maximum_decodable_protocol_version + 1},
            );
            defer std.testing.allocator.free(encoded);
            try std.testing.expectError(
                error.UnsupportedRaftBatchProtocolVersion,
                decode(std.testing.allocator, encoded),
            );
        }

        test "raft protocol barrier rejects noninteger and out of range tokens" {
            for ([_][]const u8{ "0", "-1", "1.0", "1e0", "65536", "\"1\"", "null", "true" }) |token| {
                const encoded = try std.fmt.allocPrint(std.testing.allocator, "{{\"table\":\"docs\",\"protocol_barrier\":{s},\"batch\":null}}", .{token});
                defer std.testing.allocator.free(encoded);
                try std.testing.expectError(error.InvalidReplicatedBatch, decode(std.testing.allocator, encoded));
            }
        }

        test "raft batch envelope detector tolerates whitespace and object field order" {
            try std.testing.expect(looksLikeEnvelope(" \n {\"batch\":{},\"table\":\"docs\"}"));
            try std.testing.expect(looksLikeEnvelope("{\"table\":\"docs\",\"batch\":{}}"));
            try std.testing.expect(!looksLikeEnvelope(""));
            try std.testing.expect(!looksLikeEnvelope("{\"kind\":\"metadata\",\"value\":1}"));
        }

        test "raft batch round trips table batch payload" {
            const encoded = try encode(std.testing.allocator, "docs", .{
                .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }},
                .deletes = &.{"doc:b"},
                .timestamp_ns = 123,
                .sync_level = .write,
            });
            defer std.testing.allocator.free(encoded);

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            try std.testing.expectEqualStrings("docs", decoded.table_name);
            try std.testing.expectEqual(@as(usize, 1), decoded.batch.req.writes.len);
            try std.testing.expectEqualStrings("doc:a", decoded.batch.req.writes[0].key);
            try std.testing.expectEqualStrings("{\"title\":\"alpha\"}", decoded.batch.req.writes[0].value);
            try std.testing.expectEqual(@as(usize, 1), decoded.batch.req.deletes.len);
            try std.testing.expectEqualStrings("doc:b", decoded.batch.req.deletes[0]);
            try std.testing.expectEqual(@as(u64, 123), decoded.batch.req.timestamp_ns);
            try std.testing.expectEqual(db_mod.types.SyncLevel.write, decoded.batch.req.sync_level);
        }

        test "raft batch round trips internal split checkpoint" {
            const encoded = try encode(std.testing.allocator, "docs", .{
                .split_checkpoint = .{
                    .kind = .destination_complete,
                    .transition_id = 40,
                    .attempt_epoch = 1,
                    .source_group_id = 41,
                    .destination_group_id = 42,
                    .range_start = "doc:m",
                    .range_end = "doc:z",
                    .delta_sequence = 7,
                    .history_policy = .{ .namespace = @splat(1), .authority = @splat(2), .previous_revision = 0, .revision = 1, .limit = 128 * 1024 * 1024 },
                },
            });
            defer std.testing.allocator.free(encoded);

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            const checkpoint = decoded.batch.req.split_checkpoint orelse return error.TestExpectedEqual;
            try std.testing.expectEqual(db_mod.types.SplitReplicationCheckpoint.Kind.destination_complete, checkpoint.kind);
            try std.testing.expectEqual(@as(u64, 40), checkpoint.transition_id);
            try std.testing.expectEqual(@as(u64, 41), checkpoint.source_group_id);
            try std.testing.expectEqual(@as(u64, 42), checkpoint.destination_group_id);
            try std.testing.expectEqualStrings("doc:m", checkpoint.range_start);
            try std.testing.expectEqualStrings("doc:z", checkpoint.range_end);
            try std.testing.expectEqual(@as(u64, 7), checkpoint.delta_sequence);
            try std.testing.expectEqual(@as(u64, 1), checkpoint.history_policy.?.revision);
            try std.testing.expectEqual(@as([32]u8, @splat(2)), checkpoint.history_policy.?.authority);
        }

        test "raft batch round trips internal split replication identity" {
            const namespace = db_mod.DocIdentityNamespace{ .table_id = 7, .shard_id = 41, .range_id = 4100 };
            const encoded = try encode(std.testing.allocator, "docs", .{
                .writes = &.{.{ .key = "doc:m", .value = "{}" }},
                .split_replication = .{
                    .transition_id = 40,
                    .attempt_epoch = 1,
                    .source_group_id = 41,
                    .destination_group_id = 42,
                    .identity_namespace = namespace,
                    .operation = .delta,
                    .sequence = 19,
                    .previous_sequence = 17,
                },
            });
            defer std.testing.allocator.free(encoded);

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            const replication = decoded.batch.req.split_replication orelse return error.TestExpectedEqual;
            try std.testing.expectEqual(@as(u64, 40), replication.transition_id);
            try std.testing.expectEqual(@as(u64, 41), replication.source_group_id);
            try std.testing.expectEqual(@as(u64, 42), replication.destination_group_id);
            try std.testing.expect(replication.identity_namespace.eql(namespace));
            try std.testing.expectEqual(@as(u64, 19), replication.sequence);
            try std.testing.expectEqual(@as(u64, 17), replication.previous_sequence.?);
        }

        test "raft batch round trips internal merge checkpoint" {
            const namespace = db_mod.DocIdentityNamespace{ .table_id = 7, .shard_id = 42, .range_id = 420 };
            const encoded = try encode(std.testing.allocator, "docs", .{
                .merge_checkpoint = .{
                    .kind = .bootstrap_complete,
                    .transition_id = 40,
                    .donor_group_id = 41,
                    .receiver_group_id = 42,
                    .receiver_base_start = "doc:a",
                    .receiver_base_end = "doc:m",
                    .merged_start = "doc:a",
                    .merged_end = "doc:z",
                    .bootstrap_applied_index = 19,
                    .copy_attempt = .{ .donor_term = 8, .sequence = 9 },
                    .allow_doc_identity_reassignment = true,
                    .receiver_identity_reassignment_namespace = namespace,
                },
            });
            defer std.testing.allocator.free(encoded);

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            const checkpoint = decoded.batch.req.merge_checkpoint orelse return error.TestExpectedEqual;
            try std.testing.expectEqual(db_mod.types.MergeReplicationCheckpoint.Kind.bootstrap_complete, checkpoint.kind);
            try std.testing.expectEqual(@as(u64, 41), checkpoint.donor_group_id);
            try std.testing.expectEqual(@as(u64, 42), checkpoint.receiver_group_id);
            try std.testing.expectEqualStrings("doc:m", checkpoint.receiver_base_end);
            try std.testing.expectEqualStrings("doc:z", checkpoint.merged_end);
            try std.testing.expectEqual(@as(u64, 19), checkpoint.bootstrap_applied_index);
            try std.testing.expectEqual(@as(u64, 8), checkpoint.copy_attempt.donor_term);
            try std.testing.expectEqual(@as(u64, 9), checkpoint.copy_attempt.sequence);
            try std.testing.expect(checkpoint.receiver_identity_reassignment_namespace.?.eql(namespace));
        }

        test "raft batch round trips merge replay identity with checkpoint" {
            const namespace = db_mod.DocIdentityNamespace{ .table_id = 7, .shard_id = 42, .range_id = 420 };
            const encoded = try encode(std.testing.allocator, "docs", .{
                .merge_checkpoint = .{
                    .kind = .begin_copy,
                    .copy_attempt = .{ .donor_term = 8, .sequence = 9 },
                    .transition_id = 40,
                    .donor_group_id = 41,
                    .receiver_group_id = 42,
                    .receiver_base_start = "doc:m",
                    .receiver_base_end = "",
                    .merged_start = "doc:a",
                    .merged_end = "",
                    .allow_doc_identity_reassignment = true,
                    .receiver_identity_reassignment_namespace = namespace,
                },
                .merge_replication = .{
                    .copy_attempt = .{ .donor_term = 8, .sequence = 9 },
                    .transition_id = 40,
                    .donor_group_id = 41,
                    .receiver_group_id = 42,
                    .identity_namespace = namespace,
                },
            });
            defer std.testing.allocator.free(encoded);

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            const replication = decoded.batch.req.merge_replication orelse return error.TestExpectedEqual;
            try std.testing.expectEqual(@as(u64, 40), replication.transition_id);
            try std.testing.expectEqual(@as(u64, 41), replication.donor_group_id);
            try std.testing.expectEqual(@as(u64, 42), replication.receiver_group_id);
            try std.testing.expect(replication.identity_namespace.eql(namespace));
            try std.testing.expectEqual(@as(u64, 8), replication.copy_attempt.donor_term);
            try std.testing.expectEqual(@as(u64, 9), replication.copy_attempt.sequence);
            var mismatched = decoded.batch.req;
            mismatched.merge_replication.?.copy_attempt.sequence += 1;
            try std.testing.expectError(error.InvalidBatchRequest, encode(std.testing.allocator, "docs", mismatched));
            var bundled = decoded.batch.req;
            bundled.merge_checkpoint.?.kind = .rollback;
            bundled.deletes = &.{"doc:b"};
            try std.testing.expectError(error.InvalidBatchRequest, encode(std.testing.allocator, "docs", bundled));
        }

        test "raft batch round trips merge artifacts and rejects public or unscoped payloads" {
            const alloc = std.testing.allocator;
            const keys = @import("antfly_local_sources").storage_internal_keys;
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc:a", "dense");
            defer alloc.free(key);
            const artifacts = [_]db_mod.types.BatchWrite{.{ .key = key, .value = "\x00\xff\x01opaque" }};
            const req: db_mod.types.BatchRequest = .{
                .merge_replication = .{ .transition_id = 1, .donor_group_id = 2, .receiver_group_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 } },
                .merge_artifacts = &artifacts,
            };
            const encoded = try encode(alloc, "docs", req);
            defer alloc.free(encoded);
            var decoded = try decode(alloc, encoded);
            defer decoded.deinit(alloc);
            try std.testing.expectEqual(@as(usize, 1), decoded.batch.req.merge_artifacts.len);
            try std.testing.expectEqualSlices(u8, key, decoded.batch.req.merge_artifacts[0].key);
            try std.testing.expectEqualSlices(u8, artifacts[0].value, decoded.batch.req.merge_artifacts[0].value);
            const body = try batch_api.encodeBatchRequest(alloc, req);
            defer alloc.free(body);
            try std.testing.expectError(error.InvalidBatchRequest, batch_api.parseBatchRequest(alloc, body));
            try std.testing.expectError(error.InvalidBatchRequest, encode(alloc, "docs", .{ .merge_artifacts = &artifacts }));
            var mixed = req;
            mixed.writes = &.{.{ .key = "doc:a", .value = "{}" }};
            try std.testing.expectError(error.InvalidBatchRequest, encode(alloc, "docs", mixed));
            var metadata = req;
            metadata.merge_artifacts = &.{.{ .key = "\x00\x00__metadata__:unsafe", .value = "{}" }};
            try std.testing.expectError(error.InvalidBatchRequest, encode(alloc, "docs", metadata));
        }

        test "raft batch never forwards private statement merge inputs" {
            const a = std.testing.allocator;
            const rows = db_mod.types.BatchRequest{ .timeline_merge_vectors = &.{&.{}} };
            try std.testing.expectError(error.InvalidBatchRequest, encode(a, "docs", rows));
            try std.testing.expectError(error.InvalidBatchRequest, encodeIdentifiedRows(a, "docs", rows));
            try std.testing.expectError(error.InvalidBatchRequest, encode(a, "docs", .{ .timeline_merge_timestamps = &.{null} }));
        }

        test "raft batch round trips merge source transition" {
            const encoded = try encode(std.testing.allocator, "docs", .{
                .merge_source_transition = .{
                    .kind = .finalize,
                    .transition_id = 40,
                    .receiver_group_id = 42,
                },
            });
            defer std.testing.allocator.free(encoded);

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            const transition = decoded.batch.req.merge_source_transition orelse
                return error.TestExpectedEqual;
            try std.testing.expectEqual(db_mod.types.MergeSourceTransitionMutation.Kind.finalize, transition.kind);
            try std.testing.expectEqual(@as(u64, 40), transition.transition_id);
            try std.testing.expectEqual(@as(u64, 42), transition.receiver_group_id);
        }

        test "raft protocol barrier rejects a managed primary key policy before encoding row values" {
            const descriptor: descriptor_contract.Descriptor = .{
                .lsm_root_generation = 1,
                .table_storage = .{ .primary_key_policy_id = .{ .bytes = @splat(1) } },
                .identity = .{ .table_id = 7, .shard_id = 42, .range_id = 4200 },
            };
            try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, encodeWithStorageOwnerDescriptor(
                std.testing.allocator,
                "docs",
                .{ .writes = &.{.{ .key = "private", .value = "private" }} },
                descriptor,
            ));
            try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, descriptor.requireRaftLocalPrimary());
            try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, cloneStorageOwnerDescriptor(std.testing.allocator, descriptor));
        }

        test "raft batch round trips deterministic storage owner descriptor" {
            const descriptor = descriptor_contract.Descriptor{
                .lsm_root_generation = 9,
                .table_storage = .{ .dense_embeddings = .vector_store },
                .identity = .{ .table_id = 7, .shard_id = 42, .range_id = 4200 },
                .schema_json = "{\"fields\":{\"title\":{\"type\":\"string\"}}}",
                .indexes_json = "{\"title\":{\"type\":\"full_text\"}}",
                .restore_bootstrap_json = "{\"scope\":\"exact immutable owner proof\"}",
                .initial_child_bootstrap_json = "{\"plan_id\":\"exact hidden child proof\"}",
                .restore_cancel_recovery = true,
            };
            const encoded = try encodeWithStorageOwnerDescriptor(
                std.testing.allocator,
                "docs",
                .{ .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }} },
                descriptor,
            );
            defer std.testing.allocator.free(encoded);

            try std.testing.expect(std.mem.indexOf(u8, encoded, "native_reset_source") == null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "sql_persistence") == null);
            var private = descriptor;
            private.native_reset_source = .{ .before = undefined, .source_group_id = 1, .lost_boot_generation = 2, .lost_native_instance = @splat(1), .catalog_revision = 3 };
            try std.testing.expectError(error.InvalidReplicatedBatch, encodeWithStorageOwnerDescriptor(std.testing.allocator, "docs", .{}, private));

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            const actual = decoded.storage_owner_descriptor orelse return error.TestExpectedEqual;
            try std.testing.expectEqual(descriptor.lsm_root_generation, actual.descriptor.lsm_root_generation);
            try std.testing.expect(actual.descriptor.identity.eql(descriptor.identity));
            try std.testing.expectEqualDeep(descriptor.table_storage, actual.descriptor.table_storage);
            try std.testing.expectEqualStrings(descriptor.schema_json, actual.descriptor.schema_json);
            try std.testing.expectEqualStrings(descriptor.indexes_json, actual.descriptor.indexes_json);
            try std.testing.expectEqualStrings(descriptor.restore_bootstrap_json, actual.descriptor.restore_bootstrap_json);
            try std.testing.expectEqualStrings(descriptor.initial_child_bootstrap_json, actual.descriptor.initial_child_bootstrap_json);
            try std.testing.expectEqual(descriptor.restore_cancel_recovery, actual.descriptor.restore_cancel_recovery);
        }

        test "raft batch round trips binary initial owner range" {
            const alloc = std.testing.allocator;
            const descriptor: descriptor_contract.Descriptor = .{
                .lsm_root_generation = 7,
                .identity = .{ .table_id = 8, .shard_id = 9, .range_id = 10 },
                .initial_range = .{ .start = &.{ 0, 128, 255 }, .end = &.{ 1, 0, 255 } },
            };
            const encoded = try encodeWithStorageOwnerDescriptor(alloc, "docs", .{}, descriptor);
            defer alloc.free(encoded);
            var decoded = try decode(alloc, encoded);
            defer decoded.deinit(alloc);
            const actual = decoded.storage_owner_descriptor.?.descriptor.initial_range.?;
            try std.testing.expectEqualSlices(u8, descriptor.initial_range.?.start, actual.start);
            try std.testing.expectEqualSlices(u8, descriptor.initial_range.?.end, actual.end);
        }

        test "raft batch round trips deterministic transaction begin" {
            const txn_id: db_mod.types.TxnId = @splat(1);
            const encoded = try encode(std.testing.allocator, "docs", .{
                .transaction = .{ .begin = .{
                    .txn_id = txn_id,
                    .begin_timestamp = 100,
                    .created_at_ns = 200,
                    .topology_epoch = 3,
                    .participants = &.{ "table2:4:docs:group:7", "table2:5:other:group:8" },
                } },
            });
            defer std.testing.allocator.free(encoded);

            var decoded = try decode(std.testing.allocator, encoded);
            defer decoded.deinit(std.testing.allocator);
            const begin = switch (decoded.batch.req.transaction orelse return error.TestExpectedEqual) {
                .begin => |value| value,
                else => return error.TestUnexpectedResult,
            };
            try std.testing.expectEqual(txn_id, begin.txn_id);
            try std.testing.expectEqual(@as(u64, 200), begin.created_at_ns);
            try std.testing.expectEqualStrings("table2:4:docs:group:7", begin.participants[0]);
        }

        test "raft batch round trips guarded graph owner replay afterimages" {
            const alloc = std.testing.allocator;
            const contract = @import("antfly_local_sources").storage_graph_cleanup_contract;
            const key = try contract.ownerJobKeyAlloc(alloc, "owner\x00\xff");
            defer alloc.free(key);
            const old = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = "owner\x00\xff", .generation = 7 });
            defer alloc.free(old);
            const next = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = "owner\x00\xff", .generation = 7, .phase = .inputs });
            defer alloc.free(next);
            const req: db_mod.types.BatchRequest = .{
                .graph_endpoint_cleanup = true,
                .graph_endpoint_cleanup_planned = true,
                .graph_endpoint_cleanup_guards = &.{.{ .endpoint = "owner\x00\xff", .generation = 7, .kind = .owner_replay, .checkpoint_digest = contract.checkpointDigest(old) }},
                .merge_artifacts = &.{.{ .key = key, .value = next }},
            };
            const bytes = try encode(alloc, "docs", req);
            defer alloc.free(bytes);
            var decoded = try decode(alloc, bytes);
            defer decoded.deinit(alloc);
            try std.testing.expectEqualSlices(u8, next, decoded.batch.req.merge_artifacts[0].value);
            try std.testing.expectEqualSlices(u8, key, decoded.batch.req.merge_artifacts[0].key);
            try db_mod.types.validateGraphEndpointCleanupCommand(decoded.batch.req);
            try db_mod.types.validateLeannRecordCommand(decoded.batch.req);
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

test "raft protocol barrier source replication rejects an older encoder" {
    const a = std.testing.allocator;
    const permit = @import("antfly_local_sources").storage_db_replication_source_apply_store.fixturePreparation().permit;
    const req: db_mod.types.BatchRequest = .{ .transaction = .{ .prepare = .{
        .txn_id = permit.reference.txn_id,
        .topology_epoch = permit.topology_epoch,
        .external_decision_owner = permit.decision_owner,
        .external_activation = true,
        .replication_source_permit = permit,
    } } };
    const required = @import("../common/data_raft_protocol.zig").batch_replication_source_prepare_protocol_version;
    try std.testing.expectEqual(@as(?u16, required), internal_batch_forwarding.externalTransactionProtocol(req));
    if (protocol_version < required)
        try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, encode(a, "rows", req));
}

test "raft protocol barrier classifies inherited context publication intents" {
    const a = std.testing.allocator;
    const protocol = @import("../common/data_raft_protocol.zig");
    var req: db_mod.types.BatchRequest = .{ .context_dependency = .{
        .puts = &.{.{ .key = "01", .value = "02" }},
    } };
    try std.testing.expectEqual(@as(?u16, null), protocol.contextArtifactProtocolVersion(req));
    req.context_dependency.?.carries_inherited_audience = true;
    const required = protocol.batch_inherited_context_audience_protocol_version;
    try std.testing.expectEqual(@as(?u16, required), protocol.contextArtifactProtocolVersion(req));
    if (protocol_version < required) {
        try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, encode(a, "rows", req));
        return;
    }
    const raw = try encode(a, "rows", req);
    defer a.free(raw);
    var decoded = try decode(a, raw);
    defer decoded.deinit(a);
    try std.testing.expect(decoded.batch.req.context_dependency.?.carries_inherited_audience);
    req.context_dependency.?.carries_row_digests = true;
    const row_version = protocol.batch_context_row_evidence_protocol_version;
    try std.testing.expectEqual(@as(?u16, row_version), protocol.contextArtifactProtocolVersion(req));
    if (protocol_version < row_version) {
        try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, encode(a, "rows", req));
    } else {
        const row_wire = try encode(a, "rows", req);
        defer a.free(row_wire);
        var row_entry = try decode(a, row_wire);
        defer row_entry.deinit(a);
        try std.testing.expect(row_entry.batch.req.context_dependency.?.carries_row_digests);
    }

    req.context_dependency.?.carries_inherited_rows = true;
    const inherited_rows_version = protocol.batch_context_inherited_rows_protocol_version;
    try std.testing.expectEqual(@as(?u16, inherited_rows_version), protocol.contextArtifactProtocolVersion(req));
    if (protocol_version < inherited_rows_version) {
        try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, encode(a, "rows", req));
        return;
    }
    const inherited_wire = try encode(a, "rows", req);
    defer a.free(inherited_wire);
    var inherited_entry = try decode(a, inherited_wire);
    defer inherited_entry.deinit(a);
    try std.testing.expect(inherited_entry.batch.req.context_dependency.?.carries_inherited_rows);

    // Empty statement coverage still requires the independent reader even
    // though no inherited IDs or exact rows are carried on the command.
    req.context_dependency.?.carries_inherited_audience = false;
    req.context_dependency.?.carries_row_digests = false;
    req.context_dependency.?.carries_inherited_rows = false;
    req.context_dependency.?.carries_statement_audience = true;
    try std.testing.expectEqual(@as(?u16, inherited_rows_version), protocol.contextArtifactProtocolVersion(req));
    const statement_wire = try encode(a, "rows", req);
    defer a.free(statement_wire);
    var statement_entry = try decode(a, statement_wire);
    defer statement_entry.deinit(a);
    try std.testing.expect(statement_entry.batch.req.context_dependency.?.carries_statement_audience);
}

test "raft protocol barrier classifies journaled artifact upload stages" {
    const alloc = std.testing.allocator;
    const protocol = @import("../common/data_raft_protocol.zig");
    var req: db_mod.types.BatchRequest = .{ .artifact_publication_transport = .{
        .action = .chunk,
        .namespace = @splat(1),
        .publication_digest = @splat(2),
        .manifest_root = @splat(3),
        .chunk_base64 = "YQ==",
    } };
    try std.testing.expectEqual(@as(?u16, null), protocol.contextArtifactProtocolVersion(req));
    req.artifact_publication_transport.?.standby_journal = true;
    const required = protocol.batch_artifact_standby_journal_protocol_version;
    try std.testing.expectEqual(@as(?u16, required), protocol.contextArtifactProtocolVersion(req));
    if (protocol_version < required) {
        try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, encode(alloc, "rows", req));
        return;
    }
    const raw = try encode(alloc, "rows", req);
    defer alloc.free(raw);
    var decoded = try decode(alloc, raw);
    defer decoded.deinit(alloc);
    try std.testing.expectEqualDeep(req.artifact_publication_transport, decoded.batch.req.artifact_publication_transport);
}

test "raft protocol barrier external transaction admission expires only new votes and stamps at the leader" {
    const owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 200 };
    const types = @import("antfly_local_sources").storage_db_types;
    var request: types.BatchRequest = .{ .timestamp_ns = 1, .transaction = .{ .prepare = .{ .txn_id = @splat(4), .topology_epoch = 7, .external_decision_owner = owner } } };
    try std.testing.expectEqual(@as(?u16, @import("../common/data_raft_protocol.zig").batch_external_transaction_protocol_version), internal_batch_forwarding.externalTransactionProtocol(request));
    try internal_batch_forwarding.validateExternalVoteAdmission(request, 100);
    internal_batch_forwarding.materializeExternalVoteTimestamp(&request, 100);
    try std.testing.expectEqual(@as(u64, 100), request.timestamp_ns);
    const prepared = try types.TransactionIntentRequest.fromBatch(request);
    try owner.requireFreshVoteAt(prepared.timestamp_ns);
    try std.testing.expectError(error.ExternalTransactionAdmissionExpired, internal_batch_forwarding.validateExternalVoteAdmission(request, 200));
    request.transaction.?.prepare.external_activation = true;
    try internal_batch_forwarding.validateExternalVoteAdmission(request, 10_000);
    internal_batch_forwarding.materializeExternalVoteTimestamp(&request, 10_000);
    try std.testing.expectEqual(@as(u64, 100), request.timestamp_ns);

    const a = std.testing.allocator;
    const completion = @import("antfly_local_sources").storage_transaction_completion;
    const routed: completion.RoutedOwner = .{
        .metadata_group_id = 1,
        .metadata_incarnation = owner.metadata_incarnation,
        .namespace = @splat(1),
        .table_binding = @splat(2),
        .root_generation = 0,
        .group_id = 8,
        .topology_epoch = 7,
    };
    request = .{ .timestamp_ns = 5, .document_version_scheme = .revision_v1, .transaction = .{ .prepare = .{
        .txn_id = @splat(4),
        .topology_epoch = routed.topology_epoch,
        .external_decision_owner = owner,
        .completion_owner = routed,
    } } };
    const frozen = try batch_api.completionPrepareInput(a, request);
    defer a.free(frozen);
    internal_batch_forwarding.materializeExternalVoteTimestamp(&request, 101);
    const encoded = try encode(a, "rows", request);
    defer a.free(encoded);
    var decoded = try decode(a, encoded);
    defer decoded.deinit(a);
    const retained = try types.TransactionIntentRequest.fromBatch(decoded.batch.req);
    try std.testing.expectEqual(@as(u64, 5), retained.timestamp_ns);
    try std.testing.expectEqual(@as(u64, 101), retained.external_vote_admitted_at_ns);
    try owner.requireFreshVoteAt(retained.external_vote_admitted_at_ns);
    try std.testing.expectError(error.ExternalTransactionAdmissionExpired, internal_batch_forwarding.validateExternalVoteAdmission(request, 200));
    const applied = try batch_api.completionPrepareInput(a, decoded.batch.req);
    defer a.free(applied);
    try std.testing.expectEqualStrings(frozen, applied);

    request.transaction = .{ .begin = .{ .txn_id = @splat(4), .begin_timestamp = 5, .created_at_ns = 6, .topology_epoch = 7, .participants = &.{"table:rows:group:8"}, .retain_terminal = true, .external_decision_owner = owner } };
    try std.testing.expect(internal_batch_forwarding.externalTransactionProtocol(request) != null);
    try internal_batch_forwarding.validateExternalVoteAdmission(request, 100);
    internal_batch_forwarding.materializeExternalVoteTimestamp(&request, 101);
    try std.testing.expectEqual(@as(u64, 101), request.timestamp_ns);
    try std.testing.expectError(error.ExternalTransactionAdmissionExpired, internal_batch_forwarding.validateExternalVoteAdmission(request, 200));
    request.transaction = .{ .resolve = .{ .txn_id = @splat(4), .status = .committed, .commit_version = 10_000, .external_decision_owner = owner } };
    try internal_batch_forwarding.validateExternalVoteAdmission(request, 10_000);
    try std.testing.expect(internal_batch_forwarding.externalTransactionProtocol(request) != null);
}
