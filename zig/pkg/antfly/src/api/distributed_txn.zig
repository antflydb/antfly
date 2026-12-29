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
const platform_time = @import("antfly_platform").time;
const metadata_api = @import("../metadata/api.zig");
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const transactions_mod = @import("antfly_local_sources").storage_transactions;
const tracing = @import("antfly_local_sources").tracing_antfly_trace_writer;
const http_common = @import("antfly_local_sources").common_http_http_common;
const write_outcome = @import("../replication/write_outcome.zig");
const raft_host = @import("../raft/host.zig");
const http_client_mod = @import("http_client.zig");
const http_route_helpers = @import("http_route_helpers.zig");
const internal_batch_forwarding = @import("internal_batch_forwarding.zig");
const table_catalog = @import("table_catalog.zig");
const table_router = @import("table_router.zig");
const table_writes = @import("antfly_local_sources").api_table_write_source;
const contract = @import("antfly_local_sources").api_distributed_txn_contract;
const integrity_wire = @import("antfly_local_sources").api_relational_integrity_wire;
const integrity_activation = @import("antfly_local_sources").storage_db_relational_integrity_activation_contract;
const integrity_retirement = @import("antfly_local_sources").storage_db_relational_integrity_retirement_contract;

pub const table_participant_prefix = @import("antfly_local_sources").api_local_transaction_contract.table_participant_prefix;

const table_participant_v2_prefix = @import("antfly_local_sources").api_local_transaction_contract.table_participant_v2_prefix;

const table_participant_v3_prefix = @import("antfly_local_sources").api_local_transaction_contract.table_participant_v3_prefix;

pub const group_participant_marker = @import("antfly_local_sources").api_local_transaction_contract.group_participant_marker;

pub const TxnBeginRequest = struct {
    document_revision_scope: ?@import("antfly_local_sources").storage_document_revision_reservation.Scope = null,
    sql_locks: ?@import("antfly_local_sources").storage_pessimistic_lock_transaction.Ref = null,
    external_decision_owner: ?@import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = null,
    route_fence: ?@import("../metadata/api.zig").CatalogRouteFence = null,
    source_producer: @FieldType(db_mod.types.BatchRequest, "source_producer") = .unlabelled,
    txn_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    topology_epoch: u64 = 0,
    retain_terminal: bool = false,
    participants: []const []const u8,
    restore_staging_scope: ?[32]u8 = null,
    restore_staging_plan_id: ?[16]u8 = null,
};

test "distributed txn range guard wire preserves absent and exact counters" {
    const Harness = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const tracking = @import("antfly_local_sources").storage_range_protection;
            var index_id: [tracking.index_id_bytes]u8 = @splat(0);
            index_id[7] = 9;
            const proofs = [_]tracking.Proof{
                .{ .bucket = 0, .generation = null },
                .{ .bucket = 256, .generation = 9007199254740993 },
                .{ .bucket = tracking.index_bucket_sentinel, .generation = 7, .index = .{ .id = index_id, .digest = @splat(0xa5) } },
            };
            const request: TxnPrepareRequest = .{ .txn_id = @splat(1), .topology_epoch = 3, .route_fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 7, .topology_epoch = 3, .route = .{ .group_id = 9, .range_id = 10, .identity_namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 10 } } }, .req = .{ .range_guards = &proofs } };
            const bytes = try encodeTxnPrepareRequest(alloc, request);
            defer alloc.free(bytes);
            var parsed = try parseTxnPrepareRequest(alloc, bytes);
            defer freeTxnPrepareRequest(alloc, &parsed);
            try std.testing.expectEqualDeep(&proofs, parsed.req.range_guards);
            try std.testing.expectEqualDeep(request.route_fence, parsed.route_fence);
            const prefix = "[\"range-prepare-v1\",";
            try std.testing.expect(std.mem.startsWith(u8, bytes, prefix));
            // Legacy readers reject the outer array; upgraded readers also
            // reject stripping its version marker while retaining guards.
            if (parseTxnPrepareRequest(alloc, bytes[prefix.len .. bytes.len - 1])) |value| {
                var unexpected = value;
                freeTxnPrepareRequest(alloc, &unexpected);
                return error.TestExpectedError;
            } else |err| if (err != error.InvalidTxnRequest) return err;
            const batch_bytes = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(alloc, .{ .transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 3 } }, .range_guards = &proofs });
            defer alloc.free(batch_bytes);
            var batch = try @import("antfly_local_sources").api_internal_batch.parseInternalBatchRequest(alloc, batch_bytes);
            defer batch.deinit(alloc);
            try std.testing.expectEqualDeep(&proofs, batch.req.range_guards);
            if (@import("antfly_local_sources").api_internal_batch.parseBatchRequest(alloc, batch_bytes)) |value| {
                var unexpected = value;
                unexpected.deinit(alloc);
                return error.TestExpectedError;
            } else |err| if (err != error.InvalidBatchRequest) return err;
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

const PrepareExtensions = struct {
    dag_domains: []const db_mod.types.DagDomainPrepare = &.{},
    commit_requires: ?db_mod.types.CommitRequires = null,
    normalized_graph_rows: bool = false,
    graph_writes: []const db_mod.types.GraphEdgeWrite = &.{},
    graph_deletes: []const db_mod.types.GraphEdgeDelete = &.{},
};

pub const TxnPrepareRequest = struct {
    trigger_batch_owner: ?*@import("antfly_local_sources").api_internal_batch.OwnedBatchRequest = null,
    extensions_owner: ?std.json.Parsed(PrepareExtensions) = null,
    route_fence: ?@import("../metadata/api.zig").CatalogRouteFence = null,
    range_guards_owner: ?std.json.Parsed([]const @import("antfly_local_sources").storage_range_protection.Proof) = null,
    txn_id: db_mod.types.TxnId,
    topology_epoch: u64 = 0,
    req: db_mod.types.TransactionIntentRequest,
    /// Internal parser ownership only; never serialized as a request field.
    integrity_commands_owner: ?std.json.Parsed([]const integrity_wire.Command) = null,
    prepared_domain_owner: ?@import("antfly_local_sources").api_internal_batch.DomainHandoff.Owned = null,
    relational_activation_owner: ?std.json.Parsed(integrity_activation.Command) = null,
    relational_retirement_owner: ?std.json.Parsed(integrity_retirement.Command) = null,
    relational_index_maintenance_owner: ?std.json.Parsed(@import("antfly_local_sources").storage_db_relational_index_maintenance_contract.Command) = null,
};

pub const TxnResolveRequest = contract.TxnResolveRequest;

const StatementFence = @import("antfly_local_sources").metadata_catalog_route_contract.CatalogRouteFence;
pub const DecisionReceipt = StatementFence.DecisionReceipt;
const StatementInstallAck = @import("../metadata/storage/statement_activation.zig").Ack;

const OwnerProof = @import("../metadata/storage/statement_activation.zig").OwnerProof;
const StatementSuccessorAck = @import("../metadata/storage/statement_activation.zig").Split.Installed;
const SplitFrozen = @import("../metadata/storage/statement_activation.zig").Split.Frozen;
const SplitRetired = @import("../metadata/storage/statement_activation.zig").Split.Retirement.Reply;
const CopyProof = @import("../metadata/storage/statement_activation.zig").Split.CopyProof;
pub const ParentReply = union(enum) { frozen: SplitFrozen, moved: OwnerProof, advanced: CopyProof, retired: SplitRetired };

// Logical times are non-exhaustive enums. Encode their integer values
// explicitly and keep the largest signed proof within the 1 KiB RPC cap.
const FrozenWire = struct {
    lineage: [16]u8,
    incarnation: [16]u8,
    term: u64,
    index: u64,
    last: u128,
    closed: u128,
    plan: [32]u8,
    bounds: [32]u8,
    copy: [32]u8,
    signature: [64]u8,

    fn encode(proof: SplitFrozen) !FrozenWire {
        const p = proof.progress;
        const seal = p.seal orelse return error.InvalidInstallRequest;
        try seal.validate();
        return .{
            .lineage = p.owner.lineage,
            .incarnation = p.owner.incarnation,
            .term = p.position.term,
            .index = p.position.index,
            .last = @backingInt(p.last),
            .closed = @backingInt(p.closed),
            .plan = seal.plan,
            .bounds = seal.bounds,
            .copy = seal.copy,
            .signature = proof.signature,
        };
    }

    fn decode(self: FrozenWire) !SplitFrozen {
        const proof = SplitFrozen{ .progress = .{
            .owner = .{ .lineage = self.lineage, .incarnation = self.incarnation },
            .position = .{ .term = self.term, .index = self.index },
            .last = @fromBackingInt(self.last),
            .closed = @fromBackingInt(self.closed),
            .seal = .{ .plan = self.plan, .bounds = self.bounds, .copy = self.copy },
        }, .signature = self.signature };
        try proof.progress.seal.?.validate();
        return proof;
    }
};

pub const InstallationReply = union(enum) {
    merge_page: []const u8,
    installed: StatementInstallAck,
    owner: OwnerProof,
    successor: StatementSuccessorAck,
    frozen: FrozenWire,
    mounted_frozen: struct { proof: FrozenWire, prefix_hash: [32]u8 },
    copy: CopyProof,
    advanced: CopyProof,
    moved: OwnerProof,
    retired: SplitRetired,

    fn frozenReply(proof: SplitFrozen) !@This() {
        const wire = try FrozenWire.encode(proof);
        if (proof.prefix_hash) |hash| {
            if (std.mem.allEqual(u8, &hash, 0)) return error.InvalidInstallRequest;
            return .{ .mounted_frozen = .{ .proof = wire, .prefix_hash = hash } };
        }
        return .{ .frozen = wire };
    }

    fn parentReply(self: @This(), retire: bool) !ParentReply {
        return switch (self) {
            .mounted_frozen => |wire| blk: {
                if (retire or std.mem.allEqual(u8, &wire.prefix_hash, 0)) return error.InvalidInstallRequest;
                var proof = try wire.proof.decode();
                proof.prefix_hash = wire.prefix_hash;
                break :blk .{ .frozen = proof };
            },
            .frozen => |wire| if (!retire) .{ .frozen = try wire.decode() } else error.InvalidInstallRequest,
            .advanced => |proof| if (!retire) .{ .advanced = proof } else error.InvalidInstallRequest,
            .moved => |proof| if (!retire) .{ .moved = proof } else error.InvalidInstallRequest,
            .retired => |proof| if (retire) .{ .retired = proof } else error.InvalidInstallRequest,
            else => error.InvalidInstallRequest,
        };
    }
};

pub const MergePageRead = struct {
    index: u64,
    copy: [32]u8,
    after_base64: []const u8 = "",

    pub fn cursor(self: @This(), a: std.mem.Allocator) !?[]const u8 {
        if (self.index == 0 or std.mem.allEqual(u8, &self.copy, 0)) return error.InvalidInstallRequest;
        if (self.after_base64.len == 0) return null;
        const decoder = std.base64.standard.Decoder;
        const len = decoder.calcSizeForSlice(self.after_base64) catch return error.InvalidInstallRequest;
        if (len == 0 or len > 4 * 1024 * 1024) return error.InvalidInstallRequest;
        const raw = try a.alloc(u8, len);
        errdefer a.free(raw);
        decoder.decode(raw, self.after_base64) catch return error.InvalidInstallRequest;
        return raw;
    }
};

pub const StatementInstaller = struct {
    merge_page: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64, [32]u8, u64, MergePageRead) anyerror![]const u8 = null,
    copy: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64, [32]u8, u64) anyerror!CopyProof = null,
    parent: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64, [32]u8, u64, bool) anyerror!ParentReply = null,
    successor: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64, [32]u8, u64) anyerror!StatementSuccessorAck = null,
    barrier: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64, [32]u8, u64) anyerror!OwnerProof = null,
    inspect: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64, [32]u8, u64, bool) anyerror!OwnerProof = null,
    ptr: *anyopaque,
    install: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, u64, [32]u8, u64) anyerror!StatementInstallAck,
    // The data runtime owns these callbacks. Only the owning module can
    // translate its Zig error numbers to the shared runtime status codes.
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(struct {
        merge_page: @FieldType(StatementInstaller, "merge_page"),
        copy: @FieldType(StatementInstaller, "copy"),
        parent: @FieldType(StatementInstaller, "parent"),
        successor: @FieldType(StatementInstaller, "successor"),
        barrier: @FieldType(StatementInstaller, "barrier"),
        inspect: @FieldType(StatementInstaller, "inspect"),
        install: @FieldType(StatementInstaller, "install"),
    });
};

/// The request identifies durable metadata. It never supplies the
/// placement, predecessor, signing key or a purported Raft position.
const StatementInstallRequest = struct {
    merge_page: ?MergePageRead = null,
    // Older parents only release a seal. They must reject this request
    // instead of signing before the source restores its raw range.
    barrier: bool = false,
    copy: bool = false,
    parent: ?enum { freeze, restore_and_retire } = null,
    successor: bool = false,
    drain: bool = false,
    inspect: bool = false,
    group: u64,
    table: []const u8,
    table_id: u64,
    digest: [32]u8,

    fn validate(self: @This(), group_id: u64, table_name: []const u8) !void {
        if (self.merge_page != null and (self.barrier or self.copy or self.parent != null or self.successor or self.inspect or self.drain))
            return error.InvalidInstallRequest;
        if (self.barrier and (self.copy or self.parent != null or self.successor or self.inspect or self.drain)) return error.InvalidInstallRequest;
        if (self.copy and (self.parent != null or self.successor or self.inspect or self.drain)) return error.InvalidInstallRequest;
        if (self.parent != null and (self.successor or self.inspect or self.drain)) return error.InvalidInstallRequest;
        if ((self.drain and !self.inspect) or (self.successor and self.inspect)) return error.InvalidInstallRequest;
        if (group_id == 0 or self.group != group_id or self.table_id == 0 or
            std.mem.allEqual(u8, &self.digest, 0) or !std.mem.eql(u8, self.table, table_name) or
            table_name.len == 0 or table_name.len > 1024 or std.mem.eql(u8, table_name, ".") or std.mem.eql(u8, table_name, "..") or
            std.mem.indexOfAny(u8, table_name, "/\\?#%") != null) return error.InvalidInstallRequest;
        for (table_name) |byte| if (byte <= 0x20 or byte == 0x7f) return error.InvalidInstallRequest;
    }
};

pub fn installStatement(installer: StatementInstaller, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, body: []const u8, deadline_ns: u64) !InstallationReply {
    if (body.len > contract.max_merge_page_request_bytes) return error.InvalidInstallRequest;
    const parsed = std.json.parseFromSlice(StatementInstallRequest, alloc, body, .{}) catch return error.InvalidInstallRequest;
    defer parsed.deinit();
    try parsed.value.validate(group_id, table_name);
    _ = try remainingDeadlineTimeoutMs(deadline_ns);
    if (parsed.value.merge_page) |page| {
        const handle = installer.merge_page orelse return error.InvalidInstallRequest;
        const raw = try StatementInstaller.Boundary.call("merge_page", installer.boundary_dispatch, handle, .{ installer.ptr, alloc, group_id, table_name, parsed.value.table_id, parsed.value.digest, deadline_ns, page });
        defer alloc.free(raw);
        const encoder = std.base64.standard.Encoder;
        const len = encoder.calcSize(raw.len);
        if (len + 32 > contract.max_merge_page_reply_bytes) return error.InvalidInstallRequest;
        const encoded = try alloc.alloc(u8, len);
        return .{ .merge_page = encoder.encode(encoded, raw) };
    }
    if (body.len > 4096) return error.InvalidInstallRequest;
    if (parsed.value.barrier) {
        const barrier = installer.barrier orelse return error.InvalidInstallRequest;
        return .{ .owner = try StatementInstaller.Boundary.call("barrier", installer.boundary_dispatch, barrier, .{ installer.ptr, alloc, group_id, table_name, parsed.value.table_id, parsed.value.digest, deadline_ns }) };
    }
    if (parsed.value.copy) {
        const inspect = installer.copy orelse return error.InvalidInstallRequest;
        return .{ .copy = try StatementInstaller.Boundary.call("copy", installer.boundary_dispatch, inspect, .{ installer.ptr, alloc, group_id, table_name, parsed.value.table_id, parsed.value.digest, deadline_ns }) };
    }
    if (parsed.value.parent) |action| {
        const handle = installer.parent orelse return error.InvalidInstallRequest;
        const reply = try StatementInstaller.Boundary.call("parent", installer.boundary_dispatch, handle, .{ installer.ptr, alloc, group_id, table_name, parsed.value.table_id, parsed.value.digest, deadline_ns, action == .restore_and_retire });
        return switch (reply) {
            .frozen => |proof| if (action == .freeze) try InstallationReply.frozenReply(proof) else error.InvalidInstallRequest,
            .advanced => |proof| if (action == .freeze) .{ .advanced = proof } else error.InvalidInstallRequest,
            .moved => |proof| if (action == .freeze) .{ .moved = proof } else error.InvalidInstallRequest,
            .retired => |proof| if (action == .restore_and_retire) .{ .retired = proof } else error.InvalidInstallRequest,
        };
    }
    if (parsed.value.successor) {
        const deliver = installer.successor orelse return error.InvalidInstallRequest;
        const ack = try StatementInstaller.Boundary.call("successor", installer.boundary_dispatch, deliver, .{ installer.ptr, alloc, group_id, table_name, parsed.value.table_id, parsed.value.digest, deadline_ns });
        if (ack.mounted.group != group_id) return error.InvalidTimelineOwner;
        return .{ .successor = ack };
    }
    if (parsed.value.inspect) {
        const inspect = installer.inspect orelse return error.InvalidInstallRequest;
        return .{ .owner = try StatementInstaller.Boundary.call("inspect", installer.boundary_dispatch, inspect, .{ installer.ptr, alloc, group_id, table_name, parsed.value.table_id, parsed.value.digest, deadline_ns, parsed.value.drain }) };
    }
    return .{ .installed = try StatementInstaller.Boundary.call("install", installer.boundary_dispatch, installer.install, .{ installer.ptr, alloc, group_id, table_name, parsed.value.table_id, parsed.value.digest, deadline_ns }) };
}

/// The activation owner checks this receipt against the exact preparation
/// and range signing identity before accepting it.
pub fn fetchStatementInstall(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, table_id: u64, digest: [32]u8, deadline_ns: u64) !StatementInstallAck {
    const reply = try fetchInstallationReply(client, base_uri, group_id, table_name, table_id, digest, deadline_ns, .installed);
    return if (reply == .installed) reply.installed else error.InvalidInstallRequest;
}

pub fn fetchStatementCopy(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, table_id: u64, digest: [32]u8, deadline_ns: u64) !CopyProof {
    const reply = try fetchInstallationReply(client, base_uri, group_id, table_name, table_id, digest, deadline_ns, .copy);
    if (reply != .copy) return error.InvalidInstallRequest;
    return reply.copy;
}

pub fn fetchStatementBarrier(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, table_id: u64, nonce: [32]u8, deadline_ns: u64) !OwnerProof {
    const reply = try fetchInstallationReply(client, base_uri, group_id, table_name, table_id, nonce, deadline_ns, .barrier);
    return if (reply == .owner) reply.owner else error.InvalidInstallRequest;
}

pub fn fetchStatementOwner(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, table_id: u64, digest: [32]u8, deadline_ns: u64, drain: bool) !OwnerProof {
    const reply = try fetchInstallationReply(client, base_uri, group_id, table_name, table_id, digest, deadline_ns, if (drain) .drain else .inspect);
    return if (reply == .owner) reply.owner else error.InvalidInstallRequest;
}

/// The metadata owner verifies the returned mounted identity and signature
/// against the pending split decision before publishing the new cover.
pub fn fetchStatementSuccessor(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, table_id: u64, digest: [32]u8, deadline_ns: u64) !StatementSuccessorAck {
    const reply = try fetchInstallationReply(client, base_uri, group_id, table_name, table_id, digest, deadline_ns, .successor);
    if (reply != .successor or reply.successor.mounted.group != group_id) return error.InvalidInstallRequest;
    return reply.successor;
}

/// The metadata leader verifies the signed proof against the selected
/// parent slot. The endpoint accepts identifiers only, never a peer plan.
pub fn fetchMergePage(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group: u64, name: []const u8, table: u64, digest: [32]u8, deadline: u64, page: MergePageRead) ![]u8 {
    const a = client.alloc;
    const req = StatementInstallRequest{ .group = group, .table = name, .table_id = table, .digest = digest, .merge_page = page };
    try req.validate(group, name);
    const body = try std.json.Stringify.valueAlloc(a, req, .{ .emit_null_optional_fields = false });
    defer a.free(body);
    if (body.len > contract.max_merge_page_request_bytes) return error.InvalidInstallRequest;
    var response = try client.fetchStatementMergePage(base_uri, group, name, body, try remainingDeadlineTimeoutMs(deadline));
    defer response.deinit(a);
    if (response.body.len > contract.max_merge_page_reply_bytes) return error.InvalidInstallRequest;
    const parsed = try std.json.parseFromSlice(InstallationReply, a, response.body, .{});
    defer parsed.deinit();
    if (parsed.value != .merge_page) return error.InvalidInstallRequest;
    const encoded = parsed.value.merge_page;
    const decoder = std.base64.standard.Decoder;
    const raw = try a.alloc(u8, decoder.calcSizeForSlice(encoded) catch return error.InvalidInstallRequest);
    errdefer a.free(raw);
    decoder.decode(raw, encoded) catch return error.InvalidInstallRequest;
    _ = try remainingDeadlineTimeoutMs(deadline);
    return raw;
}

pub fn fetchStatementParent(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, table_id: u64, digest: [32]u8, deadline_ns: u64, retire: bool) !ParentReply {
    const reply = try fetchInstallationReply(client, base_uri, group_id, table_name, table_id, digest, deadline_ns, if (retire) .retire else .freeze);
    return reply.parentReply(retire);
}

fn fetchInstallationReply(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, table_id: u64, digest: [32]u8, deadline_ns: u64, mode: enum { installed, inspect, drain, successor, freeze, retire, copy, barrier }) !InstallationReply {
    const request = StatementInstallRequest{
        .parent = switch (mode) {
            .freeze => .freeze,
            .retire => .restore_and_retire,
            else => null,
        },
        .barrier = mode == .barrier,
        .copy = mode == .copy,
        .inspect = mode == .inspect or mode == .drain,
        .drain = mode == .drain,
        .successor = mode == .successor,
        .group = group_id,
        .table = table_name,
        .table_id = table_id,
        .digest = digest,
    };
    try request.validate(group_id, table_name);
    // Omit the new field on existing calls so an older strict decoder can
    // finish pending installations during a rolling upgrade.
    const body = try std.json.Stringify.valueAlloc(client.alloc, .{
        .barrier = if (request.barrier) @as(?bool, true) else null,
        .copy = if (request.copy) @as(?bool, true) else null,
        .inspect = request.inspect,
        .drain = request.drain,
        .successor = if (request.successor) @as(?bool, true) else null,
        .parent = request.parent,
        .group = group_id,
        .table = table_name,
        .table_id = table_id,
        .digest = digest,
    }, .{ .emit_null_optional_fields = false });
    defer client.alloc.free(body);
    if (body.len > 4096) return error.InvalidInstallRequest;
    var response = try client.fetchGroupStatementInstall(base_uri, group_id, table_name, body, try remainingDeadlineTimeoutMs(deadline_ns));
    defer response.deinit(client.alloc);
    const reply_limit: usize = if (mode == .freeze or mode == .successor) contract.max_split_install_reply_bytes else 1024;
    if (response.body.len > reply_limit) return error.InvalidInstallRequest;
    const parsed = try std.json.parseFromSlice(InstallationReply, client.alloc, response.body, .{});
    defer parsed.deinit();
    _ = try remainingDeadlineTimeoutMs(deadline_ns);
    return parsed.value;
}

const StatementResult = @import("kernel_owner_abi").StatementParticipantResult;

/// Only a live leader read-index callback may supply a participant observation.
/// The callback must revalidate the supplied catalog fence at the read boundary.
pub const StatementParticipantReader = struct {
    handoff: ?DecisionHandoff = null,
    // Advisory clock sample only. Never authorizes a participant decision.
    assignment: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, StatementFence, u64, db_mod.types.CancellationToken) anyerror!u128 = null,
    ptr: *anyopaque,
    read: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, [16]u8, StatementFence, u64) anyerror!StatementResult,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(struct {
        assignment: @FieldType(StatementParticipantReader, "assignment"),
        read: @FieldType(StatementParticipantReader, "read"),
    });
};

// No transaction identifier is needed to sample the durable clock. A
// response belongs to one route and cannot act as a decision or receipt.
const StatementClockRequest = struct {
    table: []const u8,
    fence: StatementFence,

    fn validate(self: @This(), group_id: u64, table_name: []const u8) !void {
        if (!std.mem.eql(u8, self.table, table_name) or table_name.len == 0 or
            std.mem.eql(u8, table_name, ".") or std.mem.eql(u8, table_name, "..") or
            std.mem.indexOfAny(u8, table_name, "/\\?#%") != null or
            self.fence.route.group_id != group_id or self.fence.statement_timeline == null)
            return error.InvalidParticipantRequest;
        for (table_name) |byte| if (byte <= 0x20 or byte == 0x7f) return error.InvalidParticipantRequest;
        if (comptime @hasField(@TypeOf(self.fence.route), "execution")) {
            if (self.fence.route.execution != .replicated) return error.InvalidParticipantRequest;
        }
        self.fence.validate() catch return error.InvalidParticipantRequest;
    }
};

pub const StatementClockResponse = struct {
    request_digest: [64]u8,
    row_since: [16]u8,

    fn decode(self: @This(), body: []const u8) !u128 {
        if (!std.mem.eql(u8, &self.request_digest, &participantRequestDigest(body))) return error.InvalidParticipantResponse;
        const at = std.mem.readInt(u128, &self.row_since, .big);
        if (at == 0 or at == std.math.maxInt(u128)) return error.InvalidParticipantResponse;
        return at;
    }
};

pub fn readStatementClock(reader: StatementParticipantReader, alloc: std.mem.Allocator, group: u64, table: []const u8, body: []const u8, deadline: u64, cancellation: db_mod.types.CancellationToken) !StatementClockResponse {
    try cancellation.check();
    if (body.len > 16384) return error.InvalidParticipantRequest;
    const parsed = std.json.parseFromSlice(StatementClockRequest, alloc, body, .{}) catch return error.InvalidParticipantRequest;
    defer parsed.deinit();
    try parsed.value.validate(group, table);
    _ = try remainingDeadlineTimeoutMs(deadline);
    const sample = reader.assignment orelse return error.ReadUnavailable;
    try cancellation.check();
    const at = try StatementParticipantReader.Boundary.call("assignment", reader.boundary_dispatch, sample, .{ reader.ptr, alloc, table, parsed.value.fence, deadline, cancellation });
    try cancellation.check();
    _ = try remainingDeadlineTimeoutMs(deadline);
    var result = StatementClockResponse{ .request_digest = participantRequestDigest(body), .row_since = undefined };
    std.mem.writeInt(u128, &result.row_since, at, .big);
    _ = try result.decode(body);
    return result;
}

pub fn fetchStatementClock(client: *http_client_mod.ApiHttpClient, uri: []const u8, table: []const u8, fence: StatementFence, deadline: u64, cancellation: db_mod.types.CancellationToken) !u128 {
    const group = fence.route.group_id;
    try cancellation.check();
    const request = StatementClockRequest{ .table = table, .fence = fence };
    try request.validate(group, table);
    const body = try std.json.Stringify.valueAlloc(client.alloc, request, .{});
    defer client.alloc.free(body);
    var response = try client.fetchGroupStatementClock(uri, group, table, body, try remainingDeadlineTimeoutMs(deadline), cancellation);
    defer response.deinit(client.alloc);
    const parsed = try std.json.parseFromSlice(StatementClockResponse, client.alloc, response.body, .{});
    defer parsed.deinit();
    try cancellation.check();
    _ = try remainingDeadlineTimeoutMs(deadline);
    return parsed.value.decode(body);
}

// Distinct from legacy status even if a peer ignores the version header.
const StatementParticipantRequest = struct {
    table: []const u8,
    participant_id_hex: [32]u8,
    fence: StatementFence,

    fn validate(self: @This(), group_id: u64, table_name: []const u8) ![16]u8 {
        try (StatementClockRequest{ .table = self.table, .fence = self.fence }).validate(group_id, table_name);
        var id: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&id, &self.participant_id_hex) catch return error.InvalidParticipantRequest;
        if (!std.mem.eql(u8, &self.participant_id_hex, &std.fmt.bytesToHex(id, .lower))) return error.InvalidParticipantRequest;
        return id;
    }
};

fn participantRequestDigest(body: []const u8) [64]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(body, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

// Separate operation from participant observation. A version-1 status
// reply can never authorize skipping follower delivery. Only the durable
// coordinator may accept and it must re-read the exact committed roster.
const HandoffRequest = struct {
    coordinator: StatementParticipantRequest,
    version: u64,
    groups: []const u64,

    fn validate(self: @This(), group: u64, table: []const u8) ![16]u8 {
        if (self.version == 0 or self.groups.len < 2 or self.groups.len > 64 or self.groups[0] != group)
            return error.InvalidParticipantRequest;
        for (self.groups, 0..) |id, index| {
            if (id == 0 or std.mem.indexOfScalar(u64, self.groups[0..index], id) != null) return error.InvalidParticipantRequest;
        }
        return self.coordinator.validate(group, table);
    }
};

pub const HandoffReceipt = struct {
    request_digest: [64]u8,
    logical: [16]u8,

    fn decode(self: @This(), body: []const u8) !u128 {
        if (!std.mem.eql(u8, &self.request_digest, &participantRequestDigest(body))) return error.InvalidParticipantResponse;
        const instant = std.mem.readInt(u128, &self.logical, .big);
        if (instant == 0 or instant == std.math.maxInt(u128)) return error.InvalidParticipantResponse;
        return instant;
    }
};

pub fn acceptDecisionHandoff(port: DecisionHandoff, alloc: std.mem.Allocator, group: u64, table: []const u8, body: []const u8, deadline: u64) !HandoffReceipt {
    if (body.len > 16384) return error.InvalidParticipantRequest;
    const parsed = std.json.parseFromSlice(HandoffRequest, alloc, body, .{}) catch return error.InvalidParticipantRequest;
    defer parsed.deinit();
    const input = parsed.value;
    const id = try input.validate(group, table);
    _ = try remainingDeadlineTimeoutMs(deadline);
    const instant = try DecisionHandoff.Boundary.call("submit", port.boundary_dispatch, port.submit, .{ port.ptr, alloc, table, input.coordinator.fence, id, input.version, input.groups, deadline, db_mod.types.CancellationToken.none });
    // A timeout here means the owner accepted the work. Distinguish it
    // from admission failure without returning sensitive participant data.
    _ = remainingDeadlineTimeoutMs(deadline) catch |err| {
        if (StatementWriteTimer.trace) std.debug.print("statement_handoff side=owner stage=receipt group={} cause={s}\n", .{ group, @errorName(err) });
        return err;
    };
    var receipt: HandoffReceipt = .{ .request_digest = participantRequestDigest(body), .logical = undefined };
    std.mem.writeInt(u128, &receipt.logical, instant, .big);
    _ = try receipt.decode(body);
    return receipt;
}

pub const StatementParticipantResponse = struct {
    request_digest: [64]u8,
    phase: u32,
    ordinal: u32,
    count: u32,
    certified: u32,
    retired: u32,
    groups: [64]u64,
    timestamp: u64,
    created_at: u64,
    logical_hex: [32]u8,

    fn decode(self: @This(), group_id: u64, body: []const u8) !StatementResult {
        if (!std.mem.eql(u8, &self.request_digest, &participantRequestDigest(body)) or self.certified > 1 or
            self.count > self.groups.len) return error.InvalidParticipantResponse;
        var result: StatementResult = .{
            .phase = @fromBackingInt(@intCast(self.phase)),
            .ordinal = self.ordinal,
            .count = self.count,
            .certified = self.certified,
            .retired = self.retired,
            .groups = self.groups,
            .timestamp = self.timestamp,
            .created_at = self.created_at,
        };
        if ((result.phase == .begun or result.phase == .prepared) and result.created_at == 0) return error.InvalidParticipantResponse;
        _ = std.fmt.hexToBytes(&result.logical, &self.logical_hex) catch return error.InvalidParticipantResponse;
        result.validate(group_id) catch return error.InvalidParticipantResponse;
        return result;
    }
};

pub fn readStatementParticipant(reader: StatementParticipantReader, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, body: []const u8, deadline_ns: u64) !StatementParticipantResponse {
    const parsed = std.json.parseFromSlice(StatementParticipantRequest, alloc, body, .{}) catch return error.InvalidParticipantRequest;
    defer parsed.deinit();
    const id = try parsed.value.validate(group_id, table_name);
    _ = try remainingDeadlineTimeoutMs(deadline_ns);
    const result = try StatementParticipantReader.Boundary.call("read", reader.boundary_dispatch, reader.read, .{ reader.ptr, alloc, group_id, table_name, id, parsed.value.fence, deadline_ns });
    _ = try remainingDeadlineTimeoutMs(deadline_ns);
    const response: StatementParticipantResponse = .{
        .request_digest = participantRequestDigest(body),
        .phase = @backingInt(result.phase),
        .ordinal = result.ordinal,
        .count = result.count,
        .certified = result.certified,
        .retired = result.retired,
        .groups = result.groups,
        .timestamp = result.timestamp,
        .created_at = result.created_at,
        .logical_hex = std.fmt.bytesToHex(result.logical, .lower),
    };
    _ = try response.decode(group_id, body);
    return response;
}

pub fn forwardDecisionHandoff(client: *http_client_mod.ApiHttpClient, uri: []const u8, table: []const u8, fence: StatementFence, id: [16]u8, version: u64, groups: []const u64, deadline: u64) !u128 {
    const group = fence.route.group_id;
    const request: HandoffRequest = .{ .coordinator = .{ .table = table, .participant_id_hex = std.fmt.bytesToHex(id, .lower), .fence = fence }, .version = version, .groups = groups };
    _ = try request.validate(group, table);
    const body = try std.json.Stringify.valueAlloc(client.alloc, request, .{});
    defer client.alloc.free(body);
    var response = try client.submitGroupStatementHandoff(uri, group, table, body, try remainingDeadlineTimeoutMs(deadline));
    defer response.deinit(client.alloc);
    const parsed = try std.json.parseFromSlice(HandoffReceipt, client.alloc, response.body, .{});
    defer parsed.deinit();
    _ = try remainingDeadlineTimeoutMs(deadline);
    return parsed.value.decode(body);
}

pub fn fetchStatementParticipant(client: *http_client_mod.ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, txn_id: [16]u8, fence: StatementFence, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !StatementResult {
    try cancellation.check();
    const request: StatementParticipantRequest = .{ .table = table_name, .participant_id_hex = std.fmt.bytesToHex(txn_id, .lower), .fence = fence };
    _ = try request.validate(group_id, table_name);
    const body = try std.json.Stringify.valueAlloc(client.alloc, request, .{});
    defer client.alloc.free(body);
    var response = try client.fetchGroupStatementParticipant(base_uri, group_id, table_name, body, try remainingDeadlineTimeoutMs(deadline_ns), cancellation);
    defer response.deinit(client.alloc);
    try cancellation.check();
    const parsed = try std.json.parseFromSlice(StatementParticipantResponse, client.alloc, response.body, .{});
    defer parsed.deinit();
    const result = try parsed.value.decode(group_id, body);
    _ = try remainingDeadlineTimeoutMs(deadline_ns);
    return result;
}

test "retained read client search cohort only resamples a busy statement participant" {
    try http_client_mod.expectStatementParticipantBusyForTest();
}

fn statementReadbackFixture(epoch: u64) !StatementParticipantRequest {
    const incarnation: [32]u8 = @splat('a');
    const Timeline = @typeInfo(@FieldType(StatementFence, "statement_timeline")).optional.child;
    return .{
        .table = "docs",
        .participant_id_hex = @splat('f'),
        .fence = .{
            .metadata_group_id = 1,
            .metadata_incarnation = incarnation,
            .catalog_revision = 2,
            .table_id = 3,
            .topology_epoch = 4,
            .statement_timeline = try Timeline.derive(incarnation, 3, epoch),
            .route = .{ .group_id = 6, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 6, .range_id = 6 } },
        },
    };
}

// Taking a distinct dispatch address forces the same checked call used when
// the HTTP kernel and the data owner are in different compilation units.
fn testOwnerDispatch(comptime Owner: type) Owner.Boundary.Dispatch {
    const abi = @import("kernel_abi.zig");
    return struct {
        fn dispatch(call_contract: *const abi.native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) abi.Status {
            return Owner.Boundary.local_dispatch(call_contract, callback, args, output);
        }
    }.dispatch;
}

test "retained read client search cohort transports statement failures through the owner's checked callback" {
    const abi = @import("kernel_abi.zig");
    const Owner = struct {
        failure: anyerror,
        calls: usize = 0,

        fn install(raw: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: u64, _: [32]u8, _: u64) anyerror!StatementInstallAck {
            const owner: *@This() = @ptrCast(@alignCast(raw));
            owner.calls += 1;
            return owner.failure;
        }

        fn reject(_: *const abi.native_abi.CallContract, _: *const anyopaque, _: *const anyopaque, _: ?*anyopaque) callconv(.c) abi.Status {
            return abi.statusFromError(error.InvalidArgument);
        }
    };
    const a = std.testing.allocator;
    const body = try std.json.Stringify.valueAlloc(a, StatementInstallRequest{ .group = 3, .table = "docs", .table_id = 7, .digest = @splat(1) }, .{});
    defer a.free(body);
    var owner = Owner{ .failure = error.NotLeader };
    const deadline = platform_time.monotonicNs() + std.time.ns_per_s;
    var installer = StatementInstaller{ .ptr = &owner, .install = Owner.install, .boundary_dispatch = Owner.reject };
    try std.testing.expectError(error.InvalidArgument, installStatement(installer, a, 3, "docs", body, deadline));
    try std.testing.expectEqual(0, owner.calls);

    installer.boundary_dispatch = testOwnerDispatch(StatementInstaller);
    const failures = [_]anyerror{ error.NotLeader, error.ReadUnavailable, error.InvalidTableTransitionFence, error.ShardWorkChanged, error.Cancelled, error.Timeout };
    for (failures) |failure| {
        owner.failure = failure;
        try std.testing.expectError(failure, installStatement(installer, a, 3, "docs", body, deadline));
    }
    try std.testing.expectEqual(failures.len, owner.calls);
}

test "retained read client search cohort samples committed row clocks only on the bound maintenance route" {
    const a = std.testing.allocator;
    const req = try statementReadbackFixture(1);
    const body = try std.json.Stringify.valueAlloc(a, StatementClockRequest{ .table = req.table, .fence = req.fence }, .{});
    defer a.free(body);
    const Clock = struct {
        calls: usize = 0,
        mismatched: bool = false,
        cancel: std.atomic.Value(bool) = .init(false),
        cancel_during: bool = false,
        cancel_inside: bool = false,

        fn read(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: [16]u8, _: StatementFence, _: u64) anyerror!StatementResult {
            return error.UnexpectedParticipantRead;
        }

        fn sample(ptr: *anyopaque, _: std.mem.Allocator, name: []const u8, fence: StatementFence, until: u64, cancellation: db_mod.types.CancellationToken) anyerror!u128 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", name);
            try std.testing.expectEqual(6, fence.route.group_id);
            try std.testing.expect(until > platform_time.monotonicNs());
            self.calls += 1;
            try cancellation.check();
            if (self.cancel_inside) {
                self.cancel.store(true, .release);
                try std.testing.expectError(error.Canceled, cancellation.check());
            }
            return (@as(u128, 123) << 64) + 7;
        }

        fn reader(self: *@This()) StatementParticipantReader {
            return .{ .ptr = self, .read = read, .assignment = sample, .boundary_dispatch = testOwnerDispatch(StatementParticipantReader) };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) anyerror!http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const Client = http_client_mod.ApiHttpClient;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/groups/6/tables/docs/txn-status"));
            try std.testing.expectEqualStrings(Client.statement_clock_version, request.header(Client.statement_participant_header).?);
            const budget = try std.fmt.parseUnsigned(u32, request.header(contract.status_remaining_ms_header).?, 10);
            try std.testing.expect(budget > 0 and budget < request.timeout_ms.?);
            try std.testing.expectEqual(@as(usize, 1024), request.max_response_bytes.?);
            const until = platform_time.monotonicNs() +| @as(u64, budget) * std.time.ns_per_ms;
            var response = try readStatementClock(self.reader(), alloc, 6, "docs", request.body, until, .none);
            if (self.mismatched) response.request_digest[0] ^= 1;
            if (self.cancel_during) self.cancel.store(true, .release);
            return .{ .status = 200, .body = try std.json.Stringify.valueAlloc(alloc, response, .{}) };
        }
    };
    var clock: Clock = .{};
    var client = http_client_mod.ApiHttpClient.init(a, .{ .ptr = &clock, .vtable = &.{ .execute = Clock.execute } });
    const uri = "http://127.0.0.1:7777";
    const until = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    try std.testing.expectError(error.Unauthorized, fetchStatementClock(&client, uri, "docs", req.fence, until, .none));
    try std.testing.expectError(error.InvalidParticipantRequest, readStatementClock(clock.reader(), a, 6, "wrong", body, until, .none));
    try std.testing.expectError(error.InvalidParticipantRequest, readStatementClock(clock.reader(), a, 5, "docs", body, until, .none));
    try std.testing.expectError(error.InvalidParticipantRequest, readStatementParticipant(clock.reader(), a, 6, "docs", body, until));
    try std.testing.expectError(error.Timeout, readStatementClock(clock.reader(), a, 6, "docs", body, 0, .none));
    try std.testing.expectEqual(0, clock.calls);
    _ = client.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "test");
    try std.testing.expectEqual((@as(u128, 123) << 64) + 7, try fetchStatementClock(&client, uri, "docs", req.fence, until, .none));
    clock.mismatched = true;
    try std.testing.expectError(error.InvalidParticipantResponse, fetchStatementClock(&client, uri, "docs", req.fence, until, .none));
    clock.mismatched = false;
    clock.cancel_during = true;
    try std.testing.expectError(error.Canceled, fetchStatementClock(&client, uri, "docs", req.fence, until, .fromAtomic(&clock.cancel)));
    try std.testing.expectEqual(3, clock.calls);

    // Ingress can disconnect either side of a successful owner probe.
    const token = db_mod.types.CancellationToken.fromAtomic(&clock.cancel);
    try std.testing.expectError(error.Canceled, readStatementClock(clock.reader(), a, 6, "docs", body, until, token));
    try std.testing.expectEqual(3, clock.calls);
    clock.cancel.store(false, .release);
    clock.cancel_inside = true;
    try std.testing.expectError(error.Canceled, readStatementClock(clock.reader(), a, 6, "docs", body, until, token));
    try std.testing.expectEqual(4, clock.calls);
}

test "retained read client search cohort binds participant readback to transaction, table, destination and live deadline" {
    const a = std.testing.allocator;
    const Probe = struct {
        calls: usize = 0,

        fn read(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, table: []const u8, id: [16]u8, fence: StatementFence, deadline: u64) anyerror!StatementResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("docs", table);
            try std.testing.expectEqual(group_id, fence.route.group_id);
            try std.testing.expectEqual(@as([16]u8, @splat(0xff)), id);
            try std.testing.expect(deadline > platform_time.monotonicNs());
            var result: StatementResult = .{ .phase = .prepared, .ordinal = 1, .count = 2, .timestamp = 11, .created_at = 13 };
            result.groups[0] = 5;
            result.groups[1] = group_id;
            std.mem.writeInt(u128, &result.logical, 19, .big);
            return result;
        }
    };
    var probe: Probe = .{};
    const reader: StatementParticipantReader = .{ .ptr = &probe, .read = Probe.read, .boundary_dispatch = testOwnerDispatch(StatementParticipantReader) };
    const req = try statementReadbackFixture(1);
    const bytes = try std.json.Stringify.valueAlloc(a, req, .{});
    defer a.free(bytes);
    const deadline = platform_time.monotonicNs() + std.time.ns_per_s;
    const Handoff = struct {
        fn late(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: StatementFence, _: [16]u8, _: u64, _: []const u64, until: u64, _: db_mod.types.CancellationToken) !u128 {
            const calls: *usize = @ptrCast(@alignCast(raw));
            calls.* += 1;
            while (platform_time.monotonicNs() < until) platform_time.sleepNs(std.time.ns_per_ms);
            return 124;
        }

        fn lose(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: StatementFence, _: [16]u8, _: u64, _: []const u64, _: u64, _: db_mod.types.CancellationToken) !u128 {
            const calls: *usize = @ptrCast(@alignCast(raw));
            calls.* += 1;
            return error.Timeout;
        }

        fn submit(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, fence: StatementFence, id: [16]u8, version: u64, groups: []const u64, _: u64, _: db_mod.types.CancellationToken) !u128 {
            const calls: *usize = @ptrCast(@alignCast(raw));
            calls.* += 1;
            try std.testing.expectEqual(@as(u64, 6), fence.route.group_id);
            try std.testing.expectEqual(@as([16]u8, @splat(255)), id);
            try std.testing.expectEqual(@as(u64, 42), version);
            try std.testing.expectEqualSlices(u64, &.{ 6, 9 }, groups);
            return 123;
        }
    };
    var handoffs: usize = 0;
    const port: DecisionHandoff = .{ .ptr = &handoffs, .submit = Handoff.submit, .boundary_dispatch = testOwnerDispatch(DecisionHandoff) };
    const handoff: HandoffRequest = .{ .coordinator = req, .version = 42, .groups = &.{ 6, 9 } };
    const envelope = try std.json.Stringify.valueAlloc(a, handoff, .{});
    defer a.free(envelope);
    try std.testing.expectError(error.InvalidParticipantRequest, acceptDecisionHandoff(port, a, 6, "docs", bytes, deadline));
    try std.testing.expectError(error.InvalidParticipantRequest, readStatementParticipant(reader, a, 6, "docs", envelope, deadline));
    try std.testing.expectError(error.InvalidParticipantRequest, acceptDecisionHandoff(port, a, 7, "docs", envelope, deadline));
    try std.testing.expectError(error.InvalidParticipantRequest, acceptDecisionHandoff(port, a, 6, "other", envelope, deadline));
    try std.testing.expectError(error.Timeout, acceptDecisionHandoff(port, a, 6, "docs", envelope, 0));
    var duplicate = handoff;
    duplicate.groups = &.{ 6, 6 };
    try std.testing.expectError(error.InvalidParticipantRequest, duplicate.validate(6, "docs"));
    try std.testing.expectEqual(@as(usize, 0), handoffs);
    const accepted = try acceptDecisionHandoff(port, a, 6, "docs", envelope, deadline);
    try std.testing.expectEqual(@as(usize, 1), handoffs);
    try std.testing.expectEqual(@as(u128, 123), try accepted.decode(envelope));
    // A readback can prove the floor but cannot acknowledge the handoff.
    // Count dispatch and observation separately from the RPC checks above.
    var proof_calls: usize = 0;
    var floor: ?db_mod.types.StatementMinimum = null;
    const participants = [_]ParticipantTxn{
        .{ .table_name = "docs", .group_id = 6, .topology_epoch = 4, .route_fence = req.fence },
        .{ .table_name = "docs", .group_id = 9, .topology_epoch = 4 },
    };
    var options: ExecuteOptions = .{
        .decision_handoff = .{ .ptr = &proof_calls, .submit = Handoff.lose, .observe = Handoff.submit, .boundary_dispatch = testOwnerDispatch(DecisionHandoff) },
        .completion_context = .{ .batch_decision = &floor },
        .report_post_commit_failure = false,
    };
    try std.testing.expect(tryDecisionHandoff(a, options, &participants, @splat(255), 42, .propose) == .none);
    try std.testing.expectEqual(2, proof_calls);
    try std.testing.expectEqual(@as(u128, 123), floor.?.instant);
    floor = null;
    options.decision_handoff.?.observe = Handoff.lose;
    try std.testing.expect(tryDecisionHandoff(a, options, &participants, @splat(255), 42, .propose) == .none);
    try std.testing.expectEqual(4, proof_calls);
    try std.testing.expect(floor == null);
    options.decision_handoff.?.submit = Handoff.late;
    options.external_deadline_ns = platform_time.monotonicNs() + 2 * std.time.ns_per_ms;
    try std.testing.expect(tryDecisionHandoff(a, options, &participants, @splat(255), 42, .propose) == .none);
    try std.testing.expectEqual(5, proof_calls);
    try std.testing.expectEqual(@as(u128, 124), floor.?.instant);

    // A confirmed coordinator reply survives a dropped handoff AND
    // unavailable observations. Neither failure authorizes async delivery.
    floor = null;
    options.external_deadline_ns = null;
    options.decision_handoff.?.submit = Handoff.lose;
    var logical: [16]u8 = undefined;
    std.mem.writeInt(u128, &logical, 125, .big);
    const committed = DecisionReceipt.fromCommitted(req.fence, @splat(255), 42, &.{ 6, 9 }, logical).?;
    const payload = try std.json.Stringify.valueAlloc(a, .{ .decision_receipt = committed }, .{});
    defer a.free(payload);
    const response_ack = DecisionReceipt.readResponse(a, payload).?;
    try std.testing.expect(DecisionReceipt.readResponse(a, "{}") == null);
    try std.testing.expect(DecisionReceipt.readResponse(a, "invalid") == null);
    const forwarded = try std.json.Stringify.valueAlloc(a, .{
        .inserted = 0,
        .deleted = 0,
        .transformed = 0,
        .decision_receipt = committed,
    }, .{});
    defer a.free(forwarded);
    try std.testing.expectEqualDeep(response_ack, DecisionReceipt.readResponse(a, forwarded).?);
    var invalid = response_ack;
    invalid.logical_hex[0] = 'x';
    bindDecisionReceipt(options, &participants, @splat(255), 42, invalid);
    try std.testing.expect(floor == null);
    bindDecisionReceipt(options, &participants, @splat(255), 43, response_ack);
    bindDecisionReceipt(options, &participants, @splat(254), 42, response_ack);
    bindDecisionReceipt(options, participants[0..1], @splat(255), 42, response_ack);
    var wrong = participants;
    wrong[1].group_id = 10;
    bindDecisionReceipt(options, &wrong, @splat(255), 42, response_ack);
    wrong = participants;
    wrong[0].route_fence = (try statementReadbackFixture(2)).fence;
    bindDecisionReceipt(options, &wrong, @splat(255), 42, response_ack);
    try std.testing.expect(floor == null);
    bindDecisionReceipt(options, &participants, @splat(255), 42, response_ack);
    try std.testing.expectEqual(@as(u128, 125), floor.?.instant);
    try std.testing.expect(tryDecisionHandoff(a, options, &participants, @splat(255), 42, .propose) == .retirement);
    try std.testing.expectEqual(6, proof_calls);
    try std.testing.expectEqual(@as(u128, 125), floor.?.instant);
    try std.testing.expectError(error.InvalidParticipantResponse, accepted.decode(bytes));
    try std.testing.expectError(error.InvalidParticipantRequest, readStatementParticipant(reader, a, 5, "docs", bytes, deadline));
    try std.testing.expectError(error.InvalidParticipantRequest, readStatementParticipant(reader, a, 6, "other", bytes, deadline));
    try std.testing.expectError(error.Timeout, readStatementParticipant(reader, a, 6, "docs", bytes, 0));
    const response = try readStatementParticipant(reader, a, 6, "docs", bytes, deadline);
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    const wire = try std.json.Stringify.valueAlloc(a, response, .{});
    defer a.free(wire);
    const parsed = try std.json.parseFromSlice(StatementParticipantResponse, a, wire, .{});
    defer parsed.deinit();
    try std.testing.expect((try parsed.value.decode(6, bytes)).phase == .prepared);
    try std.testing.expectError(error.InvalidParticipantResponse, parsed.value.decode(5, bytes));
    var malformed = parsed.value;
    malformed.created_at = 0;
    try std.testing.expectError(error.InvalidParticipantResponse, malformed.decode(6, bytes));
    malformed = parsed.value;
    malformed.retired = 1;
    try std.testing.expectError(error.InvalidParticipantResponse, malformed.decode(6, bytes));
    malformed = parsed.value;
    malformed.certified = 1;
    try std.testing.expectError(error.InvalidParticipantResponse, malformed.decode(6, bytes));
    malformed = parsed.value;
    malformed.logical_hex = @splat('0');
    try std.testing.expectError(error.InvalidParticipantResponse, malformed.decode(6, bytes));
    try std.testing.expectError(error.InvalidParticipantResponse, parsed.value.decode(6, "other transaction"));
}

pub const TxnStatusResponse = struct {
    status: db_mod.types.TxnStatus,
};
pub const TxnStatusRequest = contract.TxnStatusRequest;

pub const TxnAcknowledgeRequest = struct {
    /// Receiver-local platform monotonic budget. Never serialized or replicated.
    admission_deadline_ns: ?u64 = null,
    route_fence: ?metadata_api.CatalogRouteFence = null,
    external_decision_owner: ?transactions_mod.ExternalDecisionOwner = null,
    txn_id: db_mod.types.TxnId,
    participant: []const u8,
    restore_staging_scope: ?[32]u8 = null,
    restore_staging_plan_id: ?[16]u8 = null,
};

pub const TxnAcknowledgeManyRequest = struct {
    /// Receiver-local platform monotonic budget. Never serialized or replicated.
    admission_deadline_ns: ?u64 = null,
    route_fence: ?metadata_api.CatalogRouteFence = null,
    external_decision_owner: ?transactions_mod.ExternalDecisionOwner = null,
    txn_id: db_mod.types.TxnId,
    participants: []const []const u8,
    restore_staging_scope: ?[32]u8 = null,
    restore_staging_plan_id: ?[16]u8 = null,
};

pub fn acknowledgeGroupLocalWithRequest(writes: table_writes.TableWriteSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeRequest, signal: db_mod.types.CancellationToken) !?void {
    const admission = DecisionRecoveryCancellation.init(req, signal);
    const cancellation = admission.token();
    try cancellation.check();
    if (req.route_fence) |route| {
        if (route.route.execution != .native_local or req.restore_staging_scope != null) return error.InvalidTxnRequest;
        const owner = req.external_decision_owner orelse return error.InvalidExternalDecisionOwner;
        try owner.validate();
        return writes.batchGroupLocalRouted(alloc, group_id, table_name, .{ .sync_level = .write, .transaction = .{ .acknowledge = .{ .txn_id = req.txn_id, .participant = req.participant, .external_decision_owner = owner } } }, admission.localFence(route));
    }
    if (req.external_decision_owner != null) return error.InvalidTxnRequest;
    try validateRestorePlan(req.restore_staging_scope, req.restore_staging_plan_id);
    if (req.restore_staging_scope != null) {
        if (req.restore_staging_plan_id == null) return error.InvalidTxnRequest;
        try cancellation.check();
        const result = try writes.batchGroupLocalWithCancellation(alloc, group_id, table_name, .{
            .restore_staging_scope = req.restore_staging_scope,
            .restore_staging_plan_id = req.restore_staging_plan_id,
            .sync_level = .write,
            .transaction = .{ .acknowledge = .{ .txn_id = req.txn_id, .participant = req.participant } },
        }, cancellation);
        try cancellation.check();
        return result;
    }
    // Prefer cancellable admission when the owner supports it. Older
    // providers may expose only the single-participant callback.
    if (writes.vtable.batch_group_local_with_cancellation != null) {
        const result = try writes.batchGroupLocalWithCancellation(alloc, group_id, table_name, .{
            .sync_level = .write,
            .transaction = .{ .acknowledge = .{ .txn_id = req.txn_id, .participant = req.participant } },
        }, cancellation);
        try cancellation.check();
        return result;
    }
    return writes.txnAcknowledgeGroupLocal(alloc, group_id, table_name, req.txn_id, req.participant);
}

fn validateAcknowledgementMany(req: TxnAcknowledgeManyRequest) !void {
    try validateRestorePlan(req.restore_staging_scope, req.restore_staging_plan_id);
    if (req.restore_staging_scope != null and req.restore_staging_plan_id == null) return error.InvalidTxnRequest;
    if (req.participants.len == 0 or req.participants.len > 64) return error.InvalidTxnRequest;
    for (req.participants) |participant| if (parseParticipantRef(participant) == null) return error.InvalidTxnRequest;
}

pub fn acknowledgeManyGroupLocalWithRequest(writes: table_writes.TableWriteSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeManyRequest, signal: db_mod.types.CancellationToken) !?void {
    const admission = DecisionRecoveryCancellation.init(req, signal);
    const cancellation = admission.token();
    try cancellation.check();
    try validateAcknowledgementMany(req);
    if (req.route_fence) |route| {
        if (route.route.execution != .native_local or req.restore_staging_scope != null) return error.InvalidTxnRequest;
        const owner = req.external_decision_owner orelse return error.InvalidExternalDecisionOwner;
        try owner.validate();
        return writes.batchGroupLocalRouted(alloc, group_id, table_name, .{ .sync_level = .write, .transaction = .{ .acknowledge_many = .{ .txn_id = req.txn_id, .participants = req.participants, .external_decision_owner = owner } } }, admission.localFence(route));
    }
    if (req.external_decision_owner != null) return error.InvalidTxnRequest;
    try cancellation.check();
    const result = try writes.batchGroupLocalWithCancellation(alloc, group_id, table_name, .{
        .restore_staging_scope = req.restore_staging_scope,
        .restore_staging_plan_id = req.restore_staging_plan_id,
        .sync_level = .write,
        .transaction = .{ .acknowledge_many = .{ .txn_id = req.txn_id, .participants = req.participants } },
    }, cancellation);
    try cancellation.check();
    return result;
}

/// Hidden owner resolution retains its authenticated descriptor lookup identity
/// through the canonical batch route. Ordinary transactions keep their existing
/// cancellation-aware participant callback and serving topology checks.
pub fn resolveGroupLocalWithRequest(writes: table_writes.TableWriteSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, signal: db_mod.types.CancellationToken) !?void {
    const admission = DecisionRecoveryCancellation.init(req, signal);
    const cancellation = admission.token();
    try validateRestorePlan(req.restore_staging_scope, req.restore_staging_plan_id);
    if (req.statement_abort_group != 0) {
        if (req.statement_abort_group == group_id or req.status != .aborted or req.commit_version == 0 or
            req.topology_epoch != 0 or req.restore_staging_scope != null or req.restore_staging_plan_id != null)
            return error.InvalidTxnRequest;
        if (comptime @hasField(TxnResolveRequest, "external_decision_owner")) {
            if (req.external_decision_owner != null or req.route_fence != null) return error.InvalidTxnRequest;
        }
    }
    if (req.restore_staging_scope != null or req.statement_abort_group != 0) {
        try cancellation.check();
        const result = try writes.batchGroupLocalWithCancellation(alloc, group_id, table_name, .{
            .restore_staging_scope = req.restore_staging_scope,
            .restore_staging_plan_id = req.restore_staging_plan_id,
            .sync_level = req.sync_level,
            .transaction = .{ .resolve = .{ .statement_abort_group = req.statement_abort_group, .txn_id = req.txn_id, .status = req.status, .commit_version = req.commit_version, .external_decision_owner = req.external_decision_owner } },
        }, cancellation);
        try cancellation.check();
        return result;
    }
    var bounded = req;
    bounded.admission_deadline_ns = admission.deadline_ns;
    if (req.route_fence) |route| bounded.route_fence = admission.localFence(route);
    return writes.txnResolveGroupLocalWithRequest(alloc, group_id, table_name, bounded, cancellation);
}

pub const TableCommitRequest = @import("antfly_local_sources").api_local_transaction_contract.TableCommitRequest;

pub const CommitConflict = @import("antfly_local_sources").api_local_transaction_contract.CommitConflict;

pub const ParticipantPhase = contract.ParticipantPhase;
pub const CommitOutcome = @import("antfly_local_sources").api_local_transaction_contract.CommitOutcome;
pub const commitVersion = @import("antfly_local_sources").api_local_transaction_contract.commitVersion;

pub const PreDecisionContext = @import("antfly_local_sources").api_local_transaction_contract.PreDecisionContext;

pub const pre_decision_server_response_reserve_ms = contract.pre_decision_server_response_reserve_ms;

pub const OwnedPrepare = @import("completion_participant.zig").OwnedPrepare;

const RequestContext = @import("antfly_local_sources").api_operation.RequestContext;

pub const ParticipantWorker = struct {
    owned_prepare: ?*const OwnedPrepare = null,
    /// Reviewed BEGIN/PREPARE transport retains explicit producer identity.
    supports_transaction_producers: bool = false,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        status_group_scoped: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnStatusRequest, deadline_ns: ?u64) anyerror!db_mod.types.TxnStatus = null,
        begin_group: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: TxnBeginRequest,
        ) anyerror!void,
        prepare_group: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: TxnPrepareRequest,
        ) anyerror!void,
        resolve_group: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: TxnResolveRequest,
        ) anyerror!void,
        status_group: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            txn_id: db_mod.types.TxnId,
        ) anyerror!db_mod.types.TxnStatus,
        acknowledge_group: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: TxnAcknowledgeRequest,
        ) anyerror!void = null,
        acknowledge_many_group: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeManyRequest) anyerror!void = null,
        acknowledge_committed: ?*const fn (*anyopaque, std.mem.Allocator, u64, []const u8, TxnAcknowledgeManyRequest, RequestContext) anyerror!void = null,
        resolve_group_with_cancellation: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: TxnResolveRequest,
            cancellation: db_mod.types.CancellationToken,
        ) anyerror!void = null,
        /// Post-decision recovery must not inherit client cancellation, but it
        /// must retain a hard operational bound. The absolute monotonic
        /// deadline is propagated through routing and transport rather than
        /// checked only between potentially blocking attempts.
        resolve_group_until: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: TxnResolveRequest,
            deadline_ns: u64,
            cancellation: db_mod.types.CancellationToken,
        ) anyerror!void = null,
        status_group_until: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            txn_id: db_mod.types.TxnId,
            deadline_ns: u64,
        ) anyerror!db_mod.types.TxnStatus = null,
    };

    pub fn beginGroup(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnBeginRequest) !void {
        if (req.document_revision_scope != null) {
            try requireDocumentRevisionBegin(req);
            if (req.route_fence.?.route.group_id != group_id) return error.InvalidTxnRequest;
        }
        if (req.source_producer != .unlabelled and !self.supports_transaction_producers) return error.ChangefeedCapabilityUnsupported;
        try self.vtable.begin_group(self.ptr, alloc, group_id, table_name, req);
    }

    pub fn prepareGroup(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnPrepareRequest) !void {
        if (req.req.publication_capture != null) {
            try requirePublicationPrepare(alloc, req);
            if (req.route_fence.?.route.group_id != group_id) return error.InvalidTxnRequest;
        }
        if (req.req.document_revision_handoff != null) {
            try requireDocumentRevisionPrepare(req);
            if (req.route_fence.?.route.group_id != group_id) return error.InvalidTxnRequest;
        }
        if ((req.req.completion_ordinary_producer or req.req.completion_legacy_producer) and !self.supports_transaction_producers) return error.ChangefeedCapabilityUnsupported;
        if (self.owned_prepare) |scope| if (scope.group == group_id) {
            try scope.context.ensureActive();
            var fence = req.route_fence orelse return error.CatalogRouteFenceRequired;
            if (fence.route.group_id != group_id or fence.topology_epoch != req.topology_epoch) return error.TopologyChanged;
            const sealed = try sealTriggerPrepare(alloc, group_id, req);
            defer sealed.deinit(alloc);
            fence.admission_deadline_ns = scope.context.deadline_ns;
            fence.admission_deadline_io = scope.context.deadline_io;
            fence.admission_cancellation = scope.context.cancellation;
            _ = (try scope.writer.write(alloc, .{ .catalog = fence }, group_id, table_name, sealed.request.req.asBatch(req.txn_id, req.topology_epoch), .{
                .remaining_ms = @import("internal_batch_forwarding.zig").max_remaining_ms,
                .forwards_remaining = 0,
                .campaign_allowed = false,
            }, scope.context)) orelse return error.UnknownGroup;
            return;
        };
        try self.vtable.prepare_group(self.ptr, alloc, group_id, table_name, req);
    }

    pub fn resolveGroup(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest) !void {
        try self.vtable.resolve_group(self.ptr, alloc, group_id, table_name, req);
    }

    pub fn resolveGroupWithCancellation(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, cancellation: db_mod.types.CancellationToken) !void {
        const resolve = self.vtable.resolve_group_with_cancellation orelse
            return try self.resolveGroup(alloc, group_id, table_name, req);
        try resolve(self.ptr, alloc, group_id, table_name, req, cancellation);
    }

    pub fn statusGroup(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId) !db_mod.types.TxnStatus {
        return try self.vtable.status_group(self.ptr, alloc, group_id, table_name, txn_id);
    }

    pub fn statusGroupWithRequest(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnStatusRequest, deadline_ns: ?u64) !db_mod.types.TxnStatus {
        try validateRestorePlan(req.restore_staging_scope, req.restore_staging_plan_id);
        if (deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        if (req.restore_staging_scope != null or req.route_fence != null) {
            if (req.restore_staging_scope != null and req.restore_staging_plan_id == null) return error.InvalidTxnRequest;
            const callback = self.vtable.status_group_scoped orelse return error.CommitDecisionUnknown;
            return callback(self.ptr, alloc, group_id, table_name, req, deadline_ns);
        }
        return if (deadline_ns) |deadline| self.statusGroupUntil(alloc, group_id, table_name, req.txn_id, deadline) else self.statusGroup(alloc, group_id, table_name, req.txn_id);
    }

    pub fn resolveGroupUntil(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, deadline_ns: u64) !void {
        return self.resolveBarrierUntil(alloc, group_id, table_name, req, deadline_ns, .none);
    }

    fn resolveBarrierUntil(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !void {
        try cancellation.check();
        const effective = @min(req.admission_deadline_ns orelse deadline_ns, deadline_ns);
        if (platform_time.monotonicNs() >= effective) return error.DeadlineExceeded;
        // A legacy implementation cannot prove that its routing or transport
        // honors this deadline. Fail closed instead of turning a bounded
        // recovery operation back into an unbounded request.
        const resolve = self.vtable.resolve_group_until orelse return error.CommitDecisionUnknown;
        var bounded = req;
        bounded.admission_deadline_ns = effective;
        try resolve(self.ptr, alloc, group_id, table_name, bounded, bounded.admission_deadline_ns.?, cancellation);
    }

    pub fn statusGroupUntil(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId, deadline_ns: u64) !db_mod.types.TxnStatus {
        try ensureDecisionRecoveryDeadline(deadline_ns);
        const status = self.vtable.status_group_until orelse return error.CommitDecisionUnknown;
        return try status(self.ptr, alloc, group_id, table_name, txn_id, deadline_ns);
    }

    pub fn acknowledgeGroup(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeRequest) !void {
        const acknowledge = self.vtable.acknowledge_group orelse return;
        try acknowledge(self.ptr, alloc, group_id, table_name, req);
    }
    fn acknowledgeWindow(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeManyRequest, committed: ?RequestContext) !void {
        if (committed) |context| {
            try context.ensureActive();
            if (self.vtable.acknowledge_committed) |deliver|
                return deliver(self.ptr, alloc, group_id, table_name, req, try context.platformDeadline());
        }
        return self.acknowledgeManyGroup(alloc, group_id, table_name, req);
    }

    pub fn acknowledgeManyGroup(self: ParticipantWorker, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeManyRequest) !void {
        if (req.participants.len == 0 or req.participants.len > 64) return error.InvalidTxnRequest;
        if (self.vtable.acknowledge_many_group) |callback| {
            const delivered = delivered: {
                callback(self.ptr, alloc, group_id, table_name, req) catch |err| switch (err) {
                    // Acknowledgements are idempotent. Mixed-version hosts retain
                    // the original per-participant path; uncertain errors retain
                    // recovery debt rather than asserting delivery.
                    error.UnsupportedOperation, error.UnsupportedRaftBatchProtocolVersion => break :delivered false,
                    else => return err,
                };
                break :delivered true;
            };
            if (delivered) return;
        }
        for (req.participants) |participant| try self.acknowledgeGroup(alloc, group_id, table_name, .{ .admission_deadline_ns = req.admission_deadline_ns, .txn_id = req.txn_id, .participant = participant, .restore_staging_scope = req.restore_staging_scope, .restore_staging_plan_id = req.restore_staging_plan_id, .route_fence = req.route_fence, .external_decision_owner = req.external_decision_owner });
    }
};

/// The decision and the follower mutations are durable before this window.
/// The foreground request can stop waiting for their receipts at its original
/// deadline. Recovery keeps its own budget and the coordinator's enlistment.
fn CommittedAcknowledgement(comptime Worker: type) type {
    return struct {
        fn deliver(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, table: []const u8, req: TxnAcknowledgeManyRequest, context: RequestContext) !void {
            const original: *const Worker = @ptrCast(@alignCast(ptr));
            var scoped = original.*;
            if (context.deadline_ns) |end| scoped.recovery_deadline_ns = @min(end, scoped.recovery_deadline_ns orelse end);
            // Keep the recovery owner and the caller active through a bulk
            // request and every permitted single-participant fallback.
            const control = DecisionRecoveryCancellation{
                .deadline_ns = scoped.recovery_deadline_ns,
                .recovery = original.recovery_cancellation,
                .parent = context.cancellation,
            };
            scoped.recovery_cancellation = control.token();
            // Both the bulk operation and any definite legacy fallback use
            // the same clock. Never mutate a shared recovery transport.
            try scoped.worker().acknowledgeManyGroup(alloc, group, table, req);
        }
    };
}

pub const RecoveryResolver = struct {
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    owner_id: []const u8 = "api",
    lease_owned: bool = false,
    interval_ms: u64 = 10,
    cutoff_ns: u64 = 5 * std.time.ns_per_min,
    local_participant: ?[]const u8 = null,

    pub fn config(self: *const RecoveryResolver) db_mod.transaction_runtime.Config {
        return @import("../storage/server_transaction_recovery.zig").configFor(RecoveryResolver, @constCast(self), serverConfig);
    }

    pub fn serverConfig(self: *const RecoveryResolver) @import("../storage/server_transaction_recovery.zig").Config {
        return .{
            .enabled = true,
            .lease_owned = self.lease_owned,
            .owner_id = self.owner_id,
            .interval_ms = self.interval_ms,
            .cutoff_ns = self.cutoff_ns,
            .resolver_ctx = @constCast(self),
            .resolve_participant_fn = resolve,
            .local_participant = self.local_participant,
        };
    }

    fn resolve(
        ctx_ptr: *anyopaque,
        txn_id: db_mod.types.TxnId,
        participant: []const u8,
        status: db_mod.types.TxnStatus,
        commit_version: u64,
    ) !void {
        const self: *RecoveryResolver = @ptrCast(@alignCast(ctx_ptr));
        try resolveParticipant(self.alloc, self.worker, participant, txn_id, status, commit_version);
    }
};

/// Both participant transports seal the same frozen effects using the
/// authenticated minter on their captured route. The proof is borrowed by
/// the synchronous prepare call and freed on every success/error exit.
const SealedTriggerPrepare = struct {
    request: TxnPrepareRequest,
    proof: ?[]const u8 = null,
    fn deinit(self: @This(), a: std.mem.Allocator) void {
        if (self.proof) |proof| a.free(proof);
    }
};
fn sealTriggerPrepare(a: std.mem.Allocator, group: u64, input: TxnPrepareRequest) !SealedTriggerPrepare {
    if (input.req.trigger_receipts.len == 0) return .{ .request = input };
    const minter = (input.route_fence orelse return error.SqlTriggerContextRequired).admission_trigger_minter orelse return error.SqlTriggerContextRequired;
    const sealed = try @import("antfly_local_sources").sql_catalog.trigger_native_admission.seal(a, minter, group, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), input.req.asBatch(input.txn_id, input.topology_epoch));
    errdefer a.free(sealed.trigger_preparation_proof);
    var result = input;
    result.req = try db_mod.types.TransactionIntentRequest.fromBatch(sealed);
    return .{ .request = result, .proof = sealed.trigger_preparation_proof };
}

pub const HostedParticipantWorker = struct {
    const default_pre_decision_timeout_ms: u32 = 20_000;
    /// The data-Raft write path may spend its complete bounded window finding
    /// a leader before it can return the authenticated `not-proposed` proof.
    /// Keep the outer HTTP deadline strictly later so request admission,
    /// response serialization, and transport cannot erase that proof at the
    /// exact timeout boundary and turn a safe replica retry into an ambiguous
    /// post-send failure.
    const pre_decision_response_reserve_ms: u32 = 1_000;
    const default_pre_decision_attempt_timeout_ms: u32 =
        contract.max_pre_decision_server_budget_ms + pre_decision_response_reserve_ms;

    const PreDecisionAttemptBudget = struct {
        client_timeout_ms: u32,
        server_budget_ms: u32,
    };

    /// Shared native monotonic budget for a background recovery pass.
    recovery_deadline_ns: ?u64 = null,
    recovery_cancellation: db_mod.types.CancellationToken = .none,
    catalog: table_catalog.CatalogSource,
    router: table_router.HostedGroupRouter,
    writes: table_writes.TableWriteSource,
    executor: http_common.RequestExecutor,
    internal_service_secret: ?[]const u8 = null,
    internal_service_issuer: ?[]const u8 = null,
    /// One process-local deadline covers routing, serialization, and every
    /// candidate contacted by a single begin/prepare operation. Individual
    /// attempts are capped so one black-holed peer cannot consume the entire
    /// rediscovery window before another replica is tried.
    pre_decision_timeout_ms: u32 = default_pre_decision_timeout_ms,
    pre_decision_attempt_timeout_ms: u32 = default_pre_decision_attempt_timeout_ms,

    pub fn init(
        catalog: table_catalog.CatalogSource,
        router: table_router.HostedGroupRouter,
        writes: table_writes.TableWriteSource,
        executor: http_common.RequestExecutor,
    ) HostedParticipantWorker {
        return .{
            .catalog = catalog,
            .router = router,
            .writes = writes,
            .executor = executor,
        };
    }

    pub fn withInternalServiceAuth(self: *HostedParticipantWorker, secret: ?[]const u8, issuer: ?[]const u8) *HostedParticipantWorker {
        self.internal_service_secret = secret;
        self.internal_service_issuer = issuer;
        return self;
    }

    fn httpClient(self: *HostedParticipantWorker, alloc: std.mem.Allocator) http_client_mod.ApiHttpClient {
        var client = http_client_mod.ApiHttpClient.init(alloc, self.executor);
        _ = client.withInternalServiceAuth(self.internal_service_secret, self.internal_service_issuer);
        return client;
    }

    pub fn worker(self: *HostedParticipantWorker) ParticipantWorker {
        return .{
            .supports_transaction_producers = true,
            .ptr = self,
            .vtable = &.{
                .begin_group = beginGroup,
                .prepare_group = prepareGroup,
                .resolve_group = resolveGroup,
                .resolve_group_with_cancellation = resolveGroupWithCancellation,
                .resolve_group_until = resolveGroupUntil,
                .status_group = statusGroup,
                .status_group_scoped = statusGroupScoped,
                .status_group_until = statusGroupUntil,
                .acknowledge_group = acknowledgeGroup,
                .acknowledge_many_group = acknowledgeManyGroup,
                .acknowledge_committed = CommittedAcknowledgement(HostedParticipantWorker).deliver,
            },
        };
    }

    fn beginGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnBeginRequest) !void {
        const self: *HostedParticipantWorker = @ptrCast(@alignCast(ptr));
        const deadline_ns = self.preDecisionDeadlineNs() catch |err| {
            if (err == error.Timeout) return error.PreDecisionNotProposed;
            return err;
        };
        const bounded_router = self.preDecisionRouter(deadline_ns);
        var route = ((if (req.route_fence) |fence| table_router.resolveCapturedGroupRoute(alloc, self.catalog, bounded_router, fence, .prefer_leader) else table_router.resolveGroupRoute(alloc, self.catalog, bounded_router, group_id, .prefer_leader)) catch |err|
            return preDecisionSetupNotProposed(group_id, "initial-route", err)) orelse return error.UnknownGroup;
        defer route.deinit(alloc);
        ensurePreDecisionDeadline(deadline_ns, self.executor.monotonicNs()) catch |err| {
            if (err == error.Timeout) return error.PreDecisionNotProposed;
            return err;
        };
        const attempted_node_id = switch (route) {
            .local => self.router.localNodeId(),
            .remote => |remote| remote.node_id,
        };
        switch (route) {
            .local => {
                var context = self.localPreDecisionContext(deadline_ns) catch |err| {
                    if (err == error.Timeout) return error.PreDecisionNotProposed;
                    return err;
                };
                context.source_producer = req.source_producer;
                context.restore_staging_scope = req.restore_staging_scope;
                context.restore_staging_plan_id = req.restore_staging_plan_id;
                context.external_decision_owner = req.external_decision_owner;
                context.sql_locks = req.sql_locks;
                context.document_revision_scope = req.document_revision_scope;
                context.route_fence = req.route_fence;
                const result = self.writes.txnBeginGroupLocalWithPreDecisionContext(alloc, group_id, table_name, req.txn_id, req.begin_timestamp, req.topology_epoch, req.retain_terminal, req.participants, context) catch |err| {
                    if (!isLocalPreDecisionCandidateMiss(err, self.writes.vtable.txn_begin_group_local_with_pre_decision_context != null)) return err;
                    return try self.beginGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, null, deadline_ns);
                };
                if (result == null)
                    return try self.beginGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, null, deadline_ns);
            },
            .remote => |remote| {
                var client = self.httpClient(alloc);
                client.relation_owner_route = req.route_fence;
                client.relation_owner_purpose = .prepare;
                const body = encodeTxnBeginRequest(alloc, req) catch |err|
                    return preDecisionSetupNotProposed(group_id, "initial-request-encoding", err);
                defer alloc.free(body);
                var delivery_tracker: http_common.RequestDeliveryTracker = .{};
                const budget = self.remainingPreDecisionAttemptBudget(deadline_ns) catch |err| {
                    if (err == error.Timeout) return error.PreDecisionNotProposed;
                    return err;
                };
                const outcome = client.fetchGroupTxnBeginOutcomeWithDeliveryTracking(
                    remote.base_uri,
                    group_id,
                    table_name,
                    body,
                    &delivery_tracker,
                    budget.client_timeout_ms,
                    budget.server_budget_ms,
                ) catch |err| {
                    if (!shouldTryAnotherPreDecisionAttempt(err, &delivery_tracker)) return err;
                    if (!isPreDecisionTransportUnavailable(err))
                        logPreDecisionSetupFailure(group_id, attempted_node_id, "initial-request", err);
                    return try self.beginGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, body, deadline_ns);
                };
                if (outcome != .applied)
                    return try self.beginGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, body, deadline_ns);
            },
        }
    }

    fn prepareGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, input: TxnPrepareRequest) !void {
        const sealed = try sealTriggerPrepare(alloc, group_id, input);
        defer sealed.deinit(alloc);
        const req = sealed.request;
        const self: *HostedParticipantWorker = @ptrCast(@alignCast(ptr));
        const deadline_ns = try self.preDecisionDeadlineNs();
        const bounded_router = self.preDecisionRouter(deadline_ns);
        var route = (try (if (req.route_fence) |fence| table_router.resolveCapturedGroupRoute(alloc, self.catalog, bounded_router, fence, .prefer_leader) else table_router.resolveGroupRoute(alloc, self.catalog, bounded_router, group_id, .prefer_leader))) orelse return error.UnknownGroup;
        defer route.deinit(alloc);
        try ensurePreDecisionDeadline(deadline_ns, self.executor.monotonicNs());
        const attempted_node_id = switch (route) {
            .local => self.router.localNodeId(),
            .remote => |remote| remote.node_id,
        };
        switch (route) {
            .local => {
                var context = try self.localPreDecisionContext(deadline_ns);
                context.route_fence = req.route_fence;
                const result = self.writes.txnPrepareGroupLocalWithPreDecisionContext(alloc, group_id, table_name, req.txn_id, req.topology_epoch, req.req, context) catch |err| {
                    std.log.warn("transaction prepare candidate failed group_id={} node_id={} phase=local err={s}", .{ group_id, attempted_node_id, @errorName(err) });
                    if (!isLocalPreDecisionCandidateMiss(err, self.writes.vtable.txn_prepare_group_local_with_pre_decision_context != null)) return err;
                    return try self.prepareGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, null, deadline_ns);
                };
                if (result == null)
                    return try self.prepareGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, null, deadline_ns);
            },
            .remote => |remote| {
                var client = self.httpClient(alloc);
                // Existing prepared-owner activation is phase two, not a new
                // user vote. No expiring TEMP user delegation is required.
                client.relation_owner_route = if (req.req.asBatch(req.txn_id, req.topology_epoch).externalActivationOwner() != null) null else req.route_fence;
                client.relation_owner_purpose = .prepare;
                const body = try encodeTxnPrepareRequest(alloc, req);
                defer alloc.free(body);
                var delivery_tracker: http_common.RequestDeliveryTracker = .{};
                const budget = try self.remainingPreDecisionAttemptBudget(deadline_ns);
                const outcome = client.fetchGroupTxnPrepareOutcomeWithDeliveryTracking(
                    remote.base_uri,
                    group_id,
                    table_name,
                    body,
                    &delivery_tracker,
                    budget.client_timeout_ms,
                    budget.server_budget_ms,
                ) catch |err| {
                    std.log.warn("transaction prepare candidate failed group_id={} node_id={} phase=remote err={s}", .{ group_id, attempted_node_id, @errorName(err) });
                    if (!shouldTryAnotherPreDecisionAttempt(err, &delivery_tracker)) return err;
                    return try self.prepareGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, body, deadline_ns);
                };
                if (outcome != .applied)
                    return try self.prepareGroupFromCandidates(alloc, group_id, table_name, req, attempted_node_id, body, deadline_ns);
            },
        }
    }

    fn beginGroupFromCandidates(
        self: *HostedParticipantWorker,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: TxnBeginRequest,
        attempted_node_id: u64,
        encoded_body: ?[]const u8,
        deadline_ns: u64,
    ) !void {
        if (req.route_fence) |fence| if (fence.route.execution == .native_local) return error.PreDecisionNotProposed;

        ensurePreDecisionDeadline(deadline_ns, self.executor.monotonicNs()) catch |err| {
            if (err == error.Timeout) return error.PreDecisionNotProposed;
            return err;
        };
        const node_ids = (self.preDecisionRouter(deadline_ns).groupNodeIds(alloc, group_id) catch |err|
            return preDecisionSetupNotProposed(group_id, "candidate-discovery", err)) orelse return error.PreDecisionNotProposed;
        defer alloc.free(node_ids);
        var owned_body: ?[]u8 = null;
        defer if (owned_body) |body| alloc.free(body);
        const body = encoded_body orelse blk: {
            var has_candidate = false;
            for (node_ids) |node_id| {
                if (node_id != attempted_node_id) {
                    has_candidate = true;
                    break;
                }
            }
            if (!has_candidate) return error.PreDecisionNotProposed;
            const value = encodeTxnBeginRequest(alloc, req) catch |err|
                return preDecisionSetupNotProposed(group_id, "candidate-request-encoding", err);
            owned_body = value;
            break :blk value;
        };
        for (node_ids) |node_id| {
            if (node_id == attempted_node_id) continue;
            if (try self.beginGroupAtNode(alloc, group_id, table_name, req, node_id, body, deadline_ns)) return;
        }
        // Every contacted candidate either supplied an authenticated proof or
        // failed before delivery. Preserve that stronger fact for coordinator
        // abort accounting; GroupLeaderUnavailable can also represent an
        // executor error after ambiguous delivery and must remain distinct.
        return error.PreDecisionNotProposed;
    }

    fn beginGroupAtNode(
        self: *HostedParticipantWorker,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: TxnBeginRequest,
        node_id: u64,
        body: []const u8,
        deadline_ns: u64,
    ) !bool {
        ensurePreDecisionDeadline(deadline_ns, self.executor.monotonicNs()) catch |err| {
            if (err == error.Timeout) return false;
            return err;
        };
        if (node_id == self.router.localNodeId()) {
            if (self.router.localStatus(group_id) != .active) return false;
            var context = self.localPreDecisionContext(deadline_ns) catch |err| {
                if (err == error.Timeout) return false;
                return err;
            };
            context.source_producer = req.source_producer;
            context.restore_staging_scope = req.restore_staging_scope;
            context.restore_staging_plan_id = req.restore_staging_plan_id;
            context.external_decision_owner = req.external_decision_owner;
            context.sql_locks = req.sql_locks;
            context.document_revision_scope = req.document_revision_scope;
            context.route_fence = req.route_fence;
            const result = self.writes.txnBeginGroupLocalWithPreDecisionContext(alloc, group_id, table_name, req.txn_id, req.begin_timestamp, req.topology_epoch, req.retain_terminal, req.participants, context) catch |err| {
                if (isLocalPreDecisionCandidateMiss(err, self.writes.vtable.txn_begin_group_local_with_pre_decision_context != null)) return false;
                return err;
            };
            return result != null;
        }
        const bounded_router = self.preDecisionRouter(deadline_ns);
        if (bounded_router.nodeStatusChecked(node_id, group_id) catch |err| {
            logPreDecisionSetupFailure(group_id, node_id, "candidate-status", err);
            return false;
        }) |status| {
            if (status != .active) return false;
        }
        const base_uri = (bounded_router.nodeBaseUriForGroup(alloc, group_id, node_id) catch |err| {
            logPreDecisionSetupFailure(group_id, node_id, "candidate-route", err);
            return false;
        }) orelse return false;
        defer alloc.free(base_uri);
        var client = self.httpClient(alloc);
        var delivery_tracker: http_common.RequestDeliveryTracker = .{};
        const budget = self.remainingPreDecisionAttemptBudget(deadline_ns) catch |err| {
            if (err == error.Timeout) return false;
            return err;
        };
        const outcome = client.fetchGroupTxnBeginOutcomeWithDeliveryTracking(
            base_uri,
            group_id,
            table_name,
            body,
            &delivery_tracker,
            budget.client_timeout_ms,
            budget.server_budget_ms,
        ) catch |err| {
            if (shouldTryAnotherPreDecisionAttempt(err, &delivery_tracker)) {
                if (!isPreDecisionTransportUnavailable(err))
                    logPreDecisionSetupFailure(group_id, node_id, "candidate-request", err);
                return false;
            }
            return err;
        };
        return outcome == .applied;
    }

    fn prepareGroupFromCandidates(
        self: *HostedParticipantWorker,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: TxnPrepareRequest,
        attempted_node_id: u64,
        encoded_body: ?[]const u8,
        deadline_ns: u64,
    ) !void {
        if (req.route_fence) |fence| if (fence.route.execution == .native_local) return error.PreDecisionNotProposed;

        try ensurePreDecisionDeadline(deadline_ns, self.executor.monotonicNs());
        const node_ids = (try self.preDecisionRouter(deadline_ns).groupNodeIds(alloc, group_id)) orelse return error.GroupLeaderUnavailable;
        defer alloc.free(node_ids);
        var owned_body: ?[]u8 = null;
        defer if (owned_body) |body| alloc.free(body);
        const body = encoded_body orelse blk: {
            var has_candidate = false;
            for (node_ids) |node_id| {
                if (node_id != attempted_node_id) {
                    has_candidate = true;
                    break;
                }
            }
            if (!has_candidate) return error.GroupLeaderUnavailable;
            const value = try encodeTxnPrepareRequest(alloc, req);
            owned_body = value;
            break :blk value;
        };
        for (node_ids) |node_id| {
            if (node_id == attempted_node_id) continue;
            if (try self.prepareGroupAtNode(alloc, group_id, table_name, req, node_id, body, deadline_ns)) return;
        }
        return error.GroupLeaderUnavailable;
    }

    fn prepareGroupAtNode(
        self: *HostedParticipantWorker,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: TxnPrepareRequest,
        node_id: u64,
        body: []const u8,
        deadline_ns: u64,
    ) !bool {
        try ensurePreDecisionDeadline(deadline_ns, self.executor.monotonicNs());
        if (node_id == self.router.localNodeId()) {
            if (self.router.localStatus(group_id) != .active) return false;
            var context = try self.localPreDecisionContext(deadline_ns);
            context.route_fence = req.route_fence;
            const result = self.writes.txnPrepareGroupLocalWithPreDecisionContext(alloc, group_id, table_name, req.txn_id, req.topology_epoch, req.req, context) catch |err| {
                if (isLocalPreDecisionCandidateMiss(err, self.writes.vtable.txn_prepare_group_local_with_pre_decision_context != null)) return false;
                return err;
            };
            return result != null;
        }
        const bounded_router = self.preDecisionRouter(deadline_ns);
        if (try bounded_router.nodeStatusChecked(node_id, group_id)) |status| {
            if (status != .active) return false;
        }
        const base_uri = (try bounded_router.nodeBaseUriForGroup(alloc, group_id, node_id)) orelse return false;
        defer alloc.free(base_uri);
        var client = self.httpClient(alloc);
        var delivery_tracker: http_common.RequestDeliveryTracker = .{};
        const budget = try self.remainingPreDecisionAttemptBudget(deadline_ns);
        const outcome = client.fetchGroupTxnPrepareOutcomeWithDeliveryTracking(
            base_uri,
            group_id,
            table_name,
            body,
            &delivery_tracker,
            budget.client_timeout_ms,
            budget.server_budget_ms,
        ) catch |err| {
            if (shouldTryAnotherPreDecisionAttempt(err, &delivery_tracker)) return false;
            return err;
        };
        return outcome == .applied;
    }

    fn preDecisionRouter(self: *const HostedParticipantWorker, deadline_ns: u64) table_router.HostedGroupRouter {
        var budget = self.router.budget;
        const limit = budget.clock.deadlineFrom(.{ .deadline_ns = deadline_ns, .io = self.executor.clock_io });
        budget.clock.deadline_ns = earlierAdmissionDeadline(budget.clock.deadline_ns, limit);
        return self.router.withBudget(budget);
    }

    fn preDecisionDeadlineNs(self: *const HostedParticipantWorker) !u64 {
        if (self.pre_decision_timeout_ms == 0 or self.pre_decision_attempt_timeout_ms == 0)
            return error.Timeout;
        const ms = if (self.recovery_deadline_ns) |deadline| @min(self.pre_decision_timeout_ms, try remainingDeadlineTimeoutMs(deadline)) else self.pre_decision_timeout_ms;
        const duration_ns = @as(u64, ms) *| std.time.ns_per_ms;
        return self.executor.monotonicNs() +| duration_ns;
    }

    fn remainingPreDecisionAttemptBudget(self: *const HostedParticipantWorker, deadline_ns: u64) !PreDecisionAttemptBudget {
        const remaining_ms = try remainingPreDecisionTimeoutMs(deadline_ns, self.executor.monotonicNs());
        const client_timeout_ms = @min(remaining_ms, self.pre_decision_attempt_timeout_ms);
        if (client_timeout_ms <= pre_decision_response_reserve_ms + contract.pre_decision_server_response_reserve_ms)
            return error.Timeout;
        return .{
            .client_timeout_ms = client_timeout_ms,
            .server_budget_ms = @min(
                contract.max_pre_decision_server_budget_ms,
                client_timeout_ms - pre_decision_response_reserve_ms,
            ),
        };
    }

    fn localPreDecisionContext(self: *const HostedParticipantWorker, deadline_ns: u64) !PreDecisionContext {
        const budget = try self.remainingPreDecisionAttemptBudget(deadline_ns);
        const duration_ns = @as(u64, budget.server_budget_ms) *| std.time.ns_per_ms;
        return .{ .deadline_ns = self.executor.monotonicNs() +| duration_ns, .deadline_io = self.executor.clock_io };
    }

    /// A recovery ACK requires confirmed participant application.
    pub fn deliverRecoveryDecision(self: *HostedParticipantWorker, alloc: std.mem.Allocator, group: u64, table: []const u8, req: TxnResolveRequest) !void {
        if (req.status == .pending or req.sync_level != .write) return error.InvalidTxnRequest;
        const key = self.internal_service_secret orelse return error.Unauthorized;
        if (key.len < @import("internal_service_auth.zig").minimum_secret_bytes) return error.Unauthorized;
        return resolveGroupWithin(self, alloc, group, table, req, .none, self.recovery_deadline_ns, true);
    }

    fn resolveGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest) !void {
        try resolveGroupWithCancellation(ptr, alloc, group_id, table_name, req, .none);
    }

    fn resolveGroupWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, cancellation: db_mod.types.CancellationToken) !void {
        const self: *HostedParticipantWorker = @ptrCast(@alignCast(ptr));
        try resolveGroupWithin(ptr, alloc, group_id, table_name, req, cancellation, self.recovery_deadline_ns, false);
    }

    fn resolveGroupUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !void {
        try resolveGroupWithin(ptr, alloc, group_id, table_name, req, cancellation, deadline_ns, false);
    }

    // One budget covers publisher discovery, ordinary routing and surviving
    // voter discovery as well as the terminal RPC. Never mutate a shared router.
    fn terminalWorker(self: *const HostedParticipantWorker, control: *DecisionRecoveryCancellation) !HostedParticipantWorker {
        var local_worker = self.*;
        var budget = self.router.budget;
        control.deadline_ns = earlierAdmissionDeadline(control.deadline_ns, self.recovery_deadline_ns);
        control.deadline_ns = earlierAdmissionDeadline(control.deadline_ns, table_catalog.RoutingBudget.init(null).deadlineFrom(budget.clock));
        control.routing = budget.cancellation orelse .none;
        control.catalog_clock = budget.clock.cancellation;
        control.recovery = self.recovery_cancellation;
        try control.token().check();
        budget.clock.deadline_ns = budget.clock.deadlineFrom(.{ .deadline_ns = control.deadline_ns });
        budget.cancellation = control.token();
        local_worker.router = self.router.withBudget(budget);
        return local_worker;
    }

    fn resolveGroupWithin(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, input: TxnResolveRequest, cancellation: db_mod.types.CancellationToken, limit_ns: ?u64, through_service: bool) !void {
        const source: *HostedParticipantWorker = @ptrCast(@alignCast(ptr));
        var control = DecisionRecoveryCancellation.init(input, cancellation);
        control.deadline_ns = earlierAdmissionDeadline(control.deadline_ns, limit_ns);
        var scoped = try source.terminalWorker(&control);
        const self = &scoped;
        const deadline_ns = control.deadline_ns;
        const operation_cancellation = control.token();
        var req = input;
        req.admission_deadline_ns = deadline_ns;
        if (req.route_fence) |*fence| fence.admission_cancellation = .none; // included in control
        var route: table_router.GroupRoute = selected: {
            const timer = CommitTelemetry.IoTimer.begin();
            defer timer.end(.route_lookup_ns);
            const replicated = if (req.route_fence) |fence| fence.route.execution == .replicated else true;
            if (replicated and req.restore_staging_scope == null and req.status == .committed and
                (req.sync_level == .full_index or req.sync_level == .enrichments))
            {
                // Any voter can apply the commit, but ordered enrichment work
                // runs at its assigned publisher. Send visibility waits there
                // so a follower's local backlog cannot hold the receipt open.
                const preferred = self.router.projectionWorkRoute(alloc, group_id) catch |err| switch (err) {
                    error.Cancelled => return error.Canceled,
                    error.Canceled, error.OutOfMemory => return err,
                    else => null,
                };
                if (preferred) |owner| break :selected owner;
                try operation_cancellation.check();
            }
            break :selected (try (if (req.route_fence) |fence|
                table_router.resolveCapturedGroupRoute(alloc, self.catalog, self.router, fence, .prefer_leader)
            else
                table_router.resolveGroupRoute(alloc, self.catalog, self.router, group_id, .prefer_leader))) orelse return error.UnknownGroup;
        };
        defer route.deinit(alloc);
        if (through_service and route == .local) {
            // Recovery may execute on a host that also has a standalone write
            // source. Require the participant service's durable reply for a
            // co-located group just as we do for a remote member.
            const node_id = self.router.localNodeId();
            const uri = try self.router.nodeBaseUriForGroup(alloc, group_id, node_id) orelse return error.GroupLeaderUnavailable;
            route = .{ .remote = .{ .node_id = node_id, .base_uri = uri } };
        }
        try operation_cancellation.check();
        switch (route) {
            .local => _ = (try resolveGroupLocalWithRequest(self.writes, alloc, group_id, table_name, req, operation_cancellation)) orelse return error.UnknownGroup,
            .remote => |remote| {
                var client = self.httpClient(alloc);
                const body = try encodeTxnResolveRequest(alloc, req);
                defer alloc.free(body);
                // The semantic callback remains process-local. Adapt it to the
                // HTTP executor's cancellation contract so disconnecting this
                // RPC also signals the remote request context. If delivery is
                // ambiguous, the coordinator probes the same transaction ID
                // before deciding whether abort is still legal.
                var request_cancellation = http_common.RequestCancellation.fromToken(operation_cancellation);
                var response = client.fetchGroupTxnResolveReceipt(
                    remote.base_uri,
                    group_id,
                    table_name,
                    body,
                    if (deadline_ns) |deadline| try remainingDeadlineTimeoutMs(deadline) else null,
                    if (deadline_ns != null or operation_cancellation.ptr != null) &request_cancellation else null,
                    req.decision_receipt,
                ) catch |err| if (deadline_ns) |deadline|
                    try self.recoverRemoteDecision(false, alloc, group_id, table_name, req, remote.node_id, body, deadline, &request_cancellation, err)
                else
                    return err;
                response.deinit(alloc);
            },
        }
    }

    fn statusGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId) !db_mod.types.TxnStatus {
        return try statusGroupWithin(ptr, alloc, group_id, table_name, .{ .txn_id = txn_id }, null);
    }

    fn statusGroupUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId, deadline_ns: u64) !db_mod.types.TxnStatus {
        return try statusGroupWithin(ptr, alloc, group_id, table_name, .{ .txn_id = txn_id }, deadline_ns);
    }

    fn statusGroupScoped(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnStatusRequest, deadline_ns: ?u64) !db_mod.types.TxnStatus {
        return statusGroupWithin(ptr, alloc, group_id, table_name, req, deadline_ns);
    }

    fn statusGroupWithin(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnStatusRequest, limit_ns: ?u64) !db_mod.types.TxnStatus {
        const source: *HostedParticipantWorker = @ptrCast(@alignCast(ptr));
        var control = DecisionRecoveryCancellation{ .deadline_ns = limit_ns };
        var scoped = try source.terminalWorker(&control);
        const self = &scoped;
        const deadline_ns = control.deadline_ns;
        try validateRestorePlan(req.restore_staging_scope, req.restore_staging_plan_id);
        const txn_id = req.txn_id;
        if (deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        var route = (try (if (req.route_fence) |fence| table_router.resolveCapturedGroupRoute(alloc, self.catalog, self.router, fence, .prefer_leader) else table_router.resolveGroupRoute(alloc, self.catalog, self.router, group_id, .prefer_leader))) orelse return error.UnknownGroup;
        defer route.deinit(alloc);
        if (deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        return switch (route) {
            .local => if (req.restore_staging_scope != null or req.route_fence != null)
                (try self.writes.txnStatusGroupLocalWithRequest(alloc, group_id, table_name, req, .{ .deadline_ns = deadline_ns })) orelse error.UnknownGroup
            else if (deadline_ns) |deadline|
                (try self.writes.txnStatusGroupAuthoritativeLocalUntil(alloc, group_id, table_name, txn_id, deadline)) orelse error.UnknownGroup
            else
                (try self.writes.txnStatusGroupAuthoritativeLocal(alloc, group_id, table_name, txn_id)) orelse error.UnknownGroup,
            .remote => |remote| blk: {
                var client = self.httpClient(alloc);
                const body = try encodeTxnStatusRequestWithScope(alloc, req);
                defer alloc.free(body);
                var response = if (deadline_ns) |deadline|
                    client.fetchGroupTxnStatusWithTimeout(
                        remote.base_uri,
                        group_id,
                        table_name,
                        body,
                        try remainingDeadlineTimeoutMs(deadline),
                    ) catch |err| try self.recoverRemoteDecision(true, alloc, group_id, table_name, req, remote.node_id, body, deadline, null, err)
                else
                    try client.fetchGroupTxnStatus(remote.base_uri, group_id, table_name, body);
                defer response.deinit(alloc);
                const parsed = try parseTxnStatusResponse(alloc, response.body);
                break :blk parsed.status;
            },
        };
    }

    /// The last leader report can outlive the process that sent it. During
    /// bounded coordinator recovery, a metadata ingress can ask another
    /// voter in the same group for status or deliver the identical decision.
    /// Never create a transaction, change its vote, or reroute a native owner.
    fn recoverRemoteDecision(
        self: *HostedParticipantWorker,
        comptime status: bool,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: anytype,
        attempted: u64,
        body: []const u8,
        deadline: u64,
        cancellation: ?*const http_common.RequestCancellation,
        failure: anyerror,
    ) !(if (status) http_client_mod.QueryResponse else http_client_mod.EmptyResponse) {
        if (!decisionRouteUnavailable(failure) or self.internal_service_secret == null or self.router.localNodeId() != 0) return failure;
        try ensureDecisionRecoveryDeadline(deadline);
        if (req.route_fence) |fence| {
            if (fence.route.execution != .replicated or fence.route.group_id != group_id) return failure;
            try fence.validate();
        } else {
            // Ordinary decision recovery can be unpinned. Confirm this
            // group still belongs to the same replicated table before discovery.
            const budget = self.catalog.requestBudget(.{ .deadline_ns = deadline, .cancellation = self.router.budget.cancellation orelse .none });
            var snapshot = (try table_catalog.captureTableRouting(alloc, self.catalog, table_name, budget, true)) orelse return failure;
            defer snapshot.deinit(alloc);
            if (snapshot.execution != .replicated) return failure;
            for (snapshot.ranges) |range| {
                if (range.group_id == group_id) break;
            } else return failure;
        }
        const ids = (try self.router.groupNodeIds(alloc, group_id)) orelse return failure;
        defer alloc.free(ids);
        var client = self.httpClient(alloc);
        for (ids) |id| {
            if (id == attempted or id == 0) continue;
            try ensureDecisionRecoveryDeadline(deadline);
            if (try self.router.nodeStatusChecked(id, group_id)) |state| if (state != .active) continue;
            const uri = (try self.router.nodeBaseUriForGroup(alloc, group_id, id)) orelse continue;
            defer alloc.free(uri);
            const remaining = try remainingDeadlineTimeoutMs(deadline);
            return (if (status)
                client.fetchGroupTxnStatusWithTimeout(uri, group_id, table_name, body, remaining)
            else
                client.fetchGroupTxnResolveReceipt(uri, group_id, table_name, body, remaining, cancellation, req.decision_receipt)) catch |err| {
                if (decisionRouteUnavailable(err)) continue;
                // A negative reply describes only this delivery. The original
                // voter may have committed before losing its connection.
                // Require status recovery before authorizing an abort.
                if (!status) switch (err) {
                    error.DecisionNotProposed, error.TxnNotFound, error.InvalidTxnRecord, error.DecisionConflict => return error.RaftBatchWriteOutcomeUnknown,
                    else => {},
                };
                return err;
            };
        }
        return failure;
    }

    fn decisionRouteUnavailable(err: anyerror) bool {
        return switch (err) {
            error.ConnectionRefused, error.ConnectionFailed, error.ConnectionReset, error.ConnectionResetByPeer, error.ConnectionClosed, error.HostUnreachable, error.NetworkUnreachable, error.GroupLeaderUnavailable, error.NotLeader, error.LeaderUnavailable, error.StorageReadTemporarilyUnavailable => true,
            else => false,
        };
    }

    fn acknowledgeManyGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, input: TxnAcknowledgeManyRequest) !void {
        const source: *HostedParticipantWorker = @ptrCast(@alignCast(ptr));
        var control = DecisionRecoveryCancellation.init(input, .none);
        var scoped = try source.terminalWorker(&control);
        const self = &scoped;
        const cancellation = control.token();
        var req = input;
        req.admission_deadline_ns = control.deadline_ns;
        if (req.route_fence) |*fence| fence.admission_cancellation = .none; // included in control
        try validateAcknowledgementMany(req);
        var route = (try (if (req.route_fence) |fence| table_router.resolveCapturedGroupRoute(alloc, self.catalog, self.router, fence, .prefer_leader) else table_router.resolveGroupRoute(alloc, self.catalog, self.router, group_id, .prefer_leader))) orelse return error.UnknownGroup;
        defer route.deinit(alloc);
        try cancellation.check();
        switch (route) {
            .local => _ = (try acknowledgeManyGroupLocalWithRequest(self.writes, alloc, group_id, table_name, req, cancellation)) orelse return error.UnknownGroup,
            .remote => |remote| {
                var client = self.httpClient(alloc);
                const body = try encodeTxnAcknowledgeManyRequest(alloc, req);
                defer alloc.free(body);
                var request_cancellation = http_common.RequestCancellation.fromToken(cancellation);
                var response = try client.fetchGroupTxnAcknowledgeMany(
                    remote.base_uri,
                    group_id,
                    table_name,
                    body,
                    if (control.deadline_ns) |deadline| try remainingDeadlineTimeoutMs(deadline) else null,
                    &request_cancellation,
                );
                response.deinit(alloc);
            },
        }
    }

    fn acknowledgeGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, input: TxnAcknowledgeRequest) !void {
        const source: *HostedParticipantWorker = @ptrCast(@alignCast(ptr));
        var control = DecisionRecoveryCancellation.init(input, .none);
        var scoped = try source.terminalWorker(&control);
        const self = &scoped;
        const cancellation = control.token();
        var req = input;
        req.admission_deadline_ns = control.deadline_ns;
        if (req.route_fence) |*fence| fence.admission_cancellation = .none; // included in control
        var route = (try (if (req.route_fence) |fence| table_router.resolveCapturedGroupRoute(alloc, self.catalog, self.router, fence, .prefer_leader) else table_router.resolveGroupRoute(alloc, self.catalog, self.router, group_id, .prefer_leader))) orelse return error.UnknownGroup;
        defer route.deinit(alloc);
        try cancellation.check();
        switch (route) {
            .local => _ = (try acknowledgeGroupLocalWithRequest(self.writes, alloc, group_id, table_name, req, cancellation)) orelse return error.UnknownGroup,
            .remote => |remote| {
                var client = self.httpClient(alloc);
                const body = try encodeTxnAcknowledgeRequest(alloc, req);
                defer alloc.free(body);
                var request_cancellation = http_common.RequestCancellation.fromToken(cancellation);
                var response = try client.fetchGroupTxnAcknowledge(
                    remote.base_uri,
                    group_id,
                    table_name,
                    body,
                    if (control.deadline_ns) |deadline| try remainingDeadlineTimeoutMs(deadline) else null,
                    &request_cancellation,
                );
                response.deinit(alloc);
            },
        }
    }
};

fn isPreDecisionLeaderUnavailable(err: anyerror) bool {
    return switch (err) {
        error.GroupLeaderUnavailable,
        error.LeaderUnavailable,
        error.MetadataSnapshotUnavailable,
        => true,
        else => false,
    };
}

fn isPreDecisionCandidateMiss(err: anyerror) bool {
    return isPreDecisionLeaderUnavailable(err) or err == error.UnknownGroup;
}

fn isLocalPreDecisionCandidateMiss(err: anyerror, supports_pre_decision_context: bool) bool {
    if (isPreDecisionCandidateMiss(err)) return true;
    // Only the context-aware callback contract can emit this typed proof from
    // a checked boundary before admitting the mutation. Generic deadline and
    // timeout errors remain ambiguous across rolling-version fallbacks.
    return supports_pre_decision_context and err == error.PreDecisionDeadlineExceeded;
}

fn beginDefinitelyCreatedNoState(err: anyerror) bool {
    return err == error.UnknownGroup or err == error.PreDecisionNotProposed;
}

fn retainedBeginOutcomeUnknown(err: anyerror) bool {
    return err == error.RaftBatchWriteOutcomeUnknown or
        err == error.UnexpectedHttpStatus or
        err == error.ClientShuttingDown or
        isPreDecisionTransportUnavailable(err);
}

fn isPreDecisionTransportUnavailable(err: anyerror) bool {
    return switch (err) {
        error.Timeout,
        error.ConnectionTimeout,
        error.ConnectionTimedOut,
        error.ConnectionFailed,
        error.ConnectionRefused,
        error.ConnectionReset,
        error.ConnectionResetByPeer,
        error.ConnectionClosed,
        error.NetworkUnreachable,
        error.NetworkDown,
        error.HostUnreachable,
        error.DnsResolutionFailed,
        error.TemporaryNameServerFailure,
        error.NameServerFailure,
        error.TlsHandshakeFailed,
        error.TlsCertificateError,
        error.TlsError,
        => true,
        else => false,
    };
}

fn shouldTryAnotherPreDecisionAttempt(
    err: anyerror,
    delivery_tracker: *const http_common.RequestDeliveryTracker,
) bool {
    return write_outcome.transportFailure(delivery_tracker.load(), err).mayResubmit();
}

fn preDecisionSetupNotProposed(group_id: u64, stage: []const u8, err: anyerror) error{PreDecisionNotProposed} {
    std.log.warn("transaction begin not proposed after local setup failure group_id={} stage={s} err={s}", .{
        group_id,
        stage,
        @errorName(err),
    });
    return error.PreDecisionNotProposed;
}

fn logPreDecisionSetupFailure(group_id: u64, node_id: u64, stage: []const u8, err: anyerror) void {
    std.log.warn("transaction begin skipped replica after local setup failure group_id={} node_id={} stage={s} err={s}", .{
        group_id,
        node_id,
        stage,
        @errorName(err),
    });
}

fn ensurePreDecisionDeadline(deadline_ns: u64, now_ns: u64) !void {
    if (now_ns >= deadline_ns) return error.Timeout;
}

fn ensureDecisionRecoveryDeadline(deadline_ns: u64) !void {
    if (platform_time.monotonicNs() >= deadline_ns) return error.CommitDecisionUnknown;
}

/// Keep the request's full checkpoint on the coordinator. A transport may
/// poll a deadline adapter from another task even during serial dispatch.
/// RequestContext.isCancellationRequested would otherwise fall back to the
/// caller-only check_fn when that underlying token has no explicit probe.
pub fn terminalCancellation(context: *const @import("antfly_local_sources").api_operation.RequestContext) db_mod.types.CancellationToken {
    var token = context.deadlineCancellation();
    if (TerminalPass.requiresCaller(context.cancellation)) {
        // Without a deadline, the returned token still points at the
        // original caller. There is no safe asynchronous poll in this case.
        // The full check continues to run on the submitting task.
        if (context.deadline_ns == null) {
            token.is_cancelled_fn = struct {
                fn pending(_: *const anyopaque) bool {
                    return false;
                }
            }.pending;
            return token;
        }
        token.is_cancelled_fn = struct {
            fn expired(raw: *const anyopaque) bool {
                const request: *const @import("antfly_local_sources").api_operation.RequestContext = @ptrCast(@alignCast(raw));
                request.ensureDeadlineActive() catch return true;
                return false;
            }
        }.expired;
    }
    return token;
}

fn terminalDeadline(options: ExecuteOptions) ?u64 {
    const request = options.completion_context;
    const deadline = table_catalog.RoutingBudget.init(null).deadlineFrom(.{ .deadline_ns = request.deadline_ns, .io = request.deadline_io });
    return earlierAdmissionDeadline(options.external_deadline_ns, deadline);
}

fn earlierAdmissionDeadline(a: ?u64, b: ?u64) ?u64 {
    const limit = a orelse return b;
    return @min(limit, b orelse limit);
}

/// Borrowed only through a synchronous dispatch. Deadlines on transaction
/// requests are platform monotonic. A captured route may use an Io clock.
const DecisionRecoveryCancellation = struct {
    const Token = db_mod.types.CancellationToken;

    parent: Token = .none,
    fence: Token = .none,
    recovery: Token = .none,
    routing: Token = .none,
    catalog_clock: Token = .none,
    deadline_ns: ?u64,

    fn init(req: anytype, parent: Token) @This() {
        var control = @This(){ .parent = parent, .deadline_ns = req.admission_deadline_ns };
        if (req.route_fence) |route| {
            control.fence = route.admission_cancellation;
            const deadline = table_catalog.RoutingBudget.init(null).deadlineFrom(.{ .deadline_ns = route.admission_deadline_ns, .io = route.admission_deadline_io });
            control.deadline_ns = earlierAdmissionDeadline(control.deadline_ns, deadline);
        }
        return control;
    }

    fn localFence(self: *const @This(), original: StatementFence) StatementFence {
        var result = original;
        result.admission_deadline_ns = self.deadline_ns;
        result.admission_deadline_io = null;
        result.admission_cancellation = self.token();
        return result;
    }

    fn token(self: *const @This()) Token {
        if (self.deadline_ns == null and self.fence.ptr == null and self.routing.ptr == null and self.catalog_clock.ptr == null and self.recovery.ptr == null) return self.parent;
        return .{ .ptr = self, .is_cancelled_fn = isCancelled, .check_fn = check };
    }

    fn isCancelled(ptr: *const anyopaque) bool {
        const self: *const @This() = @ptrCast(@alignCast(ptr));
        // Polling may run on another task. Only an explicit boolean probe is
        // safe here. In particular, never renew a lease from a transport poll.
        for ([_]Token{ self.parent, self.fence, self.recovery, self.routing, self.catalog_clock }) |signal|
            if (signal.is_cancelled_fn != null and signal.isCancelled()) return true;
        return if (self.deadline_ns) |limit| platform_time.monotonicNs() >= limit else false;
    }

    fn check(ptr: *const anyopaque) !void {
        const self: *const @This() = @ptrCast(@alignCast(ptr));
        try self.parent.check();
        try self.fence.check();
        try self.recovery.check();
        try self.routing.check();
        try self.catalog_clock.check();
        if (self.deadline_ns) |limit| if (platform_time.monotonicNs() >= limit) return error.DeadlineExceeded;
    }
};

fn remainingDeadlineTimeoutMs(deadline_ns: u64) !u32 {
    const now_ns = platform_time.monotonicNs();
    if (now_ns >= deadline_ns) return error.Timeout;
    const remaining_ns = deadline_ns - now_ns;
    const rounded_ms = @max(@as(u64, 1), std.math.divCeil(u64, remaining_ns, std.time.ns_per_ms) catch 1);
    return @intCast(@min(rounded_ms, @as(u64, std.math.maxInt(u32))));
}

fn remainingPreDecisionTimeoutMs(deadline_ns: u64, now_ns: u64) !u32 {
    if (now_ns >= deadline_ns) return error.Timeout;
    const remaining_ns = deadline_ns - now_ns;
    return @intCast(@min(std.math.divCeil(u64, remaining_ns, std.time.ns_per_ms) catch 1, std.math.maxInt(u32)));
}

pub const LocalTableWriteParticipantWorker = struct {
    recovery_deadline_ns: ?u64 = null,
    recovery_cancellation: db_mod.types.CancellationToken = .none,
    writes: table_writes.TableWriteSource,

    pub fn init(writes: table_writes.TableWriteSource) LocalTableWriteParticipantWorker {
        return .{ .writes = writes };
    }

    pub fn worker(self: *LocalTableWriteParticipantWorker) ParticipantWorker {
        return .{
            .supports_transaction_producers = self.writes.supports_transaction_producer_phases,
            .ptr = self,
            .vtable = if (self.writes.vtable.batch_group_local != null or self.writes.vtable.batch_group_local_with_cancellation != null) callbacks(true) else callbacks(false),
        };
    }

    fn callbacks(comptime grouped: bool) *const ParticipantWorker.VTable {
        return &.{
            .begin_group = beginGroup,
            .prepare_group = prepareGroup,
            .resolve_group = resolveGroup,
            .resolve_group_with_cancellation = resolveGroupWithCancellation,
            .resolve_group_until = resolveGroupUntil,
            .status_group = statusGroup,
            .status_group_scoped = statusGroupScoped,
            .status_group_until = statusGroupUntil,
            .acknowledge_group = acknowledgeGroup,
            .acknowledge_many_group = if (grouped) acknowledgeManyGroup else null,
            .acknowledge_committed = CommittedAcknowledgement(LocalTableWriteParticipantWorker).deliver,
        };
    }

    fn beginGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnBeginRequest) !void {
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        _ = (try self.writes.txnBeginGroupLocalWithPreDecisionContext(alloc, group_id, table_name, req.txn_id, req.begin_timestamp, req.topology_epoch, req.retain_terminal, req.participants, .{ .source_producer = req.source_producer, .restore_staging_scope = req.restore_staging_scope, .restore_staging_plan_id = req.restore_staging_plan_id, .external_decision_owner = req.external_decision_owner, .sql_locks = req.sql_locks, .document_revision_scope = req.document_revision_scope, .route_fence = req.route_fence })) orelse return error.UnknownGroup;
    }

    fn prepareGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, input: TxnPrepareRequest) !void {
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        if (self.recovery_deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        const sealed = try sealTriggerPrepare(alloc, group_id, input);
        defer sealed.deinit(alloc);
        const req = sealed.request;
        var bound = DecisionRecoveryCancellation{ .parent = self.recovery_cancellation, .deadline_ns = self.recovery_deadline_ns orelse 0 };
        const cancellation = if (self.recovery_deadline_ns != null) bound.token() else db_mod.types.CancellationToken.none;
        _ = (try self.writes.txnPrepareGroupLocalWithPreDecisionContext(
            alloc,
            group_id,
            table_name,
            req.txn_id,
            req.topology_epoch,
            req.req,
            .{ .route_fence = req.route_fence, .deadline_ns = self.recovery_deadline_ns, .cancellation = cancellation },
        )) orelse return error.UnknownGroup;
    }

    fn resolveGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest) !void {
        try resolveGroupWithCancellation(ptr, alloc, group_id, table_name, req, .none);
    }

    fn resolveGroupWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, cancellation: db_mod.types.CancellationToken) !void {
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        var bounded = req;
        bounded.admission_deadline_ns = earlierAdmissionDeadline(req.admission_deadline_ns, self.recovery_deadline_ns);
        const control = DecisionRecoveryCancellation{ .parent = cancellation, .recovery = self.recovery_cancellation, .deadline_ns = null };
        _ = (try resolveGroupLocalWithRequest(self.writes, alloc, group_id, table_name, bounded, control.token())) orelse return error.UnknownGroup;
    }

    fn resolveGroupUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !void {
        try ensureDecisionRecoveryDeadline(deadline_ns);
        var bounded = req;
        bounded.admission_deadline_ns = earlierAdmissionDeadline(req.admission_deadline_ns, deadline_ns);
        try resolveGroupWithCancellation(ptr, alloc, group_id, table_name, bounded, cancellation);
    }

    fn statusGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId) !db_mod.types.TxnStatus {
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        return (try self.writes.txnStatusGroupLinearizable(alloc, group_id, table_name, txn_id)) orelse error.UnknownGroup;
    }

    fn statusGroupUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId, deadline_ns: u64) !db_mod.types.TxnStatus {
        try ensureDecisionRecoveryDeadline(deadline_ns);
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        return (try self.writes.txnStatusGroupLinearizableUntil(
            alloc,
            group_id,
            table_name,
            txn_id,
            deadline_ns,
        )) orelse error.UnknownGroup;
    }

    fn statusGroupScoped(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnStatusRequest, deadline_ns: ?u64) !db_mod.types.TxnStatus {
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        return (try self.writes.txnStatusGroupLocalWithRequest(alloc, group_id, table_name, req, .{ .deadline_ns = deadline_ns })) orelse error.UnknownGroup;
    }

    fn acknowledgeGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeRequest) !void {
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        var bounded = req;
        bounded.admission_deadline_ns = earlierAdmissionDeadline(req.admission_deadline_ns, self.recovery_deadline_ns);
        _ = (try acknowledgeGroupLocalWithRequest(self.writes, alloc, group_id, table_name, bounded, self.recovery_cancellation)) orelse return error.UnknownGroup;
    }

    fn acknowledgeManyGroup(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnAcknowledgeManyRequest) !void {
        const self: *LocalTableWriteParticipantWorker = @ptrCast(@alignCast(ptr));
        var bounded = req;
        bounded.admission_deadline_ns = earlierAdmissionDeadline(req.admission_deadline_ns, self.recovery_deadline_ns);
        _ = (try acknowledgeManyGroupLocalWithRequest(self.writes, alloc, group_id, table_name, bounded, self.recovery_cancellation)) orelse return error.UnknownGroup;
    }
};

test "retained read client search cohort native ACK and resolve intersect both admission budgets before dispatch" {
    const Probe = struct {
        stop: std.atomic.Value(bool) = .init(false),
        calls: usize = 0,
        limit: u64,

        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return error.UnexpectedBatch;
        }

        fn observe(self: *@This(), route: StatementFence) !?void {
            try std.testing.expectEqual(self.limit, route.admission_deadline_ns.?);
            try std.testing.expect(route.admission_deadline_io == null);
            self.calls += 1;
            self.stop.store(true, .release);
            try std.testing.expectError(error.Canceled, route.admission_cancellation.check());
            // Delivery is now uncertain. Late cancellation must not relabel it.
            return error.RaftBatchWriteOutcomeUnknown;
        }

        fn routed(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.BatchRequest, route: StatementFence) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.observe(route);
        }

        fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnResolveRequest, _: db_mod.types.CancellationToken) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(self.limit, req.admission_deadline_ns.?);
            return self.observe(req.route_fence.?);
        }
    };
    const a = std.testing.allocator;
    const limit = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
    var probe = Probe{ .limit = limit };
    const writes = table_writes.TableWriteSource{ .ptr = &probe, .vtable = &.{ .batch = Probe.batch, .batch_group_local_routed = Probe.routed, .txn_resolve_group_local_with_request = Probe.resolve } };
    var canceled = std.atomic.Value(bool).init(false);
    var fence = StatementFence{
        .metadata_group_id = 1,
        .metadata_incarnation = @as([32]u8, @splat('1')),
        .catalog_revision = 2,
        .table_id = 3,
        .topology_epoch = 1,
        .route = .{
            .group_id = 7,
            .range_id = 7,
            .identity_namespace = .{ .table_id = 3, .shard_id = 7, .range_id = 7 },
            .execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 8, .generation_instance = @splat(9), .data_generation = 10 } },
        },
        .admission_cancellation = .fromAtomic(&canceled),
        .admission_deadline_ns = limit + 1,
    };
    const signal = db_mod.types.CancellationToken.fromAtomic(&probe.stop);
    const owner = transactions_mod.ExternalDecisionOwner{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 };
    const id = "table2:00000004:docs:7";
    var single = TxnAcknowledgeRequest{ .admission_deadline_ns = 0, .route_fence = fence, .external_decision_owner = owner, .txn_id = @splat(1), .participant = id };
    try std.testing.expectError(error.DeadlineExceeded, acknowledgeGroupLocalWithRequest(writes, a, 7, "docs", single, signal));
    single.admission_deadline_ns = limit;
    canceled.store(true, .release);
    try std.testing.expectError(error.Canceled, acknowledgeGroupLocalWithRequest(writes, a, 7, "docs", single, signal));
    try std.testing.expectEqual(0, probe.calls);
    canceled.store(false, .release);
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, acknowledgeGroupLocalWithRequest(writes, a, 7, "docs", single, signal));
    probe.stop.store(false, .release);
    fence.admission_deadline_ns = limit;
    const many = TxnAcknowledgeManyRequest{ .admission_deadline_ns = limit + 1, .route_fence = fence, .external_decision_owner = owner, .txn_id = @splat(1), .participants = &.{id} };
    // An expired receipt window says nothing about a decision already made.
    // Both paths must stop before dispatch and leave the durable receipt pending.
    var worker = LocalTableWriteParticipantWorker.init(writes);
    worker.recovery_deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, worker.worker().acknowledgeGroup(a, 7, "docs", single));
    try std.testing.expectError(error.DeadlineExceeded, worker.worker().acknowledgeWindow(a, 7, "docs", many, .{ .deadline_ns = limit }));
    try std.testing.expectEqual(1, probe.calls);
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, acknowledgeManyGroupLocalWithRequest(writes, a, 7, "docs", many, signal));
    probe.stop.store(false, .release);
    const req = TxnResolveRequest{ .admission_deadline_ns = limit + 1, .route_fence = fence, .external_decision_owner = owner, .txn_id = @splat(1), .commit_version = 11, .status = .committed, .sync_level = .full_index };
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, resolveGroupLocalWithRequest(writes, a, 7, "docs", req, signal));
    try std.testing.expectEqual(3, probe.calls);
}

test "retained read client search cohort local worker advertises and delivers atomic participant acknowledgements" {
    const Probe = struct {
        calls: usize = 0,
        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return error.TestUnexpectedBatch;
        }
        fn local(ptr: *anyopaque, _: std.mem.Allocator, group: u64, table: []const u8, req: db_mod.types.BatchRequest) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 7), group);
            try std.testing.expectEqualStrings("docs", table);
            const txn = req.transaction orelse return error.TestUnexpectedBatch;
            try std.testing.expect(txn == .acknowledge_many);
            try std.testing.expectEqual(@as(usize, 2), txn.acknowledge_many.participants.len);
            self.calls += 1;
            return {};
        }
    };
    const alloc = std.testing.allocator;
    var probe = Probe{};
    var worker = LocalTableWriteParticipantWorker.init(.{ .ptr = &probe, .vtable = &.{ .batch = Probe.batch } });
    try std.testing.expect(worker.worker().vtable.acknowledge_many_group == null);
    worker.writes.vtable = &.{ .batch = Probe.batch, .batch_group_local = Probe.local };
    const first = try participantIdForGroup(alloc, "docs", 7);
    defer alloc.free(first);
    const second = try participantIdForGroup(alloc, "docs", 8);
    defer alloc.free(second);
    try worker.worker().acknowledgeManyGroup(alloc, 7, "docs", .{ .txn_id = @splat(1), .participants = &.{ first, second } });
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
}

test "distributed txn local participant prepare preserves the guarded catalog route fence" {
    const Probe = struct {
        prepared: bool = false,

        fn source(self: *@This()) table_writes.TableWriteSource {
            return .{ .ptr = self, .vtable = &.{
                .batch = batch,
                .txn_prepare_group_local_with_pre_decision_context = prepare,
            } };
        }

        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return error.TestUnexpectedBatch;
        }

        fn prepare(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            group_id: u64,
            _: []const u8,
            _: db_mod.types.TxnId,
            _: u64,
            req: db_mod.types.TransactionIntentRequest,
            context: PreDecisionContext,
        ) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 9), group_id);
            try std.testing.expectEqual(@as(usize, 1), req.range_guards.len);
            try std.testing.expectEqual(@as(u64, 9), context.route_fence.?.route.group_id);
            self.prepared = true;
            return {};
        }
    };

    var probe = Probe{};
    var worker = LocalTableWriteParticipantWorker.init(probe.source());
    const fence: @import("../metadata/api.zig").CatalogRouteFence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = @splat('1'),
        .catalog_revision = 2,
        .table_id = 7,
        .topology_epoch = 3,
        .route = .{ .group_id = 9, .range_id = 10, .identity_namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 10 } },
    };
    try worker.worker().prepareGroup(std.testing.allocator, 9, "docs", .{
        .txn_id = @splat(1),
        .topology_epoch = 3,
        .route_fence = fence,
        .req = .{ .range_guards = &.{.{ .bucket = 100, .generation = 7 }} },
    });
    try std.testing.expect(probe.prepared);
}

pub const ExecuteResult = contract.ExecuteResult;

/// The routed owner can materialize authority votes after the source phase.
pub const DagVotePlanner = struct {
    ptr: *anyopaque,
    plan: *const fn (*anyopaque, std.mem.Allocator, []const u8, metadata_api.CatalogRouteFence, db_mod.types.TxnId, db_mod.types.DagDomainPrepare) anyerror!db_mod.types.DagDomainPrepare,
};

// The data runtime and API kernel compile separately. Encode errors in the
// owning component before returning across a configured callback.
const dag_port_abi = @import("kernel_abi.zig");
const DagPortStatus = dag_port_abi.Status;

fn checkDagPort(status: DagPortStatus) !void {
    if (!status.isOk()) return dag_port_abi.errorFromStatus(status);
}

pub const DagOwnerDiscovery = struct {
    ptr: *anyopaque,
    discover: *const fn (*anyopaque, std.mem.Allocator, []const u8, table_catalog.AuthoritativeTableRoutingSnapshot, []const u64, db_mod.types.TxnId, db_mod.types.CancellationToken, *[]const contract.DagOwnerPrepare) DagPortStatus,

    pub const Request = struct {
        port: ?DagOwnerDiscovery,
        transaction: db_mod.types.TxnId,
        cancellation: db_mod.types.CancellationToken,
    };
};

pub const ExternalDagPreparation = struct {
    ptr: *anyopaque,
    discover: ?DagOwnerDiscovery = null,
    seal: *const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, db_mod.types.TxnId, transactions_mod.ExternalDecisionOwner, u64) DagPortStatus,
    plan: *const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, db_mod.types.TxnId, []const ExternalParticipant, *[]const db_mod.types.DagDomainPrepare) DagPortStatus,
};

/// The producer's captured shard authority travels with a generated source
/// seal. Ordinary DAG writes use the public transaction participant path.
pub const GeneratedDagSourceSeal = struct {
    ptr: *anyopaque,
    seal: @FieldType(ExternalDagPreparation, "seal"),
};

const CompletionOwner = @import("completion_plan.zig").completion.RoutedOwner;

pub const DagSourceResolver = struct {
    ptr: *anyopaque,
    /// Schedule a recovery pass on the current owner of the selected shard.
    may_schedule: ?*const fn (*anyopaque, u64, *bool) DagPortStatus = null,
    resolve: *const fn (*anyopaque, std.mem.Allocator, []const u8, metadata_api.CatalogRouteFence, db_mod.types.TxnId, transactions_mod.ExternalDecisionOwner, u64, []const ExternalParticipant, ?CompletionOwner) DagPortStatus,
    abort_generated: ?*const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, db_mod.types.TxnId, transactions_mod.ExternalDecisionOwner, u64, bool) DagPortStatus = null,
    resolve_journaled_authority: ?*const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, db_mod.types.TxnId, transactions_mod.ExternalDecisionOwner, db_mod.types.TxnStatus, u64) DagPortStatus = null,
    release_journaled_receipts: ?*const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, db_mod.types.TxnId, transactions_mod.ExternalDecisionOwner, u64, []const []const u8) DagPortStatus = null,

    pub fn maySchedule(self: DagSourceResolver, group: u64) !bool {
        const probe = self.may_schedule orelse return true;
        var allowed = false;
        try checkDagPort(probe(self.ptr, group, &allowed));
        return allowed;
    }
};

/// Copy only the immutable identity after all participant visibility barriers.
/// The committed decision and participant records remain the durable recovery
/// queue until ordered sealing and retirement finish, even if this job is lost.
/// No request allocator, worker, caller cancellation or route is retained.
pub const StatementRetirement = struct {
    txn_id: db_mod.types.TxnId,
    groups: [64]u64 = @splat(0),
    count: usize,
    table: [1024]u8 = @splat(0),
    len: usize,

    // Request-local diagnostics only. Never copy a trace ID or an observation
    // pointer into the durable job. Zero capacity means no slot sample.
    pub const Observation = struct {
        outcome: enum { background, deferred_duplicate, inline_capacity, inline_duplicate, inline_submission_failed, inline_unsupported } = .inline_unsupported,
        occupied: u8 = 0,
        capacity: u8 = 0,

        fn emit(self: @This(), statement_id: u128) void {
            std.debug.print("statement_retirement statement_id={d} outcome={s} occupied={d} capacity={d}\n", .{
                statement_id, @tagName(self.outcome), self.occupied, self.capacity,
            });
        }
    };

    pub const Port = struct {
        ptr: *anyopaque,
        submit: *const fn (*anyopaque, *const StatementRetirement) anyerror!void,
        submit_observed: ?*const fn (*anyopaque, *const StatementRetirement, ?*Observation) anyerror!void = null,
        boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

        const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(struct {
            submit: @FieldType(Port, "submit"),
            submit_observed: @FieldType(Port, "submit_observed"),
        });
    };

    fn handoff(port: Port, id: db_mod.types.TxnId, participants: []const ParticipantTxn, observation: ?*Observation) bool {
        const table = participants[0].table_name;
        if (table.len == 0 or table.len > 1024 or participants.len < 2 or participants.len > 64) return false;
        if (!(statementParticipants(participants) catch return false)) return false;
        var job = StatementRetirement{ .txn_id = id, .count = participants.len, .len = table.len };
        @memcpy(job.table[0..table.len], table);
        for (participants, 0..) |member, i| {
            if (member.restore_staging_scope != null or member.restore_staging_plan_id != null or
                !std.mem.eql(u8, table, member.table_name)) return false;
            job.groups[i] = member.group_id;
        }
        if (observation) |sample| {
            sample.outcome = .inline_submission_failed;
            if (port.submit_observed) |submit| {
                Port.Boundary.call("submit_observed", port.boundary_dispatch, submit, .{ port.ptr, &job, sample }) catch return false;
            } else Port.Boundary.call("submit", port.boundary_dispatch, port.submit, .{ port.ptr, &job }) catch return false;
            if (sample.outcome != .deferred_duplicate) sample.outcome = .background;
        } else Port.Boundary.call("submit", port.boundary_dispatch, port.submit, .{ port.ptr, &job }) catch return false;
        return true;
    }

    /// The runtime supplies a bounded maintenance lane for this job only.
    /// Zero permits means the parent performs the delivery itself.
    pub const FollowerLane = struct {
        io: std.Io,
        ptr: *anyopaque,
        borrow: *const fn (*anyopaque, usize) u8,
        give_back: *const fn (*anyopaque, u8) void,
    };

    pub fn run(self: *const StatementRetirement, alloc: std.mem.Allocator, worker: ParticipantWorker, lane: ?FollowerLane, deadline_ns: u64, stop: db_mod.types.CancellationToken) !void {
        const budget = ExecuteOptions{ .fanout_io = if (lane) |l| l.io else null, .external_deadline_ns = deadline_ns, .post_commit_cancellation = stop };
        try allowStatementRediscovery(budget);
        if (self.len == 0 or self.len > self.table.len or self.count < 2 or self.count > self.groups.len or
            worker.vtable.acknowledge_many_group == null) return error.InvalidTxnRequest;
        const table = self.table[0..self.len];
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var ids: [64][]const u8 = undefined;
        var targets: [64]StatementTarget = undefined;
        for (self.groups[0..self.count], 0..) |group, i| {
            targets[i] = .{ .group_id = group, .table_name = table };
            ids[i] = try participantIdForGroupScoped(a, table, group, null, null);
        }
        var pending: usize = 0;
        try sealAndRetireStatementParticipants(.{ .worker = worker, .txn_id = self.txn_id, .background_budget = &budget, .deadline_ns = deadline_ns, .follower_lane = lane }, targets[0..self.count], ids[0..self.count], budget, &pending);
    }
};

/// An accepted submission owns a copy of the verified decision. Declining
/// the handoff leaves the original phase-two path wholly responsible.
pub const DecisionHandoff = struct {
    const Operation = *const fn (*anyopaque, std.mem.Allocator, []const u8, StatementFence, [16]u8, u64, []const u64, u64, db_mod.types.CancellationToken) anyerror!u128;
    ptr: *anyopaque,
    submit: Operation,
    // Read-only, independently fenced proof. Never enqueue a second job.
    observe: ?Operation = null,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(struct {
        submit: @FieldType(DecisionHandoff, "submit"),
        observe: @FieldType(DecisionHandoff, "observe"),
    });
};

pub const ExecuteOptions = struct {
    decision_handoff: ?DecisionHandoff = null,
    statement_retirement: ?StatementRetirement.Port = null,
    transaction_protocol: ?struct {
        ptr: *anyopaque,
        probe: *const fn (*anyopaque, std.mem.Allocator, u64, db_mod.types.CancellationToken) anyerror!bool,
    } = null,
    dag_vote_planner: ?DagVotePlanner = null,
    dag_source_resolver: ?DagSourceResolver = null,
    external_deadline_ns: ?u64 = null,
    completion: ?@import("completion_admission.zig").Coordinator = null,
    completion_context: @import("antfly_local_sources").api_operation.RequestContext = .{},
    /// Preserve the terminal coordinator decision for an externally supplied
    /// transaction ID's retry window.
    retain_terminal: bool = false,
    /// The session owner holds execution ownership and just sealed the plan
    /// for the first time. A previously sealed plan might have submitted.
    fresh_retained_id: bool = false,
    /// Only callers with an externally reusable transaction ID can safely
    /// surface a post-decision error. An ephemeral caller would retry under a
    /// new ID and reapply non-idempotent transforms.
    report_post_commit_failure: bool = true,
    /// Optional process-owned executor for independent participant RPCs. The
    /// coordinator decision remains ordered, while follower admission,
    /// prepare, and phase-two delivery use bounded concurrent workers.
    fanout_io: ?std.Io = null,
    max_parallel_participants: usize = 8,
    /// Consulted only by participant implementations after a committed
    /// transaction mutation is durable, never during begin or prepare.
    post_commit_cancellation: db_mod.types.CancellationToken = .none,
};

/// Hosted activation keeps a one-second response reserve. A recovery slice
/// must leave an additional native admission budget after that reserve.
pub const external_recovery_pass_timeout_ns: u64 = 2 * std.time.ns_per_s;

/// Metadata is the decision authority for SQL GIDs. Callbacks must use a
/// linearizable read and durable CAS; `admit` also requires the API owner to
/// have durably sealed the exact execution plan and external purpose first.
/// Returned records borrow the supplied allocator's lifetime.
const completion_admission = @import("completion_admission.zig");
const history_completion = completion_admission.Prepared;

pub const ExternalAuthority = struct {
    ptr: *anyopaque,
    dag_preparation: ?ExternalDagPreparation = null,
    generated_source_seal: ?GeneratedDagSourceSeal = null,
    dag_source_resolver: ?DagSourceResolver = null,
    read: *const fn (*anyopaque, std.mem.Allocator, [16]u8) anyerror!?ExternalRecord,
    admit: *const fn (*anyopaque, std.mem.Allocator, ExternalIdentity, []const ExternalParticipant) anyerror!ExternalRecord,
    advance: *const fn (*anyopaque, std.mem.Allocator, ExternalRecord, ExternalAction) anyerror!ExternalRecord,
    next_version: *const fn (*anyopaque, u64) anyerror!u64,
    /// One durable custody or metadata detach quantum under the admitted
    /// manifest. This callback never evaluates SQL or creates a new decision.
    prepare_locks: ?*const fn (*anyopaque, std.mem.Allocator, ExternalRecord) anyerror!bool = null,
    resolve_locks: ?*const fn (*anyopaque, std.mem.Allocator, ExternalRecord) anyerror!bool = null,
    retire_native: ?*const fn (*anyopaque, std.mem.Allocator, ExternalRecord) anyerror!ExternalRecord = null,
    drive_catalog: ?*const fn (*anyopaque, std.mem.Allocator, ExternalRecord, external_registry.CatalogOutcome) anyerror!bool = null,
    publish_history: ?*const fn (*anyopaque, std.mem.Allocator, ExternalRecord) anyerror!?@import("completion_plan.zig").completion.Digest = null,
    dispatch_history: ?*const fn (*anyopaque, std.mem.Allocator, @import("completion_plan.zig").completion.Participant, ExternalParticipant, db_mod.types.BatchRequest, ?u64) anyerror!void = null,

    reserve_capture: ?*const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, publication_wire.Capacity.Request) anyerror!publication_wire.Proofs.CapacityReceipt = null,
    observe_capture: ?*const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, publication_wire.Capacity.Observation) anyerror!?publication_wire.Proofs.OutboxReceipt = null,
    observe_terminal: ?*const fn (*anyopaque, std.mem.Allocator, ExternalParticipant, publication_wire.Capacity.Observation) anyerror!?publication_wire.Proofs.TerminalResult = null,
};
const publication_wire = @import("logical_replication_capture_worker.zig");
const publication_installation = @import("../system_catalog/replication/installation.zig");
const external_registry = @import("../system_catalog/prepared_transactions.zig");
const ExternalRecord = external_registry.Record;
const ExternalIdentity = external_registry.Identity;
const ExternalParticipant = external_registry.Participant;
const ExternalAction = external_registry.Action;

/// Borrowed row inputs and owned routing/list buffers, shared with ordinary
/// commits. All allocation and manifest validation precede the first BEGIN.
pub const NativeAtomicWorker = struct {
    ptr: *anyopaque,
    apply: *const fn (*anyopaque, std.mem.Allocator, @import("../metadata/api.zig").CatalogRouteFence, []const u8, db_mod.types.BatchRequest, db_mod.types.CancellationToken) anyerror!void,
};

/// Reuse the existing exact participant preparation. No native owner acts as
/// a durable coordinator: only a single captured primary batch is eligible.
/// Explicit transactions never call this stateless entry point.
pub fn executeNativeAtomicBatch(a: std.mem.Allocator, catalog: table_catalog.CatalogSource, worker: NativeAtomicWorker, tables: []const TableCommitRequest, timestamp: u64, sync: db_mod.types.SyncLevel, context: @import("antfly_local_sources").api_operation.RequestContext) !?CommitOutcome {
    const producer = try contract.transactionProducer(tables);
    if (producer == .scoped_source or producer == .legacy_cdc) return null;
    for (tables) |table| if (table.document_revision_handoffs.len != 0 or table.source_admission != null) return null;
    const has_native = for (tables) |table| {
        if (table.sql_persistence != null) break true;
    } else false;
    if (!has_native) return null;
    const cancellation = context.deadlineCancellation();
    try cancellation.check();
    var participants = try buildParticipantTxnsWithDiscovery(a, catalog, tables, true, null, cancellation);
    const scoped = for (participants.items) |participant| {
        if (participant.restore_staging_scope != null) break true;
    } else false;
    if (scoped) {
        for (participants.items) |*participant| participant.deinit(a);
        participants.deinit(a);
        return null;
    }
    var captured = try ExternalPreparation.fromParticipants(a, participants);
    defer captured.deinit(a);
    if (captured.participants.items.len != 1 or captured.manifest.len != 1 or captured.manifest[0].route.route.execution != .native_local) return null;
    const participant = captured.participants.items[0];
    var route = participant.route_fence orelse return error.CatalogRouteFenceRequired;
    route.admission_cancellation = context.cancellation;
    route.admission_deadline_ns = context.deadline_ns;
    route.admission_deadline_io = context.deadline_io;
    var intent = participant.intentRequest();
    // Atomic writes carry provenance on the row envelope, with no durable
    // transaction BEGIN or completion authority.
    intent.completion_ordinary_producer = false;
    var request = try intent.asAtomicBatch();
    request.source_producer = producer;
    request.timestamp_ns = timestamp;
    request.sync_level = sync;
    var trigger_proof: ?[]const u8 = null;
    defer if (trigger_proof) |proof| a.free(proof);
    if (request.trigger_receipts.len != 0) {
        const minter = route.admission_trigger_minter orelse return error.SqlTriggerContextRequired;
        request = try @import("antfly_local_sources").sql_catalog.trigger_native_admission.seal(a, minter, participant.group_id, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), request);
        trigger_proof = request.trigger_preparation_proof;
    }
    context.ensureDeadlineActive() catch |err| return if (err == error.DeadlineExceeded) error.PreDecisionDeadlineExceeded else err;
    worker.apply(worker.ptr, a, route, participant.table_name, request, cancellation) catch |err| switch (err) {
        error.IntentConflict, error.VersionConflict => return .{ .conflict = .{ .table_name = participant.table_name, .key = "", .message = "native atomic precondition failed", .group_id = participant.group_id } },
        error.EnrichmentWaitCanceled, error.EnrichmentWaitTimeout, error.EnrichmentRetryInProgress => return .{ .committed = .{ .participant_count = 1, .visibility_pending = true, .visibility_retry_pending = true } },
        error.EnrichmentWorkerFailed => return .{ .committed = .{ .participant_count = 1, .visibility_pending = true, .visibility_repair_required = true } },
        else => return err,
    };
    return .{ .committed = .{ .participant_count = 1 } };
}

pub const ExternalPreparation = struct {
    participants: std.ArrayListUnmanaged(ParticipantTxn),
    manifest: []ExternalParticipant,
    participant_ids: [][]const u8,
    // Borrowed from the coordinator's pinned metadata read arena.
    publication_bindings: ?[]const ?publication_installation.DemandBinding = null,
    history: ?history_completion = null,

    pub fn init(a: std.mem.Allocator, catalog: table_catalog.CatalogSource, tables: []const TableCommitRequest) !ExternalPreparation {
        return initWithDagDiscovery(a, catalog, tables, null);
    }

    pub fn initWithDagDiscovery(a: std.mem.Allocator, catalog: table_catalog.CatalogSource, tables: []const TableCommitRequest, discovery: ?DagOwnerDiscovery.Request) !ExternalPreparation {
        if (try contract.transactionProducer(tables) == .legacy_cdc) return error.ChangefeedCapabilityUnsupported;
        const participants = try buildParticipantTxnsWithDiscovery(a, catalog, tables, true, discovery, if (discovery) |d| d.cancellation else .none);
        // The metadata decision owner supplies provenance for this lane.
        // Ordered-history producer flags belong to data-owned completion.
        for (participants.items) |*participant| participant.source_producer = .unlabelled;
        return fromParticipants(a, participants);
    }

    pub const GeneratedAuthority = struct {
        route: metadata_api.CatalogRouteFence,
        domains: []const [32]u8,
    };

    pub fn initGenerated(
        a: std.mem.Allocator,
        table: []const u8,
        source: metadata_api.CatalogRouteFence,
        upload: @import("antfly_local_sources").storage_db_artifact_publication_transport.DagSeal,
        standby_journal: bool,
        authorities: []const GeneratedAuthority,
    ) !ExternalPreparation {
        if (authorities.len == 0 or authorities.len >= external_registry.max_participants) return error.InvalidDagDomain;
        var members: std.ArrayListUnmanaged(ParticipantTxn) = .empty;
        try members.ensureTotalCapacity(a, authorities.len + 1);
        members.appendAssumeCapacity(.{ .table_name = table, .group_id = source.route.group_id, .topology_epoch = source.topology_epoch, .route_fence = source });
        for (authorities) |authority| {
            if (authority.route.route.group_id == source.route.group_id) continue;
            members.appendAssumeCapacity(.{
                .table_name = table,
                .group_id = authority.route.route.group_id,
                .topology_epoch = authority.route.topology_epoch,
                .route_fence = authority.route,
            });
        }
        var result = try fromParticipants(a, members);
        errdefer result.deinit(a);
        result.manifest[0].dag = .{ .role = .source, .publication_upload = upload, .standby_journal = standby_journal };
        for (authorities) |authority| {
            if (authority.route.table_id != source.table_id or authority.route.topology_epoch != source.topology_epoch or
                authority.domains.len == 0 or authority.domains.len > 64) return error.InvalidDagDomain;
            const entry = for (result.manifest) |*member| {
                if (member.route.route.group_id == authority.route.route.group_id) break member;
            } else return error.InvalidDagDomain;
            if (entry.dag) |existing| {
                if (existing.role != .source or !std.meta.eql(entry.route.route, authority.route.route))
                    return error.InvalidDagDomain;
            }
            entry.dag = .{
                .role = if (entry == &result.manifest[0]) .source_and_authority else .authority,
                .domains = try a.dupe([32]u8, authority.domains),
                .publication_upload = if (entry == &result.manifest[0]) upload else null,
                .standby_journal = entry == &result.manifest[0] and standby_journal,
            };
        }
        return result;
    }

    pub fn intentAt(self: *const ExternalPreparation, index: usize) db_mod.types.TransactionIntentRequest {
        return self.participants.items[index].intentRequest();
    }

    fn fromParticipants(a: std.mem.Allocator, captured: std.ArrayListUnmanaged(ParticipantTxn)) !ExternalPreparation {
        var participants = captured;
        errdefer {
            for (participants.items) |*participant| participant.deinit(a);
            participants.deinit(a);
        }
        if (participants.items.len > external_registry.max_participants) return error.CatalogCommandTooLarge;
        const manifest = try a.alloc(ExternalParticipant, participants.items.len);
        errdefer a.free(manifest);
        const ids = try a.alloc([]const u8, manifest.len);
        errdefer a.free(ids);
        var initialized: usize = 0;
        errdefer for (ids[0..initialized]) |id| a.free(id);
        for (participants.items, manifest, ids) |participant, *entry, *id| {
            // SQL prepared transactions cannot borrow an unpublished restore
            // namespace whose independent owner may discard its staged root.
            if (participant.restore_staging_scope != null) return error.InvalidTxnRequest;
            entry.* = .{ .table_name = participant.table_name, .route = participant.route_fence orelse return error.TopologyChanged, .schema_version = participant.schema_version };
            id.* = try participantIdForGroupScoped(a, participant.table_name, participant.group_id, null, null);
            initialized += 1;
        }
        var result: ExternalPreparation = .{ .participants = participants, .manifest = manifest, .participant_ids = ids };
        errdefer for (manifest) |member| if (member.dag) |dag| {
            if (dag.domains.len != 0) a.free(dag.domains);
        };
        try result.bindDagRoles(a);
        return result;
    }

    pub fn deinit(self: *ExternalPreparation, a: std.mem.Allocator) void {
        if (self.history) |*plan| plan.deinit();
        for (self.manifest) |member| if (member.dag) |dag| {
            if (dag.domains.len != 0) a.free(dag.domains);
        };
        for (self.participants.items) |*participant| participant.deinit(a);
        self.participants.deinit(a);
        for (self.participant_ids) |id| a.free(id);
        a.free(self.participant_ids);
        a.free(self.manifest);
        self.* = undefined;
    }

    /// Derive DAG roles from catalog-pinned authority plans and the actual
    /// mutation participants. Read-only participants do not require a seal.
    fn bindDagRoles(self: *ExternalPreparation, scratch: std.mem.Allocator) !void {
        var tables: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer tables.deinit(scratch);
        for (self.participants.items, self.manifest) |participant, entry| {
            if (participant.dag_domains.len != 0) try tables.put(scratch, entry.route.table_id, {});
        }
        if (tables.count() == 0) return;

        var source_tables: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer source_tables.deinit(scratch);
        for (self.participants.items, self.manifest) |participant, *entry| {
            if (!tables.contains(entry.route.table_id)) continue;
            const mutates_source = participant.writes.items.len != 0 or participant.deletes.items.len != 0 or participant.transforms.items.len != 0 or
                participant.graph_writes.items.len != 0 or participant.graph_deletes.items.len != 0;
            if (participant.dag_domains.len == 0) {
                if (mutates_source) {
                    try source_tables.put(scratch, entry.route.table_id, {});
                    entry.dag = .{ .role = .source };
                }
                continue;
            }
            if (mutates_source) try source_tables.put(scratch, entry.route.table_id, {});
            const domains = try scratch.alloc([32]u8, participant.dag_domains.len);
            for (participant.dag_domains, domains) |vote, *domain| domain.* = vote.domain;
            entry.dag = .{ .role = if (mutates_source) .source_and_authority else .authority, .domains = domains };
        }
        if (source_tables.count() != tables.count()) return error.GraphConstraintNotReady;
    }

    pub fn attachLocks(self: *ExternalPreparation, a: std.mem.Allocator, spec: @import("antfly_local_sources").storage_pessimistic_lock_authority.Data.Spec, admission: @import("antfly_local_sources").storage_pessimistic_lock_participant.Admission) !void {
        if (spec.route.route.execution == .native_local and spec.route.native_participant == null) return error.SqlRelationRecoveryIncomplete;
        try spec.route.validate();
        for (self.manifest, self.participants.items) |*entry, *participant| {
            if (entry.route.route.group_id != spec.route.route.group_id) continue;
            if (entry.route.table_id != spec.route.table_id or entry.route.topology_epoch != spec.route.topology_epoch or
                !std.meta.eql(entry.route.route, spec.route.route) or (entry.schema_version != null and entry.schema_version != spec.schema_version)) return error.CatalogGenerationChanged;
            if (entry.route.native_participant) |pin| {
                const next = spec.route.native_participant orelse return error.SqlRelationOwnerChanged;
                if (!pin.eql(next)) return error.SqlRelationOwnerChanged;
            }
            if (entry.route.metadata_group_id != spec.route.metadata_group_id or !std.meta.eql(entry.route.metadata_incarnation, spec.route.metadata_incarnation)) return error.CatalogGenerationChanged;
            var merged_route = spec.route;
            // A lock enrollment stamp identifies its resource, not the row
            // preparation's authorization cut. Never upgrade OR regress that
            // captured cut; accepting metadata still checks its exact epoch.
            merged_route.catalog_revision = entry.route.catalog_revision;
            // Retain authenticated signers captured for this row preparation. Grants
            // and body digests are minted only after the final body exists.
            if (merged_route.admission_trigger_minter == null) merged_route.admission_trigger_minter = entry.route.admission_trigger_minter;
            if (merged_route.admission_relation_minter == null) {
                merged_route.admission_relation_minter = entry.route.admission_relation_minter;
                merged_route.admission_sql_relation_owner = entry.route.admission_sql_relation_owner;
            }
            if (merged_route.admission_relation_minter) |minter| if (merged_route.route.execution == .native_local) try merged_route.route.execution.native_local.requireConnectionOwner(minter.owner);
            // The chosen callback may only sign this retained participant's
            // actual immutable receipt set. Neither a route refresh nor a lock
            // directory can substitute the prepared program/row authority.
            const handoff = @import("antfly_local_sources").sql_catalog.trigger_handoff;
            if (participant.trigger_receipts.len != 0) {
                const minter = merged_route.admission_trigger_minter orelse return error.SqlTriggerContextRequired;
                const prepared_table = participant.trigger_receipts[0].program.table;
                if (prepared_table.id != merged_route.table_id or minter.table_id != prepared_table.id) return error.InvalidSqlTriggerManifest;
                for (participant.trigger_receipts) |receipt| if (!receipt.program.table.eql(prepared_table)) return error.InvalidSqlTriggerManifest;
                if (spec.schema_version) |version| if (prepared_table.schema_version != version) return error.CatalogGenerationChanged;
                if (!std.mem.eql(u8, &minter.table_fingerprint, &try prepared_table.fingerprint()) or
                    !std.mem.eql(u8, &minter.receipts_digest, &try handoff.receiptsDigest(a, participant.trigger_receipts))) return error.InvalidSqlTriggerManifest;
            } else if (merged_route.admission_trigger_minter != null) return error.InvalidSqlTriggerManifest;
            entry.route = merged_route;
            entry.schema_version = spec.schema_version;
            entry.sql_locks = admission;
            participant.route_fence = merged_route;
            participant.schema_version = spec.schema_version;
            return;
        }
        if (self.manifest.len == external_registry.max_participants) return error.CatalogCommandTooLarge;
        const id = try participantIdForGroupScoped(a, spec.table_name, spec.route.route.group_id, null, null);
        errdefer a.free(id);
        try self.participants.append(a, .{ .table_name = spec.table_name, .group_id = spec.route.route.group_id, .topology_epoch = spec.route.topology_epoch, .route_fence = spec.route, .schema_version = spec.schema_version });
        self.manifest = try a.realloc(self.manifest, self.manifest.len + 1);
        self.manifest[self.manifest.len - 1] = .{ .table_name = spec.table_name, .route = spec.route, .schema_version = spec.schema_version, .sql_locks = admission };
        self.participant_ids = try a.realloc(self.participant_ids, self.participant_ids.len + 1);
        self.participant_ids[self.participant_ids.len - 1] = id;
    }

    pub fn bindHistory(self: *ExternalPreparation, a: std.mem.Allocator, coordinator: completion_admission.Coordinator, transaction_id: [16]u8, begin_timestamp: u64, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        if (self.manifest.len == 0) return;
        if (self.history != null or self.publication_bindings != null) return error.InvalidTxnRequest;
        for (self.manifest) |part| if (part.route.route.execution != .replicated) return;
        const inputs = try a.alloc(completion_admission.Input, self.manifest.len);
        defer a.free(inputs);
        for (self.participants.items, inputs) |*part, *input| {
            var intent = part.intentRequest();
            // The independent revision reservation is bound to the external
            // admission owner when the prepare packet is dispatched.
            intent.document_revision_handoff = null;
            // Authority votes are built from sealed source packets after
            // BEGIN. The frozen history plan contains the row input only.
            intent.dag_domains = &.{};
            input.* = .{ .table_name = part.table_name, .group_id = part.group_id, .topology_epoch = part.topology_epoch, .intent = intent };
        }
        var history = (try coordinator.prepare(a, transaction_id, begin_timestamp, inputs, context)) orelse return;
        errdefer history.deinit();
        const owner = try history.plan.admission.coordinatorOwner();
        for (self.manifest, 0..) |part, index| {
            if (part.route.route.group_id != owner.group_id) continue;
            std.mem.swap(ExternalParticipant, &self.manifest[0], &self.manifest[index]);
            std.mem.swap(ParticipantTxn, &self.participants.items[0], &self.participants.items[index]);
            std.mem.swap([]const u8, &self.participant_ids[0], &self.participant_ids[index]);
            self.history = history;
            return;
        }
        return error.InvalidParticipant;
    }

    pub fn bindPublication(self: *ExternalPreparation, a: std.mem.Allocator, transaction_id: db_mod.types.TxnId, bindings: []const ?publication_installation.DemandBinding) !void {
        if (bindings.len != self.manifest.len) return error.InvalidCatalogRecord;
        const hashing = @import("antfly_local_sources").storage_db_logical_replication_request;
        for (bindings, self.manifest, self.participants.items, 0..) |candidate, *part, physical, index| {
            const binding = candidate orelse continue;
            try binding.roster.validate();
            // SQL writers pin the relational version on the physical intent.
            // Preserve the original intent and lock manifest when hashing it.
            const version = physical.relational_schema_version orelse part.schema_version orelse return error.CatalogGenerationChanged;
            if (part.route.route.execution != .replicated or binding.roster.relation.physical_table_id != part.route.table_id or
                version != binding.roster.relation.schema_version or
                (part.schema_version != null and part.schema_version.? != version)) return error.CatalogGenerationChanged;
            const ns = part.route.route.identity_namespace;
            const digests = try hashing.digests(a, .{
                .namespace = .{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id },
                .owner_group_id = part.route.route.group_id,
                .transaction_id = transaction_id,
                .member = @intCast(index),
                .topology_epoch = part.route.topology_epoch,
            }, physical.intentRequest());
            part.publication_capture = (try binding.bind(digests.body, digests.request)).reference;
        }
        self.publication_bindings = bindings;
    }

    fn captureDemand(self: *const ExternalPreparation, a: std.mem.Allocator, record: ExternalRecord, owner: transactions_mod.ExternalDecisionOwner, index: usize) !?publication_wire.Capture.Demand {
        const part = record.participants[index];
        const reference = part.publication_capture orelse return null;
        const bindings = self.publication_bindings orelse return error.CatalogPublicationProofPending;
        const binding = bindings[index] orelse return error.CatalogPublicationProofPending;
        var demand: publication_wire.Capture.Demand = .{
            .owner = owner,
            .transaction_id = record.identity.txn_id,
            .member = @intCast(index),
            .owner_group_id = part.route.route.group_id,
            .topology_epoch = part.route.topology_epoch,
            .reference = reference,
            .roster = binding.roster,
        };
        for (record.publication_capacities) |capacity| {
            if (capacity.member != index) continue;
            demand.capacity = try capacity.grant(a);
            break;
        }
        return demand;
    }

    /// A lost BEGIN/vote/publication reply leaves the immutable metadata job
    /// pending. Only its durable decision may authorize subsequent cleanup;
    /// ordinary coordinator status probes and best-effort aborts are forbidden.
    pub fn prepare(self: *const ExternalPreparation, a: std.mem.Allocator, worker: ParticipantWorker, authority: ExternalAuthority, identity: ExternalIdentity, options: ExecuteOptions) !ExternalRecord {
        var phase: enum { admission, begin, locks, vote, ordinary_vote, observe_vote, capture_plan, capacity_request, capacity_reserve, capacity_verify, capacity_record, capture_vote, capture_receipt, prepared } = .admission;
        errdefer if (comptime @import("builtin").mode == .debug) {
            const Diagnostics = struct {
                var reported: std.atomic.Value(u16) = .init(0);
            };
            const bit = @as(u16, 1) << @as(u4, @backingInt(phase));
            if (Diagnostics.reported.fetchOr(bit, .monotonic) & bit == 0)
                std.debug.print("SQL participant preparation failed phase={s}\n", .{@tagName(phase)});
        };
        const has_dag_participants = for (self.manifest) |member| {
            if (member.dag != null) break true;
        } else false;
        if (has_dag_participants and authority.dag_preparation == null) return error.GraphConstraintNotReady;
        try identity.validate();
        if (!std.mem.eql(u8, &identity.manifest_digest, &try external_registry.manifestDigest(a, self.manifest, identity.metadata_incarnation))) return error.InvalidCatalogMutation;
        const owner = try identity.owner(a);
        if (options.external_deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        var record = try authority.admit(authority.ptr, a, identity, self.manifest);
        try record.validate(a);
        if (!(try record.identity.owner(a)).eql(owner)) return error.ExternalTransactionDecisionChanged;
        if (record.phase == .prepared) return record;
        if (record.phase == .locking) return recoverExternalTransaction(a, worker, authority, identity.operation_id, 0, options);
        if (record.phase != .preparing) return error.InvalidPreparedTransactionPhase;
        var slots: [external_registry.max_participants]ExternalFanoutTask.Slot = undefined;
        phase = .begin;
        try runExternalFanout(a, worker, authority, record, self, .begin, &slots, options);
        phase = .locks;
        if (authority.prepare_locks) |prepare_locks| {
            var quanta: u8 = 0;
            while (!try prepare_locks(authority.ptr, a, record)) {
                if (options.external_deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
                quanta += 1;
                if (quanta == 8) {
                    if (options.fanout_io) |io| try io.sleep(.fromMilliseconds(1), .awake);
                    quanta = 0;
                }
            }
        } else for (record.participants) |part| if (part.sql_locks != null) return error.UnsupportedOperation;
        phase = .vote;
        if (has_dag_participants) {
            if (record.publicationCaptureMask() != 0) return error.InvalidTxnRequest;
            try runExternalFanout(a, worker, authority, record, self, .vote_dag_source, &slots, options);
            try runExternalFanout(a, worker, authority, record, self, .vote_dag_authority, &slots, options);
        } else if (record.publicationCaptureMask() == 0) {
            try runExternalFanout(a, worker, authority, record, self, .vote, &slots, options);
        } else {
            // Persist the ordinary votes before sending captured prepares.
            // Cold recovery can then complete the cohort from retained evidence.
            const ordinary = record.mask() & ~record.publicationCaptureMask() & ~record.votes;
            if (ordinary != 0) {
                phase = .ordinary_vote;
                try runExternalFanout(a, worker, authority, record, self, .vote_ordinary, &slots, options);
                record = try authority.advance(authority.ptr, a, record, .{ .vote = ordinary });
            }
            phase = .observe_vote;
            record = try collectPublicationVotes(a, authority, record, options.external_deadline_ns);
            const reserve = authority.reserve_capture orelse return error.UnsupportedOperation;
            for (record.participants, 0..) |part, index| {
                phase = .capture_plan;
                const demand = (try self.captureDemand(a, record, owner, index)) orelse continue;
                if (demand.capacity != null) continue;
                var intent = self.participants.items[index].intentRequest();
                intent.external_decision_owner = owner;
                phase = .capacity_request;
                const request = try publication_wire.Capacity.Request.init(a, demand, intent);
                defer a.free(request.frame);
                phase = .capacity_reserve;
                const receipt = try reserve(authority.ptr, a, part, request);
                phase = .capacity_verify;
                try receipt.value.require(a, demand);
                phase = .capacity_record;
                record = try authority.advance(authority.ptr, a, record, .{ .publication_capacity = receipt });
            }
            phase = .capture_vote;
            try runExternalFanout(a, worker, authority, record, self, .vote_capture, &slots, options);
            phase = .capture_receipt;
            record = try collectPublicationVotes(a, authority, record, options.external_deadline_ns);
            if (record.votes != record.mask()) return error.LogicalCaptureReceiptPending;
        }
        phase = .prepared;
        record = try authority.advance(authority.ptr, a, record, .prepare);
        if (record.phase == .locking) record = try recoverExternalTransaction(a, worker, authority, identity.operation_id, 0, options);
        try record.validate(a);
        if (!(try record.identity.owner(a)).eql(owner) or record.phase != .prepared) return error.ExternalTransactionDecisionChanged;
        return record;
    }
};

const ExternalFanoutTask = struct {
    const Operation = enum { begin, vote, vote_ordinary, vote_capture, vote_dag_source, vote_dag_authority, activate, resolve, visibility };
    const Slot = struct { err: ?anyerror = null, completed: bool = false, repair: bool = false };

    fn diagnoseDecisionFailure(operation: Operation) void {
        if (comptime @import("builtin").mode == .debug) {
            const Once = struct {
                var reported: std.atomic.Value(bool) = .init(false);
            };
            if (!Once.reported.swap(true, .monotonic))
                std.debug.print("SQL external delivery rejected phase={s} err=ExternalTransactionDecisionChanged\n", .{@tagName(operation)});
        }
    }

    fn run(worker: ParticipantWorker, authority: ExternalAuthority, record: ExternalRecord, preparation: ?*const ExternalPreparation, operation: Operation, index: usize, owner: transactions_mod.ExternalDecisionOwner, deadline: ?u64, resolver: ?DagSourceResolver, slot: *Slot) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        execute(arena.allocator(), worker, authority, record, preparation, operation, index, owner, deadline, resolver) catch |err| {
            if (err == error.ExternalTransactionDecisionChanged) diagnoseDecisionFailure(operation);
            if (operation == .visibility and isTerminalVisibilityRepair(err)) {
                slot.repair = true;
                slot.completed = true;
            } else slot.err = err;
            return;
        };
        slot.completed = true;
    }

    fn execute(a: std.mem.Allocator, worker: ParticipantWorker, authority: ExternalAuthority, record: ExternalRecord, preparation: ?*const ExternalPreparation, operation: Operation, index: usize, owner: transactions_mod.ExternalDecisionOwner, deadline: ?u64, resolver: ?DagSourceResolver) !void {
        if (deadline) |limit| try ensureDecisionRecoveryDeadline(limit);
        // Explicit metadata retirement substitutes no native execution. Its
        // canonical lost-image proof was durably joined to this exact manifest.
        if ((operation == .activate or operation == .resolve or operation == .visibility) and
            record.nativeRetirementMask() & (@as(u64, 1) << @intCast(index)) != 0) return;
        var p = record.participants[index];
        if (preparation) |prepared| {
            const captured = prepared.manifest[index];
            if (captured.route.table_id != p.route.table_id or captured.route.topology_epoch != p.route.topology_epoch or
                !std.meta.eql(captured.route.route, p.route.route)) return error.CatalogGenerationChanged;
            p.route.admission_relation_minter = captured.route.admission_relation_minter;
            p.route.admission_trigger_minter = captured.route.admission_trigger_minter;
            p.route.admission_sql_relation_owner = captured.route.admission_sql_relation_owner;
        }
        if (record.identity.history_completion) |admission| {
            if (operation != .activate) {
                const dispatch = authority.dispatch_history orelse return error.UnsupportedOperation;
                const plan_index = for (admission.participants, 0..) |member, at| {
                    if (member.routed_owner.?.group_id == p.route.route.group_id) break at;
                } else return error.InvalidParticipant;
                const member = admission.participants[plan_index];
                if (operation == .resolve and record.decision.?.status == .committed) {
                    if (p.dag) |dag| if (dag.capturesSource()) {
                        const port = resolver orelse return error.GraphConstraintNotReady;
                        return checkDagPort(port.resolve(port.ptr, a, p.table_name, p.route, record.identity.txn_id, owner, record.decision.?.version, record.participants, member.routed_owner));
                    };
                }
                var prepared_input: ?@import("antfly_local_sources").api_internal_batch.OwnedBatchRequest = null;
                defer if (prepared_input) |*owned| owned.deinit(a);
                var trigger_proof: ?[]const u8 = null;
                defer if (trigger_proof) |proof| a.free(proof);
                const request: db_mod.types.BatchRequest = switch (operation) {
                    .begin => blk: {
                        const plan = &preparation.?.history.?.plan;
                        var batch = try plan.begin(plan_index);
                        batch.timestamp_ns = plan.created_at_ns;
                        batch.transaction.?.begin.external_decision_owner = owner;
                        batch.transaction.?.begin.sql_locks = try p.lockReference(record.identity, a);
                        batch.transaction.?.begin.document_revision_scope = if (preparation.?.participants.items[index].document_revision_handoff) |handoff| handoff.scope else null;
                        break :blk batch;
                    },
                    .vote, .vote_ordinary, .vote_capture, .vote_dag_source, .vote_dag_authority => blk: {
                        const plan = &preparation.?.history.?.plan;
                        prepared_input = plan.prepare(a, plan_index) catch |err| {
                            std.log.debug("history participant input rejected phase={s} group={} err={s}", .{ @tagName(operation), p.route.route.group_id, @errorName(err) });
                            return err;
                        };
                        var batch = prepared_input.?.req;
                        batch.transaction.?.prepare.external_decision_owner = owner;
                        batch.transaction.?.prepare.document_revision_handoff = preparation.?.participants.items[index].document_revision_handoff;
                        batch.transaction.?.prepare.publication_capture = try preparation.?.captureDemand(a, record, owner, index);
                        if (operation == .vote_dag_source or operation == .vote_dag_authority) {
                            var intent = try db_mod.types.TransactionIntentRequest.fromBatch(batch);
                            prepareDagVote(a, authority, record, p, owner, operation, &intent) catch |err| {
                                std.log.debug("graph history vote planning failed phase={s} group={} err={s}", .{ @tagName(operation), p.route.route.group_id, @errorName(err) });
                                return err;
                            };
                            if (operation == .vote_dag_authority and p.dag.?.capturesSource()) {
                                const time = batch.timestamp_ns;
                                const scheme = batch.document_version_scheme;
                                batch = intent.asBatch(record.identity.txn_id, p.route.topology_epoch);
                                batch.timestamp_ns = time;
                                batch.document_version_scheme = scheme;
                                batch.sync_level = .write;
                            } else {
                                batch.transaction.?.prepare.dag_domains = intent.dag_domains;
                                batch.transaction.?.prepare.dag_source_provisional = intent.dag_source_provisional;
                            }
                        }
                        if (batch.trigger_receipts.len != 0) {
                            const minter = p.route.admission_trigger_minter orelse return error.SqlTriggerContextRequired;
                            batch = try @import("antfly_local_sources").sql_catalog.trigger_native_admission.seal(a, minter, p.route.route.group_id, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), batch);
                            trigger_proof = batch.trigger_preparation_proof;
                        }
                        break :blk batch;
                    },
                    .resolve, .visibility => .{ .sync_level = if (operation == .visibility) record.decision.?.sync_level else .write, .transaction = .{ .resolve = .{
                        .txn_id = record.identity.txn_id,
                        .status = if (record.decision.?.status == .committed) .committed else .aborted,
                        .commit_version = record.decision.?.version,
                        .completion_owner = member.routed_owner,
                        .external_decision_owner = owner,
                    } } },
                    else => unreachable,
                };
                dispatch(authority.ptr, a, member, p, request, deadline) catch |err| {
                    std.log.debug("history participant dispatch failed phase={s} group={} err={s}", .{ @tagName(operation), p.route.route.group_id, @errorName(err) });
                    return err;
                };
                if (operation == .vote_dag_source and request.transaction.?.prepare.dag_source_provisional) {
                    sealDagVote(a, authority, record, p, owner) catch |err| {
                        std.log.debug("graph history source seal failed group={} err={s}", .{ p.route.route.group_id, @errorName(err) });
                        return err;
                    };
                }
                return;
            }
        }
        switch (operation) {
            .begin => try worker.beginGroup(a, p.route.route.group_id, p.table_name, .{
                .txn_id = record.identity.txn_id,
                .begin_timestamp = record.identity.begin_timestamp,
                .topology_epoch = p.route.topology_epoch,
                .route_fence = p.route,
                .retain_terminal = true,
                .participants = preparation.?.participant_ids,
                .external_decision_owner = owner,
                .sql_locks = try p.lockReference(record.identity, a),
                .document_revision_scope = if (preparation.?.participants.items[index].document_revision_handoff) |handoff| handoff.scope else null,
            }),
            .vote, .vote_ordinary, .vote_capture, .vote_dag_source, .vote_dag_authority => {
                var intent = preparation.?.participants.items[index].intentRequest();
                intent.external_decision_owner = owner;
                intent.publication_capture = try preparation.?.captureDemand(a, record, owner, index);
                try prepareDagVote(a, authority, record, p, owner, operation, &intent);
                try worker.prepareGroup(a, p.route.route.group_id, p.table_name, .{ .txn_id = record.identity.txn_id, .topology_epoch = p.route.topology_epoch, .route_fence = p.route, .req = intent });
                if (intent.dag_source_provisional) try sealDagVote(a, authority, record, p, owner);
            },
            .activate => try worker.prepareGroup(a, p.route.route.group_id, p.table_name, .{
                .txn_id = record.identity.txn_id,
                .topology_epoch = p.route.topology_epoch,
                .route_fence = p.route,
                .req = .{ .external_decision_owner = owner, .external_activation = true },
            }),
            .resolve, .visibility => {
                if (operation == .resolve and record.journalsGeneratedDagUpload()) {
                    if (p.dag) |dag| if (dag.votesAsAuthority() and !dag.capturesSource()) {
                        const port = resolver orelse return error.GraphConstraintNotReady;
                        const resolve_authority = port.resolve_journaled_authority orelse return error.GraphConstraintNotReady;
                        return checkDagPort(resolve_authority(port.ptr, a, p, record.identity.txn_id, owner, if (record.decision.?.status == .committed) .committed else .aborted, record.decision.?.version));
                    };
                }
                if (operation == .resolve and record.decision.?.status == .aborted) {
                    if (p.dag) |dag| if (dag.publication_upload != null) {
                        const port = resolver orelse return error.GraphConstraintNotReady;
                        const abort = port.abort_generated orelse return error.GraphConstraintNotReady;
                        return checkDagPort(abort(port.ptr, a, p, record.identity.txn_id, owner, record.decision.?.version, record.decision.?.graph_cycle));
                    };
                }
                if (operation == .resolve and record.decision.?.status == .committed) {
                    const durable_source = if (p.dag) |dag| dag.capturesSource() else false;
                    if (durable_source) {
                        const port = resolver orelse return error.GraphConstraintNotReady;
                        return checkDagPort(port.resolve(port.ptr, a, p.table_name, p.route, record.identity.txn_id, owner, record.decision.?.version, record.participants, null));
                    }
                }
                const request: TxnResolveRequest = .{
                    .route_fence = if (p.route.route.execution == .native_local) p.route else null,
                    .txn_id = record.identity.txn_id,
                    .status = if (record.decision.?.status == .committed) .committed else .aborted,
                    .commit_version = record.decision.?.version,
                    // Private commits separate durable row resolution from
                    // asynchronous index visibility. Only the second barrier
                    // can classify an index failure as terminal repair debt.
                    .sync_level = if (operation == .resolve and record.identity.autoCommit()) .write else record.decision.?.sync_level,
                    // Native enlistment and the exact immutable decision owner
                    // authorize phase two. Never replan a durable decision or
                    // wait on a mutable full-catalog projection to deliver it.
                    .topology_epoch = 0,
                    .external_decision_owner = owner,
                };
                if (deadline) |limit| try worker.resolveGroupUntil(a, p.route.route.group_id, p.table_name, request, limit) else try worker.resolveGroupWithCancellation(a, p.route.route.group_id, p.table_name, request, .none);
            },
        }
    }

    fn prepareDagVote(a: std.mem.Allocator, authority: ExternalAuthority, record: ExternalRecord, participant: ExternalParticipant, owner: transactions_mod.ExternalDecisionOwner, operation: Operation, intent: *db_mod.types.TransactionIntentRequest) !void {
        const dag = participant.dag orelse return;
        if (operation != .vote_dag_authority) {
            intent.dag_domains = &.{};
            intent.dag_source_provisional = dag.capturesSource();
            return;
        }
        const port = authority.dag_preparation orelse return error.GraphConstraintNotReady;
        if (dag.capturesSource()) {
            // The second vote attaches authority to the sealed source
            // without repeating its already prepared row intent.
            intent.* = .{ .external_decision_owner = owner, .schema_version = intent.schema_version, .completion_owner = intent.completion_owner };
        }
        intent.dag_authority_journal = record.journalsGeneratedDagUpload();
        try checkDagPort(port.plan(port.ptr, a, participant, record.identity.txn_id, record.participants, &intent.dag_domains));
        if (intent.dag_domains.len != dag.domains.len) return error.GraphConstraintAttemptConflict;
        for (intent.dag_domains, dag.domains) |vote, domain| {
            if (!std.mem.eql(u8, &vote.domain, &domain) or !std.mem.eql(u8, &vote.attempt.transaction, &record.identity.txn_id))
                return error.GraphConstraintAttemptConflict;
        }
    }

    fn sealDagVote(a: std.mem.Allocator, authority: ExternalAuthority, record: ExternalRecord, participant: ExternalParticipant, owner: transactions_mod.ExternalDecisionOwner) !void {
        const seal: GeneratedDagSourceSeal = if (participant.dag.?.publication_upload != null)
            authority.generated_source_seal orelse return error.GraphConstraintNotReady
        else ordinary: {
            const port = authority.dag_preparation orelse return error.GraphConstraintNotReady;
            break :ordinary .{ .ptr = port.ptr, .seal = port.seal };
        };
        try checkDagPort(seal.seal(seal.ptr, a, participant, record.identity.txn_id, owner, record.identity.begin_timestamp));
    }
};

fn runExternalFanout(a: std.mem.Allocator, worker: ParticipantWorker, authority: ExternalAuthority, record: ExternalRecord, preparation: ?*const ExternalPreparation, operation: ExternalFanoutTask.Operation, slots: *[external_registry.max_participants]ExternalFanoutTask.Slot, options: ExecuteOptions) !void {
    const owner = try record.identity.owner(a);
    const dag_source_resolver = options.dag_source_resolver orelse authority.dag_source_resolver;
    for (slots) |*slot| slot.* = .{};
    const skip = switch (operation) {
        .vote => record.votes,
        .vote_dag_source, .vote_dag_authority => mask: {
            var mask = record.votes;
            for (record.participants, 0..) |participant, i| {
                const include = if (participant.dag) |dag|
                    if (operation == .vote_dag_authority) dag.votesAsAuthority() else dag.capturesSource()
                else
                    operation == .vote_dag_source;
                if (!include) mask |= @as(u64, 1) << @intCast(i);
            }
            break :mask mask;
        },
        .vote_ordinary => record.votes | record.publicationCaptureMask(),
        .vote_capture => record.votes | (record.mask() & ~record.publicationCaptureMask()),
        .activate => record.activations,
        .resolve => mask: {
            var mask = record.resolutions;
            if (record.decision.?.status == .committed) {
                var sources: u64 = 0;
                for (record.participants, 0..) |participant, i| {
                    const source = if (participant.dag) |dag| dag.capturesSource() else false;
                    if (source) sources |= @as(u64, 1) << @intCast(i);
                }
                // Finish all authorities before any source consumes a receipt.
                if ((record.mask() & ~sources & ~record.resolutions) != 0) mask |= sources;
            }
            break :mask mask;
        },
        .visibility => record.visibility,
        else => 0,
    };
    const abort_on_version_conflict = record.identity.kind == .session_commit and switch (operation) {
        .vote, .vote_ordinary, .vote_capture, .vote_dag_source, .vote_dag_authority => true,
        else => false,
    };
    var first_failure: ?anyerror = null;
    const width = fanoutWidth(options, record.participants.len);
    var start: usize = 0;
    while (start < record.participants.len) : (start += width) {
        if (options.external_deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        const end = @min(start + width, record.participants.len);
        var group: std.Io.Group = .init;
        for (start..end) |i| {
            if (skip & (@as(u64, 1) << @intCast(i)) != 0) continue;
            if (options.fanout_io) |io| {
                group.concurrent(io, ExternalFanoutTask.run, .{ worker, authority, record, preparation, operation, i, owner, options.external_deadline_ns, dag_source_resolver, &slots[i] }) catch ExternalFanoutTask.run(worker, authority, record, preparation, operation, i, owner, options.external_deadline_ns, dag_source_resolver, &slots[i]);
            } else ExternalFanoutTask.run(worker, authority, record, preparation, operation, i, owner, options.external_deadline_ns, dag_source_resolver, &slots[i]);
        }
        if (options.fanout_io) |io| awaitFanout(&group, io);
        for (slots[start..end]) |slot| if (slot.err) |err| {
            if (first_failure == null) first_failure = err;
            // A definite no vote closes this preparing revision. Publish it
            // before another batch can consume the deadline. Lost replies
            // alone may hide a successful vote.
            if (abort_on_version_conflict and err == error.VersionConflict) {
                const version = try authority.next_version(authority.ptr, record.identity.begin_timestamp);
                _ = try authority.advance(authority.ptr, a, record, .{ .abort = version });
                return err;
            }
        };
    }
    if (first_failure) |err| return err;
}

fn collectPublicationVotes(a: std.mem.Allocator, authority: ExternalAuthority, initial: ExternalRecord, limit: ?u64) !ExternalRecord {
    var record = initial;
    if (record.publication_capacities.len == 0) return record;
    const observe = authority.observe_capture orelse return error.UnsupportedOperation;
    for (initial.publication_capacities) |capacity| {
        const bit = @as(u64, 1) << @intCast(capacity.member);
        if (record.votes & bit != 0) continue;
        if (limit) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        const receipt = (try observe(authority.ptr, a, record.participants[capacity.member], capacity)) orelse continue;
        if (receipt.reference.participant != capacity.member) return error.ExternalTransactionDecisionChanged;
        record = try authority.advance(authority.ptr, a, record, .{ .publication_vote = receipt });
    }
    return record;
}

fn collectPublicationTerminals(a: std.mem.Allocator, authority: ExternalAuthority, initial: ExternalRecord, limit: ?u64) !ExternalRecord {
    var record = initial;
    if (record.publication_capacities.len == record.publication_terminals.len + record.publication_abort_fences.len) return record;
    const observe = authority.observe_terminal orelse return error.UnsupportedOperation;
    var retained: u64 = 0;
    for (initial.publication_terminals) |terminal| retained |= @as(u64, 1) << @intCast(terminal.capture_ref.participant);
    for (initial.publication_abort_fences) |fence| retained |= @as(u64, 1) << @intCast(fence.member);
    for (initial.publication_capacities) |capacity| {
        if (retained & (@as(u64, 1) << @intCast(capacity.member)) != 0) continue;
        if (limit) |deadline| try ensureDecisionRecoveryDeadline(deadline);
        const receipt = (try observe(authority.ptr, a, record.participants[capacity.member], capacity)) orelse continue;
        const action: ExternalAction = switch (receipt) {
            .captured => |terminal| blk: {
                if (terminal.value.capture_ref.participant != capacity.member) return error.ExternalTransactionDecisionChanged;
                break :blk .{ .publication_terminal = terminal };
            },
            .absent => |fence| blk: {
                if (fence.value.member != capacity.member) return error.ExternalTransactionDecisionChanged;
                break :blk .{ .publication_abort_fence = fence };
            },
        };
        record = try authority.advance(authority.ptr, a, record, action);
    }
    return record;
}

/// Resumes solely from metadata and native journals, without loading, parsing,
/// or re-executing SQL. A bounded pass crosses at most eight native phase or
/// lock quanta. Prepared votes have no timeout; only an unfinished admission may
/// be aborted by expiry. Every failed delivery remains explicit recovery debt.
/// The accepting metadata writer checks the owner receipts. Pending proof
/// yields the current decision so another recovery pass can resume it.
pub fn recoverCatalogCompletion(a: std.mem.Allocator, authority: ExternalAuthority, record: ExternalRecord, outcome: external_registry.CatalogOutcome) !ExternalRecord {
    return (try recoverCatalogQuantum(a, authority, record, outcome)).record;
}

const CatalogQuantum = struct { record: ExternalRecord, advanced: bool = false };

fn recoverCatalogQuantum(a: std.mem.Allocator, authority: ExternalAuthority, record: ExternalRecord, outcome: external_registry.CatalogOutcome) !CatalogQuantum {
    if (authority.drive_catalog) |drive| {
        const advanced = drive(authority.ptr, a, record, outcome) catch |err| switch (err) {
            error.CatalogPublicationProofPending => return .{ .record = record },
            else => return err,
        };
        // Owner receipts advance the restore job independently of the
        // prepared transaction revision. Both are real recovery progress.
        if (advanced) return .{ .record = record, .advanced = true };
    }
    const next = authority.advance(authority.ptr, a, record, .{ .catalog_complete = outcome }) catch |err| switch (err) {
        error.CatalogPublicationProofPending => return .{ .record = record },
        else => return err,
    };
    return .{ .record = next, .advanced = next.revision != record.revision };
}

fn releaseExternalHistory(a: std.mem.Allocator, authority: ExternalAuthority, record: ExternalRecord, owner: transactions_mod.ExternalDecisionOwner, deadline: ?u64) !ExternalRecord {
    const admission = record.identity.history_completion orelse return error.InvalidCatalogRecord;
    const certificate = record.history_certificate orelse return error.InvalidCatalogRecord;
    const dispatch = authority.dispatch_history orelse return error.UnsupportedOperation;
    var released: u64 = 0;
    var remaining: u8 = 8;
    for (record.participants, 0..) |part, index| {
        const bit = @as(u64, 1) << @as(u6, @intCast(index));
        if (record.history_released & bit != 0) continue;
        const member = for (admission.participants) |member| {
            if (member.routed_owner.?.group_id == part.route.route.group_id) break member;
        } else return error.InvalidParticipant;
        dispatch(authority.ptr, a, member, part, .{ .sync_level = .write, .transaction = .{
            .publish_completion = .{
                .txn_id = record.identity.txn_id,
                .completion_owner = member.routed_owner.?,
                .release = .{ .decision_owner = owner, .certificate_digest = certificate },
            },
        } }, deadline) catch |err| {
            if (released == 0) return err;
            break;
        };
        released |= bit;
        remaining -= 1;
        if (remaining == 0) break;
    }
    if (released == 0) return record;
    return authority.advance(authority.ptr, a, record, .{ .history_released = released });
}

fn releaseJournaledDagReceipts(a: std.mem.Allocator, resolver: ?DagSourceResolver, record: ExternalRecord, member: ExternalParticipant, owner: transactions_mod.ExternalDecisionOwner, participants: []const []const u8) !bool {
    if (member.dag == null or record.decision.?.status != .committed or !record.journalsGeneratedDagUpload()) return false;
    const port = resolver orelse return error.GraphConstraintNotReady;
    const release = port.release_journaled_receipts orelse return error.GraphConstraintNotReady;
    try checkDagPort(release(port.ptr, a, member, record.identity.txn_id, owner, record.decision.?.version, participants));
    return true;
}

pub fn recoverExternalTransaction(a: std.mem.Allocator, worker: ParticipantWorker, authority: ExternalAuthority, operation_id: [16]u8, now_ns: u64, options: ExecuteOptions) !ExternalRecord {
    var record = (try authority.read(authority.ptr, a, operation_id)) orelse return error.SqlPreparedTransactionNotFound;
    try record.validate(a);
    if (!std.mem.eql(u8, &operation_id, &record.identity.operation_id)) return error.ExternalTransactionDecisionChanged;
    const owner = try record.identity.owner(a);
    if (record.phase != .retired) {
        if (authority.retire_native) |retire| record = try retire(authority.ptr, a, record);
    }
    if (record.phase == .preparing and record.publicationCaptureMask() != 0) {
        record = try collectPublicationVotes(a, authority, record, options.external_deadline_ns);
        if (record.votes == record.mask()) record = try authority.advance(authority.ptr, a, record, .prepare);
    }
    if (external_registry.recoveryDecision(record, now_ns)) |decision| {
        const version = try authority.next_version(authority.ptr, record.identity.begin_timestamp);
        record = try authority.advance(authority.ptr, a, record, switch (decision) {
            .abort => .{ .abort = version },
            .commit => .{ .commit = .{ .version = version, .sync_level = record.identity.commit_sync_level } },
        });
    } else if (record.phase == .preparing) return record;
    var slots: [external_registry.max_participants]ExternalFanoutTask.Slot = undefined;
    for (0..8) |_| {
        try record.validate(a);
        if (!(try record.identity.owner(a)).eql(owner)) return error.ExternalTransactionDecisionChanged;
        if (record.pendingCatalogCompletion()) |outcome| {
            if (options.external_deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
            const progressed = try recoverCatalogQuantum(a, authority, record, outcome);
            if (!progressed.advanced) return record;
            record = progressed.record;
            continue;
        }
        switch (record.phase) {
            .preparing, .prepared, .retired => return record,
            .locking => record = try authority.advance(authority.ptr, a, record, .lock_handoff),
            .decided, .active => {
                const operation: ExternalFanoutTask.Operation = if (record.decision.?.status == .committed and record.phase == .decided) .activate else .resolve;
                const failure: ?anyerror = failure: {
                    runExternalFanout(a, worker, authority, record, null, operation, &slots, options) catch |err| break :failure err;
                    break :failure null;
                };
                var completed: u64 = 0;
                for (slots[0..record.participants.len], 0..) |slot, i| if (slot.completed) {
                    completed |= @as(u64, 1) << @intCast(i);
                };
                if (completed != 0) record = try authority.advance(authority.ptr, a, record, if (operation == .activate) .{ .activate = completed } else .{ .resolve = completed });
                if (failure) |err| return err;
            },
            .resolved => {
                // Row-resolution ACKs are durable before lock retirement.
                // Do not replay row resolution while its own lock owner is
                // closing, and do not release native retention before this
                // separately resumable control barrier completes.
                if (record.native_lock_releases != record.nativeLockMask()) {
                    const resolve_locks = authority.resolve_locks orelse return error.UnsupportedOperation;
                    if (!try resolve_locks(authority.ptr, a, record)) continue;
                    record = try authority.advance(authority.ptr, a, record, .{ .native_locks_released = record.nativeLockMask() });
                    continue;
                }
                if (record.hasPreparedLocks() and !record.locks_released) {
                    record = try authority.advance(authority.ptr, a, record, .lock_release);
                    continue;
                }
                if (record.visibility != record.visibilityMask()) {
                    const failure: ?anyerror = failure: {
                        runExternalFanout(a, worker, authority, record, null, .visibility, &slots, options) catch |err| break :failure err;
                        break :failure null;
                    };
                    var complete: u64 = 0;
                    var repair: u64 = 0;
                    for (slots[0..record.participants.len], 0..) |slot, i| if (slot.completed) {
                        const bit = @as(u64, 1) << @intCast(i);
                        complete |= bit;
                        if (slot.repair) repair |= bit;
                    };
                    if (complete != 0) record = try authority.advance(authority.ptr, a, record, .{ .visibility = .{ .complete = complete, .repair = repair } });
                    if (failure) |err| return err;
                    continue;
                }
                if (options.external_deadline_ns) |deadline| try ensureDecisionRecoveryDeadline(deadline);
                record = try collectPublicationTerminals(a, authority, record, options.external_deadline_ns);
                if (record.publication_capacities.len != record.publication_terminals.len + record.publication_abort_fences.len)
                    return error.CatalogPublicationProofPending;
                if (record.identity.history_completion != null and record.decision.?.status == .committed and record.history_certificate == null) {
                    const publish = authority.publish_history orelse return error.UnsupportedOperation;
                    const digest = (try publish(authority.ptr, a, record)) orelse return error.CatalogPublicationProofPending;
                    record = try authority.advance(authority.ptr, a, record, .{ .history_published = digest });
                    continue;
                }
                if (record.history_certificate != null and record.history_released != record.mask()) {
                    record = try releaseExternalHistory(a, authority, record, owner, options.external_deadline_ns);
                    continue;
                }
                const dag_resolver = options.dag_source_resolver orelse authority.dag_source_resolver;
                // Native participants and committed DAG shards retain custody until
                // metadata has durably recorded resolution and lock release.
                // Peer records have a local roster; the coordinator below has
                // the complete roster. Canonically lost images use retirement.
                for (record.participants, 0..) |participant, index| {
                    const native = participant.route.route.execution == .native_local;
                    const dag_handoff = participant.dag != null and record.decision.?.status == .committed;
                    if (index == 0 or (!native and !dag_handoff) or
                        record.nativeRetirementMask() & (@as(u64, 1) << @intCast(index)) != 0) continue;
                    // A history follower enlists the original coordinator
                    // as its single durable roster member.
                    const id = if (record.identity.history_completion) |admission|
                        (try admission.coordinatorMember()).locator
                    else
                        try participantIdForGroupScoped(a, participant.table_name, participant.route.route.group_id, null, null);
                    defer if (record.identity.history_completion == null) a.free(id);
                    if (try releaseJournaledDagReceipts(a, dag_resolver, record, participant, owner, &.{id})) continue;
                    const acknowledged = single: {
                        const callback = worker.vtable.acknowledge_group orelse break :single false;
                        callback(worker.ptr, a, participant.route.route.group_id, participant.table_name, .{
                            .txn_id = record.identity.txn_id,
                            .participant = id,
                            .admission_deadline_ns = terminalDeadline(options),
                            .route_fence = if (native) participant.route else null,
                            .external_decision_owner = if (native) owner else null,
                        }) catch |err| switch (err) {
                            error.UnsupportedOperation, error.UnsupportedRaftBatchProtocolVersion => break :single false,
                            else => return err,
                        };
                        break :single true;
                    };
                    if (!acknowledged) {
                        const callback = worker.vtable.acknowledge_many_group orelse return error.UnsupportedOperation;
                        try callback(worker.ptr, a, participant.route.route.group_id, participant.table_name, .{
                            .txn_id = record.identity.txn_id,
                            .participants = &.{id},
                            .admission_deadline_ns = terminalDeadline(options),
                            .route_fence = if (native) participant.route else null,
                            .external_decision_owner = if (native) owner else null,
                        });
                    }
                }
                if (record.participants.len != 0 and (record.nativeRetirementMask() | record.catalog_retired) & 1 == 0) {
                    const ids = try a.alloc([]const u8, record.participants.len);
                    var initialized: usize = 0;
                    defer {
                        for (ids[0..initialized]) |id| a.free(id);
                        a.free(ids);
                    }
                    for (record.participants, ids) |p, *id| {
                        id.* = try participantIdForGroupScoped(a, p.table_name, p.route.route.group_id, null, null);
                        initialized += 1;
                    }
                    const coordinator = record.participants[0];
                    // The durable resolved record is the metadata handoff.
                    // Include the coordinator only after every primary ACK.
                    if (!try releaseJournaledDagReceipts(a, dag_resolver, record, coordinator, owner, ids)) {
                        const batch: TxnAcknowledgeManyRequest = .{ .admission_deadline_ns = terminalDeadline(options), .txn_id = record.identity.txn_id, .participants = ids, .route_fence = if (coordinator.route.route.execution == .native_local) coordinator.route else null, .external_decision_owner = if (coordinator.route.route.execution == .native_local) owner else null };
                        const batched = batched: {
                            const callback = worker.vtable.acknowledge_many_group orelse break :batched false;
                            callback(worker.ptr, a, coordinator.route.route.group_id, coordinator.table_name, batch) catch |err| switch (err) {
                                error.UnsupportedOperation, error.UnsupportedRaftBatchProtocolVersion => break :batched false,
                                else => return err,
                            };
                            break :batched true;
                        };
                        if (!batched) {
                            const callback = worker.vtable.acknowledge_group orelse return error.UnsupportedOperation;
                            for (ids) |id| try callback(worker.ptr, a, coordinator.route.route.group_id, coordinator.table_name, .{ .txn_id = record.identity.txn_id, .participant = id, .admission_deadline_ns = batch.admission_deadline_ns, .route_fence = batch.route_fence, .external_decision_owner = batch.external_decision_owner });
                        }
                    }
                }
                record = try authority.advance(authority.ptr, a, record, .handoff);
                return record;
            },
        }
    }
    if (record.phase == .prepared or record.phase == .retired) return record;
    return error.CommitDecisionUnknown;
}

const ParticipantFanoutSlot = struct {
    submitted_ns: u64 = 0,
    finished_ns: u64 = 0,
    delivery: ?CommitTelemetry.Delivery = null,
    err: ?anyerror = null,
    acknowledgement_err: ?anyerror = null,
    acknowledgement_ready: bool = false,
    /// Begin failures other than a definite routing miss may have applied
    /// before their response failed and therefore require an abort delivery.
    may_have_transaction_state: bool = false,
    propagation_pending: bool = false,
    // Only the projection pass can set this, after a durable decision receipt.
    projection_pending_after_delivery: bool = false,

    fn failProjection(self: *ParticipantFanoutSlot, failure: anyerror) void {
        self.err = if (isPostCommitVisibilityError(failure)) failure else error.CommitVisibilityNotSatisfied;
        // Remote owners normalize retryable projection waits to visibility
        // pending. Classify the original failure, before mapping unknown errors
        // to the same public response. Only the projection pass has receipts.
        self.projection_pending_after_delivery = switch (failure) {
            error.CommitVisibilityNotSatisfied, error.EnrichmentRetryInProgress, error.Canceled, error.Cancelled, error.DeadlineExceeded, error.Timeout, error.EnrichmentWaitCanceled, error.EnrichmentWaitTimeout => true,
            else => false,
        };
    }

    fn reset(self: *ParticipantFanoutSlot) void {
        self.* = .{};
    }
};

/// Participant implementations expose the same post-commit visibility state
/// through two boundaries: local workers retain the storage error, while the
/// internal HTTP protocol normalizes retryable visibility to the public
/// transaction error. Keep the semantic classification in one place so a
/// transported 202 cannot be mistaken for failed phase-two delivery.
fn isPostCommitVisibilityError(err: anyerror) bool {
    return switch (err) {
        error.CommitVisibilityNotSatisfied,
        error.EnrichmentWaitCanceled,
        error.EnrichmentWaitTimeout,
        error.EnrichmentRetryInProgress,
        error.EnrichmentWorkerFailed,
        => true,
        else => false,
    };
}

fn isTerminalVisibilityRepair(err: anyerror) bool {
    return err == error.EnrichmentWorkerFailed;
}

fn fanoutWidth(options: ExecuteOptions, participant_count: usize) usize {
    if (options.fanout_io == null or participant_count <= 1) return 1;
    return @min(@max(options.max_parallel_participants, 1), participant_count);
}

fn awaitFanout(group: *std.Io.Group, io: std.Io) void {
    // Group.await only reports cancellation after every submitted task has
    // finished. Transaction coordination is not itself cancelable once a
    // participant RPC has started, so consume that signal after joining.
    group.await(io) catch {};
}

pub fn executeCrossGroup(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    worker: ParticipantWorker,
    table_name: []const u8,
    txn_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    commit_version: u64,
    req: db_mod.types.TransactionIntentRequest,
    trace_writer: ?tracing.AntflyTraceWriter,
) !ExecuteResult {
    if (req.source_admission != null) return error.UnsupportedOperation;
    if (req.range_guards.len != 0 or req.dag_domains.len != 0) return error.InvalidTxnRequest;
    const tables = [_]TableCommitRequest{.{
        .table_name = table_name,
        .commit_requires = req.commit_requires,
        .row_policy_principal_proof = req.row_policy_principal_proof,
        .row_policy_database = req.row_policy_database,
        .row_policy_admitted_at_seconds = req.row_policy_admitted_at_seconds,
        .normalized_graph_rows = req.normalized_graph_rows,
        .writes = req.writes,
        .deletes = req.deletes,
        .transforms = req.transforms,
        .graph_preparation = req.graph_preparation,
        .graph_writes = req.graph_writes,
        .graph_deletes = req.graph_deletes,
        .predicates = req.predicates,
        .integrity = req.integrity,
        .integrity_commands = req.integrity_commands,
        .relational_activation = req.relational_activation,
        .relational_retirement = req.relational_retirement,
        .relational_index_maintenance = req.relational_index_maintenance,
        .schema_version = req.schema_version,
        .relational_schema_version = req.relational_schema_version,
        .relational_integrity_generation_set = req.relational_integrity_generation_set,
        .restore_staging_scope = req.restore_staging_scope,
        .restore_staging_plan_id = req.restore_staging_plan_id,
        .relational_repair = req.relational_repair,
    }};
    const outcome = executeMultiTableCommit(
        alloc,
        catalog,
        worker,
        txn_id,
        begin_timestamp,
        commit_version,
        &tables,
        .propose,
        trace_writer,
    ) catch |err| return if (err == error.PreDispatchCatalogGenerationChanged) error.CatalogGenerationChanged else err;
    return switch (outcome) {
        .committed => |committed| .{ .participant_count = committed.participant_count },
        .conflict => |conflict| if (conflict.phase == .begin and std.mem.eql(u8, conflict.message, "topology changed")) error.TopologyChanged else error.IntentConflict,
    };
}

pub fn executeMultiTableCommit(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    commit_version: u64,
    tables: []const TableCommitRequest,
    sync_level: db_mod.types.SyncLevel,
    trace_writer: ?tracing.AntflyTraceWriter,
) !CommitOutcome {
    return executeMultiTableCommitWithOptions(
        alloc,
        catalog,
        worker,
        txn_id,
        begin_timestamp,
        commit_version,
        tables,
        sync_level,
        trace_writer,
        .{},
    );
}

pub fn executeMultiTableCommitWithOptions(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    commit_version: u64,
    tables: []const TableCommitRequest,
    sync_level: db_mod.types.SyncLevel,
    trace_writer: ?tracing.AntflyTraceWriter,
    options: ExecuteOptions,
) !CommitOutcome {
    // Root-local source receipts cannot be silently discarded by routing.
    // The source-head anchor and participant receipts must be compiled first.
    for (tables) |table| if (table.source_admission != null) return error.UnsupportedOperation;
    var span = CommitTelemetry.Span.begin(.transaction_commit);
    span.statement_id = options.completion_context.write_trace_id;
    var stats: CommitTelemetry.Commit = .{};
    span.commit = &stats;
    var timing = StatementWriteTimer.start();
    timing.commit = &stats;
    timing.boundary_ns = span.start_ns;
    defer {
        stats.tail_ns = platform_time.monotonicNs() -| timing.boundary_ns;
        span.finish(null);
    }
    return executeMultiTableCommitOnce(alloc, catalog, worker, txn_id, begin_timestamp, commit_version, tables, sync_level, trace_writer, options, &timing) catch |err| {
        span.failure = err;
        return err;
    };
}

// Ordinary legacy callers retain their admin provider; external admission
// requires the compact linearizable projection, with one capture per table.
const ParticipantRouting = struct {
    admin: ?table_catalog.TransactionRoutingSnapshot = null,
    compact: ?table_catalog.AuthoritativeTableRoutingSnapshot = null,
    execution: @import("antfly_local_sources").metadata_catalog_route_contract.RouteExecution = .replicated,
    native_pin: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin = null,
    ranges: []const *const @import("../metadata/table_manager.zig").RangeRecord,
    topology_epoch: u64,
    metadata_group_id: u64,
    metadata_incarnation: ?[32]u8,

    fn init(a: std.mem.Allocator, catalog: table_catalog.CatalogSource, name: []const u8, frozen: bool, budget: table_catalog.RoutingBudget) !?ParticipantRouting {
        if (frozen) {
            var cut = (try table_catalog.captureTableRouting(a, catalog, name, budget, true)) orelse return null;
            errdefer cut.deinit(a);
            var native_pin: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin = null;
            if (cut.execution == .native_local) {
                if (cut.ranges.len != 1) return error.TopologyChanged;
                const selected = cut.resolveRouteForKey(cut.ranges[0].start_key) orelse return error.TopologyChanged;
                var fence = cut.fenceForRoute(selected);
                try budget.checkpoint();
                if (try catalog.restoreScopeForGroup(name, selected.group_id)) |scope| {
                    const plan = (try catalog.restorePlanForGroup(name, selected.group_id)) orelse return error.RestoreStagingScopeChanged;
                    try catalog.pinNativeRestoreParticipant(a, name, &fence, scope, plan, budget.deadline_ns);
                } else try catalog.pinNativeParticipant(a, &fence, budget.deadline_ns);
                try budget.checkpoint();
                native_pin = fence.native_participant;
            }
            return .{ .compact = cut, .native_pin = native_pin, .execution = cut.execution, .ranges = cut.ranges, .topology_epoch = cut.topology_epoch, .metadata_group_id = cut.snapshot.value.metadata_group_id, .metadata_incarnation = cut.snapshot.value.metadata_incarnation };
        }
        var cut = (try table_catalog.transactionRoutingSnapshotWithBudget(a, catalog, name, budget)) orelse return null;
        for (cut.snapshot.tables) |table| if (std.mem.eql(u8, table.name, name) and (table.sql_persistence != null or table.statement_timeline != null)) {
            cut.deinit(a);
            return init(a, catalog, name, true, budget);
        };
        return .{ .admin = cut, .ranges = cut.ranges, .topology_epoch = cut.topology_epoch, .metadata_group_id = cut.snapshot.status.metadata_group_id, .metadata_incarnation = cut.snapshot.status.metadata_incarnation };
    }
    fn deinit(self: *@This(), a: std.mem.Allocator) void {
        if (self.admin) |*cut| cut.deinit(a);
        if (self.compact) |*cut| cut.deinit(a);
    }
    fn resolveGroupForKey(self: *const @This(), key: []const u8) ?u64 {
        return table_catalog.resolveGroupForKeyFromRanges(self.ranges, key);
    }
};

fn buildParticipantTxns(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, tables: []const TableCommitRequest, freeze_routes: bool) !std.ArrayListUnmanaged(ParticipantTxn) {
    return buildParticipantTxnsWithDiscovery(alloc, catalog, tables, freeze_routes, null, .none);
}

fn buildParticipantTxnsWithDiscovery(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, tables: []const TableCommitRequest, freeze_routes: bool, discovery: ?DagOwnerDiscovery.Request, cancellation: db_mod.types.CancellationToken) !std.ArrayListUnmanaged(ParticipantTxn) {
    var budget = catalog.budget(null);
    budget.cancellation = cancellation;
    const producer = try contract.transactionProducer(tables);
    for (tables) |table| {
        if (table.source_admission != null) return error.UnsupportedOperation;
        if (table.graph_preparation != null and table.trigger_receipts.len == 0) return error.SqlTriggerContextRequired;
    }
    var reserved_tables = std.StringHashMapUnmanaged(void).empty;
    defer reserved_tables.deinit(alloc);
    var participants = std.ArrayListUnmanaged(ParticipantTxn).empty;
    errdefer {
        for (participants.items) |*participant| participant.deinit(alloc);
        participants.deinit(alloc);
    }

    var table_groups: std.StringHashMapUnmanaged(ParticipantGroups) = .empty;
    defer {
        var it = table_groups.valueIterator();
        while (it.next()) |groups| groups.deinit(alloc);
        table_groups.deinit(alloc);
    }
    // Cascades can enlist additional tables after SQL admission. All participants
    // in a transaction must prepare against the same metadata incarnation.
    var bound_incarnation: ?[16]u8 = null;
    for (tables) |table| if (table.bound_catalog_incarnation) |incarnation| {
        if (bound_incarnation) |bound| if (!std.mem.eql(u8, &bound, &incarnation)) return error.CatalogGenerationChanged;
        bound_incarnation = incarnation;
    };
    for (tables) |table| {
        var routing = (try ParticipantRouting.init(alloc, catalog, table.table_name, freeze_routes or table.trigger_receipts.len != 0 or table.document_revision_handoffs.len != 0, budget)) orelse return error.TableNotFound;
        defer routing.deinit(alloc);
        const topology_epoch = routing.topology_epoch;
        const captured_persistence = switch (routing.execution) {
            .replicated => null,
            .native_local => |value| @as(?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor, value),
        };
        if (!std.meta.eql(table.sql_persistence, captured_persistence)) {
            // Internal restore activation requests carry no public native route.
            // Only the authenticated private catalog may supply the descriptor:
            // its exact scope/Plan and fresh initialized pin were checked above.
            if (table.sql_persistence != null or captured_persistence == null or routing.native_pin == null or routing.ranges.len != 1 or
                (try catalog.restoreScopeForGroup(table.table_name, routing.ranges[0].group_id)) == null or
                (try catalog.restorePlanForGroup(table.table_name, routing.ranges[0].group_id)) == null) return error.SqlRelationOwnerChanged;
        }
        const slot = try table_groups.getOrPut(alloc, table.table_name);
        if (!slot.found_existing) slot.value_ptr.* = .empty;
        const groups = slot.value_ptr;

        if (bound_incarnation) |incarnation| {
            const actual = routing.metadata_incarnation orelse return error.CatalogGenerationChanged;
            if (!std.mem.eql(u8, &actual, &std.fmt.bytesToHex(incarnation, .lower))) return error.CatalogGenerationChanged;
        }
        try @import("antfly_local_sources").api_range_read_guards.validate(table.range_guards);
        for (table.range_guards) |owner| {
            const fence = owner.fence;
            if (routing.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(routing.metadata_incarnation, fence.metadata_incarnation) or topology_epoch != fence.topology_epoch)
                return error.TopologyChanged;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, fence.route.group_id, topology_epoch);
            if (participant.route_fence) |*existing| {
                if (!@import("antfly_local_sources").api_range_read_guards.sameOwner(existing.*, fence)) return error.TopologyChanged;
                existing.catalog_revision = @max(existing.catalog_revision, fence.catalog_revision);
            } else participant.route_fence = fence;
            for (owner.proofs) |proof| try participant.range_guards.append(alloc, proof);
        }

        if (table.document_revision_handoffs.len != 0) try reserved_tables.put(alloc, table.table_name, {});
        if (table.document_revision_handoffs.len > external_registry.max_participants) return error.TransactionTooLarge;
        for (table.document_revision_handoffs, 0..) |handoff, handoff_index| {
            try handoff.validate();
            if (table.relational_schema_version != null or
                table.restore_staging_scope != null or table.restore_staging_plan_id != null or table.transforms.len != 0) return error.InvalidTxnRequest;
            const manager = @import("../metadata/table_manager.zig");
            const range = for (routing.ranges) |candidate| {
                if (candidate.table_id == handoff.scope.table_id and manager.rangeDocIdentityShardId(candidate.*) == handoff.scope.shard_id and
                    manager.rangeDocIdentityRangeId(candidate.*) == handoff.scope.range_id) break candidate;
            } else return error.TopologyChanged;
            for (table.document_revision_handoffs[0..handoff_index]) |previous| {
                if (previous.scope.table_id == handoff.scope.table_id and previous.scope.shard_id == handoff.scope.shard_id and previous.scope.range_id == handoff.scope.range_id) return error.InvalidTxnRequest;
            }
            if (!std.mem.eql(u8, &handoff.scope.metadata_incarnation, &(routing.metadata_incarnation orelse return error.TopologyChanged))) return error.TopologyChanged;
            for (handoff.references) |reference| if (routing.resolveGroupForKey(reference.key) != range.group_id) return error.TopologyChanged;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, range.group_id, topology_epoch);
            if (participant.document_revision_handoff) |previous| {
                if (!previous.scope.eql(handoff.scope) or previous.references.len != handoff.references.len) return error.InvalidTxnRequest;
                for (previous.references, handoff.references) |left, right| {
                    if (left.version != right.version or !std.mem.eql(u8, left.key, right.key)) return error.InvalidTxnRequest;
                }
            } else participant.document_revision_handoff = handoff;
        }
        for (table.writes, 0..) |write, item_index| {
            try budget.checkpointIndex(item_index);
            const group_id = routing.resolveGroupForKey(write.key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.writes.append(alloc, write);
        }
        for (table.deletes, 0..) |key, item_index| {
            try budget.checkpointIndex(item_index);
            const group_id = routing.resolveGroupForKey(key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.deletes.append(alloc, key);
        }
        for (table.predicates, 0..) |predicate, item_index| {
            try budget.checkpointIndex(item_index);
            const group_id = routing.resolveGroupForKey(predicate.key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.predicates.append(alloc, predicate);
        }
        for (table.transforms, 0..) |transform, item_index| {
            try budget.checkpointIndex(item_index);
            const group_id = routing.resolveGroupForKey(transform.key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.transforms.append(alloc, transform);
        }
        for (table.graph_writes, 0..) |write, item_index| {
            try budget.checkpointIndex(item_index);
            const key = if (write.owner_document.len != 0) write.owner_document else if (write.owner.len != 0) write.owner else write.source;
            const group_id = routing.resolveGroupForKey(key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.graph_writes.append(alloc, write);
        }
        for (table.graph_deletes, 0..) |delete, item_index| {
            try budget.checkpointIndex(item_index);
            const key = if (delete.owner_document.len != 0) delete.owner_document else if (delete.owner.len != 0) delete.owner else delete.source;
            const group_id = routing.resolveGroupForKey(key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.graph_deletes.append(alloc, delete);
        }
        for (table.integrity, 0..) |operation, item_index| {
            try budget.checkpointIndex(item_index);
            const group_id = routing.resolveGroupForKey(operation.routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.integrity.append(alloc, operation);
        }
        for (table.integrity_commands, 0..) |command, item_index| {
            try budget.checkpointIndex(item_index);
            const group_id = routing.resolveGroupForKey(&command.address.routing) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            try participant.integrity_commands.append(alloc, command);
        }
        const dag_owners = owners: {
            if (table.dag_owners.len != 0) break :owners table.dag_owners;
            const cut = routing.compact orelse break :owners &.{};
            if (!cut.has_dag) break :owners &.{};
            var source_groups: std.ArrayList(u64) = .empty;
            defer source_groups.deinit(alloc);
            for (groups.values()) |index| {
                const source = &participants.items[index];
                if (source.writes.items.len != 0 or source.deletes.items.len != 0 or source.transforms.items.len != 0 or
                    source.graph_writes.items.len != 0 or source.graph_deletes.items.len != 0)
                    try source_groups.append(alloc, source.group_id);
            }
            if (source_groups.items.len == 0) break :owners &.{};
            const request = discovery orelse return error.GraphConstraintNotReady;
            const port = request.port orelse return error.GraphConstraintNotReady;
            var discovered: []const contract.DagOwnerPrepare = undefined;
            try checkDagPort(port.discover(port.ptr, alloc, table.table_name, cut, source_groups.items, request.transaction, request.cancellation, &discovered));
            if (discovered.len == 0) return error.GraphConstraintNotReady;
            break :owners discovered;
        };
        for (dag_owners) |owner| {
            if (owner.domains.len == 0 or owner.domains.len > 64 or table.restore_staging_scope != null) return error.InvalidTxnRequest;
            const fence = owner.fence;
            if (routing.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(routing.metadata_incarnation, fence.metadata_incarnation) or topology_epoch != fence.topology_epoch)
                return error.TopologyChanged;
            const range = for (routing.ranges) |candidate| {
                if (candidate.group_id == fence.route.group_id) break candidate;
            } else return error.TopologyChanged;
            const manager = @import("../metadata/table_manager.zig");
            if (range.table_id != fence.table_id or
                manager.rangeDocIdentityRangeId(range.*) != fence.route.range_id or
                fence.route.identity_namespace.table_id != range.table_id or
                fence.route.identity_namespace.shard_id != manager.rangeDocIdentityShardId(range.*) or
                fence.route.identity_namespace.range_id != manager.rangeDocIdentityRangeId(range.*)) return error.TopologyChanged;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, fence.route.group_id, topology_epoch);
            if (participant.dag_domains.len != 0) return error.InvalidTxnRequest;
            if (participant.route_fence) |existing|
                if (!std.meta.eql(existing.nativeJsonProjection(), fence.nativeJsonProjection())) return error.TopologyChanged;
            participant.route_fence = fence;
            participant.dag_domains = owner.domains;
        }
        if (table.relational_activation) |command| {
            const group_id = routing.resolveGroupForKey(command.routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            if (participant.relational_activation != null) return error.InvalidTxnRequest;
            participant.relational_activation = command;
        }
        if (table.relational_retirement) |command| {
            const group_id = routing.resolveGroupForKey(command.routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            if (participant.relational_retirement != null) return error.InvalidTxnRequest;
            participant.relational_retirement = command;
        }
        if (table.relational_index_maintenance) |command| {
            const group_id = routing.resolveGroupForKey(command.routing_key) orelse return error.UnknownGroup;
            if (group_id != command.owner_group_id) return error.PreparedGenerationChanged;
            const participant = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group_id, topology_epoch);
            if (participant.relational_index_maintenance != null) return error.InvalidTxnRequest;
            participant.relational_index_maintenance = command;
        }
        // A rowless statement still owns an immutable schema/program cut.
        // Enlist one real first-range owner; no fabricated document key or
        // per-shard VM invocation is needed to retain its native 2PC fence.
        var statement_group: ?u64 = null;
        for (table.trigger_receipts) |receipt| if (receipt.processed.rows.len == 0) {
            const group = routing.resolveGroupForKey("") orelse return error.UnknownGroup;
            _ = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, group, topology_epoch);
            statement_group = group;
            break;
        };
        if (table.commit_requires == .direct_enrichments and groups.count() == 0) {
            _ = try ensureParticipantTxn(alloc, alloc, &participants, groups, table.table_name, routing.resolveGroupForKey("") orelse return error.UnknownGroup, topology_epoch);
        }
        // Match all enlisted owner proofs in one traversal of this table's
        // ranges. Guarded reads keep their observed fence and bound writes get
        // a fence from the same routing snapshot used to choose their group.
        if (bound_incarnation != null or table.range_guards.len != 0 or (routing.compact != null and routing.compact.?.statement_timeline != null)) {
            var remaining = groups.count();
            for (routing.ranges) |range| {
                if (remaining == 0) break;
                const index = groups.get(range.group_id) orelse continue;
                const participant = &participants.items[index];
                try bindParticipantRoute(participant, .{
                    .group_id = routing.metadata_group_id,
                    .incarnation = routing.metadata_incarnation,
                }, if (routing.compact) |cut| cut.snapshot.value.catalog_revision else 0, topology_epoch, range, if (routing.compact) |cut| cut.requires_statement_timeline else false, if (routing.compact) |cut| cut.statement_timeline else null, bound_incarnation != null);
                remaining -= 1;
            }
            if (remaining != 0) return error.TopologyChanged;
        }
        for (groups.values()) |index| {
            const participant = &participants.items[index];
            if (participant.topology_epoch != topology_epoch) return error.TopologyChanged;
            const has_rows = participant.writes.items.len != 0 or participant.deletes.items.len != 0;
            const has_edges = participant.graph_writes.items.len != 0 or participant.graph_deletes.items.len != 0;
            const owns_statement = statement_group == participant.group_id;
            // The graph witness travels with the prepared effects or the
            // rowless statement receipt. A peer enlisted only to guard reads
            // has no receipt to authenticate and votes on its read set alone.
            if (has_rows or has_edges or participant.transforms.items.len != 0 or owns_statement)
                participant.graph_preparation = table.graph_preparation;
            if (participant.row_policy_principal_proof.len != 0 and
                (!std.mem.eql(u8, participant.row_policy_principal_proof, table.row_policy_principal_proof) or
                    !std.mem.eql(u8, participant.row_policy_database, table.row_policy_database) or
                    participant.row_policy_admitted_at_seconds != table.row_policy_admitted_at_seconds))
                return error.InvalidTxnRequest;
            participant.source_producer = producer;
            participant.row_policy_principal_proof = table.row_policy_principal_proof;
            participant.row_policy_database = table.row_policy_database;
            participant.row_policy_admitted_at_seconds = table.row_policy_admitted_at_seconds;
            participant.normalized_graph_rows = table.normalized_graph_rows;
            if (participant.commit_requires != null and table.commit_requires != null and participant.commit_requires != table.commit_requires) return error.InvalidTxnRequest;
            if (table.commit_requires) |requirement| participant.commit_requires = requirement;
            if (participant.relational_schema_version) |existing| {
                if (table.relational_schema_version) |requested| {
                    if (existing != requested) return error.InvalidTxnRequest;
                }
            } else participant.relational_schema_version = table.relational_schema_version;
            if (participant.schema_version) |existing| {
                if (table.schema_version) |requested| if (existing != requested) return error.CatalogGenerationChanged;
            } else participant.schema_version = table.schema_version;
            if (participant.relational_integrity_generation_set) |existing| {
                const requested = table.relational_integrity_generation_set orelse return error.PreparedGenerationChanged;
                if (!std.mem.eql(u8, &existing, &requested)) return error.PreparedGenerationChanged;
            } else participant.relational_integrity_generation_set = table.relational_integrity_generation_set;
            participant.relational_repair = table.relational_repair;
            const routed_restore_scope = (try catalog.restoreScopeForGroup(participant.table_name, participant.group_id)) orelse table.restore_staging_scope;
            if (participant.restore_staging_scope) |existing| {
                const requested = routed_restore_scope orelse return error.RestoreStagingChanged;
                if (!std.mem.eql(u8, &existing, &requested)) return error.RestoreStagingChanged;
            } else participant.restore_staging_scope = routed_restore_scope;
            const routed_restore_plan = (try catalog.restorePlanForGroup(participant.table_name, participant.group_id)) orelse table.restore_staging_plan_id;
            if (participant.restore_staging_plan_id) |existing| {
                const requested = routed_restore_plan orelse return error.RestoreStagingChanged;
                if (!std.mem.eql(u8, &existing, &requested)) return error.RestoreStagingChanged;
            } else participant.restore_staging_plan_id = routed_restore_plan;
            try validateRestorePlan(participant.restore_staging_scope, participant.restore_staging_plan_id);
            // Hidden restore activation uses its existing scoped transaction
            // protocol. A public native route would require an external SQL
            // decision owner and is deliberately incompatible with that scope.
            if (participant.restore_staging_scope == null and (freeze_routes or (routing.compact != null and routing.compact.?.statement_timeline != null) or table.trigger_receipts.len != 0 or table.document_revision_handoffs.len != 0 or routing.execution == .native_local)) {
                const range = for (routing.ranges) |candidate| {
                    if (candidate.group_id == participant.group_id) break candidate;
                } else return error.TopologyChanged;
                const manager = @import("../metadata/table_manager.zig");
                const range_id = manager.rangeDocIdentityRangeId(range.*);
                participant.route_fence = routing.compact.?.fenceForRoute(.{ .group_id = participant.group_id, .range_id = range_id, .identity_namespace = .{ .table_id = range.table_id, .shard_id = manager.rangeDocIdentityShardId(range.*), .range_id = range_id } });
                participant.route_fence.?.native_participant = routing.native_pin;
                if (table.relation_owner_minter) |minter| {
                    const fence = &participant.route_fence.?;
                    if (fence.route.execution == .native_local) try fence.route.execution.native_local.requireConnectionOwner(minter.owner);
                    fence.admission_relation_minter = minter;
                    fence.admission_sql_relation_owner = minter.owner;
                }
                if (table.trigger_receipts.len != 0) {
                    if (participant.trigger_receipts.len != 0) return error.InvalidSqlTriggerManifest;
                    if (has_rows or owns_statement)
                        participant.trigger_receipts = try @import("antfly_local_sources").sql_catalog.trigger_handoff.forParticipantWithStatements(alloc, table.trigger_receipts, participant.writes.items, participant.deletes.items, owns_statement);
                    if (participant.trigger_receipts.len == 0 and table.normalized_graph_rows and table.graph_preparation != null and has_edges) {
                        // This owner may have only graph intents while all row
                        // effects (and their receipts) routed to another range.
                        const captured = try alloc.dupe(@TypeOf(table.trigger_receipts[0]), table.trigger_receipts[0..1]);
                        captured[0].processed.rows = &.{};
                        participant.trigger_receipts = captured;
                    }
                    if (participant.trigger_receipts.len != 0) {
                        // A rowless statement receipt can belong to a different
                        // range than its edges. Bind the witness to every receipt
                        // owner, never to unrelated predicate-only ranges.
                        participant.graph_preparation = table.graph_preparation;
                        var minter = table.trigger_minter orelse return error.SqlTriggerContextRequired;
                        // Only this trusted fanout can narrow the already
                        // prepared receipt set to this exact owner range.
                        minter.receipts_digest = try @import("antfly_local_sources").sql_catalog.trigger_handoff.receiptsDigest(alloc, participant.trigger_receipts);
                        participant.route_fence.?.admission_trigger_minter = minter;
                        participant.graph_preparation = table.graph_preparation;
                    } else if (table.graph_preparation != null and
                        (participant.graph_writes.items.len != 0 or participant.graph_deletes.items.len != 0))
                    {
                        return error.SqlTriggerContextRequired;
                    }
                }
            }
        }
    }

    // Validate the coalesced final image, not individual statement fragments.
    // A predicate-only peer needs no revision; every mutated document does.
    for (participants.items) |participant| {
        if (reserved_tables.contains(participant.table_name) and participant.document_revision_handoff == null and
            (participant.writes.items.len != 0 or participant.deletes.items.len != 0 or participant.transforms.items.len != 0)) return error.InvalidTxnRequest;
        try participant.validateDocumentRevisionHandoff(alloc);
    }
    try budget.checkpoint();
    return participants;
}

fn routeCommitParticipants(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, tables: []const TableCommitRequest) !std.ArrayListUnmanaged(ParticipantTxn) {
    for (tables) |table| if (table.document_revision_handoffs.len != 0 or table.sql_persistence != null or table.trigger_receipts.len != 0)
        return error.ChangefeedCapabilityUnsupported;
    return buildParticipantTxns(alloc, catalog, tables, false);
}

pub const SourceGrant = struct {
    authority: @import("../metadata/source_checkpoint_authority.zig").Spec,
    reference: @import("antfly_local_sources").storage_source_scope.Reference,
    checkpoint: @import("antfly_local_sources").storage_source_checkpoint.Command,
    pub fn validate(self: SourceGrant) !void {
        try self.authority.validate();
        try self.reference.validate();
        try self.checkpoint.validate();
        if (self.authority.retirement != null or self.checkpoint.receipt_window == 0 or
            !std.mem.eql(u8, &self.reference.binding, &self.authority.binding) or
            !std.mem.eql(u8, &self.reference.binding, &self.checkpoint.binding) or
            self.reference.sequence != self.checkpoint.sequence) return error.SourceBindingConflict;
    }
};

/// Compile the same routed effects as ordinary commit, then enlist the stable
/// checkpoint root even for an empty source transaction. No transaction admission
/// occurs here: the actor must reserve and seal this frozen plan before admission.
pub fn prepareSourceCommit(
    alloc: std.mem.Allocator,
    coordinator: @import("completion_admission.zig").Coordinator,
    txn_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    tables: []const TableCommitRequest,
    grant: SourceGrant,
    context: @import("antfly_local_sources").api_operation.RequestContext,
) !@import("completion_admission.zig").Prepared {
    for (tables) |table| if (table.source_producer != .unlabelled) return error.SourceTransactionIdentityConflict;
    try context.ensureActive();
    try grant.validate();
    var participants = try routeCommitParticipants(alloc, coordinator.recovery.catalog, tables);
    defer {
        for (participants.items) |*participant| participant.deinit(alloc);
        participants.deinit(alloc);
    }
    var routing = (try table_catalog.transactionRoutingSnapshot(alloc, coordinator.recovery.catalog, grant.authority.table_name)) orelse return error.TableNotFound;
    defer routing.deinit(alloc);
    for (participants.items) |participant| {
        if (participant.group_id != grant.authority.owner.group_id or
            !std.mem.eql(u8, participant.table_name, grant.authority.table_name)) continue;
        if (participant.topology_epoch != routing.topology_epoch) return error.TopologyChanged;
        break;
    } else try participants.append(alloc, .{
        .table_name = grant.authority.table_name,
        .group_id = grant.authority.owner.group_id,
        .topology_epoch = routing.topology_epoch,
    });
    const inputs = try alloc.alloc(@import("completion_admission.zig").Input, participants.items.len);
    defer alloc.free(inputs);
    for (participants.items, inputs) |*participant, *input| {
        var intent = participant.intentRequest();
        intent.completion_source_purpose = grant.checkpoint.purpose;
        intent.completion_source_scope = grant.reference;
        if (participant.group_id == grant.authority.owner.group_id and std.mem.eql(u8, participant.table_name, grant.authority.table_name)) intent.completion_source_checkpoint = grant.checkpoint;
        input.* = .{ .table_name = participant.table_name, .group_id = participant.group_id, .topology_epoch = participant.topology_epoch, .intent = intent };
    }
    try context.ensureActive();
    var prepared = (try coordinator.prepare(alloc, txn_id, begin_timestamp, inputs, context)) orelse return error.ChangefeedCapabilityUnsupported;
    errdefer prepared.deinit();
    const captured = try prepared.plan.admission.coordinatorOwner();
    try grant.authority.requireOwner(captured);
    try context.ensureActive();
    return prepared;
}

pub fn prepareRetainedCommit(
    a: std.mem.Allocator,
    coordinator: @import("completion_admission.zig").Coordinator,
    transaction_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    tables: []const TableCommitRequest,
    context: @import("antfly_local_sources").api_operation.RequestContext,
) !@import("completion_admission.zig").Prepared {
    var participants = try routeCommitParticipants(a, coordinator.recovery.catalog, tables);
    defer {
        for (participants.items) |*participant| participant.deinit(a);
        participants.deinit(a);
    }
    const inputs = try a.alloc(@import("completion_admission.zig").Input, participants.items.len);
    defer a.free(inputs);
    for (participants.items, inputs) |*participant, *input| input.* = .{
        .table_name = participant.table_name,
        .group_id = participant.group_id,
        .topology_epoch = participant.topology_epoch,
        .intent = participant.intentRequest(),
    };
    var result = (try coordinator.prepare(a, transaction_id, begin_timestamp, inputs, context)) orelse
        return error.ChangefeedCapabilityUnsupported;
    result.plan.created_at_ns = begin_timestamp;
    result.plan.retain_terminal = true;
    return result;
}

const CommitTelemetry = @import("antfly_local_sources").api_query_contract.operation_trace;

// The outer coordinator owns the profile. Its setup copy advances a
// separate clock inside the route interval. Nested probes and retirement
// without a profile remain opt-in terminal diagnostics.
const StatementWriteTimer = struct {
    const trace = @hasDecl(@import("root"), "statement_terminal_trace") and @import("root").statement_terminal_trace;
    background: bool = false,
    commit: ?*CommitTelemetry.Commit = null,
    boundary_ns: u64 = 0,
    last: ?u64 = null,
    fn start() @This() {
        if (comptime trace) {
            if (std.c.getenv("ANTFLY_STATEMENT_PHASES\x00") != null) return .{ .last = platform_time.monotonicNs() };
        }
        return .{};
    }
    fn lap(self: *@This(), comptime phase: []const u8, participants: usize) void {
        if (comptime @hasField(CommitTelemetry.Commit, phase ++ "_ns")) {
            if (self.commit) |stats| {
                const now = platform_time.monotonicNs();
                stats.participants = participants;
                @field(stats, phase ++ "_ns") = now -| self.boundary_ns;
                self.boundary_ns = now;
            }
        }
        if (comptime trace) {
            const last = self.last orelse return;
            const now = platform_time.monotonicNs();
            const stream = if (self.background) "statement_retirement" else "statement_write";
            std.debug.print("{s} phase={s} participants={d} duration_us={d}\n", .{ stream, phase, participants, (now -| last) / std.time.ns_per_us });
            self.last = now;
        }
    }
};

fn executeMultiTableCommitOnce(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    commit_version: u64,
    tables: []const TableCommitRequest,
    sync_level: db_mod.types.SyncLevel,
    trace_writer: ?tracing.AntflyTraceWriter,
    options: ExecuteOptions,
    timing: *StatementWriteTimer,
) !CommitOutcome {
    if (options.dag_vote_planner != null and options.completion != null) return error.InvalidTxnRequest;
    for (tables) |table| if (table.document_revision_handoffs.len != 0) return error.ExternalTransactionDecisionRequired;
    var participants: std.ArrayListUnmanaged(ParticipantTxn) = .empty;
    defer {
        for (participants.items) |*participant| participant.deinit(alloc);
        participants.deinit(alloc);
    }

    const special_routes = for (tables) |table| {
        if (table.dag_owners.len != 0 or table.trigger_receipts.len != 0 or table.sql_persistence != null or table.restore_staging_scope != null) break true;
    } else false;
    const admitted = if (special_routes)
        routeSpecialParticipants(alloc, catalog, tables, &participants) catch |err| return preDispatchRoutingError(err, options)
    else ordinary: {
        var rejected_table: []const u8 = "";
        break :ordinary routeParticipants(alloc, catalog, tables, &participants, options.retain_terminal, if (worker.owned_prepare) |scope| scope.group else null, &rejected_table) catch |err| {
            // Route planning has not dispatched BEGIN.
            if (err == error.TopologyChanged and rejected_table.len != 0 and (!options.retain_terminal or options.fresh_retained_id))
                return .{ .conflict = .{ .table_name = rejected_table, .key = "", .message = "topology changed", .phase = .begin, .retryable = true } };
            return preDispatchRoutingError(err, options);
        };
    };
    var setup = timing.*;
    setup.lap("placement", participants.items.len);
    defer if (admitted) |stamp| alloc.free(stamp.enlisted);

    if (worker.owned_prepare) |scope| {
        try scope.context.ensureActive();
        // Require the maintenance root to enlist the shard whose authority
        // was captured during planning.
        const root = for (participants.items) |participant| {
            if (participant.group_id == scope.group and participant.route_fence != null and
                participant.route_fence.?.table_id == scope.table_id) break participant;
        } else return error.TopologyChanged;
        switch (scope.requirement) {
            .activation => {
                const page = root.relational_activation orelse return error.TopologyChanged;
                if (!std.mem.eql(u8, page.routing_key, scope.key)) return error.TopologyChanged;
            },
            .retirement => {
                const page = root.relational_retirement orelse return error.TopologyChanged;
                if (!std.mem.eql(u8, page.routing_key, scope.key)) return error.TopologyChanged;
            },
            .delete => for (root.deletes.items) |key| {
                if (std.mem.eql(u8, key, scope.key)) break;
            } else return error.TopologyChanged,
            // Memory index intents may modify other rows while observing
            // the control row without changing its version.
            .compare => for (root.predicates.items) |predicate| {
                if (std.mem.eql(u8, predicate.key, scope.key)) break;
            } else return error.TopologyChanged,
        }
    }

    // Native-local row stores cannot durably own the first-participant
    // decision. They must use the existing metadata ExternalAuthority lane.
    for (participants.items) |participant| if (participant.route_fence) |fence| {
        if (fence.route.execution == .native_local) return error.SqlPreparedDurabilityUnavailable;
    };

    for (participants.items) |participant| {
        for (participant.dag_domains) |domain| {
            if (!std.mem.eql(u8, &domain.attempt.transaction, &txn_id)) return error.GraphConstraintAttemptConflict;
        }
    }

    // Before BEGIN, reject a mixed timeline or an owner incapable of
    // the ordered completion round. Do not discover it after commit.
    const native_timeline = try statementParticipants(participants.items);
    if (native_timeline) {
        if (worker.vtable.acknowledge_many_group == null) return error.TimelineDecisionRequired;
    }

    const participant_ids = try alloc.alloc([]const u8, participants.items.len);
    var participant_ids_initialized: usize = 0;
    defer {
        for (participant_ids[0..participant_ids_initialized]) |participant_id| alloc.free(@constCast(participant_id));
        alloc.free(participant_ids);
    }
    for (participants.items, 0..) |participant, i| {
        participant_ids[i] = try participantIdForGroupScoped(alloc, participant.table_name, participant.group_id, participant.restore_staging_scope, participant.restore_staging_plan_id);
        participant_ids_initialized += 1;
    }

    setup.lap("participant_ids", participants.items.len);
    if (options.completion) |completion_coordinator| {
        var delegated = false;
        defer if (delegated)
            setup.lap("delegated_completion", participants.items.len)
        else
            setup.lap("completion_preflight", participants.items.len);
        const inputs = try alloc.alloc(@import("completion_admission.zig").Input, participants.items.len);
        defer alloc.free(inputs);
        for (participants.items, inputs) |*participant, *input| input.* = .{
            .table_name = participant.table_name,
            .group_id = participant.group_id,
            .topology_epoch = participant.topology_epoch,
            .intent = participant.intentRequest(),
        };
        const clocks = if (setup.commit) |stats| blk: {
            stats.history_preflight = .{};
            break :blk &stats.history_preflight.?;
        } else null;
        const completion = completion_coordinator.commitProfiled(alloc, txn_id, begin_timestamp, commit_version, inputs, sync_level, options.retain_terminal, options.completion_context, clocks) catch |err| switch (err) {
            // The completion coordinator reports uncertain mutation dispatch
            // as CommitDecisionUnknown. These errors come from qualifying
            // participants or reading the decision before it dispatches.
            error.StorageReadTemporarilyUnavailable, error.ReadUnavailable, error.CatalogRoutingSnapshotTimeout, error.GroupLeaderUnavailable, error.LeaderUnavailable, error.NotLeader => if (!options.retain_terminal or options.fresh_retained_id)
                return error.PreDispatchDecisionAdmissionUnavailable
            else
                return err,
            else => return err,
        };
        if (completion) |completed| {
            delegated = true;
            if (options.report_post_commit_failure) {
                if (completed.propagation_pending) return error.CommitPropagationIncomplete;
                if (completed.visibility_retry_pending) return error.CommitVisibilityNotSatisfied;
                if (completed.visibility_repair_required) return error.EnrichmentWorkerFailed;
            }
            return .{ .committed = .{
                .participant_count = participants.items.len,
                .coordinator_group_id = completed.coordinator_group_id,
                .coordinator_table_name = completed.coordinator_table_name,
                .propagation_pending = completed.propagation_pending,
                .visibility_pending = completed.visibility_pending,
                .visibility_retry_pending = completed.visibility_retry_pending,
                .visibility_repair_required = completed.visibility_repair_required,
            } };
        }
    }

    // Only a reviewed producer-aware worker can use non-history phases.
    // Unknown adapters retain the pre-BEGIN rejection rather than losing origin.
    if (!worker.supports_transaction_producers) {
        for (participants.items) |participant| if (participant.source_producer != .unlabelled) return error.ChangefeedCapabilityUnsupported;
    }

    // Older leaders cannot validate the decision fence. Reject a fresh
    // stateless batch before BEGIN, without changing producer or retry identity.
    if (options.transaction_protocol) |protocol| {
        if (!options.retain_terminal and participants.items.len > 1) {
            defer setup.lap("protocol_preflight", participants.items.len);
            for (participants.items) |participant| {
                try options.completion_context.cancellation.check();
                if (!try protocol.probe(protocol.ptr, alloc, participant.group_id, options.completion_context.cancellation))
                    return error.PreDispatchDecisionAdmissionUnavailable;
            }
        }
    }

    // Allocate every coordination slot before contacting a participant. No
    // allocator failure may be introduced after the commit decision becomes
    // durable, where returning an ordinary server error would invite an unsafe
    // stateless retry.
    const fanout_slots = try alloc.alloc(ParticipantFanoutSlot, participants.items.len);
    defer alloc.free(fanout_slots);
    for (fanout_slots) |*slot| slot.reset();

    var begun_count: usize = 0;
    var abort_on_error = true;
    var resume_committed = false;
    errdefer {
        if (abort_on_error) {
            if (trace_writer) |tw| {
                tw.traceEvent(&.{ .name = "AbortTransaction", .txn_id = txn_id, .shard_id = "" });
            }
            if (begun_count > 0) abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, if (options.retain_terminal) participants.items.len else begun_count, fanout_slots, options) catch {};
        }
    }

    timing.lap("route", participants.items.len);
    if (participants.items.len > 0) coordinator_begin: {
        const participant = participants.items[0];
        worker.beginGroup(alloc, participant.group_id, participant.table_name, .{
            .route_fence = participant.route_fence,
            .source_producer = participant.source_producer,
            .txn_id = txn_id,
            .begin_timestamp = begin_timestamp,
            .topology_epoch = participant.topology_epoch,
            .retain_terminal = options.retain_terminal,
            .participants = participant_ids,
            .restore_staging_scope = participant.restore_staging_scope,
            .restore_staging_plan_id = participant.restore_staging_plan_id,
        }) catch |err| {
            // An immutable producer/capability mismatch cannot be repaired by
            // observing an older committed record with this transaction ID.
            if (@import("source_transaction_errors.zig").classify(err)) |reason| {
                abort_on_error = false;
                return reason;
            }
            // A certified pre-dispatch miss on a fresh ID cannot have a
            // prior decision. This holds for labelled producers too.
            if (!options.retain_terminal and beginDefinitelyCreatedNoState(err)) {
                abort_on_error = false;
                return .{ .conflict = participantUnavailableConflict(participant, .begin) };
            }
            if (participant.source_producer != .unlabelled and err != error.DecisionConflict) {
                std.log.warn("transaction producer BEGIN unconfirmed group_id={} err={s}", .{ participant.group_id, @errorName(err) });
                // An older peer can reject the envelope while still exposing
                // an unlabelled committed record. Plain status is not origin
                // evidence. Retry BEGIN until the original class is checked.
                abort_on_error = false;
                std.log.debug("producer transaction begin outcome unknown group={} err={s}", .{ participant.group_id, @errorName(err) });
                return error.CommitDecisionUnknown;
            }
            if (options.retain_terminal or err == error.DecisionConflict) {
                // A stable transaction ID may be retried after the coordinator
                // durably committed but before the client observed success.
                // Forwarded Raft apply errors can lose their domain identity;
                // even a failed/not-proposed BEGIN says nothing about an older
                // execution of this ID. Probe the authoritative decision before
                // attempting abort or reporting a terminal conflict.
                // Resume commit-only propagation instead of treating that
                // terminal record as a failed fresh begin.
                const status = worker.statusGroupWithRequest(
                    alloc,
                    participant.group_id,
                    participant.table_name,
                    participant.statusRequest(txn_id),
                    null,
                ) catch |status_err| switch (status_err) {
                    error.TxnNotFound => null,
                    else => return error.CommitDecisionUnknown,
                };
                if (status) |observed| switch (observed) {
                    .committed => {
                        resume_committed = true;
                        abort_on_error = false;
                        break :coordinator_begin;
                    },
                    .aborted => {
                        abort_on_error = false;
                        return .{ .conflict = participantDecisionConflict(participant, .begin) };
                    },
                    .pending => {},
                };
            }
            if (options.retain_terminal and retainedBeginOutcomeUnknown(err)) {
                // BEGIN is idempotent for the same stable ID and participant
                // set. Preserve a pending record and let the session retry;
                // aborting here turns a slow/unknown Raft reply into a
                // permanent 409 on the next commit attempt.
                abort_on_error = false;
                return error.CommitDecisionUnknown;
            }
            // The failed call may have applied before its response failed,
            // so include it in abort delivery. A retained ID may also have
            // prepared followers in an earlier execution: only fresh IDs can
            // use this invocation's contact evidence to elide phase two.
            abort_on_error = false;
            std.log.warn("transaction begin failed table={s} group_id={} err={s}", .{
                participant.table_name, participant.group_id, @errorName(err),
            });
            try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, if (options.retain_terminal) participants.items.len else 1, fanout_slots, options);
            return error.TransactionBeginFailed;
        };
        begun_count = 1;
    }

    timing.lap("begin_coordinator", participants.items.len);
    if (!resume_committed and participants.items.len > 1) {
        runBeginFanout(
            worker,
            txn_id,
            begin_timestamp,
            participants.items,
            participant_ids,
            fanout_slots,
            options,
        );
        if (firstFanoutError(fanout_slots[1..])) |failure_offset| {
            const participant_index = failure_offset + 1;
            const failure = fanout_slots[participant_index].err.?;
            if (options.retain_terminal and retainedBeginOutcomeUnknown(failure)) {
                // Every contacted participant may have persisted BEGIN. A
                // stable-ID retry can safely finish those idempotent begins.
                abort_on_error = false;
                return error.CommitDecisionUnknown;
            }
            if (!beginDefinitelyCreatedNoState(failure)) {
                const participant = participants.items[participant_index];
                std.log.warn("transaction begin failed table={s} group_id={} err={s}", .{
                    participant.table_name, participant.group_id, @errorName(failure),
                });
            }
            abort_on_error = false;
            try abortParticipantsWithContactMask(
                alloc,
                worker,
                txn_id,
                commit_version,
                participants.items,
                participant_ids,
                fanout_slots,
                options.retain_terminal,
                options,
            );
            return switch (failure) {
                error.UnknownGroup, error.PreDecisionNotProposed => .{ .conflict = participantUnavailableConflict(participants.items[participant_index], .begin) },
                else => error.TransactionBeginFailed,
            };
        }
        begun_count = participants.items.len;
    }

    timing.lap("begin_followers", participants.items.len);
    if (!resume_committed) {
        runPrepareFanout(worker, txn_id, participants.items, fanout_slots, options);
        if (firstFanoutError(fanout_slots)) |participant_index| {
            const participant = participants.items[participant_index];
            const err = fanout_slots[participant_index].err.?;
            if (@import("dag_errors.zig").classify(err)) |reason| {
                abort_on_error = false;
                try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                return switch (reason) {
                    error.GraphCycle => error.TransactionPrepareAbortedGraphCycle,
                    error.GraphConstraintCapacity => error.TransactionPrepareAbortedGraphCapacity,
                    error.GraphConstraintNotReady, error.GraphConstraintBusy, error.GraphConstraintOwnerChanged, error.GraphConstraintRevisionChanged => error.TransactionPrepareAbortedGraphUnavailable,
                    else => reason,
                };
            }
            switch (err) {
                error.IntentConflict, error.VersionConflict, error.UniqueConstraintViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced => {
                    if (trace_writer) |tw| {
                        tw.traceEvent(&.{ .name = "AbortTransaction", .txn_id = txn_id, .shard_id = "" });
                    }
                    abort_on_error = false;
                    try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                    const conflict = participantConflict(participant, err);
                    // Constraint violations are terminal. A predicate-free
                    // intent or version conflict can start another attempt.
                    if (conflict.reason == null) try requireStatementAbortDelivery(participants.items, fanout_slots);
                    return .{ .conflict = conflict };
                },
                error.UnknownGroup,
                error.RaftBatchWriteOutcomeUnknown,
                error.ClientShuttingDown,
                => {
                    // No commit decision has been attempted. An uncertain
                    // prepare can leave intents, but a confirmed coordinator
                    // abort fences them permanently. A fresh attempt also
                    // needs proof the participants cleared their intents.
                    abort_on_error = false;
                    try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                    try requireStatementAbortDelivery(participants.items, fanout_slots);
                    return .{ .conflict = participantUnavailableConflict(participant, .prepare) };
                },
                else => {
                    std.log.warn("transaction prepare failed table={s} group_id={} err={s}", .{
                        participant.table_name, participant.group_id, @errorName(err),
                    });
                    abort_on_error = false;
                    try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                    // A routing retry can start a new transaction immediately.
                    // Preserve terminal policy and constraint errors unchanged.
                    if (err == error.TopologyChanged or err == error.CatalogGenerationChanged)
                        try requireStatementAbortDelivery(participants.items, fanout_slots);
                    // The durable abort proves this prepare cannot commit.
                    // Preserve a typed retryable result without claiming
                    // not-proposed for the individual participant RPC. An
                    // uncertain abort above retains AbortDecisionNotDurable.
                    // A participant can lose its consistent routing view
                    // during prepare, including after another group voted.
                    // Only the coordinator abort above makes this retryable.
                    return switch (err) {
                        error.RowPolicyDenied => error.TransactionPrepareAbortedRowPolicyDenied,
                        error.StorageReadTemporarilyUnavailable,
                        error.ConstraintActivationInProgress,
                        error.IntegrityTopologyBusy,
                        error.CatalogRoutingSnapshotTimeout,
                        error.CatalogRoutingUnavailable,
                        error.CatalogProjectionRefreshRequired,
                        error.ReadUnavailable,
                        error.GroupLeaderUnavailable,
                        error.LeaderUnavailable,
                        error.NotLeader,
                        => error.TransactionPrepareAbortedUnavailable,
                        else => err,
                    };
                },
            }
        }
    }

    timing.lap("prepare", participants.items.len);
    // Preparing can overlap metadata publication. Recheck both transition
    // admission and the exact range epoch before the coordinator participant
    // records the irreversible commit decision.
    if (!resume_committed) {
        var conflict_table: []const u8 = "";
        validateParticipantEpochs(alloc, catalog, participants.items, admitted, &conflict_table) catch |err| {
            abort_on_error = false;
            try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
            try requireStatementAbortDelivery(participants.items, fanout_slots);
            // The abort above is durable even when this invocation is a replay.
            return switch (err) {
                error.TopologyChanged, error.CatalogGenerationChanged, error.TableNotFound => .{ .conflict = .{ .table_name = conflict_table, .key = "", .message = "topology changed", .phase = .prepare, .retryable = true } },
                else => error.TransactionPrepareAbortedUnavailable,
            };
        };
    }

    timing.lap("revalidate", participants.items.len);
    // Visibility and propagation can both remain pending (for example, when
    // the coordinator's write becomes durable but its visibility barrier
    // fails and a follower was only proposed). Track them independently so a
    // later phase-two outcome cannot hide an earlier recovery obligation.
    var visibility_pending = false;
    var visibility_retry_pending = false;
    var visibility_repair_required = false;
    var propagation_pending = false;
    var propagation_failed = false;
    // Index work can depend on other participants. Establish the decision
    // first, deliver it to every owner, then wait for their projections.
    // Reusable IDs, special routes and strict callers retain their original
    // recovery protocol. A one-owner transaction has nothing to overlap.
    const defer_visibility = native_timeline and participants.items.len > 1 and
        !special_routes and !resume_committed and worker.owned_prepare == null and
        !options.retain_terminal and !options.report_post_commit_failure and worker.vtable.resolve_group_until != null and
        (sync_level == .full_index or sync_level == .enrichments or sync_level == .full_text);
    // Hosted ingress can collect a verified floor without hosting a
    // recovery lane. Collection does not authorize deferred delivery.
    const collect_decision = native_timeline and !special_routes and !resume_committed and
        wantsDecisionReceipt(options, participants.items.len, sync_level);
    var confirmed: ?DecisionReceipt = null;
    if (participants.items.len > 0) {
        // Even proposal-only callers need one durable decision before
        // another participant can learn the outcome.
        const participant = participants.items[0];
        const coordinator_sync_level: db_mod.types.SyncLevel = if (sync_level == .propose or defer_visibility) .write else sync_level;
        var decision = participant.commitRequest(txn_id, commit_version, coordinator_sync_level, resume_committed);
        if (collect_decision) {
            // Keep the output on synchronous, identical decision recovery too.
            // A retry must never inherit the previous attempt's floor.
            options.completion_context.batch_decision.?.* = null;
            decision.decision_receipt = &confirmed;
        }
        var submission = decision;
        submission.admission_deadline_ns = terminalDeadline(options);
        // Expiry proves non-submission only before calling the worker. A
        // timeout or cancellation returned by that call can follow delivery.
        const proposed = if (submission.admission_deadline_ns != null and platform_time.monotonicNs() >= submission.admission_deadline_ns.?)
            error.DecisionNotProposed
        else
            worker.resolveGroupWithCancellation(alloc, participant.group_id, participant.table_name, submission, options.post_commit_cancellation);
        proposed catch |err| switch (err) {
            error.DecisionConflict => {
                if (trace_writer) |tw| {
                    tw.traceEvent(&.{
                        .name = "ResolveDecisionConflict",
                        .txn_id = txn_id,
                        .shard_id = "",
                        .timestamp = commit_version,
                        .reason = "participant decision conflict",
                    });
                }
                abort_on_error = false;
                try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                return .{ .conflict = participantDecisionConflict(participant, .resolve) };
            },
            error.TxnNotFound, error.InvalidTxnRecord => {
                if (trace_writer) |tw| {
                    tw.traceEvent(&.{
                        .name = "ResolveTornTransactionState",
                        .txn_id = txn_id,
                        .shard_id = "",
                        .timestamp = commit_version,
                        .reason = "participant transaction state missing",
                    });
                }
                // The decision participant has no durable transaction record,
                // so no commit decision exists yet.
                abort_on_error = false;
                try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                return .{ .conflict = participantTornStateConflict(participant, .resolve) };
            },
            else => {
                // A resolve can report an error after its local atomic commit
                // (for example while mirroring or waiting for an index). Read
                // the participant record before deciding whether abort is
                // still legal.
                if (err == error.DecisionNotProposed and (!options.retain_terminal or options.fresh_retained_id) and !resume_committed) {
                    abort_on_error = false;
                    try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                    try requireStatementAbortDelivery(participants.items, fanout_slots);
                    return error.TopologyChanged;
                }
                const durable_status = resolveCoordinatorDecisionAfterFailure(
                    alloc,
                    worker,
                    participant,
                    decision,
                    err,
                ) catch |status_err| {
                    // The outcome is uncertain. Recovery will consult the
                    // participant record; aborting here could contradict a
                    // commit that already became durable.
                    abort_on_error = false;
                    std.log.warn("transaction commit decision remains unknown table={s} group_id={} err={s}", .{
                        participant.table_name, participant.group_id, @errorName(status_err),
                    });
                    return error.CommitDecisionUnknown;
                };
                switch (durable_status.status) {
                    .committed => barrier: {
                        abort_on_error = false;
                        // In these paths the coordinator only had to apply
                        // the decision. A current committed status proves
                        // that much. Indexed callers must still wait for all
                        // projections. Proposal callers must independently
                        // verify their logical receipt below.
                        if (defer_visibility or collect_decision) break :barrier;
                        var failure = durable_status.barrier_failure orelse break :barrier;
                        // A status lookup may find the durable decision after
                        // leadership changes. Reissue only that same decision
                        // with its original epoch and sync level, once.
                        if (retryStatementDelivery(failure)) retry: {
                            allowStatementRediscovery(options) catch break :retry;
                            const limit = platform_time.monotonicNs() +| coordinator_resolution_timeout_ns;
                            const deadline = @min(limit, terminalDeadline(options) orelse limit);
                            worker.resolveBarrierUntil(alloc, participant.group_id, participant.table_name, decision, deadline, options.post_commit_cancellation) catch |retry_err| {
                                failure = retry_err;
                                break :retry;
                            };
                            break :barrier;
                        }
                        std.log.warn("transaction commit visibility barrier failed table={s} group_id={} err={s}", .{
                            participant.table_name, participant.group_id, @errorName(failure),
                        });
                        visibility_pending = true;
                        visibility_repair_required = failure == error.EnrichmentWorkerFailed;
                        visibility_retry_pending = !visibility_repair_required;
                    },
                    .pending => {
                        // Once the commit submission may have crossed the
                        // Raft proposal boundary, pending means "not observed
                        // yet", never "safe to abort". The same decision can
                        // be retried idempotently; the opposite decision is
                        // permanently forbidden on this path.
                        abort_on_error = false;
                        return error.CommitDecisionUnknown;
                    },
                    .aborted => {
                        abort_on_error = false;
                        try abortParticipantsWithOptions(alloc, worker, txn_id, commit_version, participants.items, participant_ids, participants.items.len, fanout_slots, options);
                        return .{ .conflict = participantDecisionConflict(participant, .resolve) };
                    },
                }
            },
        };
        // The first participant is the durable transaction decision. Once it
        // commits, all remaining retries are commit-only and must never enter
        // the abort cleanup path.
        abort_on_error = false;
        if (confirmed) |receipt| bindDecisionReceipt(options, participants.items, txn_id, commit_version, receipt);
        if (collect_decision and options.completion_context.batch_decision.?.* == null) readback: {
            // A hosted coordinator can return success without a usable
            // receipt, including on the final retry after a lost reply.
            // The handoff port has its own fenced observation. Without
            // one, confirm the identical committed decision at most once,
            // before inline delivery can retire the participant record.
            if (options.decision_handoff) |port| if (port.observe != null) break :readback;
            allowStatementRediscovery(options) catch break :readback;
            const limit = platform_time.monotonicNs() +| coordinator_resolution_timeout_ns;
            const deadline = @min(limit, terminalDeadline(options) orelse limit);
            confirmed = null;
            worker.resolveBarrierUntil(alloc, participant.group_id, participant.table_name, decision, deadline, options.post_commit_cancellation) catch break :readback;
            if (platform_time.monotonicNs() >= deadline) break :readback;
            allowStatementRediscovery(options) catch break :readback;
            if (confirmed) |receipt| bindDecisionReceipt(options, participants.items, txn_id, commit_version, receipt);
        }
    }

    timing.lap("decision", participants.items.len);
    // The coordinator has applied COMMIT at .write. Only a fresh public
    // proposal may defer delivery. Explicit durability and index visibility
    // levels, stable sessions and ambiguous decisions keep their barriers.
    const background: DecisionBackgroundWork = if (collect_decision and !visibility_pending and !propagation_pending and !propagation_failed)
        tryDecisionHandoff(alloc, options, participants.items, txn_id, commit_version, sync_level)
    else
        .none;
    if (background == .delivery) {
        const first = participants.items[0];
        if (trace_writer) |tw| tw.traceEvent(&.{ .name = "CommitTransaction", .txn_id = txn_id, .shard_id = "", .timestamp = commit_version });
        return .{ .committed = .{
            .participant_count = participants.items.len,
            .coordinator_group_id = first.group_id,
            .coordinator_table_name = first.table_name,
            .propagation_pending = true,
        } };
    }
    var delivery_options = options;
    if (resume_committed or (sync_level == .propose and background != .retirement) or
        visibility_pending or propagation_pending or propagation_failed)
        delivery_options.statement_retirement = null;
    runResolveFollowerFanout(
        worker,
        txn_id,
        commit_version,
        participants.items,
        participant_ids,
        // A follower proposal has no durable acknowledgement. If no
        // worker accepted delivery, finish the original decision at write
        // level so the coordinator can seal without a recovery scan.
        if (collect_decision or defer_visibility) .write else sync_level,
        resume_committed,
        if (defer_visibility) sync_level else null,
        fanout_slots,
        delivery_options,
        timing.commit,
    );
    timing.lap("delivery", participants.items.len);
    // All slots were reset before follower delivery. Slot zero may now
    // carry a failed coordinator seal or retirement, even with no followers.
    for (fanout_slots, 0..) |slot, participant_index| {
        if (slot.err) |err| {
            const participant = participants.items[participant_index];
            const visibility_error = isPostCommitVisibilityError(err);
            if (trace_writer) |tw| {
                tw.traceEvent(&.{
                    .name = if (visibility_error)
                        "ResolveVisibilityPending"
                    else if (err == error.DecisionConflict)
                        "ResolveDecisionConflict"
                    else
                        "ResolveParticipantFailure",
                    .txn_id = txn_id,
                    .shard_id = "",
                    .timestamp = commit_version,
                    .reason = @errorName(err),
                });
            }
            if (visibility_error) {
                std.log.warn("transaction participant visibility deferred table={s} group_id={} err={s}", .{
                    participant.table_name,
                    participant.group_id,
                    @errorName(err),
                });
                // Participant resolution reports these outcomes only after
                // its mutation is durable. They are visibility results, not
                // evidence that phase-two delivery failed.
                visibility_pending = true;
                visibility_repair_required = visibility_repair_required or
                    isTerminalVisibilityRepair(err);
                visibility_retry_pending = visibility_retry_pending or
                    !isTerminalVisibilityRepair(err);
            } else {
                std.log.warn("transaction commit propagation failed table={s} group_id={} err={s}", .{
                    participant.table_name,
                    participant.group_id,
                    @errorName(err),
                });
                propagation_failed = true;
            }
        }
        if (slot.acknowledgement_err) |err| {
            const participant = participants.items[participant_index];
            std.log.warn("transaction participant acknowledgement deferred table={s} group_id={} err={s}", .{
                participant.table_name,
                participant.group_id,
                @errorName(err),
            });
        }
        propagation_pending = propagation_pending or slot.propagation_pending;
    }

    if (trace_writer) |tw| {
        tw.traceEvent(&.{ .name = "CommitTransaction", .txn_id = txn_id, .shard_id = "", .timestamp = commit_version });
    }

    var result: ExecuteResult = .{
        .participant_count = participants.items.len,
        .coordinator_group_id = if (participants.items.len > 0) participants.items[0].group_id else null,
        .coordinator_table_name = if (participants.items.len > 0) participants.items[0].table_name else null,
    };
    if (options.report_post_commit_failure) {
        // Recovery and retryable visibility remain live work even when a
        // different participant also needs repair. Report live obligations
        // first so callers do not incorrectly treat the transaction as final.
        // Callers requesting structured outcomes receive every pending flag.
        if (propagation_failed) return error.CommitPropagationIncomplete;
        if (propagation_pending) return error.CommitPropagationIncomplete;
        if (visibility_retry_pending) return error.CommitVisibilityNotSatisfied;
        if (visibility_repair_required) return error.EnrichmentWorkerFailed;
    }
    result.visibility_pending = visibility_pending;
    result.visibility_retry_pending = visibility_retry_pending;
    result.visibility_repair_required = visibility_repair_required;
    result.propagation_pending = propagation_pending;
    if (visibility_pending) {
        std.log.warn("transaction commit acknowledged with deferred visibility txn_id={x}", .{txn_id});
    }
    if (propagation_pending) {
        std.log.warn("transaction commit acknowledged with deferred propagation txn_id={x}", .{txn_id});
    }

    return .{ .committed = result };
}

const coordinator_resolution_timeout_ns: u64 = 5 * std.time.ns_per_s;
const coordinator_resolution_retry_ns: u64 = 25 * std.time.ns_per_ms;
const coordinator_first_probe_ns: u64 = std.time.ns_per_s;
const coordinator_first_retry_ns: u64 = 2 * std.time.ns_per_s;

/// Resolve an ambiguous coordinator submission without changing transaction
/// identity. Status is probed after every failed submission; retries are
/// idempotent and occur only on this failure path, keeping the normal commit
/// path at one Raft round trip.
// Durable status alone says nothing about completion of a requested
// visibility barrier. Only an exact resolve response proves both.
const DecisionRecovery = struct {
    status: db_mod.types.TxnStatus,
    barrier_failure: ?anyerror,
};

fn resolveCoordinatorDecisionAfterFailure(
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    participant: ParticipantTxn,
    decision: TxnResolveRequest,
    initial_resolve_error: anyerror,
) !DecisionRecovery {
    return try resolveCoordinatorDecisionAfterFailureUntil(
        alloc,
        worker,
        participant,
        decision,
        initial_resolve_error,
        platform_time.monotonicNs() +| coordinator_resolution_timeout_ns,
    );
}

fn resolveCoordinatorDecisionAfterFailureUntil(
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    participant: ParticipantTxn,
    decision: TxnResolveRequest,
    initial_resolve_error: anyerror,
    deadline_ns: u64,
) !DecisionRecovery {
    // The retry can also lose its reply after publication. Leave time
    // for an authoritative probe within the caller's original budget.
    const remaining = deadline_ns -| platform_time.monotonicNs();
    const resolve_deadline = deadline_ns - @min(remaining / 2, std.time.ns_per_s);
    var attempts: usize = 1;
    var last_resolve_error = initial_resolve_error;
    var last_status_error: ?anyerror = null;
    // Recovery proves only the durable decision. Re-entering an enrichment
    // wait here can block on a follower that cannot resolve until we confirm
    // this commit. Keep all decision fields and fences intact. The caller
    // reports the original visibility failure even after confirmation.
    var confirmation = decision;
    if (isPostCommitVisibilityError(initial_resolve_error) and
        (decision.sync_level == .enrichments or decision.sync_level == .full_index))
        confirmation.sync_level = .write;
    const visibility_failure: ?anyerror = if (confirmation.sync_level != decision.sync_level) initial_resolve_error else null;
    while (true) {
        // A stale leader can consume the entire recovery budget waiting for
        // a read index. Leave time for one idempotent resolve and a fresh
        // status read if that resolve also loses its reply. Neither a timeout
        // nor an enrichment retry is evidence of a durable decision.
        const probe_deadline = if (attempts == 1)
            @min(deadline_ns, platform_time.monotonicNs() +| coordinator_first_probe_ns)
        else
            deadline_ns;
        const status: ?db_mod.types.TxnStatus = worker.statusGroupWithRequest(
            alloc,
            participant.group_id,
            participant.table_name,
            participant.statusRequest(decision.txn_id),
            probe_deadline,
        ) catch |status_err| status_failure: {
            last_status_error = status_err;
            break :status_failure null;
        };
        if (status) |observed| switch (observed) {
            .committed, .aborted => return .{ .status = observed, .barrier_failure = visibility_failure orelse last_resolve_error },
            .pending => {},
        };
        if (status != null) last_status_error = null;
        const now = platform_time.monotonicNs();
        if (now >= deadline_ns) {
            std.log.warn("transaction commit decision recovery exhausted table={s} group_id={} attempts={} resolve_err={s} status_err={s}", .{
                participant.table_name,
                participant.group_id,
                attempts,
                @errorName(last_resolve_error),
                if (last_status_error) |status_err| @errorName(status_err) else "none",
            });
            return error.CommitDecisionUnknown;
        }
        // Probe immediately after a failed retry. Back off only after
        // checking its outcome. In the final window only poll status.
        if (now >= resolve_deadline or attempts > 1) {
            const next = if (now < resolve_deadline) resolve_deadline else deadline_ns;
            sleepNs(@min(coordinator_resolution_retry_ns, next - now));
            if (platform_time.monotonicNs() >= resolve_deadline) continue;
        }
        attempts += 1;
        // Do not inherit request cancellation after an ambiguous submission:
        // cancellation cannot prove the first commit was not accepted. This
        // bounded recovery loop has its own deadline and repeats only the
        // exact same idempotent decision.
        const retry_deadline = if (attempts == 2)
            @min(resolve_deadline, platform_time.monotonicNs() +| coordinator_first_retry_ns)
        else
            resolve_deadline;
        worker.resolveGroupUntil(alloc, participant.group_id, participant.table_name, confirmation, retry_deadline) catch |retry_err| {
            last_resolve_error = retry_err;
            continue;
        };
        return .{ .status = .committed, .barrier_failure = visibility_failure };
    }
}

const ParticipantTxn = struct {
    document_revision_handoff: ?@import("antfly_local_sources").storage_document_revision_reservation.Handoff = null,
    graph_preparation: ?@import("antfly_local_sources").storage_db_prepared_graph_effects.Admission = null,
    trigger_receipts: []const @import("antfly_local_sources").sql_catalog.trigger_handoff.Receipt = &.{},
    source_producer: @FieldType(db_mod.types.BatchRequest, "source_producer") = .unlabelled,
    commit_requires: ?db_mod.types.CommitRequires = null,
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    row_policy_admitted_at_seconds: i64 = 0,
    normalized_graph_rows: bool = false,
    route_fence: ?@import("../metadata/api.zig").CatalogRouteFence = null,
    range_guards: std.ArrayListUnmanaged(@import("antfly_local_sources").storage_range_protection.Proof) = .empty,
    schema_version: ?u32 = null,
    table_name: []const u8,
    group_id: u64,
    topology_epoch: u64,
    decision_epoch: u64 = 0,
    relational_schema_version: ?u32 = null,
    relational_integrity_generation_set: ?[32]u8 = null,
    restore_staging_scope: ?[32]u8 = null,
    restore_staging_plan_id: ?[16]u8 = null,
    relational_repair: bool = false,
    writes: std.ArrayListUnmanaged(db_mod.types.TransactionWrite) = .empty,
    deletes: std.ArrayListUnmanaged([]const u8) = .empty,
    transforms: std.ArrayListUnmanaged(db_mod.types.DocumentTransform) = .empty,
    graph_writes: std.ArrayListUnmanaged(db_mod.types.GraphEdgeWrite) = .empty,
    graph_deletes: std.ArrayListUnmanaged(db_mod.types.GraphEdgeDelete) = .empty,
    predicates: std.ArrayListUnmanaged(db_mod.types.TransactionVersionPredicate) = .empty,
    integrity: std.ArrayListUnmanaged(db_mod.types.TransactionIntegrityOperation) = .empty,
    integrity_commands: std.ArrayListUnmanaged(integrity_wire.Command) = .empty,
    dag_domains: []const db_mod.types.DagDomainPrepare = &.{},
    relational_activation: ?integrity_activation.Command = null,
    relational_retirement: ?integrity_retirement.Command = null,
    relational_index_maintenance: ?@import("antfly_local_sources").storage_db_relational_index_maintenance_contract.Command = null,

    // Delivery and the later projection check must agree on the exact
    // decision, including each owner's original epoch and restore scope.
    // Recovery alone can resolve a decision across a topology change.
    fn commitRequest(self: *const ParticipantTxn, id: db_mod.types.TxnId, version: u64, level: db_mod.types.SyncLevel, recovery: bool) TxnResolveRequest {
        return .{
            .restore_staging_scope = self.restore_staging_scope,
            .restore_staging_plan_id = self.restore_staging_plan_id,
            .txn_id = id,
            .status = .committed,
            .commit_version = version,
            .topology_epoch = if (recovery) 0 else self.decision_epoch,
            .sync_level = level,
        };
    }

    fn validateDocumentRevisionHandoff(self: ParticipantTxn, a: std.mem.Allocator) !void {
        const handoff = self.document_revision_handoff orelse return;
        try handoff.validate();
        const fence = self.route_fence orelse return error.TopologyChanged;
        const ns = fence.route.identity_namespace;
        if (self.relational_schema_version != null or
            self.transforms.items.len != 0 or self.restore_staging_scope != null or self.restore_staging_plan_id != null or
            !std.mem.eql(u8, &(fence.metadata_incarnation orelse return error.InvalidTxnRequest), &handoff.scope.metadata_incarnation) or
            ns.table_id != handoff.scope.table_id or ns.shard_id != handoff.scope.shard_id or ns.range_id != handoff.scope.range_id or
            !std.meta.eql(fence.native_participant, handoff.scope.native_pin)) return error.InvalidTxnRequest;
        var keys = std.StringHashMapUnmanaged(void).empty;
        defer keys.deinit(a);
        for (self.writes.items) |write| try keys.put(a, write.key, {});
        for (self.deletes.items) |key| try keys.put(a, key, {});
        if (keys.count() != handoff.references.len) return error.InvalidTxnRequest;
        for (handoff.references) |reference| if (!keys.contains(reference.key)) return error.InvalidTxnRequest;
    }

    /// One complete intent mapping feeds both legacy participants and the
    /// immutable retained-history PREPARE compiler.
    fn intentRequest(self: *const ParticipantTxn) db_mod.types.TransactionIntentRequest {
        return .{
            .document_revision_handoff = self.document_revision_handoff,
            .document_version_scheme = if (self.document_revision_handoff != null) .revision_v1 else .admit_current,
            .trigger_receipts = self.trigger_receipts,
            .commit_requires = self.commit_requires,
            .completion_ordinary_producer = self.source_producer == .ordinary,
            .completion_legacy_producer = self.source_producer == .legacy_cdc,
            .row_policy_principal_proof = self.row_policy_principal_proof,
            .row_policy_database = self.row_policy_database,
            .row_policy_admitted_at_seconds = self.row_policy_admitted_at_seconds,
            .normalized_graph_rows = self.normalized_graph_rows,
            .writes = self.writes.items,
            .deletes = self.deletes.items,
            .transforms = self.transforms.items,
            .graph_preparation = self.graph_preparation,
            .graph_writes = self.graph_writes.items,
            .graph_deletes = self.graph_deletes.items,
            .predicates = self.predicates.items,
            .integrity = self.integrity.items,
            .integrity_commands = self.integrity_commands.items,
            .range_guards = self.range_guards.items,
            .dag_domains = self.dag_domains,
            .relational_activation = self.relational_activation,
            .relational_retirement = self.relational_retirement,
            .relational_index_maintenance = self.relational_index_maintenance,
            .relational_schema_version = self.relational_schema_version,
            .schema_version = self.schema_version,
            .relational_integrity_generation_set = self.relational_integrity_generation_set,
            .restore_staging_scope = self.restore_staging_scope,
            .restore_staging_plan_id = self.restore_staging_plan_id,
            .relational_repair = self.relational_repair,
        };
    }

    fn statusRequest(self: ParticipantTxn, txn_id: db_mod.types.TxnId) TxnStatusRequest {
        return .{ .txn_id = txn_id, .restore_staging_scope = self.restore_staging_scope, .restore_staging_plan_id = self.restore_staging_plan_id };
    }

    pub fn deinit(self: *ParticipantTxn, alloc: std.mem.Allocator) void {
        for (self.trigger_receipts) |receipt| alloc.free(receipt.processed.rows);
        if (self.trigger_receipts.len != 0) alloc.free(self.trigger_receipts);
        self.range_guards.deinit(alloc);
        self.writes.deinit(alloc);
        self.deletes.deinit(alloc);
        self.transforms.deinit(alloc);
        self.graph_writes.deinit(alloc);
        self.graph_deletes.deinit(alloc);
        self.predicates.deinit(alloc);
        self.integrity.deinit(alloc);
        self.integrity_commands.deinit(alloc);
        self.* = undefined;
    }
};

const BeginFanoutTask = struct {
    fn run(
        worker: ParticipantWorker,
        participant: *const ParticipantTxn,
        participant_ids: []const []const u8,
        txn_id: db_mod.types.TxnId,
        begin_timestamp: u64,
        retain_terminal: bool,
        slot: *ParticipantFanoutSlot,
    ) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        worker.beginGroup(arena.allocator(), participant.group_id, participant.table_name, .{
            .route_fence = participant.route_fence,
            .source_producer = participant.source_producer,
            .txn_id = txn_id,
            .begin_timestamp = begin_timestamp,
            .topology_epoch = participant.topology_epoch,
            .retain_terminal = retain_terminal,
            .participants = participant_ids,
            .restore_staging_scope = participant.restore_staging_scope,
            .restore_staging_plan_id = participant.restore_staging_plan_id,
        }) catch |err| {
            slot.err = err;
            slot.may_have_transaction_state = !beginDefinitelyCreatedNoState(err);
            return;
        };
        slot.may_have_transaction_state = true;
    }
};

fn runBeginFanout(
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    begin_timestamp: u64,
    participants: []const ParticipantTxn,
    participant_ids: []const []const u8,
    slots: []ParticipantFanoutSlot,
    options: ExecuteOptions,
) void {
    std.debug.assert(participants.len == participant_ids.len and participants.len == slots.len);
    for (slots) |*slot| slot.reset();
    if (participants.len <= 1) return;
    const width = fanoutWidth(options, participants.len - 1);
    var start: usize = 1;
    while (start < participants.len) : (start += width) {
        const end = @min(start + width, participants.len);
        if (options.fanout_io) |io| {
            var group: std.Io.Group = .init;
            for (start..end) |i| {
                group.concurrent(io, BeginFanoutTask.run, .{
                    worker,
                    &participants[i],
                    participant_ids,
                    txn_id,
                    begin_timestamp,
                    options.retain_terminal,
                    &slots[i],
                }) catch BeginFanoutTask.run(
                    worker,
                    &participants[i],
                    participant_ids,
                    txn_id,
                    begin_timestamp,
                    options.retain_terminal,
                    &slots[i],
                );
            }
            awaitFanout(&group, io);
        } else {
            for (start..end) |i| BeginFanoutTask.run(
                worker,
                &participants[i],
                participant_ids,
                txn_id,
                begin_timestamp,
                options.retain_terminal,
                &slots[i],
            );
        }
        if (firstFanoutError(slots[start..end]) != null) break;
    }
}

const PrepareFanoutTask = struct {
    fn run(
        worker: ParticipantWorker,
        participant: *const ParticipantTxn,
        txn_id: db_mod.types.TxnId,
        slot: *ParticipantFanoutSlot,
        planner: ?DagVotePlanner,
    ) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        const alloc = arena.allocator();
        var request = participant.intentRequest();
        if (planner) |port| if (request.dag_domains.len != 0) {
            request.dag_domains = planVotes(alloc, port, participant, txn_id) catch |err| {
                slot.err = err;
                return;
            };
        };
        worker.prepareGroup(alloc, participant.group_id, participant.table_name, .{
            .route_fence = participant.route_fence,
            .txn_id = txn_id,
            .topology_epoch = participant.topology_epoch,
            .req = request,
        }) catch |err| {
            slot.err = err;
        };
    }

    fn planVotes(alloc: std.mem.Allocator, planner: DagVotePlanner, participant: *const ParticipantTxn, txn_id: db_mod.types.TxnId) ![]db_mod.types.DagDomainPrepare {
        const fence = participant.route_fence orelse return error.CatalogRouteFenceRequired;
        const votes = try alloc.alloc(db_mod.types.DagDomainPrepare, participant.dag_domains.len);
        for (participant.dag_domains, votes) |template, *vote| {
            vote.* = try planner.plan(planner.ptr, alloc, participant.table_name, fence, txn_id, template);
            if (!std.mem.eql(u8, &vote.domain, &template.domain) or !std.mem.eql(u8, &vote.attempt.transaction, &txn_id))
                return error.GraphConstraintAttemptConflict;
        }
        return votes;
    }
};

fn runPrepareFanout(
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    participants: []const ParticipantTxn,
    slots: []ParticipantFanoutSlot,
    options: ExecuteOptions,
) void {
    std.debug.assert(participants.len == slots.len);
    for (slots) |*slot| slot.reset();
    const width = fanoutWidth(options, participants.len);
    // Authority votes depend on the prepared source images. Keep the
    // participant roster and outcome slots in their original order.
    for ([_]bool{ false, true }) |authority_phase| {
        var start: usize = 0;
        while (start < participants.len) {
            var end = start;
            var selected: usize = 0;
            while (end < participants.len and selected < width) : (end += 1) {
                if ((participants[end].dag_domains.len != 0) == authority_phase) selected += 1;
            }
            if (selected == 0) break;
            if (options.fanout_io) |io| {
                var group: std.Io.Group = .init;
                for (start..end) |i| {
                    if ((participants[i].dag_domains.len != 0) != authority_phase) continue;
                    group.concurrent(io, PrepareFanoutTask.run, .{ worker, &participants[i], txn_id, &slots[i], options.dag_vote_planner }) catch
                        PrepareFanoutTask.run(worker, &participants[i], txn_id, &slots[i], options.dag_vote_planner);
                }
                awaitFanout(&group, io);
            } else {
                for (start..end) |i| {
                    if ((participants[i].dag_domains.len != 0) == authority_phase)
                        PrepareFanoutTask.run(worker, &participants[i], txn_id, &slots[i], options.dag_vote_planner);
                }
            }
            if (firstFanoutError(slots[start..end]) != null) return;
            start = end;
        }
    }
}

// Only after an irrevocable decision. A retry sends the same decision or
// proof request to the same group. Never repeat a proposal or prepare.
fn retryStatementDelivery(err: anyerror) bool {
    return switch (err) {
        error.LeaderUnavailable,
        error.GroupLeaderUnavailable,
        error.NotLeader,
        error.ReadUnavailable,
        error.RaftApplyWriterUnavailable,
        error.StorageReadTemporarilyUnavailable,
        => true,
        else => false,
    };
}

fn allowStatementRediscovery(options: ExecuteOptions) !void {
    try options.post_commit_cancellation.check();
    try options.completion_context.ensureActive();
    if (options.external_deadline_ns) |deadline| if (platform_time.monotonicNs() >= deadline) return error.DeadlineExceeded;
}

// A durable decision permits one fresh routing attempt for each known
// unavailable follower. Both outcomes must leave ambiguous delivery to
// recovery. The original fanout window has joined before this check.
fn rediscoverFollower(slot: ParticipantFanoutSlot, options: ExecuteOptions) !bool {
    const failure = slot.err orelse return false;
    if (slot.acknowledgement_ready or !retryStatementDelivery(failure)) return false;
    try allowStatementRediscovery(options);
    return true;
}

/// Only followers of an established decision reach this path. A hidden
/// restore participant is outside ordinary serving routes. Redeliver the
/// identical decision while the plan's scoped router is still attached.
/// Never retry a prepare or infer success from an ambiguous response.
fn deliverFollowerDecision(worker: anytype, alloc: std.mem.Allocator, group: u64, table: []const u8, req: TxnResolveRequest, cancellation: db_mod.types.CancellationToken) !void {
    const scoped = req.restore_staging_scope != null and req.restore_staging_plan_id != null;
    var retries: usize = 0;
    while (true) {
        worker.resolveGroupWithCancellation(alloc, group, table, req, cancellation) catch |err| {
            if (!scoped) return err;
            // A cancelled validation slice can leave a committed coordinator
            // and a prepared hidden participant. The next activation page
            // cannot acquire that intent, even under a fresh attempt. Use
            // the same bounded recovery transport as decision confirmation
            // while the private plan is still attached. Never acknowledge
            // an unsuccessful delivery or retry a decision conflict.
            if (err == error.Cancelled or err == error.Canceled) {
                return worker.resolveGroupUntil(alloc, group, table, req, platform_time.monotonicNs() +| coordinator_resolution_timeout_ns);
            }
            if (retries == 2 or cancellation.isCancelled()) return err;
            switch (err) {
                error.UnexpectedHttpStatus, error.RaftBatchWriteOutcomeUnknown, error.StorageReadTemporarilyUnavailable, error.RestoreStagingProgressChanged, error.GroupLeaderUnavailable, error.ConnectionResetByPeer, error.ConnectionClosed, error.ConnectionRefused, error.Timeout => {},
                else => return err,
            }
            retries += 1;
            continue;
        };
        return;
    }
}

const ResolveFollowerFanoutTask = struct {
    fn run(
        worker: ParticipantWorker,
        participant: *const ParticipantTxn,
        txn_id: db_mod.types.TxnId,
        commit_version: u64,
        sync_level: db_mod.types.SyncLevel,
        resume_committed: bool,
        deadline_ns: ?u64,
        cancellation: db_mod.types.CancellationToken,
        slot: *ParticipantFanoutSlot,
    ) void {
        const span = if (slot.submitted_ns != 0) CommitTelemetry.Span.begin(.transaction_commit) else null;
        defer if (span) |capture| {
            slot.finished_ns = platform_time.monotonicNs();
            slot.delivery = capture.delivery(participant.group_id, slot.submitted_ns, slot.finished_ns);
        };
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        var request = participant.commitRequest(txn_id, commit_version, sync_level, resume_committed);
        request.admission_deadline_ns = deadline_ns;
        deliverFollowerDecision(worker, arena.allocator(), participant.group_id, participant.table_name, request, cancellation) catch |err| {
            slot.err = err;
            // These errors are emitted only after the participant mutation is
            // durable; only its requested derived-visibility barrier remains.
            // The participant must still be acknowledged below: visibility
            // debt is not phase-two delivery debt, and leaving the participant
            // enlisted would strand topology transitions after the stable
            // coordinator record is released.
            const post_commit_visibility = isPostCommitVisibilityError(err);
            if (!post_commit_visibility) {
                slot.propagation_pending = true;
                return;
            }
        };
        if (sync_level == .propose) {
            // Proposal acceptance can be lost on leadership change. Retain the
            // coordinator enlistment until recovery delivers at write level.
            slot.propagation_pending = true;
            return;
        }
        slot.acknowledgement_ready = true;
    }
};

// Called only after joining the window, before any slot can be reset
// for route rediscovery. Retain the last finisher of the longest window.
fn observeDeliveryWindow(stats: *CommitTelemetry.Commit, slots: []const ParticipantFanoutSlot, start: u64) void {
    for (slots) |slot| {
        const sample = slot.delivery orelse continue;
        const elapsed = slot.finished_ns -| start;
        if (elapsed <= stats.delivery_window_ns) continue;
        stats.delivery_window_ns = elapsed;
        stats.delivery_tail = sample;
    }
}

test "distributed txn keeps last finisher and its own nested timings across windows" {
    var stats: CommitTelemetry.Commit = .{};
    const first: CommitTelemetry.Delivery = .{ .shard = 1, .queued_ns = 1, .wall_ns = 40, .cpu_ns = 20, .local_apply_ns = 18, .sync_ns = 0, .backend_ns = 0 };
    const last: CommitTelemetry.Delivery = .{ .shard = 2, .queued_ns = 30, .wall_ns = 15, .cpu_ns = 4, .local_apply_ns = 8, .sync_ns = 1, .backend_ns = 0 };
    observeDeliveryWindow(&stats, &.{ .{ .delivery = last, .finished_ns = 145 }, .{ .delivery = first, .finished_ns = 141 } }, 100);
    observeDeliveryWindow(&stats, &.{.{ .delivery = first, .finished_ns = 341 }}, 300);
    try std.testing.expectEqual(45, stats.delivery_window_ns);
    try std.testing.expectEqualDeep(last, stats.delivery_tail.?);
}

// This participant has already acknowledged this exact decision at
// write level. A missing barrier receipt can only leave visibility pending.
// Never convert it into a lost decision or permit an abort.
fn awaitParticipantProjection(
    worker: ParticipantWorker,
    owner: *const ParticipantTxn,
    req: TxnResolveRequest,
    options: ExecuteOptions,
    slot: *ParticipantFanoutSlot,
) void {
    const span = if (slot.submitted_ns != 0) CommitTelemetry.Span.begin(.transaction_commit) else null;
    defer if (span) |capture| {
        slot.finished_ns = platform_time.monotonicNs();
        slot.delivery = capture.delivery(owner.group_id, slot.submitted_ns, slot.finished_ns);
    };
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const context = options.completion_context.platformDeadline() catch |err| return slot.failProjection(err);
    const deadline: u64 = @min(context.deadline_ns orelse std.math.maxInt(u64), options.external_deadline_ns orelse std.math.maxInt(u64));
    for (0..2) |attempt| {
        allowStatementRediscovery(options) catch |err| return slot.failProjection(err);
        const until = if (attempt == 0) deadline else @min(deadline, platform_time.monotonicNs() +| coordinator_resolution_timeout_ns);
        const result = if (until == std.math.maxInt(u64))
            worker.resolveGroupWithCancellation(arena.allocator(), owner.group_id, owner.table_name, req, options.post_commit_cancellation)
        else
            worker.resolveBarrierUntil(arena.allocator(), owner.group_id, owner.table_name, req, until, options.post_commit_cancellation);
        result catch |err| {
            if (attempt == 0 and retryStatementDelivery(err)) continue;
            return slot.failProjection(err);
        };
        return;
    }
}

const TerminalPass = union(enum) {
    deliver: struct { deadline_ns: ?u64, resume_committed: bool },
    project,

    fn canProject(slot: *const ParticipantFanoutSlot, index: usize) bool {
        return slot.err == null and !slot.propagation_pending and (index == 0 or slot.acknowledgement_ready);
    }

    // Never erase a missing participant or a permanent repair error. A
    // completed write remains acknowledged even if its projection expires.
    fn interrupted(pass: @This(), slots: []ParticipantFanoutSlot, level: db_mod.types.SyncLevel, err: anyerror) void {
        for (slots, 0..) |*slot, i| {
            if (slot.err != null or slot.propagation_pending) continue;
            if (pass == .project) {
                if (canProject(slot, i)) slot.failProjection(err);
            } else if (!slot.acknowledgement_ready) {
                slot.err = err;
                slot.propagation_pending = true;
            } else if (level != .write and level != .propose) {
                // A combined delivery has no separate projection receipt.
                slot.err = if (isPostCommitVisibilityError(err)) err else error.CommitVisibilityNotSatisfied;
            }
        }
    }

    fn requiresCaller(signal: db_mod.types.CancellationToken) bool {
        return signal.check_fn != null and signal.is_cancelled_fn == null;
    }

    // Only explicit probes are safe on another task. In particular,
    // CancellationToken.isCancelled() falls back to check() without one.
    fn lanes(options: ExecuteOptions) !ExecuteOptions {
        var child = options;
        child.completion_context = try options.completion_context.platformDeadline();
        try options.post_commit_cancellation.check();
        if (options.external_deadline_ns) |deadline| if (platform_time.monotonicNs() >= deadline) return error.DeadlineExceeded;
        if (requiresCaller(options.completion_context.cancellation) or requiresCaller(options.post_commit_cancellation)) {
            child.fanout_io = null;
        } else {
            child.completion_context.cancellation.check_fn = null;
            child.post_commit_cancellation.check_fn = null;
        }
        return child;
    }
};

// The durable decision makes every follower runnable. The projection pass
// takes the entire roster, including the coordinator, only after delivery
// and rediscovery have joined. No worker can wait for an index while a
// participant still needs that same executor to commit.
fn runTerminalFanout(
    pass: TerminalPass,
    worker: ParticipantWorker,
    participants: []const ParticipantTxn,
    txn_id: db_mod.types.TxnId,
    commit_version: u64,
    level: db_mod.types.SyncLevel,
    slots: []ParticipantFanoutSlot,
    options: ExecuteOptions,
    telemetry: ?*CommitTelemetry.Commit,
) void {
    if (participants.len == 0) return;
    std.debug.assert(slots.len == participants.len);
    const Work = struct {
        pass: TerminalPass,
        delivered: bool,
        worker: ParticipantWorker,
        participants: []const ParticipantTxn,
        slots: []ParticipantFanoutSlot,
        txn_id: db_mod.types.TxnId,
        version: u64,
        level: db_mod.types.SyncLevel,
        options: ExecuteOptions,
        submitted: u64,
        cursor: std.atomic.Value(usize) = .init(0),

        fn drain(self: *@This()) void {
            while (true) {
                const i = self.cursor.fetchAdd(1, .monotonic);
                if (i >= self.participants.len) return;
                const slot = &self.slots[i];
                const owner = &self.participants[i];
                // Charge queueing from the start of this pass. Each worker
                // owns its slot until the join, even on cancellation.
                slot.submitted_ns = self.submitted;
                switch (self.pass) {
                    .deliver => |delivery| ResolveFollowerFanoutTask.run(
                        self.worker,
                        owner,
                        self.txn_id,
                        self.version,
                        self.level,
                        delivery.resume_committed,
                        delivery.deadline_ns,
                        self.options.post_commit_cancellation,
                        slot,
                    ),
                    .project => {
                        slot.delivery = null;
                        if (!TerminalPass.canProject(slot, i)) continue;
                        var req = owner.commitRequest(self.txn_id, self.version, self.level, false);
                        if (self.delivered) if (owner.route_fence) |*fence| {
                            req.delivered_route = fence;
                        };
                        awaitParticipantProjection(self.worker, owner, req, self.options, slot);
                    },
                }
            }
        }
    };
    // Only fully acknowledged delivery can use the local visibility
    // path. A partial roster must retain ordinary decision recovery.
    const delivered = pass == .project and for (slots, 0..) |*slot, i| {
        if (!TerminalPass.canProject(slot, i)) break false;
    } else true;
    // Check scoped leases on the initiating task, before dispatch and
    // after every lane has joined. A hidden restore can require one final
    // synchronous delivery even after cancellation (deliverFollowerDecision).
    const scoped = pass == .deliver and for (participants) |owner| {
        if (owner.restore_staging_scope != null) break true;
    } else false;
    const lanes = if (scoped) blk: {
        var local = options;
        local.fanout_io = null;
        break :blk local;
    } else TerminalPass.lanes(options) catch |err| return pass.interrupted(slots, level, err);
    var work: Work = .{
        .pass = pass,
        .delivered = delivered,
        .worker = worker,
        .participants = participants,
        .slots = slots,
        .txn_id = txn_id,
        .version = commit_version,
        .level = level,
        .options = lanes,
        .submitted = if (telemetry != null) platform_time.monotonicNs() else 0,
    };
    var group: std.Io.Group = .init;
    if (lanes.fanout_io) |io| {
        const width = fanoutWidth(lanes, participants.len);
        for (1..width) |_| {
            // The caller owns one lane and drains any work that could not
            // be dispatched, even if the executor refused the first task.
            group.concurrent(io, Work.drain, .{&work}) catch break;
        }
    }
    work.drain();
    if (lanes.fanout_io) |io| awaitFanout(&group, io);
    if (telemetry) |stats| observeDeliveryWindow(stats, slots[0..participants.len], work.submitted);
    if (!scoped) allowStatementRediscovery(options) catch |err| pass.interrupted(slots, level, err);
}

fn runResolveFollowerFanout(
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    commit_version: u64,
    participants: []const ParticipantTxn,
    participant_ids: []const []const u8,
    sync_level: db_mod.types.SyncLevel,
    resume_committed: bool,
    projection_level: ?db_mod.types.SyncLevel,
    slots: []ParticipantFanoutSlot,
    options: ExecuteOptions,
    telemetry: ?*CommitTelemetry.Commit,
) void {
    // The coordinator alone updates the counter, after joining each
    // follower window. No stack pointers travel with background retirement.
    const deadline_ns = terminalDeadline(options);
    var ack_ns: u64 = 0;
    defer if (telemetry) |stats| {
        stats.delivery_ack_ns = ack_ns;
    };
    std.debug.assert(participants.len == participant_ids.len and participants.len == slots.len);
    for (slots) |*slot| slot.reset();
    if (participants.len <= 1) {
        const start_ack = platform_time.monotonicNs();
        defer ack_ns +|= platform_time.monotonicNs() -| start_ack;
        _ = acknowledgeStatementWindow(worker, txn_id, participants, participant_ids, slots, participants.len, true, options);
        return;
    }
    // Timeline participants seal only the complete roster, so allow free
    // lanes to drain every follower. Legacy delivery still acknowledges
    // each bounded window before starting the next.
    const timeline = if (participants[0].route_fence) |route| route.statement_timeline != null else false;
    const window = if (timeline) participants.len - 1 else fanoutWidth(options, participants.len - 1);
    var start: usize = 1;
    while (start < participants.len) : (start += window) {
        const end = @min(start + window, participants.len);
        runTerminalFanout(
            .{ .deliver = .{ .deadline_ns = deadline_ns, .resume_committed = resume_committed } },
            worker,
            participants[start..end],
            txn_id,
            commit_version,
            sync_level,
            slots[start..end],
            options,
            telemetry,
        );
        // Revisit only unavailable, unacknowledged followers. All fanout
        // tasks have joined, so no two dispatches can own the same slot.
        if (timeline) {
            for (start..end) |i| {
                if (!(rediscoverFollower(slots[i], options) catch break)) continue;
                const retry_start = platform_time.monotonicNs();
                defer if (telemetry) |stats| {
                    stats.delivery_rediscovery_ns +|= platform_time.monotonicNs() -| retry_start;
                };
                slots[i].reset();
                ResolveFollowerFanoutTask.run(worker, &participants[i], txn_id, commit_version, sync_level, resume_committed, deadline_ns, options.post_commit_cancellation, &slots[i]);
            }
        }
        if (end == participants.len) {
            if (projection_level) |level| {
                const before = if (telemetry) |stats| stats.delivery_window_ns else 0;
                const started = if (telemetry != null) platform_time.monotonicNs() else 0;
                runTerminalFanout(.project, worker, participants, txn_id, commit_version, level, slots, options, telemetry);
                if (telemetry) |stats| {
                    stats.delivery_projection_ns = platform_time.monotonicNs() -| started;
                    stats.delivery_tail_is_projection = stats.delivery_window_ns > before;
                }
            }
        }
        const start_ack = platform_time.monotonicNs();
        defer ack_ns +|= platform_time.monotonicNs() -| start_ack;
        if (!acknowledgeStatementWindow(worker, txn_id, participants, participant_ids, slots, end, true, options))
            acknowledgeFollowerWindow(worker, txn_id, participants, participant_ids, slots, start, end, true, .{ .deadline_ns = deadline_ns, .cancellation = options.post_commit_cancellation });
    }
}

fn firstFanoutError(slots: []const ParticipantFanoutSlot) ?usize {
    for (slots, 0..) |slot, i| if (slot.err != null) return i;
    return null;
}

// Indices survive relocation of the shared list and preserve first-enlistment order.
const TableRoutes = struct {
    const manager = @import("../metadata/table_manager.zig");
    requirements: TableCommitRequest,
    descriptor: ?*const manager.TableRecord = null,
    range_builder: std.ArrayList(*const manager.RangeRecord) = .empty,
    ranges: []const *const manager.RangeRecord = &.{},
    epoch: u64 = 0,
    groups: ParticipantGroups = .empty,
    guard_owners: std.AutoHashMapUnmanaged(u64, range_reads.ProofMap) = .empty,
    proof_count: usize = 0,
    has_addressed_work: bool = false,

    fn mergeRequirements(self: *@This(), table: TableCommitRequest) !void {
        const prior = &self.requirements;
        // Never mix credential, repair or restore contexts across fragments.
        if (!std.mem.eql(u8, prior.row_policy_principal_proof, table.row_policy_principal_proof) or
            !std.mem.eql(u8, prior.row_policy_database, table.row_policy_database) or
            prior.row_policy_admitted_at_seconds != table.row_policy_admitted_at_seconds or
            prior.normalized_graph_rows != table.normalized_graph_rows or prior.relational_repair != table.relational_repair)
            return error.InvalidTxnRequest;
        if (!std.meta.eql(prior.restore_staging_scope, table.restore_staging_scope) or
            !std.meta.eql(prior.restore_staging_plan_id, table.restore_staging_plan_id)) return error.RestoreStagingChanged;
        try mergeRequirement(&prior.schema_version, table.schema_version, error.CatalogGenerationChanged);
        try mergeRequirement(&prior.relational_schema_version, table.relational_schema_version, error.InvalidTxnRequest);
        try mergeRequirement(&prior.relational_integrity_generation_set, table.relational_integrity_generation_set, error.PreparedGenerationChanged);
        prior.commit_requires = db_mod.types.CommitRequires.strongest(prior.commit_requires, table.commit_requires);
    }

    fn mergeRequirement(current: anytype, incoming: @TypeOf(current.*), conflict: anyerror) !void {
        const value = incoming orelse return;
        if (current.*) |prior| if (!std.meta.eql(prior, value)) return conflict;
        current.* = value;
    }
};

const range_reads = @import("antfly_local_sources").api_range_read_guards;
const RoutingIdentity = struct {
    group_id: u64,
    verified_revision: ?u64 = null,
    enlisted: []const AdmissionRequest.TableCheck = &.{},
    incarnation: ?@import("../metadata/api.zig").MetadataClusterIncarnation,

    fn requireIncarnation(self: RoutingIdentity, bound: ?[16]u8) !void {
        if (bound) |id| {
            const actual = self.incarnation orelse return error.CatalogGenerationChanged;
            if (!std.mem.eql(u8, &actual, &std.fmt.bytesToHex(id, .lower))) return error.CatalogGenerationChanged;
        }
    }

    fn from(snapshot: *const @import("../metadata/api.zig").AdminSnapshot) RoutingIdentity {
        return .{ .group_id = snapshot.status.metadata_group_id, .incarnation = snapshot.status.metadata_incarnation };
    }
};

const RoutesByName = std.StringArrayHashMapUnmanaged(TableRoutes);

// Keep the caller's enlisted name alive after the catalog snapshot is released.
fn tableRoutingFailure(target: ?*[]const u8, name: []const u8, err: anyerror) anyerror {
    if (target) |out| out.* = name;
    return err;
}

fn loadTableRoutes(a: std.mem.Allocator, by_name: *RoutesByName, snapshot: *const @import("../metadata/api.zig").AdminSnapshot, failure: ?*[]const u8) !void {
    var by_id: std.AutoHashMapUnmanaged(u64, *TableRoutes) = .empty;
    for (snapshot.tables) |*descriptor| {
        const routes = by_name.getPtr(descriptor.name) orelse continue;
        if (routes.descriptor != null) return error.CatalogGenerationChanged;
        const slot = try by_id.getOrPut(a, descriptor.table_id);
        if (slot.found_existing) return error.CatalogGenerationChanged;
        slot.value_ptr.* = routes;
        routes.descriptor = descriptor;
    }
    // Walk history once for the whole admission. Old records without a
    // table ID are matched while collecting the selected tables' ranges.
    var legacy_groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
    inline for (.{ snapshot.split_transitions, snapshot.merge_transitions }) |transitions| {
        for (transitions) |transition| {
            if (!table_catalog.blocksTransactionRouting(transition)) continue;
            const binding = transition.table_contract;
            if (by_id.get(binding.table_id) orelse by_name.getPtr(binding.table_name)) |routes|
                return tableRoutingFailure(failure, routes.requirements.table_name, error.TopologyChanged);
            if (binding.table_id == 0) {
                const split = @hasField(@TypeOf(transition), "source_group_id");
                try legacy_groups.put(a, if (split) transition.source_group_id else transition.donor_group_id, {});
                try legacy_groups.put(a, if (split) transition.destination_group_id else transition.receiver_group_id, {});
            }
        }
    }
    for (snapshot.ranges) |*range| {
        const routes = by_id.get(range.table_id) orelse continue;
        if (legacy_groups.contains(range.group_id)) return tableRoutingFailure(failure, routes.requirements.table_name, error.TopologyChanged);
        try routes.range_builder.append(a, range);
    }
    for (by_name.values()) |*routes| {
        routes.ranges = routes.range_builder.items;
        if (routes.ranges.len == 0) return tableRoutingFailure(failure, routes.requirements.table_name, error.TableNotFound);
        routes.epoch = table_catalog.sortedTransactionTopologyEpoch(routes.descriptor.?.*, routes.ranges);
    }
}

test "distributed txn batched admission checks legacy owner groups and ignores terminal history" {
    const metadata = @import("../metadata/api.zig");
    const manager = @import("../metadata/table_manager.zig");
    const transitions = @import("../metadata/transition_state.zig");
    var descriptors = [_]manager.TableRecord{ .{ .name = "a", .table_id = 1 }, .{ .name = "b", .table_id = 2 } };
    var ranges = [_]manager.RangeRecord{ .{ .table_id = 1, .group_id = 10, .start_key = "" }, .{ .table_id = 2, .group_id = 20, .start_key = "" } };
    var splits = [_]transitions.SplitTransitionRecord{.{ .transition_id = 1, .attempt_epoch = 1, .source_group_id = 99, .destination_group_id = 20 }};
    var merges = [_]transitions.MergeTransitionRecord{.{ .transition_id = 2, .donor_group_id = 98, .receiver_group_id = 97, .table_contract = .{ .table_name = "a" } }};
    const snapshot: metadata.AdminSnapshot = .{ .status = .{ .metadata_group_id = 1, .metrics = .{} }, .tables = &descriptors, .ranges = &ranges, .split_transitions = &splits, .merge_transitions = &merges, .stores = &.{}, .placement_intents = &.{} };
    for (0..3) |phase| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        var selected: RoutesByName = .empty;
        for (descriptors) |table| try selected.put(arena.allocator(), table.name, .{ .requirements = .{ .table_name = table.name } });
        if (phase != 0) merges[0].phase = .finalized;
        if (phase == 2) splits[0].phase = .rolled_back;
        var rejected: []const u8 = "";
        const admitted = loadTableRoutes(arena.allocator(), &selected, &snapshot, &rejected);
        if (phase == 2) try admitted else {
            try std.testing.expectError(error.TopologyChanged, admitted);
            try std.testing.expectEqualStrings(if (phase == 0) "a" else "b", rejected);
        }
    }
}

const AdmissionRequest = @import("../metadata/api.zig").DecisionAdmissionRequest;

fn transactionRoutingBudget(catalog: table_catalog.CatalogSource) table_catalog.RoutingBudget {
    var budget = catalog.budget(null);
    budget.deadline_ns = budget.nowNs() +| @as(u64, @import("../metadata/api.zig").catalog_route_default_deadline_ms) * std.time.ns_per_ms;
    return budget;
}

fn validateTableBatch(catalog: table_catalog.CatalogSource, identity: RoutingIdentity, tables: []const AdmissionRequest.TableCheck, failure: ?*[]const u8, budget: table_catalog.RoutingBudget) !?u64 {
    const capture = catalog.vtable.decision_admission orelse return null;
    const check = capture(catalog.ptr, .{
        .table_name = tables[0].table_name,
        .table_id = tables[0].table_id,
        .table_batch = .{ .tables = tables, .verified_revision = identity.verified_revision.? },
    }, budget) catch |err| if (err == error.UnsupportedOperation) return null else return err;
    // An older metadata peer can answer only for the first table.
    try budget.checkpoint();
    if (!check.tables_checked) return null;
    if (check.metadata_group_id != identity.group_id or !std.meta.eql(check.metadata_incarnation, identity.incarnation)) return error.CatalogGenerationChanged;
    if (!check.stable) {
        if (failure) |out| if (check.rejected_table_id) |id| {
            for (tables) |table| if (table.table_id == id) {
                out.* = table.table_name;
                break;
            };
        };
        return error.TopologyChanged;
    }
    return check.catalog_revision;
}

fn validateParticipantEpochs(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, participants: []const ParticipantTxn, admitted: ?RoutingIdentity, failure: ?*[]const u8) !void {
    if (participants.len == 0) return;
    const identity = admitted orelse return error.CatalogGenerationChanged;
    const authority = table_catalog.decisionCatalog(catalog);
    const budget = transactionRoutingBudget(authority);
    if (identity.enlisted.len != 0 and (try validateTableBatch(authority, identity, identity.enlisted, failure, budget)) != null) return;
    var workspace = std.heap.ArenaAllocator.init(alloc);
    defer workspace.deinit();
    const a = workspace.allocator();
    var by_name: RoutesByName = .empty;
    for (participants) |participant| {
        const slot = try by_name.getOrPut(a, participant.table_name);
        if (!slot.found_existing) slot.value_ptr.* = .{ .requirements = .{ .table_name = participant.table_name } };
    }
    const legacy_budget = catalog.budget(catalog.deadlineFrom(budget));
    var snapshot = try catalog.adminSnapshotWithBudget(legacy_budget);
    defer catalog.freeAdminSnapshot(&snapshot);
    if (identity.group_id != snapshot.status.metadata_group_id or !std.meta.eql(identity.incarnation, snapshot.status.metadata_incarnation)) return error.CatalogGenerationChanged;
    try loadTableRoutes(a, &by_name, &snapshot, failure);
    for (participants) |participant| {
        if (participant.topology_epoch != 0 and by_name.getPtr(participant.table_name).?.epoch != participant.topology_epoch) return tableRoutingFailure(failure, participant.table_name, error.TopologyChanged);
    }
}

test "retained read client search cohort preserves participant catalog revision and guarded observations" {
    var participant: ParticipantTxn = .{ .table_name = "docs", .group_id = 11, .topology_epoch = 3 };
    const range = TableRoutes.manager.RangeRecord{ .group_id = 11, .range_id = 2, .table_id = 7, .start_key = "" };
    const incarnation: [32]u8 = @splat('a');
    const identity: RoutingIdentity = .{ .group_id = 1, .incarnation = incarnation };
    try bindParticipantRoute(&participant, identity, 107, 3, &range, false, null, true);
    try std.testing.expectEqual(107, participant.route_fence.?.catalog_revision);
    participant.route_fence.?.catalog_revision = 45;
    try bindParticipantRoute(&participant, identity, 107, 3, &range, false, null, true);
    try std.testing.expectEqual(45, participant.route_fence.?.catalog_revision);
}

fn bindParticipantRoute(participant: *ParticipantTxn, identity: RoutingIdentity, catalog_revision: u64, topology_epoch: u64, range: *const TableRoutes.manager.RangeRecord, required: bool, timeline: @FieldType(StatementFence, "statement_timeline"), bound: bool) !void {
    const manager = @import("../metadata/table_manager.zig");
    const range_id = manager.rangeDocIdentityRangeId(range.*);
    const fence: @import("../metadata/api.zig").CatalogRouteFence = .{
        .metadata_group_id = identity.group_id,
        .requires_statement_timeline = required,
        .statement_timeline = timeline,
        .metadata_incarnation = identity.incarnation,
        .catalog_revision = catalog_revision,
        .table_id = range.table_id,
        .topology_epoch = topology_epoch,
        .route = .{ .group_id = range.group_id, .range_id = range_id, .identity_namespace = .{ .table_id = range.table_id, .shard_id = manager.rangeDocIdentityShardId(range.*), .range_id = range_id } },
    };
    if (participant.route_fence) |observed| {
        if (observed.table_id != fence.table_id or observed.route.range_id != range_id or
            observed.requires_statement_timeline != fence.requires_statement_timeline or
            !std.meta.eql(observed.statement_timeline, fence.statement_timeline) or
            !std.meta.eql(observed.route.identity_namespace, fence.route.identity_namespace)) return error.TopologyChanged;
    } else if (bound or timeline != null) {
        participant.route_fence = fence;
    }
}

// A retained generation only suggests routes. The metadata admission
// barrier proves the entire enlisted table set is stable on that exact
// authority and revision. Never use a cached absence or an epoch-only
// match to infer a timeline, range binding or restore identity.
fn admittedCachedRoutes(authority: table_catalog.CatalogSource, names: []const []const u8, checks: []AdmissionRequest.TableCheck, bound: ?[16]u8, budget: table_catalog.RoutingBudget) !?*table_catalog.RoutingGeneration {
    const peek = authority.vtable.cached_routing_generation orelse return null;
    try budget.checkpoint();
    const candidate = peek(authority.ptr) orelse return null;
    var accepted = false;
    defer if (!accepted) candidate.release();
    const view = candidate.indexed.snapshot.value;
    if (view.catalog_revision == 0 or view.metadata_group_id == 0 or view.metadata_incarnation == null or
        !view.change_token.eql(metadata_api.CatalogRoutingChangeToken.fromSnapshot(view))) return null;
    const id: RoutingIdentity = .{ .group_id = view.metadata_group_id, .incarnation = view.metadata_incarnation, .verified_revision = view.catalog_revision };
    id.requireIncarnation(bound) catch return null;
    for (names, checks) |name, *check| {
        const table = candidate.indexed.tableRoutingView(name, budget) catch |err| switch (err) {
            // The cached generation can predate activation even when all
            // ranges match. Require a complete authoritative read before
            // dispatching BEGIN or rejecting the placement.
            error.TableNotFound, error.StorageReadTemporarilyUnavailable => return null,
            else => return err,
        };
        if (candidate.indexed.tableRanges(table.table_id).len == 0) return null;
        check.* = .{ .table_id = table.table_id, .table_name = name, .topology_epoch = table.topology_epoch };
    }
    const revision = validateTableBatch(authority, id, checks, null, budget) catch |err| switch (err) {
        error.CatalogGenerationChanged, error.TopologyChanged => return null,
        else => return err,
    };
    if (revision != view.catalog_revision) return null;
    accepted = true;
    return candidate;
}

pub fn preDispatchRoutingError(err: anyerror, options: ExecuteOptions) anyerror {
    // A resumed stable ID may already have a decision despite this attempt
    // stopping before dispatch.
    const fresh = !options.retain_terminal or options.fresh_retained_id;
    return write_outcome.preDispatchRoutingError(err, fresh);
}

fn routeSpecialParticipants(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    tables: []const TableCommitRequest,
    participants: *std.ArrayListUnmanaged(ParticipantTxn),
) !RoutingIdentity {
    participants.* = try buildParticipantTxns(alloc, catalog, tables, false);
    const authority = table_catalog.decisionCatalog(catalog);
    const budget = transactionRoutingBudget(authority);
    var snapshot = try catalog.adminSnapshotWithBudget(catalog.budget(catalog.deadlineFrom(budget)));
    defer catalog.freeAdminSnapshot(&snapshot);
    const identity: RoutingIdentity = .{ .group_id = snapshot.status.metadata_group_id, .incarnation = snapshot.status.metadata_incarnation };
    for (participants.items) |*participant| {
        if (participant.route_fence) |fence| {
            if (fence.metadata_group_id != identity.group_id or !std.meta.eql(fence.metadata_incarnation, identity.incarnation)) return error.CatalogGenerationChanged;
        }
        participant.decision_epoch = table_catalog.decisionEpochForAuthority(identity.group_id, identity.incarnation, participant.topology_epoch);
    }
    try validateParticipantEpochs(alloc, catalog, participants.items, identity, null);
    return identity;
}

fn routeParticipants(alloc: std.mem.Allocator, catalog: table_catalog.CatalogSource, tables: []const TableCommitRequest, participants: *std.ArrayListUnmanaged(ParticipantTxn), retain_terminal: bool, owned_group: ?u64, failure: ?*[]const u8) !?RoutingIdentity {
    if (tables.len == 0) return null;
    const producer = try @import("antfly_local_sources").api_distributed_txn_contract.transactionProducer(tables);
    for (tables) |table| if (table.source_admission != null) return error.UnsupportedOperation;
    var workspace = std.heap.ArenaAllocator.init(alloc);
    defer workspace.deinit();
    const a = workspace.allocator();
    var by_name: RoutesByName = .empty;
    var bound_incarnation: ?[16]u8 = null;
    for (tables) |table| {
        try TableRoutes.mergeRequirement(&bound_incarnation, table.bound_catalog_incarnation, error.CatalogGenerationChanged);
        const slot = try by_name.getOrPut(a, table.table_name);
        if (slot.found_existing) try slot.value_ptr.mergeRequirements(table) else slot.value_ptr.* = .{ .requirements = table };
        slot.value_ptr.has_addressed_work = slot.value_ptr.has_addressed_work or table.range_guards.len != 0 or
            table.writes.len != 0 or table.deletes.len != 0 or table.graph_writes.len != 0 or table.graph_deletes.len != 0 or
            table.predicates.len != 0 or table.transforms.len != 0 or table.integrity.len != 0 or table.integrity_commands.len != 0 or
            table.relational_activation != null or table.relational_retirement != null or table.relational_index_maintenance != null;
    }
    const authority = table_catalog.decisionCatalog(catalog);
    var generation: ?*table_catalog.RoutingGeneration = null;
    defer if (generation) |g| g.release();
    var admin: ?@import("../metadata/api.zig").AdminSnapshot = null;
    defer if (admin) |*snapshot| catalog.freeAdminSnapshot(snapshot);
    const budget = transactionRoutingBudget(authority);
    const identity: RoutingIdentity = selected: {
        if (authority.vtable.decision_admission != null) if (authority.vtable.acquire_routing_generation) |acquire| {
            var timing = StatementWriteTimer.start();
            const checks = try a.alloc(AdmissionRequest.TableCheck, by_name.count());
            generation = try admittedCachedRoutes(authority, by_name.keys(), checks, bound_incarnation, budget);
            if (generation) |g| {
                for (by_name.values(), checks) |*routes, check| {
                    routes.ranges = g.indexed.tableRanges(check.table_id);
                    routes.epoch = check.topology_epoch;
                }
                const view = g.indexed.snapshot.value;
                timing.lap("route_verified", checks.len);
                break :selected .{ .group_id = view.metadata_group_id, .incarnation = view.metadata_incarnation, .verified_revision = view.catalog_revision };
            }
            generation = try acquire(authority.ptr, budget, true);
            timing.lap("route_acquire", checks.len);
            const indexed = &generation.?.indexed;
            const view = indexed.snapshot.value;
            var id: RoutingIdentity = .{ .group_id = view.metadata_group_id, .incarnation = view.metadata_incarnation, .verified_revision = view.catalog_revision };
            try id.requireIncarnation(bound_incarnation);
            for (by_name.keys(), by_name.values(), checks) |name, *routes, *check| {
                const table = indexed.tableRoutingView(name, budget) catch |err| return tableRoutingFailure(failure, name, err);
                routes.ranges = indexed.tableRanges(table.table_id);
                if (routes.ranges.len == 0) return error.TableNotFound;
                routes.epoch = table.topology_epoch;
                check.* = .{ .table_id = table.table_id, .table_name = name, .topology_epoch = table.topology_epoch };
            }
            if (try validateTableBatch(authority, id, checks, failure, budget)) |revision| {
                id.verified_revision = revision;
                break :selected id;
            }
            // A legacy planning snapshot cannot establish that the metadata peer
            // supports the final proposal gate. Probe that exact wire contract
            // before allowing BEGIN to escape on a mixed-version cluster.
            const table = checks[0];
            const range = indexed.tableRanges(table.table_id)[0];
            const fence = try table_catalog.generationDecisionRoute(generation.?, table.table_name, range.group_id, budget);
            table_catalog.validateRaftDecision(authority, table.table_name, fence, budget) catch |err| switch (err) {
                error.UnsupportedOperation => return error.CatalogRouteFenceUnsupported,
                else => return err,
            };
        };
        admin = try catalog.adminSnapshotWithBudget(catalog.budget(catalog.deadlineFrom(budget)));
        const id = RoutingIdentity.from(&admin.?);
        try id.requireIncarnation(bound_incarnation);
        try loadTableRoutes(a, &by_name, &admin.?, failure);
        break :selected id;
    };
    // Enlist in original request order: the first participant is the coordinator.
    for (tables) |table| {
        const routes = by_name.getPtr(table.table_name).?;
        errdefer if (failure) |out| {
            out.* = table.table_name;
        };
        const groups = &routes.groups;
        const topology_epoch = routes.epoch;
        try @import("antfly_local_sources").api_range_read_guards.validate(table.range_guards);
        for (table.range_guards) |owner| {
            const fence = owner.fence;
            if (identity.group_id != fence.metadata_group_id or
                !std.meta.eql(identity.incarnation, fence.metadata_incarnation) or topology_epoch != fence.topology_epoch)
                return error.TopologyChanged;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, fence.route.group_id, topology_epoch);
            if (participant.route_fence) |*existing| {
                if (!range_reads.sameOwner(existing.*, fence)) return error.TopologyChanged;
                existing.catalog_revision = @max(existing.catalog_revision, fence.catalog_revision);
            } else participant.route_fence = fence;
            const observations = try routes.guard_owners.getOrPut(a, fence.route.group_id);
            if (!observations.found_existing) {
                if (routes.guard_owners.count() > range_reads.max_owners) return error.TransactionTooLarge;
                observations.value_ptr.* = .empty;
            }
            for (owner.proofs) |proof| {
                if (!try range_reads.observe(observations.value_ptr, a, proof)) continue;
                if (routes.proof_count == range_reads.max_proofs) return error.TransactionTooLarge;
                routes.proof_count += 1;
                try participant.range_guards.append(alloc, proof);
            }
        }

        for (table.writes) |write| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, write.key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.writes.append(alloc, write);
        }
        for (table.deletes) |key| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.deletes.append(alloc, key);
        }
        for (table.graph_writes) |edge| {
            const routing_key = edge.producingDocument();
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.graph_writes.append(alloc, edge);
        }
        for (table.graph_deletes) |edge| {
            const routing_key = edge.producingDocument();
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.graph_deletes.append(alloc, edge);
        }
        for (table.predicates) |predicate| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, predicate.key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.predicates.append(alloc, predicate);
        }
        for (table.transforms) |transform| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, transform.key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.transforms.append(alloc, transform);
        }
        for (table.integrity) |operation| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, operation.routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.integrity.append(alloc, operation);
        }
        for (table.integrity_commands) |command| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, &command.address.routing) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            try participant.integrity_commands.append(alloc, command);
        }
        if (table.relational_activation) |command| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, command.routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            if (participant.relational_activation != null) return error.InvalidTxnRequest;
            participant.relational_activation = command;
        }
        if (table.relational_retirement) |command| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, command.routing_key) orelse return error.UnknownGroup;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            if (participant.relational_retirement != null) return error.InvalidTxnRequest;
            participant.relational_retirement = command;
        }
        if (table.relational_index_maintenance) |command| {
            const group_id = table_catalog.resolveGroupForKeyFromRanges(routes.ranges, command.routing_key) orelse return error.UnknownGroup;
            if (group_id != command.owner_group_id) return error.PreparedGenerationChanged;
            const participant = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, group_id, topology_epoch);
            if (participant.relational_index_maintenance != null) return error.InvalidTxnRequest;
            participant.relational_index_maintenance = command;
        }
        // Stable IDs may already have an ordered participant list on disk
        // from an earlier binary. Reconstruct its first-enlistment order.
        if ((retain_terminal or !routes.has_addressed_work) and table.commit_requires == .direct_enrichments and groups.count() == 0) {
            _ = try ensureParticipantTxn(alloc, a, participants, groups, table.table_name, table_catalog.resolveGroupForKeyFromRanges(routes.ranges, "") orelse return error.UnknownGroup, topology_epoch);
        }
    }
    // Only the enlisted table stamps outlive planning; the generation and
    // routing workspace can both be released while participants prepare.
    var enlisted: std.ArrayList(AdmissionRequest.TableCheck) = .empty;
    defer enlisted.deinit(alloc);
    for (by_name.values()) |*routes| {
        const table = routes.requirements;
        errdefer if (failure) |out| {
            out.* = table.table_name;
        };
        const groups = &routes.groups;
        const topology_epoch = routes.epoch;
        if (identity.verified_revision != null and groups.count() != 0)
            try enlisted.append(alloc, .{ .table_name = table.table_name, .table_id = routes.ranges[0].table_id, .topology_epoch = topology_epoch });
        const decision_epoch = table_catalog.decisionEpochForAuthority(identity.group_id, identity.incarnation, topology_epoch);
        // A verified generation supplies the timeline through its indexed
        // route. Unbound ordinary writes still need ordered completion.
        if (identity.verified_revision != null or bound_incarnation != null or routes.guard_owners.count() != 0 or routes.descriptor.?.statement_timeline != null) {
            if (identity.verified_revision != null) {
                for (groups.values()) |index| {
                    const participant = &participants.items[index];
                    const range = try generation.?.indexed.rangeForGroup(routes.ranges[0].table_id, participant.group_id, budget);
                    const participant_route = try table_catalog.generationDecisionRoute(generation.?, table.table_name, participant.group_id, budget);
                    try bindParticipantRoute(participant, identity, participant_route.catalog_revision, topology_epoch, range, participant_route.requires_statement_timeline, participant_route.statement_timeline, bound_incarnation != null);
                }
            } else {
                var remaining = groups.count();
                for (routes.ranges) |range| {
                    if (remaining == 0) break;
                    const index = groups.get(range.group_id) orelse continue;
                    try bindParticipantRoute(&participants.items[index], identity, 0, topology_epoch, range, routes.descriptor.?.requires_statement_timeline, routes.descriptor.?.statement_timeline, bound_incarnation != null);
                    remaining -= 1;
                }
                if (remaining != 0) return error.TopologyChanged;
            }
        }
        for (groups.values()) |index| {
            const participant = &participants.items[index];
            if (participant.group_id == owned_group and participant.route_fence == null) {
                if (generation) |selected| {
                    const fence = try table_catalog.generationDecisionRoute(selected, table.table_name, participant.group_id, budget);
                    if (fence.topology_epoch != topology_epoch) return error.TopologyChanged;
                    participant.route_fence = fence;
                } else {
                    const range = for (routes.ranges) |range| {
                        if (range.group_id == participant.group_id) break range;
                    } else return error.TopologyChanged;
                    try bindParticipantRoute(participant, identity, 0, topology_epoch, range, routes.descriptor.?.requires_statement_timeline, routes.descriptor.?.statement_timeline, true);
                }
            }
            participant.decision_epoch = decision_epoch;
            participant.source_producer = producer;
            participant.row_policy_principal_proof = table.row_policy_principal_proof;
            participant.row_policy_database = table.row_policy_database;
            participant.row_policy_admitted_at_seconds = table.row_policy_admitted_at_seconds;
            participant.normalized_graph_rows = table.normalized_graph_rows;
            participant.commit_requires = table.commit_requires;
            participant.relational_schema_version = table.relational_schema_version;
            participant.schema_version = table.schema_version;
            participant.relational_integrity_generation_set = table.relational_integrity_generation_set;
            participant.relational_repair = table.relational_repair;
            participant.restore_staging_scope = (try catalog.restoreScopeForGroup(participant.table_name, participant.group_id)) orelse table.restore_staging_scope;
            participant.restore_staging_plan_id = (try catalog.restorePlanForGroup(participant.table_name, participant.group_id)) orelse table.restore_staging_plan_id;
            try validateRestorePlan(participant.restore_staging_scope, participant.restore_staging_plan_id);
        }
    }
    var result = identity;
    result.enlisted = try enlisted.toOwnedSlice(alloc);
    return result;
}

const ParticipantGroups = std.AutoArrayHashMapUnmanaged(u64, usize);

fn ensureParticipantTxn(
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    grouped: *std.ArrayListUnmanaged(ParticipantTxn),
    groups: *ParticipantGroups,
    table_name: []const u8,
    group_id: u64,
    topology_epoch: u64,
) !*ParticipantTxn {
    const slot = try groups.getOrPut(scratch, group_id);
    if (slot.found_existing) {
        const participant = &grouped.items[slot.value_ptr.*];
        if (participant.topology_epoch != topology_epoch) return error.TopologyChanged;
        return participant;
    }
    slot.value_ptr.* = grouped.items.len;
    try grouped.append(alloc, .{ .table_name = table_name, .group_id = group_id, .topology_epoch = topology_epoch });
    return &grouped.items[slot.value_ptr.*];
}

pub const participantIdForGroup = @import("antfly_local_sources").api_local_transaction_contract.participantIdForGroup;

pub const ParticipantRef = @import("antfly_local_sources").api_local_transaction_contract.ParticipantRef;

pub const participantIdForGroupScoped = @import("antfly_local_sources").api_local_transaction_contract.participantIdForGroupScoped;

pub const parseParticipantRef = @import("antfly_local_sources").api_local_transaction_contract.parseParticipantRef;

pub fn resolveParticipant(
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    participant: []const u8,
    txn_id: db_mod.types.TxnId,
    status: db_mod.types.TxnStatus,
    commit_version: u64,
) !void {
    return resolveParticipantWithOwner(alloc, worker, participant, txn_id, status, commit_version, null);
}

pub fn resolveParticipantWithOwner(alloc: std.mem.Allocator, worker: ParticipantWorker, participant: []const u8, txn_id: db_mod.types.TxnId, status: db_mod.types.TxnStatus, commit_version: u64, owner: ?@import("antfly_local_sources").storage_transactions.ExternalDecisionOwner) !void {
    const ref = parseParticipantRef(participant) orelse return error.InvalidParticipant;
    try worker.resolveGroup(alloc, ref.group_id, ref.table_name, .{
        .restore_staging_scope = ref.restore_staging_scope,
        .restore_staging_plan_id = ref.restore_staging_plan_id,
        .txn_id = txn_id,
        .status = status,
        .commit_version = commit_version,
        .external_decision_owner = owner,
        // Recovery acknowledges this participant immediately after the call.
        // It therefore requires a committed/applied decision, not mere Raft
        // proposal acceptance.
        .sync_level = .write,
    });
}

pub fn encodeTxnIdHex(txn_id: db_mod.types.TxnId) [32]u8 {
    var out: [32]u8 = undefined;
    const hex = "0123456789abcdef";
    for (txn_id, 0..) |byte, i| {
        out[i * 2] = hex[byte >> 4];
        out[i * 2 + 1] = hex[byte & 0x0f];
    }
    return out;
}

pub fn parseTxnIdHex(text: []const u8) !db_mod.types.TxnId {
    if (text.len != 32) return error.InvalidTxnId;
    var out: db_mod.types.TxnId = undefined;
    for (0..16) |i| {
        out[i] = try std.fmt.parseInt(u8, text[i * 2 ..][0..2], 16);
    }
    return out;
}

fn requireDocumentRevisionBegin(req: TxnBeginRequest) !void {
    const scope = req.document_revision_scope orelse return;
    try scope.validate();
    const owner = req.external_decision_owner orelse return error.InvalidTxnRequest;
    const fence = req.route_fence orelse return error.InvalidTxnRequest;
    const ns = fence.route.identity_namespace;
    if (!req.retain_terminal or req.restore_staging_scope != null or req.restore_staging_plan_id != null or
        !std.mem.eql(u8, &scope.transaction_id, &req.txn_id) or scope.begin_timestamp != req.begin_timestamp or
        !std.mem.eql(u8, &scope.metadata_incarnation, &owner.metadata_incarnation) or
        !std.mem.eql(u8, &scope.metadata_incarnation, &(fence.metadata_incarnation orelse return error.InvalidTxnRequest)) or req.topology_epoch != fence.topology_epoch or
        ns.table_id != scope.table_id or ns.shard_id != scope.shard_id or ns.range_id != scope.range_id) return error.InvalidTxnRequest;
}

const TransactionProducer = @FieldType(db_mod.types.BatchRequest, "source_producer");
fn requireGenericProducer(producer: TransactionProducer) !void {
    if (producer == .scoped_source) return error.InvalidTxnRequest;
}
fn appendProducerEnvelope(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), tag: []const u8, producer: TransactionProducer) !void {
    try requireGenericProducer(producer);
    if (producer == .unlabelled) return;
    const prefix = try std.fmt.allocPrint(alloc, "[\"{s}\",\"{s}\",", .{ tag, @tagName(producer) });
    defer alloc.free(prefix);
    try out.appendSlice(alloc, prefix);
}
fn appendProducerMarker(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), producer: TransactionProducer) !void {
    if (producer == .unlabelled) return;
    const marker = try std.fmt.allocPrint(alloc, ",\"source_producer\":\"{s}\"", .{@tagName(producer)});
    defer alloc.free(marker);
    try out.appendSlice(alloc, marker);
}
const ProducerEnvelope = struct { root: std.json.Value, producer: TransactionProducer = .unlabelled };
fn unwrapProducerEnvelope(value: std.json.Value, tag: []const u8) !ProducerEnvelope {
    if (value != .array) return .{ .root = value };
    const entries = value.array.items;
    if (entries.len == 0 or entries[0] != .string or !std.mem.eql(u8, entries[0].string, tag)) return .{ .root = value };
    if (entries.len != 3 or entries[1] != .string) return error.InvalidTxnRequest;
    const producer = std.meta.stringToEnum(TransactionProducer, entries[1].string) orelse return error.InvalidTxnRequest;
    if (producer != .ordinary and producer != .legacy_cdc) return error.InvalidTxnRequest;
    return .{ .root = entries[2], .producer = producer };
}
fn requireProducerMarker(obj: std.json.ObjectMap, producer: TransactionProducer) !void {
    if (producer == .unlabelled) {
        if (obj.contains("source_producer")) return error.InvalidTxnRequest;
        return;
    }
    const marker = obj.get("source_producer") orelse return error.InvalidTxnRequest;
    if (marker != .string or !std.mem.eql(u8, marker.string, @tagName(producer))) return error.InvalidTxnRequest;
}

/// A generic 409 is not evidence that a labelled BEGIN checked the original
/// record. Only the new request form can receive this request-bound response.
pub fn encodeProducerBeginConflict(a: std.mem.Allocator, request: TxnBeginRequest) ![]u8 {
    if (request.source_producer != .ordinary and request.source_producer != .legacy_cdc) return error.InvalidTxnRequest;
    const id = encodeTxnIdHex(request.txn_id);
    return std.json.Stringify.valueAlloc(a, [_][]const u8{ "producer-begin-conflict-v1", @tagName(request.source_producer), &id }, .{});
}
pub fn producerBeginConflictMatches(a: std.mem.Allocator, bytes: []const u8, request: TxnBeginRequest) !bool {
    if (bytes.len > 4096 or request.source_producer == .unlabelled or request.source_producer == .scoped_source) return false;
    var parsed = std.json.parseFromSlice(std.json.Value, a, bytes, .{}) catch |err| return if (err == error.OutOfMemory) err else false;
    defer parsed.deinit();
    if (parsed.value != .array or parsed.value.array.items.len != 3) return false;
    const values = parsed.value.array.items;
    for (values) |value| if (value != .string) return false;
    const id = encodeTxnIdHex(request.txn_id);
    return std.mem.eql(u8, values[0].string, "producer-begin-conflict-v1") and std.mem.eql(u8, values[1].string, @tagName(request.source_producer)) and std.mem.eql(u8, values[2].string, &id);
}

pub fn encodeTxnBeginRequest(alloc: std.mem.Allocator, req: TxnBeginRequest) ![]u8 {
    try requireDocumentRevisionBegin(req);
    try validateRestorePlan(req.restore_staging_scope, req.restore_staging_plan_id);
    if (req.external_decision_owner) |owner| {
        if (req.source_producer != .unlabelled) return error.InvalidTxnRequest;
        try owner.validate();
        if (!req.retain_terminal) return error.InvalidTxnRequest;
    }
    const txn_hex = encodeTxnIdHex(req.txn_id);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try appendProducerEnvelope(alloc, &out, "producer-begin-v1", req.source_producer);
    if (req.external_decision_owner != null) try out.appendSlice(alloc, if (req.document_revision_scope != null) "[\"document-revision-begin-v1\"," else "[\"external-begin-v1\",");
    try out.appendSlice(alloc, "{\"txn_id\":\"");
    try out.appendSlice(alloc, &txn_hex);
    try out.appendSlice(alloc, "\",\"begin_timestamp\":");
    const begin_timestamp = try std.fmt.allocPrint(alloc, "{d}", .{req.begin_timestamp});
    defer alloc.free(begin_timestamp);
    try out.appendSlice(alloc, begin_timestamp);
    try out.appendSlice(alloc, ",\"topology_epoch\":");
    const epoch = try std.fmt.allocPrint(alloc, "{d}", .{req.topology_epoch});
    defer alloc.free(epoch);
    try out.appendSlice(alloc, epoch);
    try out.appendSlice(alloc, ",\"retain_terminal\":");
    try out.appendSlice(alloc, if (req.retain_terminal) "true" else "false");
    try out.appendSlice(alloc, ",\"participants\":[");
    for (req.participants, 0..) |participant, i| {
        if (i > 0) try out.append(alloc, ',');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(participant, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.appendSlice(alloc, "]");
    try appendRestorePlan(alloc, &out, req.restore_staging_plan_id);
    if (req.restore_staging_scope) |scope| {
        try out.appendSlice(alloc, ",\"restore_staging_scope\":");
        const encoded = try integrity_wire.encodeGenerationSet(alloc, scope);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.document_revision_scope) |scope| {
        const bytes = try std.fmt.allocPrint(alloc, ",\"document_revision_scope\":{f}", .{std.json.fmt(scope, .{})});
        defer alloc.free(bytes);
        try out.appendSlice(alloc, bytes);
    }
    if (req.sql_locks) |ref| {
        try ref.validate(req.txn_id, req.external_decision_owner orelse return error.InvalidTxnRequest);
        const bytes = try std.fmt.allocPrint(alloc, ",\"sql_locks\":{f}", .{std.json.fmt(ref, .{})});
        defer alloc.free(bytes);
        try out.appendSlice(alloc, bytes);
    }
    if (req.external_decision_owner) |owner| {
        const encoded = try std.fmt.allocPrint(alloc, ",\"external_decision_owner\":{f}", .{std.json.fmt(owner, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.route_fence) |fence| {
        const encoded = try std.fmt.allocPrint(alloc, ",\"route_fence\":{f}", .{std.json.fmt(fence, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try appendProducerMarker(alloc, &out, req.source_producer);
    try out.appendSlice(alloc, "}");
    if (req.external_decision_owner != null) try out.append(alloc, ']');
    if (req.source_producer != .unlabelled) try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

pub fn encodeTxnPrepareRequest(alloc: std.mem.Allocator, req: TxnPrepareRequest) ![]u8 {
    if (req.req.dag_source_provisional and (req.req.external_decision_owner == null or req.route_fence == null or
        req.req.external_activation or req.req.restore_staging_scope != null or req.req.publication_capture != null or
        req.req.document_revision_handoff != null or req.req.trigger_receipts.len != 0 or req.req.commit_requires != null))
        return error.InvalidTxnRequest;
    const dag = req.req.dag_domains.len != 0;
    if (req.req.dag_authority_journal and (!dag or req.req.external_decision_owner == null)) return error.InvalidTxnRequest;
    if (dag and (req.req.dag_domains.len > 64 or req.route_fence == null or
        req.req.restore_staging_scope != null or req.req.external_activation or req.req.dag_source_provisional or
        req.req.publication_capture != null or req.req.document_revision_handoff != null or
        req.req.trigger_receipts.len != 0)) return error.InvalidTxnRequest;
    if (req.req.completion_owner != null or req.req.completion_input_digest != null or req.req.completion_source_purpose != null or req.req.completion_source_scope != null or req.req.completion_source_checkpoint != null or req.req.source_admission != null) return error.InvalidTxnRequest;
    if (req.req.completion_ordinary_producer and req.req.completion_legacy_producer) return error.InvalidTxnRequest;
    const producer: TransactionProducer = if (req.req.completion_ordinary_producer) .ordinary else if (req.req.completion_legacy_producer) .legacy_cdc else .unlabelled;
    if (producer != .unlabelled and (req.req.external_decision_owner != null or req.req.publication_capture != null or
        req.req.document_revision_handoff != null)) return error.InvalidTxnRequest;
    if (req.req.publication_capture != null) {
        try requirePublicationPrepare(alloc, req);
        return encodeWrappedNativePrepare(alloc, req, "publication-prepare-v1");
    }
    if (req.req.document_revision_handoff != null) return encodeDocumentRevisionPrepare(alloc, req);
    // The signed native payload carries its own validated producer marker.
    if (req.req.trigger_receipts.len != 0) return encodeTriggerPrepare(alloc, req);
    if (req.req.graph_preparation != null) return error.InvalidTxnRequest;
    try validateRestorePlan(req.req.restore_staging_scope, req.req.restore_staging_plan_id);
    if (req.req.external_decision_owner) |owner| try owner.validate();
    if (req.req.external_activation and req.req.external_decision_owner == null) return error.InvalidTxnRequest;
    const policy = try validatePreparePolicyAuthority(req.req.row_policy_principal_proof, req.req.row_policy_database, req.req.row_policy_admitted_at_seconds);
    const txn_hex = encodeTxnIdHex(req.txn_id);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try appendProducerEnvelope(alloc, &out, "producer-prepare-v1", producer);
    const guarded = req.req.range_guards.len != 0;
    const row_semantics = @import("antfly_local_sources").api_internal_batch.requiresRowSemanticsEnvelope(req.req.writes, req.req.predicates);
    const gated = req.req.commit_requires == .direct_enrichments;
    const handoff = @import("antfly_local_sources").api_internal_batch.DomainHandoff;
    const domains = handoff.present(req.req.writes);
    try handoff.requireUniqueKeys(alloc, req.req.writes);
    if (req.req.dag_authority_journal) try out.appendSlice(alloc, "[\"external-dag-authority-journal-prepare-v1\",") else if (req.req.dag_source_provisional) try out.appendSlice(alloc, "[\"external-dag-source-prepare-v1\",") else if (dag) try out.appendSlice(alloc, if (req.req.external_decision_owner != null) "[\"external-dag-authority-prepare-v1\"," else "[\"dag-prepare-v1\",") else if (gated) try out.appendSlice(alloc, "[\"prepared-enrichments-prepare-v1\",") else if (req.req.external_decision_owner != null) try out.appendSlice(alloc, "[\"external-prepare-v1\",") else if (domains and policy) try out.appendSlice(alloc, "[\"row-policy-prepare-v2\",") else if (domains) try out.appendSlice(alloc, "[\"row-semantics-prepare-v2\",") else if (policy) try out.appendSlice(alloc, "[\"row-policy-prepare-v1\",") else if (row_semantics) try out.appendSlice(alloc, "[\"row-semantics-prepare-v1\",") else if (guarded) try out.appendSlice(alloc, "[\"range-prepare-v1\",");
    try out.appendSlice(alloc, "{\"txn_id\":\"");
    try out.appendSlice(alloc, &txn_hex);
    try out.appendSlice(alloc, "\",\"topology_epoch\":");
    const epoch = try std.fmt.allocPrint(alloc, "{d}", .{req.topology_epoch});
    defer alloc.free(epoch);
    try out.appendSlice(alloc, epoch);
    if (dag) {
        const bytes = try std.json.Stringify.valueAlloc(alloc, req.req.dag_domains, .{ .emit_strings_as_arrays = true });
        defer alloc.free(bytes);
        try out.appendSlice(alloc, ",\"dag_domains\":");
        try out.appendSlice(alloc, bytes);
    }
    if (req.req.external_decision_owner) |owner| {
        try out.print(alloc, ",\"_external_prepare\":{f}", .{std.json.fmt(.{ .owner = owner, .activation = req.req.external_activation, .policy = policy, .row_semantics = row_semantics or domains or policy, .domains = domains }, .{})});
    }
    if (req.req.timestamp_ns != 0) try out.print(alloc, ",\"timestamp_ns\":{d}", .{req.req.timestamp_ns});
    if (policy) {
        const encoded = try std.fmt.allocPrint(alloc, ",\"row_policy_principal_proof\":{f},\"row_policy_database\":{f},\"row_policy_admitted_at_seconds\":{d}", .{
            std.json.fmt(req.req.row_policy_principal_proof, .{}),
            std.json.fmt(req.req.row_policy_database, .{}),
            req.req.row_policy_admitted_at_seconds,
        });
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.route_fence) |fence| {
        const bytes = try std.json.Stringify.valueAlloc(alloc, fence, .{});
        defer alloc.free(bytes);
        try out.appendSlice(alloc, ",\"route_fence\":");
        try out.appendSlice(alloc, bytes);
    }
    try out.appendSlice(alloc, ",\"writes\":[");
    for (req.req.writes, 0..) |write, i| {
        if (i > 0) try out.append(alloc, ',');
        const encoded = try std.fmt.allocPrint(
            alloc,
            "{{\"key\":{f},\"value\":{s}",
            .{ std.json.fmt(write.key, .{}), write.value },
        );
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
        if (write.json_null_fields.len != 0) {
            const fields = try std.json.Stringify.valueAlloc(alloc, write.json_null_fields, .{});
            defer alloc.free(fields);
            try out.appendSlice(alloc, ",\"json_null_fields\":");
            try out.appendSlice(alloc, fields);
        }
        try out.append(alloc, '}');
    }
    try out.append(alloc, ']');
    if (domains) {
        var sidecar: std.Io.Writer.Allocating = .init(alloc);
        defer sidecar.deinit();
        try handoff.writeSidecar(&sidecar.writer, req.req.writes);
        try out.appendSlice(alloc, sidecar.written());
    }
    try out.appendSlice(alloc, ",\"deletes\":[");
    for (req.req.deletes, 0..) |key, i| {
        if (i > 0) try out.append(alloc, ',');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(key, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.appendSlice(alloc, "],\"transforms\":[");
    for (req.req.transforms, 0..) |transform, i| {
        if (i > 0) try out.append(alloc, ',');
        const encoded_key = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(transform.key, .{})});
        defer alloc.free(encoded_key);
        try out.appendSlice(alloc, "{\"key\":");
        try out.appendSlice(alloc, encoded_key);
        try out.appendSlice(alloc, ",\"operations\":[");
        for (transform.operations, 0..) |op, op_index| {
            if (op_index > 0) try out.append(alloc, ',');
            const encoded_op = try std.fmt.allocPrint(
                alloc,
                "{{\"op\":{f},\"path\":{f}",
                .{ std.json.fmt(db_mod.types.transformOpText(op.op), .{}), std.json.fmt(op.path, .{}) },
            );
            defer alloc.free(encoded_op);
            try out.appendSlice(alloc, encoded_op);
            if (op.value_json) |value_json| {
                try out.appendSlice(alloc, ",\"value\":");
                try out.appendSlice(alloc, value_json);
            }
            try out.append(alloc, '}');
        }
        try out.append(alloc, ']');
        if (transform.upsert) try out.appendSlice(alloc, ",\"upsert\":true");
        try out.append(alloc, '}');
    }
    try out.appendSlice(alloc, "],\"predicates\":[");
    for (req.req.predicates, 0..) |predicate, i| {
        if (i > 0) try out.append(alloc, ',');
        var digest_hex: [64]u8 = undefined;
        if (predicate.expected_content_digest) |digest| digest_hex = std.fmt.bytesToHex(digest, .lower);
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{
            .key = predicate.key,
            .expected_version = predicate.expected_version,
            .unique_absence = if (predicate.unique_absence) @as(?bool, true) else null,
            .expected_content_digest = if (predicate.expected_content_digest != null) @as(?[]const u8, &digest_hex) else null,
            .expected_mutation_revision = predicate.expected_mutation_revision,
            .row_policy_requirement = if (predicate.row_policy_requirement != .native) @as(?@TypeOf(predicate.row_policy_requirement), predicate.row_policy_requirement) else null,
        }, .{ .emit_null_optional_fields = false });
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.appendSlice(alloc, "],\"integrity\":");
    try integrity_wire.append(alloc, &out, req.req.integrity);
    try out.appendSlice(alloc, ",\"integrity_commands\":");
    try integrity_wire.appendCommands(alloc, &out, req.req.integrity_commands);
    try out.appendSlice(alloc, ",\"range_guards\":");
    const range_json = try std.json.Stringify.valueAlloc(alloc, req.req.range_guards, .{});
    defer alloc.free(range_json);
    try out.appendSlice(alloc, range_json);
    if (req.req.relational_activation) |activation| {
        const encoded = try std.json.Stringify.valueAlloc(alloc, activation, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, ",\"relational_activation\":");
        try out.appendSlice(alloc, encoded);
    }
    if (req.req.relational_retirement) |retirement| {
        const encoded = try std.json.Stringify.valueAlloc(alloc, retirement, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, ",\"relational_retirement\":");
        try out.appendSlice(alloc, encoded);
    }
    if (req.req.relational_index_maintenance) |retirement| {
        const encoded = try std.json.Stringify.valueAlloc(alloc, retirement, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, ",\"relational_index_maintenance\":");
        try out.appendSlice(alloc, encoded);
    }
    if (req.req.relational_schema_version) |version| {
        const field = try std.fmt.allocPrint(alloc, ",\"relational_schema_version\":{d}", .{version});
        defer alloc.free(field);
        try out.appendSlice(alloc, field);
    }
    if (req.req.commit_requires) |requirement| try out.print(alloc, ",\"commit_requires\":\"{s}\"", .{@tagName(requirement)});
    inline for (.{ "normalized_graph_rows", "graph_writes", "graph_deletes" }) |field| {
        try out.appendSlice(alloc, ",\"" ++ field ++ "\":");
        const encoded = try std.json.Stringify.valueAlloc(alloc, @field(req.req, field), .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.req.schema_version) |version| try out.print(alloc, ",\"schema_version\":{d}", .{version});
    if (req.req.relational_repair) try out.appendSlice(alloc, ",\"relational_repair\":true");
    try appendRestorePlan(alloc, &out, req.req.restore_staging_plan_id);
    if (req.req.restore_staging_scope) |scope| {
        try out.appendSlice(alloc, ",\"restore_staging_scope\":");
        const encoded = try integrity_wire.encodeGenerationSet(alloc, scope);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.req.relational_integrity_generation_set) |generation_set| {
        try out.appendSlice(alloc, ",\"relational_integrity_generation_set\":");
        const encoded = try integrity_wire.encodeGenerationSet(alloc, generation_set);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try appendProducerMarker(alloc, &out, producer);
    try out.append(alloc, '}');
    if (dag or gated or req.req.external_decision_owner != null or policy or guarded or row_semantics or domains) try out.append(alloc, ']');
    if (producer != .unlabelled) try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

pub fn encodeTxnResolveRequest(alloc: std.mem.Allocator, req: TxnResolveRequest) ![]u8 {
    try validateRestorePlan(req.restore_staging_scope, req.restore_staging_plan_id);
    const txn_hex = encodeTxnIdHex(req.txn_id);
    const status_text = switch (req.status) {
        .pending => "pending",
        .committed => "committed",
        .aborted => "aborted",
    };
    const base = try std.fmt.allocPrint(
        alloc,
        "{{\"txn_id\":\"{s}\",\"status\":\"{s}\",\"commit_version\":{d},\"topology_epoch\":{d},\"sync_level\":\"{s}\"",
        .{ &txn_hex, status_text, req.commit_version, req.topology_epoch, @tagName(req.sync_level) },
    );
    defer alloc.free(base);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    if (req.external_decision_owner != null) try out.appendSlice(alloc, "[\"external-resolve-v1\",");
    try out.appendSlice(alloc, base);
    if (req.statement_abort_group != 0) {
        if (req.status != .aborted or req.restore_staging_scope != null or req.restore_staging_plan_id != null) return error.InvalidTxnRequest;
        if (comptime @hasField(TxnResolveRequest, "external_decision_owner")) if (req.external_decision_owner != null) return error.InvalidTxnRequest;
        try out.print(alloc, ",\"statement_abort_group\":{d}", .{req.statement_abort_group});
    }
    if (req.external_decision_owner) |owner| {
        try owner.validate();
        try out.print(alloc, ",\"_external_decision_owner\":{f}", .{std.json.fmt(owner, .{})});
    }
    if (req.route_fence) |fence| {
        try fence.validate();
        try out.print(alloc, ",\"route_fence\":{f}", .{std.json.fmt(fence, .{})});
    }
    try appendRestorePlan(alloc, &out, req.restore_staging_plan_id);
    if (req.restore_staging_scope) |scope| {
        try out.appendSlice(alloc, ",\"restore_staging_scope\":");
        const encoded = try integrity_wire.encodeGenerationSet(alloc, scope);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.append(alloc, '}');
    if (req.external_decision_owner != null) try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

const validateRestorePlan = @import("antfly_local_sources").api_local_transaction_contract.validateRestorePlan;

fn appendRestorePlan(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), plan_id: ?[16]u8) !void {
    if (plan_id) |id| {
        try out.appendSlice(alloc, ",\"restore_staging_plan_id\":\"");
        try out.appendSlice(alloc, &encodeTxnIdHex(id));
        try out.append(alloc, '"');
    }
}

fn parseRestorePlan(obj: std.json.ObjectMap, scope: ?[32]u8) !?[16]u8 {
    const value = obj.get("restore_staging_plan_id") orelse return null;
    const id = try parseTxnIdHex(switch (value) {
        .string => |text| text,
        else => return error.InvalidTxnRequest,
    });
    try validateRestorePlan(scope, id);
    return id;
}

pub fn encodeTxnStatusRequest(alloc: std.mem.Allocator, txn_id: db_mod.types.TxnId) ![]u8 {
    return encodeTxnStatusRequestWithScope(alloc, .{ .txn_id = txn_id });
}

fn appendRestoreAuthority(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), scope: ?[32]u8, plan_id: ?[16]u8) !void {
    try validateRestorePlan(scope, plan_id);
    if ((scope == null) != (plan_id == null)) return error.InvalidTxnRequest;
    try appendRestorePlan(alloc, out, plan_id);
    if (scope) |digest| {
        try out.appendSlice(alloc, ",\"restore_staging_scope\":");
        const encoded = try integrity_wire.encodeGenerationSet(alloc, digest);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
}

pub fn encodeTxnStatusRequestWithScope(alloc: std.mem.Allocator, req: TxnStatusRequest) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"txn_id\":\"");
    try out.appendSlice(alloc, &encodeTxnIdHex(req.txn_id));
    try out.append(alloc, '"');
    try appendRestoreAuthority(alloc, &out, req.restore_staging_scope, req.restore_staging_plan_id);
    try appendNativeDecisionControl(alloc, &out, req.route_fence, req.external_decision_owner);
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

const NativeDecisionControl = struct {
    route_fence: metadata_api.CatalogRouteFence,
    owner: transactions_mod.ExternalDecisionOwner,
};
fn appendNativeDecisionControl(a: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), route: ?metadata_api.CatalogRouteFence, owner: ?transactions_mod.ExternalDecisionOwner) !void {
    if (route) |fence| {
        try fence.validate();
        if (fence.route.execution != .native_local) return error.InvalidTxnRequest;
        const expected = owner orelse return error.InvalidTxnRequest;
        try expected.validate();
        const encoded = try std.json.Stringify.valueAlloc(a, NativeDecisionControl{ .route_fence = fence, .owner = expected }, .{});
        defer a.free(encoded);
        try out.appendSlice(a, ",\"_native_control\":");
        try out.appendSlice(a, encoded);
    } else if (owner != null) return error.InvalidTxnRequest;
}
fn parseNativeDecisionControl(a: std.mem.Allocator, object: std.json.ObjectMap) !?NativeDecisionControl {
    const value = object.get("_native_control") orelse return null;
    var parsed = try std.json.parseFromValue(NativeDecisionControl, a, value, .{});
    defer parsed.deinit();
    try parsed.value.route_fence.validate();
    try parsed.value.owner.validate();
    if (parsed.value.route_fence.route.execution != .native_local) return error.InvalidTxnRequest;
    return parsed.value;
}

pub fn encodeTxnAcknowledgeRequest(alloc: std.mem.Allocator, req: TxnAcknowledgeRequest) ![]u8 {
    const txn_hex = encodeTxnIdHex(req.txn_id);
    const base = try std.fmt.allocPrint(
        alloc,
        "{{\"txn_id\":\"{s}\",\"participant\":{f}",
        .{ &txn_hex, std.json.fmt(req.participant, .{}) },
    );
    defer alloc.free(base);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, base);
    try appendRestoreAuthority(alloc, &out, req.restore_staging_scope, req.restore_staging_plan_id);
    try appendNativeDecisionControl(alloc, &out, req.route_fence, req.external_decision_owner);
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

pub fn encodeTxnAcknowledgeManyRequest(alloc: std.mem.Allocator, req: TxnAcknowledgeManyRequest) ![]u8 {
    try validateAcknowledgementMany(req);
    const txn_hex = encodeTxnIdHex(req.txn_id);
    const base = try std.fmt.allocPrint(alloc, "{{\"txn_id\":\"{s}\",\"participants\":{f}", .{ &txn_hex, std.json.fmt(req.participants, .{}) });
    defer alloc.free(base);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, base);
    try appendRestoreAuthority(alloc, &out, req.restore_staging_scope, req.restore_staging_plan_id);
    try appendNativeDecisionControl(alloc, &out, req.route_fence, req.external_decision_owner);
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

pub fn encodeTxnStatusResponse(alloc: std.mem.Allocator, response: TxnStatusResponse) ![]u8 {
    const status_text = switch (response.status) {
        .pending => "pending",
        .committed => "committed",
        .aborted => "aborted",
    };
    return try std.fmt.allocPrint(alloc, "{{\"status\":\"{s}\"}}", .{status_text});
}

pub fn parseTxnBeginRequest(alloc: std.mem.Allocator, body: []const u8) !TxnBeginRequest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{ .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    const envelope = try unwrapProducerEnvelope(parsed.value, "producer-begin-v1");
    var root_value = envelope.root;
    const external = root_value == .array;
    var revision_begin = false;
    if (external) {
        if (envelope.producer != .unlabelled) return error.InvalidTxnRequest;
        if (root_value.array.items.len != 2 or root_value.array.items[0] != .string) return error.InvalidTxnRequest;
        revision_begin = std.mem.eql(u8, root_value.array.items[0].string, "document-revision-begin-v1");
        if (!revision_begin and !std.mem.eql(u8, root_value.array.items[0].string, "external-begin-v1")) return error.InvalidTxnRequest;
        root_value = root_value.array.items[1];
    }
    const obj = switch (root_value) {
        .object => |obj| obj,
        else => return error.InvalidTxnRequest,
    };
    try requireProducerMarker(obj, envelope.producer);
    if (external != obj.contains("external_decision_owner") or revision_begin != obj.contains("document_revision_scope")) return error.InvalidTxnRequest;
    const revision_scope = if (obj.get("document_revision_scope")) |item| held: {
        const held = try std.json.parseFromValue(@import("antfly_local_sources").storage_document_revision_reservation.Scope, alloc, item, .{ .ignore_unknown_fields = false });
        defer held.deinit();
        break :held held.value;
    } else null;
    var owner = if (obj.get("external_decision_owner")) |item| try std.json.parseFromValue(@import("antfly_local_sources").storage_transactions.ExternalDecisionOwner, alloc, item, .{}) else null;
    defer if (owner) |*held| held.deinit();
    if (owner) |held| try held.value.validate();
    var route = if (obj.get("route_fence")) |item| try std.json.parseFromValue(@import("../metadata/api.zig").CatalogRouteFence, alloc, item, .{}) else null;
    defer if (route) |*held| held.deinit();
    const txn_id = try parseTxnIdHex(requireString(obj, "txn_id"));
    const begin_timestamp = try requireU64(obj, "begin_timestamp");
    const participants_value = obj.get("participants") orelse return error.InvalidTxnRequest;
    const participants = switch (participants_value) {
        .array => |arr| arr,
        else => return error.InvalidTxnRequest,
    };
    const out = try alloc.alloc([]const u8, participants.items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |participant| alloc.free(@constCast(participant));
        if (out.len > 0) alloc.free(out);
    }
    for (participants.items, 0..) |item, i| {
        out[i] = try alloc.dupe(u8, switch (item) {
            .string => |s| s,
            else => return error.InvalidTxnRequest,
        });
        initialized += 1;
    }
    const restore_scope = if (obj.get("restore_staging_scope")) |value| try integrity_wire.parseGenerationSet(value) else null;
    if (external and (obj.get("retain_terminal") == null or obj.get("retain_terminal").? != .bool or !obj.get("retain_terminal").?.bool)) return error.InvalidTxnRequest;
    const result: TxnBeginRequest = .{
        .source_producer = envelope.producer,
        .document_revision_scope = revision_scope,
        .external_decision_owner = if (owner) |held| held.value else null,
        .sql_locks = if (obj.get("sql_locks")) |value| ref: {
            if (!external) return error.InvalidTxnRequest;
            const parsed_ref = try std.json.parseFromValue(@import("antfly_local_sources").storage_pessimistic_lock_transaction.Ref, alloc, value, .{});
            defer parsed_ref.deinit();
            try parsed_ref.value.validate(txn_id, owner.?.value);
            break :ref parsed_ref.value;
        } else null,
        .route_fence = if (route) |held| held.value else null,
        .txn_id = txn_id,
        .begin_timestamp = begin_timestamp,
        .restore_staging_scope = restore_scope,
        .restore_staging_plan_id = try parseRestorePlan(obj, restore_scope),
        .topology_epoch = try optionalU64(obj, "topology_epoch"),
        .retain_terminal = if (obj.get("retain_terminal")) |value| switch (value) {
            .bool => |flag| flag,
            else => return error.InvalidTxnRequest,
        } else false,
        .participants = out,
    };
    try requireDocumentRevisionBegin(result);
    return result;
}

pub fn freeTxnBeginRequest(alloc: std.mem.Allocator, req: *TxnBeginRequest) void {
    for (req.participants) |participant| alloc.free(@constCast(participant));
    if (req.participants.len > 0) alloc.free(req.participants);
    req.* = undefined;
}

// A versioned envelope makes older owners reject security-bearing prepares
// instead of silently discarding authority they do not understand.
fn validatePreparePolicyAuthority(proof: []const u8, database: []const u8, admitted_at: i64) !bool {
    if (proof.len == 0 and database.len == 0 and admitted_at == 0) return false;
    const authority = @import("../usermgr/mod.zig").row_policy_authority;
    if (proof.len == 0 or proof.len > authority.maximum_token_bytes or
        database.len == 0 or database.len > authority.maximum_name_bytes or admitted_at <= 0)
        return error.InvalidTxnRequest;
    return true;
}

fn requirePublicationPrepare(a: std.mem.Allocator, req: TxnPrepareRequest) !void {
    const demand = req.req.publication_capture orelse return error.InvalidTxnRequest;
    const route = req.route_fence orelse return error.CatalogRouteFenceRequired;
    const owner = req.req.external_decision_owner orelse return error.InvalidTxnRequest;
    try route.validate();
    try demand.validate(a);
    if (!owner.eql(demand.owner) or route.route.execution != .replicated or route.native_participant != null or
        route.metadata_group_id != demand.reference.realm.group_id or
        !std.mem.eql(u8, &(route.metadata_incarnation orelse return error.InvalidTxnRequest), &demand.reference.realm.incarnation) or
        route.route.group_id != demand.owner_group_id or route.table_id != demand.roster.relation.physical_table_id or
        route.topology_epoch != req.topology_epoch or req.topology_epoch != demand.topology_epoch or
        !std.mem.eql(u8, &req.txn_id, &demand.transaction_id)) return error.InvalidTxnRequest;
    const hash = @import("antfly_local_sources").storage_db_logical_replication_request;
    const identity = route.route.identity_namespace;
    const digests = try hash.digests(a, .{
        .namespace = .{ .table_id = identity.table_id, .shard_id = identity.shard_id, .range_id = identity.range_id },
        .owner_group_id = demand.owner_group_id,
        .transaction_id = req.txn_id,
        .member = demand.member,
        .topology_epoch = req.topology_epoch,
    }, req.req);
    if (!std.mem.eql(u8, &digests.body, &demand.reference.pregrant_body_digest) or
        !std.mem.eql(u8, &digests.request, &demand.reference.request_digest)) return error.InvalidTxnRequest;
}

fn requireDocumentRevisionPrepare(req: TxnPrepareRequest) !void {
    const handoff = req.req.document_revision_handoff orelse return error.InvalidTxnRequest;
    try handoff.validate();
    const fence = req.route_fence orelse return error.InvalidTxnRequest;
    const ns = fence.route.identity_namespace;
    if (!std.mem.eql(u8, &req.txn_id, &handoff.scope.transaction_id) or req.topology_epoch != fence.topology_epoch or
        !std.mem.eql(u8, &(fence.metadata_incarnation orelse return error.InvalidTxnRequest), &handoff.scope.metadata_incarnation) or
        ns.table_id != handoff.scope.table_id or ns.shard_id != handoff.scope.shard_id or ns.range_id != handoff.scope.range_id) return error.InvalidTxnRequest;
}
fn encodeDocumentRevisionPrepare(a: std.mem.Allocator, req: TxnPrepareRequest) ![]u8 {
    try requireDocumentRevisionPrepare(req);
    return encodeWrappedNativePrepare(a, req, "document-revision-prepare-v1");
}

fn encodeWrappedNativePrepare(a: std.mem.Allocator, req: TxnPrepareRequest, comptime tag: []const u8) ![]u8 {
    const batch = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(a, req.req.asBatch(req.txn_id, req.topology_epoch));
    defer a.free(batch);
    const route = try std.json.Stringify.valueAlloc(a, req.route_fence, .{});
    defer a.free(route);
    return std.fmt.allocPrint(a, "[\"" ++ tag ++ "\",{{\"native_batch\":{s},\"route_fence\":{s}}}]", .{ batch, route });
}
noinline fn parseWrappedNativePrepare(a: std.mem.Allocator, value: std.json.Value, comptime publication: bool) !TxnPrepareRequest {
    if (value != .object or value.object.count() != 2) return error.InvalidTxnRequest;
    const owner = try a.create(@import("antfly_local_sources").api_internal_batch.OwnedBatchRequest);
    errdefer a.destroy(owner);
    owner.* = try @import("antfly_local_sources").api_internal_batch.parseInternalBatchValue(a, value.object.get("native_batch") orelse return error.InvalidTxnRequest);
    errdefer owner.deinit(a);
    const command = owner.req.transaction orelse return error.InvalidTxnRequest;
    if (command != .prepare) return error.InvalidTxnRequest;
    if (publication != (command.prepare.publication_capture != null)) return error.InvalidTxnRequest;
    var route = try std.json.parseFromValue(?@import("../metadata/api.zig").CatalogRouteFence, a, value.object.get("route_fence") orelse return error.InvalidTxnRequest, .{});
    defer route.deinit();
    const request: TxnPrepareRequest = .{ .trigger_batch_owner = owner, .txn_id = command.prepare.txn_id, .topology_epoch = command.prepare.topology_epoch, .req = try db_mod.types.TransactionIntentRequest.fromBatch(owner.req), .route_fence = route.value };
    if (publication) try requirePublicationPrepare(a, request) else try requireDocumentRevisionPrepare(request);
    return request;
}

fn encodeTriggerPrepare(a: std.mem.Allocator, req: TxnPrepareRequest) ![]u8 {
    const batch = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(a, req.req.asBatch(req.txn_id, req.topology_epoch));
    defer a.free(batch);
    const route = try std.json.Stringify.valueAlloc(a, req.route_fence, .{});
    defer a.free(route);
    return std.fmt.allocPrint(a, "[\"trigger-prepare-v1\",{{\"native_batch\":{s},\"route_fence\":{s}}}]", .{ batch, route });
}
noinline fn parseTriggerPrepare(a: std.mem.Allocator, value: std.json.Value) !TxnPrepareRequest {
    if (value != .object or value.object.count() != 2) return error.InvalidTxnRequest;
    const owner = try a.create(@import("antfly_local_sources").api_internal_batch.OwnedBatchRequest);
    errdefer a.destroy(owner);
    owner.* = try @import("antfly_local_sources").api_internal_batch.parseInternalBatchValue(a, value.object.get("native_batch") orelse return error.InvalidTxnRequest);
    errdefer owner.deinit(a);
    const command = owner.req.transaction orelse return error.InvalidTxnRequest;
    if (command != .prepare or command.prepare.document_revision_handoff != null or command.prepare.publication_capture != null or owner.req.trigger_receipts.len == 0) return error.InvalidTxnRequest;
    var route = try std.json.parseFromValue(?@import("../metadata/api.zig").CatalogRouteFence, a, value.object.get("route_fence") orelse return error.InvalidTxnRequest, .{});
    defer route.deinit();
    return .{ .trigger_batch_owner = owner, .txn_id = command.prepare.txn_id, .topology_epoch = command.prepare.topology_epoch, .req = try db_mod.types.TransactionIntentRequest.fromBatch(owner.req), .route_fence = route.value };
}

pub fn parseTxnPrepareRequest(alloc: std.mem.Allocator, body: []const u8) !TxnPrepareRequest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{ .parse_numbers = false, .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    const envelope = try unwrapProducerEnvelope(parsed.value, "producer-prepare-v1");
    const wrapped = envelope.root == .array;
    if (envelope.producer == .unlabelled and wrapped and envelope.root.array.items.len == 2 and envelope.root.array.items[0] == .string and std.mem.eql(u8, envelope.root.array.items[0].string, "document-revision-prepare-v1")) return parseWrappedNativePrepare(alloc, envelope.root.array.items[1], false);
    if (envelope.producer == .unlabelled and wrapped and envelope.root.array.items.len == 2 and envelope.root.array.items[0] == .string and std.mem.eql(u8, envelope.root.array.items[0].string, "publication-prepare-v1")) return parseWrappedNativePrepare(alloc, envelope.root.array.items[1], true);
    if (envelope.producer == .unlabelled and wrapped and envelope.root.array.items.len == 2 and envelope.root.array.items[0] == .string and std.mem.eql(u8, envelope.root.array.items[0].string, "trigger-prepare-v1")) return parseTriggerPrepare(alloc, envelope.root.array.items[1]);
    var external = false;
    var row_semantics = false;
    var policy = false;
    var domains = false;
    var gated = false;
    var dag = false;
    var dag_provisional = false;
    var journaled_dag_authority = false;
    const root = if (wrapped) blk: {
        const entries = envelope.root.array.items;
        if (entries.len != 2 or entries[0] != .string) return error.InvalidTxnRequest;
        gated = std.mem.eql(u8, entries[0].string, "prepared-enrichments-prepare-v1");
        journaled_dag_authority = std.mem.eql(u8, entries[0].string, "external-dag-authority-journal-prepare-v1");
        const external_dag = journaled_dag_authority or std.mem.eql(u8, entries[0].string, "external-dag-authority-prepare-v1");
        dag = external_dag or std.mem.eql(u8, entries[0].string, "dag-prepare-v1");
        dag_provisional = std.mem.eql(u8, entries[0].string, "external-dag-source-prepare-v1");
        external = external_dag or dag_provisional or std.mem.eql(u8, entries[0].string, "external-prepare-v1");
        domains = std.mem.eql(u8, entries[0].string, "row-policy-prepare-v2") or std.mem.eql(u8, entries[0].string, "row-semantics-prepare-v2");
        policy = std.mem.eql(u8, entries[0].string, "row-policy-prepare-v1") or std.mem.eql(u8, entries[0].string, "row-policy-prepare-v2");
        row_semantics = gated or domains or policy or std.mem.eql(u8, entries[0].string, "row-semantics-prepare-v1");
        if (!dag and !external and !row_semantics and !std.mem.eql(u8, entries[0].string, "range-prepare-v1")) return error.InvalidTxnRequest;
        break :blk entries[1];
    } else envelope.root;
    const obj = switch (root) {
        .object => |obj| obj,
        else => return error.InvalidTxnRequest,
    };
    if (obj.get("dag_domains")) |dag_domains| {
        if (!dag or dag_domains != .array or dag_domains.array.items.len == 0 or dag_domains.array.items.len > 64) return error.InvalidTxnRequest;
    } else if (dag) return error.InvalidTxnRequest;
    try requireProducerMarker(obj, envelope.producer);
    if (obj.contains("native_batch") or obj.contains("document_revision_handoff") or obj.contains("publication_capture")) return error.InvalidTxnRequest;
    const ExternalPrepare = struct {
        owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner,
        activation: bool,
        policy: bool,
        row_semantics: bool,
        domains: bool,
    };
    if (gated) external = obj.contains("_external_prepare");
    if (gated or dag) {
        domains = obj.contains("_prepared_domain_rows");
        policy = obj.contains("row_policy_principal_proof");
        row_semantics = true;
    }
    if (external != obj.contains("_external_prepare")) return error.InvalidTxnRequest;
    var external_owner: ?@import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = null;
    var external_activation = false;
    if (external) {
        if (envelope.producer != .unlabelled) return error.InvalidTxnRequest;
        var wire = std.json.parseFromValue(ExternalPrepare, alloc, obj.get("_external_prepare").?, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidTxnRequest,
        };
        defer wire.deinit();
        try wire.value.owner.validate();
        if ((wire.value.policy or wire.value.domains) and !wire.value.row_semantics) return error.InvalidTxnRequest;
        external_owner = wire.value.owner;
        external_activation = wire.value.activation;
        policy = wire.value.policy;
        domains = wire.value.domains;
        row_semantics = wire.value.row_semantics;
    }
    if (domains != obj.contains("_prepared_domain_rows")) return error.InvalidTxnRequest;
    const proof_value = obj.get("row_policy_principal_proof");
    const database_value = obj.get("row_policy_database");
    const admitted_value = obj.get("row_policy_admitted_at_seconds");
    if (policy != (proof_value != null and database_value != null and admitted_value != null)) return error.InvalidTxnRequest;
    if (!policy and (proof_value != null or database_value != null or admitted_value != null)) return error.InvalidTxnRequest;
    const proof = if (proof_value) |value| switch (value) {
        .string => |s| s,
        else => return error.InvalidTxnRequest,
    } else "";
    const database = if (database_value) |value| switch (value) {
        .string => |s| s,
        else => return error.InvalidTxnRequest,
    } else "";
    const admitted_at: i64 = if (admitted_value != null) std.math.cast(i64, try optionalU64(obj, "row_policy_admitted_at_seconds")) orelse return error.InvalidTxnRequest else 0;
    if (policy != try validatePreparePolicyAuthority(proof, database, admitted_at)) return error.InvalidTxnRequest;
    const owned_proof = try alloc.dupe(u8, proof);
    errdefer alloc.free(owned_proof);
    const owned_database = try alloc.dupe(u8, database);
    errdefer alloc.free(owned_database);
    var extensions = try std.json.parseFromValue(PrepareExtensions, alloc, root, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    errdefer extensions.deinit();
    const ext = extensions.value;
    if (!dag and gated != (ext.commit_requires == .direct_enrichments)) return error.InvalidTxnRequest;
    const txn_id = try parseTxnIdHex(requireString(obj, "txn_id"));
    const writes = try parseTxnWrites(alloc, obj.get("writes") orelse return error.InvalidTxnRequest);
    errdefer freeTxnWrites(alloc, writes);
    var prepared_domain_owner: ?@import("antfly_local_sources").api_internal_batch.DomainHandoff.Owned = null;
    errdefer if (prepared_domain_owner) |*owner| owner.deinit();
    if (obj.get("_prepared_domain_rows")) |value| {
        const handoff = @import("antfly_local_sources").api_internal_batch.DomainHandoff;
        var wire = try std.json.parseFromValue(handoff.Wire, alloc, value, .{});
        defer wire.deinit();
        prepared_domain_owner = try handoff.attach(alloc, writes, wire.value);
    }

    const deletes = try parseTxnDeletes(alloc, obj.get("deletes") orelse return error.InvalidTxnRequest);
    errdefer freeTxnDeletes(alloc, deletes);
    const transforms = try parseTxnTransforms(alloc, obj.get("transforms") orelse return error.InvalidTxnRequest);
    errdefer freeTxnTransforms(alloc, transforms);
    const predicates = try parseTxnPredicates(alloc, obj.get("predicates") orelse return error.InvalidTxnRequest);
    errdefer freeTxnPredicates(alloc, predicates);
    const integrity = if (obj.get("integrity")) |value| try integrity_wire.parse(alloc, value) else &.{};
    errdefer integrity_wire.free(alloc, integrity);
    var integrity_commands_owner = if (obj.get("integrity_commands")) |value| try integrity_wire.parseCommands(alloc, value) else null;
    errdefer if (integrity_commands_owner) |*owner| owner.deinit();
    var range_guards_owner = if (obj.get("range_guards")) |value| try std.json.parseFromValue([]const @import("antfly_local_sources").storage_range_protection.Proof, alloc, value, .{ .allocate = .alloc_always }) else null;
    errdefer if (range_guards_owner) |*owner| owner.deinit();
    if (range_guards_owner) |owner| if (owner.value.len > @import("antfly_local_sources").api_range_read_guards.max_proofs) return error.InvalidTxnRequest;
    var relational_activation_owner = if (obj.get("relational_activation")) |value| try std.json.parseFromValue(integrity_activation.Command, alloc, value, .{ .allocate = .alloc_always }) else null;
    errdefer if (relational_activation_owner) |*owner| owner.deinit();
    var relational_retirement_owner = if (obj.get("relational_retirement")) |value| try std.json.parseFromValue(integrity_retirement.Command, alloc, value, .{ .allocate = .alloc_always }) else null;
    errdefer if (relational_retirement_owner) |*owner| owner.deinit();
    var relational_index_maintenance_owner = if (obj.get("relational_index_maintenance")) |value| try std.json.parseFromValue(@import("antfly_local_sources").storage_db_relational_index_maintenance_contract.Command, alloc, value, .{ .allocate = .alloc_always }) else null;
    errdefer if (relational_index_maintenance_owner) |*owner| owner.deinit();
    const relational_schema_version: ?u32 = if (obj.get("relational_schema_version")) |_| blk: {
        const version = try optionalU64(obj, "relational_schema_version");
        if (version > std.math.maxInt(u32)) return error.InvalidTxnRequest;
        break :blk @intCast(version);
    } else null;
    const schema_version: ?u32 = if (obj.get("schema_version")) |_| blk: {
        const version = try optionalU64(obj, "schema_version");
        break :blk std.math.cast(u32, version) orelse return error.InvalidTxnRequest;
    } else null;
    const generation_set: ?[32]u8 = if (obj.get("relational_integrity_generation_set")) |value| try integrity_wire.parseGenerationSet(value) else null;
    const restore_staging_scope: ?[32]u8 = if (obj.get("restore_staging_scope")) |value| try integrity_wire.parseGenerationSet(value) else null;
    const relational_repair = if (obj.get("relational_repair")) |value| switch (value) {
        .bool => |flag| flag,
        else => return error.InvalidTxnRequest,
    } else false;
    var route_fence = if (obj.get("route_fence")) |value| try std.json.parseFromValue(@import("../metadata/api.zig").CatalogRouteFence, alloc, value, .{}) else null;
    defer if (route_fence) |*fence| fence.deinit();
    if (range_guards_owner != null and range_guards_owner.?.value.len != 0 and route_fence == null) return error.InvalidTxnRequest;
    const has_guards = range_guards_owner != null and range_guards_owner.?.value.len != 0;
    if (has_guards and !wrapped) return error.InvalidTxnRequest;
    if ((dag or dag_provisional) and (restore_staging_scope != null or route_fence == null or external_activation)) return error.InvalidTxnRequest;
    if (wrapped and !dag and !external and !row_semantics and !has_guards) return error.InvalidTxnRequest;
    if (@import("antfly_local_sources").api_internal_batch.requiresRowSemanticsEnvelope(writes, predicates) and !row_semantics) return error.InvalidTxnRequest;
    return .{
        .extensions_owner = extensions,
        .route_fence = if (route_fence) |fence| fence.value else null,
        .txn_id = txn_id,
        .topology_epoch = try optionalU64(obj, "topology_epoch"),
        .req = .{
            .dag_domains = ext.dag_domains,
            .dag_authority_journal = journaled_dag_authority,
            .dag_source_provisional = dag_provisional,
            .completion_ordinary_producer = envelope.producer == .ordinary,
            .completion_legacy_producer = envelope.producer == .legacy_cdc,
            .commit_requires = ext.commit_requires,
            .timestamp_ns = try optionalU64(obj, "timestamp_ns"),
            .external_decision_owner = external_owner,
            .external_activation = external_activation,
            .row_policy_principal_proof = owned_proof,
            .row_policy_database = owned_database,
            .row_policy_admitted_at_seconds = admitted_at,
            .normalized_graph_rows = ext.normalized_graph_rows,
            .graph_writes = ext.graph_writes,
            .graph_deletes = ext.graph_deletes,
            .writes = writes,
            .deletes = deletes,
            .transforms = transforms,
            .predicates = predicates,
            .integrity = integrity,
            .integrity_commands = if (integrity_commands_owner) |owner| owner.value else &.{},
            .range_guards = if (range_guards_owner) |owner| owner.value else &.{},
            .relational_activation = if (relational_activation_owner) |owner| owner.value else null,
            .relational_retirement = if (relational_retirement_owner) |owner| owner.value else null,
            .relational_index_maintenance = if (relational_index_maintenance_owner) |owner| owner.value else null,
            .relational_schema_version = relational_schema_version,
            .schema_version = schema_version,
            .relational_integrity_generation_set = generation_set,
            .restore_staging_scope = restore_staging_scope,
            .restore_staging_plan_id = try parseRestorePlan(obj, restore_staging_scope),
            .relational_repair = relational_repair,
        },
        .integrity_commands_owner = integrity_commands_owner,
        .prepared_domain_owner = prepared_domain_owner,
        .range_guards_owner = range_guards_owner,
        .relational_activation_owner = relational_activation_owner,
        .relational_retirement_owner = relational_retirement_owner,
        .relational_index_maintenance_owner = relational_index_maintenance_owner,
    };
}

pub fn freeTxnPrepareRequest(alloc: std.mem.Allocator, req: *TxnPrepareRequest) void {
    if (req.trigger_batch_owner) |owner| {
        owner.deinit(alloc);
        alloc.destroy(owner);
        req.* = undefined;
        return;
    }
    if (req.prepared_domain_owner) |*owner| owner.deinit();
    alloc.free(req.req.row_policy_principal_proof);
    alloc.free(req.req.row_policy_database);
    if (req.extensions_owner) |*owner| owner.deinit();
    if (req.range_guards_owner) |*owner| owner.deinit();
    freeTxnWrites(alloc, req.req.writes);
    freeTxnDeletes(alloc, req.req.deletes);
    freeTxnTransforms(alloc, req.req.transforms);
    freeTxnPredicates(alloc, req.req.predicates);
    integrity_wire.free(alloc, req.req.integrity);
    if (req.integrity_commands_owner) |*owner| owner.deinit();
    if (req.relational_activation_owner) |*owner| owner.deinit();
    if (req.relational_retirement_owner) |*owner| owner.deinit();
    if (req.relational_index_maintenance_owner) |*owner| owner.deinit();
    req.* = undefined;
}

test "distributed txn prepare retains policy authority and row provenance without downgrade" {
    const alloc = std.testing.allocator;
    const request: TxnPrepareRequest = .{ .txn_id = @splat(1), .req = .{
        .row_policy_principal_proof = "v1:opaque:signature",
        .row_policy_database = "tenant db",
        .row_policy_admitted_at_seconds = 123,
        .writes = &.{.{ .key = "row", .value = "{\"j\":null}", .json_null_fields = &.{"j"} }},
        .predicates = &.{.{ .key = "row", .expected_version = 0, .row_policy_requirement = .insert_select }},
    } };
    const bytes = try encodeTxnPrepareRequest(alloc, request);
    defer alloc.free(bytes);
    try std.testing.expect(std.mem.startsWith(u8, bytes, "[\"row-policy-prepare-v1\","));
    var parsed = try parseTxnPrepareRequest(alloc, bytes);
    defer freeTxnPrepareRequest(alloc, &parsed);
    try std.testing.expectEqualStrings(request.req.row_policy_principal_proof, parsed.req.row_policy_principal_proof);
    try std.testing.expectEqualStrings(request.req.row_policy_database, parsed.req.row_policy_database);
    try std.testing.expectEqual(@as(i64, 123), parsed.req.row_policy_admitted_at_seconds);
    try std.testing.expectEqual(.insert_select, parsed.req.predicates[0].row_policy_requirement);
    try std.testing.expectEqualStrings("j", parsed.req.writes[0].json_null_fields[0]);
    // Removing/changing the envelope must not silently strip signed authority.
    const object = bytes[std.mem.indexOfScalar(u8, bytes, '{').? .. bytes.len - 1];
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, object));
    const downgrade = try std.fmt.allocPrint(alloc, "[\"row-semantics-prepare-v1\",{s}]", .{object});
    defer alloc.free(downgrade);
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, downgrade));
    var incomplete = request;
    incomplete.req.row_policy_database = "";
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnPrepareRequest(alloc, incomplete));
    incomplete = request;
    incomplete.req.row_policy_admitted_at_seconds = 0;
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnPrepareRequest(alloc, incomplete));
}

test "distributed txn policy prepare unwinds every allocation failure" {
    const Probe = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const bytes = try encodeTxnPrepareRequest(alloc, .{ .txn_id = @splat(1), .req = .{
                .row_policy_principal_proof = "v1:opaque:signature",
                .row_policy_database = "tenant",
                .row_policy_admitted_at_seconds = 123,
                .writes = &.{.{ .key = "row", .value = "{}" }},
            } });
            defer alloc.free(bytes);
            var parsed = try parseTxnPrepareRequest(alloc, bytes);
            defer freeTxnPrepareRequest(alloc, &parsed);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
}

test "distributed txn prepare preserves exact numeric row and transform payloads" {
    const alloc = std.testing.allocator;
    const row = "{\"id\":9007199254740993.0,\"max\":9223372036854775807e0}";
    const request: TxnPrepareRequest = .{ .txn_id = @splat(1), .topology_epoch = std.math.maxInt(u64), .req = .{
        .writes = &.{.{ .key = "row", .value = row }},
        .transforms = &.{.{ .key = "other", .operations = &.{.{ .op = .set, .path = "id", .value_json = "9007199254740993.0" }} }},
        .relational_integrity_generation_set = @splat(255),
    } };
    const bytes = try encodeTxnPrepareRequest(alloc, request);
    defer alloc.free(bytes);
    var parsed = try parseTxnPrepareRequest(alloc, bytes);
    defer freeTxnPrepareRequest(alloc, &parsed);
    try std.testing.expectEqualStrings(row, parsed.req.writes[0].value);
    try std.testing.expectEqualStrings("9007199254740993.0", parsed.req.transforms[0].operations[0].value_json.?);
    try std.testing.expectEqual(request.topology_epoch, parsed.topology_epoch);
    try std.testing.expectEqual(request.req.relational_integrity_generation_set, parsed.req.relational_integrity_generation_set);
}

test "SQL document schema epoch survives distributed prepare transport" {
    const alloc = std.testing.allocator;
    for ([_]u32{ 0, 9, std.math.maxInt(u32) }) |version| {
        const encoded = try encodeTxnPrepareRequest(alloc, .{ .txn_id = @splat(1), .req = .{ .schema_version = version, .deletes = &.{"row"} } });
        defer alloc.free(encoded);
        var parsed = try parseTxnPrepareRequest(alloc, encoded);
        defer freeTxnPrepareRequest(alloc, &parsed);
        try std.testing.expectEqual(@as(?u32, version), parsed.req.schema_version);
        try std.testing.expect(parsed.req.relational_schema_version == null);
    }
}

test "distributed txn prepare preserves JSON null provenance and rejects invalid fields" {
    const alloc = std.testing.allocator;
    const encoded = try encodeTxnPrepareRequest(alloc, .{ .txn_id = @splat(1), .req = .{
        .writes = &.{.{ .key = "row", .value = "{\"j\":null,\"sql_null\":null}", .json_null_fields = &.{"j"} }},
    } });
    defer alloc.free(encoded);
    var parsed = try parseTxnPrepareRequest(alloc, encoded);
    defer freeTxnPrepareRequest(alloc, &parsed);
    try std.testing.expectEqual(@as(usize, 1), parsed.req.writes[0].json_null_fields.len);
    try std.testing.expectEqualStrings("j", parsed.req.writes[0].json_null_fields[0]);
    for ([_][]const u8{
        "{\"value\":{\"j\":null},\"key\":\"row\",\"json_null_fields\":[\"missing\"]}",
        "{\"value\":{\"j\":1},\"key\":\"row\",\"json_null_fields\":[\"j\"]}",
        "{\"value\":{\"j\":null},\"key\":\"row\",\"json_null_fields\":[\"j\",\"j\"]}",
    }) |write| {
        const body = try std.fmt.allocPrint(alloc, "{{\"txn_id\":\"01010101010101010101010101010101\",\"writes\":[{s}],\"deletes\":[],\"transforms\":[],\"predicates\":[]}}", .{write});
        defer alloc.free(body);
        try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, body));
    }
}

test "distributed txn index maintenance prepare roundtrips owned exact observation" {
    const alloc = std.testing.allocator;
    const command = @import("antfly_local_sources").storage_db_relational_index_maintenance_contract.Command{
        .action = .repair,
        .table_id = 7,
        .owner_group_id = 11,
        .schema_version = 2,
        .index_name = "by_id",
        .generation = 8,
        .slot = 1,
        .owner = @splat(0xff),
        .comparison = @splat(0x80),
        .expected_progress_digest = @splat(0xfe),
        .expected_maintenance_epoch = 3,
        .routing_key = "\x00\xff",
    };
    const request = TxnPrepareRequest{ .txn_id = @splat(1), .topology_epoch = 9, .req = .{ .relational_schema_version = 2, .relational_index_maintenance = command } };
    const bytes = try encodeTxnPrepareRequest(alloc, request);
    defer alloc.free(bytes);
    var parsed = try parseTxnPrepareRequest(alloc, bytes);
    defer freeTxnPrepareRequest(alloc, &parsed);
    try std.testing.expectEqualDeep(command, parsed.req.relational_index_maintenance.?);
    try std.testing.expectEqual(request.topology_epoch, parsed.topology_epoch);
    var zero = request;
    zero.req.relational_schema_version = 0;
    zero.req.relational_index_maintenance.?.schema_version = 0;
    const zero_bytes = try encodeTxnPrepareRequest(alloc, zero);
    defer alloc.free(zero_bytes);
    var zero_parsed = try parseTxnPrepareRequest(alloc, zero_bytes);
    defer freeTxnPrepareRequest(alloc, &zero_parsed);
    try std.testing.expectEqual(@as(?u32, 0), zero_parsed.req.relational_schema_version);
    try std.testing.expectEqual(@as(u32, 0), zero_parsed.req.relational_index_maintenance.?.schema_version);
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, "{\"txn_id\":\"01010101010101010101010101010101\",\"writes\":[],\"deletes\":[],\"transforms\":[],\"predicates\":[],\"relational_schema_version\":4294967296}"));
}

test "distributed txn prepare roundtrips activation checkpoint and schema fence" {
    const alloc = std.testing.allocator;
    const request: TxnPrepareRequest = .{
        .txn_id = @splat(1),
        .topology_epoch = 9,
        .req = .{
            .restore_staging_scope = @splat(0xfe),
            .restore_staging_plan_id = @splat(0x81),
            .relational_schema_version = 7,
            .relational_integrity_generation_set = @as([32]u8, @splat(9)),
            .relational_repair = true,
            .relational_activation = .{ .routing_key = "\xff\x00", .expected = "\xfe\x00", .next = "\xfd\x00", .retry = true },
            .relational_retirement = .{ .routing_key = "\xff\x00", .expected = "\xfe\x00", .next = "\xfd\x00" },
        },
    };
    const bytes = try encodeTxnPrepareRequest(alloc, request);
    defer alloc.free(bytes);
    var parsed = try parseTxnPrepareRequest(alloc, bytes);
    defer freeTxnPrepareRequest(alloc, &parsed);
    try std.testing.expectEqual(request.req.relational_schema_version, parsed.req.relational_schema_version);
    try std.testing.expectEqualDeep(request.req.restore_staging_scope, parsed.req.restore_staging_scope);
    try std.testing.expectEqualDeep(request.req.restore_staging_plan_id, parsed.req.restore_staging_plan_id);
    try std.testing.expectEqual(request.req.relational_integrity_generation_set, parsed.req.relational_integrity_generation_set);
    try std.testing.expect(parsed.req.relational_repair);
    try std.testing.expectEqualDeep(request.req.relational_activation, parsed.req.relational_activation);
    try std.testing.expectEqualDeep(request.req.relational_retirement, parsed.req.relational_retirement);
}

test "distributed txn restore plan identity survives begin resolve and private batch transport" {
    const alloc = std.testing.allocator;
    const scope: [32]u8 = @splat(0xfe);
    const plan: [16]u8 = @splat(0x81);
    const begin: TxnBeginRequest = .{ .txn_id = @splat(7), .begin_timestamp = 1, .participants = &.{"table:docs:group:2"}, .restore_staging_scope = scope, .restore_staging_plan_id = plan };
    const begin_bytes = try encodeTxnBeginRequest(alloc, begin);
    defer alloc.free(begin_bytes);
    var parsed_begin = try parseTxnBeginRequest(alloc, begin_bytes);
    defer freeTxnBeginRequest(alloc, &parsed_begin);
    try std.testing.expectEqualDeep(begin.restore_staging_scope, parsed_begin.restore_staging_scope);
    try std.testing.expectEqualDeep(begin.restore_staging_plan_id, parsed_begin.restore_staging_plan_id);
    const resolve: TxnResolveRequest = .{ .txn_id = begin.txn_id, .status = .committed, .commit_version = 2, .restore_staging_scope = scope, .restore_staging_plan_id = plan };
    const resolve_bytes = try encodeTxnResolveRequest(alloc, resolve);
    defer alloc.free(resolve_bytes);
    try std.testing.expectEqualDeep(resolve, try parseTxnResolveRequest(alloc, resolve_bytes));
    const status_request: TxnStatusRequest = .{ .txn_id = begin.txn_id, .restore_staging_scope = scope, .restore_staging_plan_id = plan };
    const status_bytes = try encodeTxnStatusRequestWithScope(alloc, status_request);
    defer alloc.free(status_bytes);
    try std.testing.expectEqualDeep(status_request, try parseTxnStatusRequestWithScope(alloc, status_bytes));
    // The old bare-ID parser must not silently discard private authority.
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnStatusRequest(alloc, status_bytes));
    const scoped_participant = try participantIdForGroupScoped(alloc, "docs:group:odd", 2, scope, plan);
    defer alloc.free(scoped_participant);
    const ack: TxnAcknowledgeRequest = .{ .txn_id = begin.txn_id, .participant = scoped_participant, .restore_staging_scope = scope, .restore_staging_plan_id = plan };
    const ack_bytes = try encodeTxnAcknowledgeRequest(alloc, ack);
    defer alloc.free(ack_bytes);
    var decoded_ack = try parseTxnAcknowledgeRequest(alloc, ack_bytes);
    defer freeTxnAcknowledgeRequest(alloc, &decoded_ack);
    try std.testing.expectEqualDeep(ack, decoded_ack);
    const ref = parseParticipantRef(scoped_participant).?;
    try std.testing.expectEqualDeep(ack.restore_staging_scope, ref.restore_staging_scope);
    try std.testing.expectEqualDeep(ack.restore_staging_plan_id, ref.restore_staging_plan_id);
    try std.testing.expectEqualStrings("docs:group:odd", ref.table_name);
    try std.testing.expect(parseParticipantRef(scoped_participant[0 .. scoped_participant.len - 1]) == null);
    const malformed = try std.fmt.allocPrint(alloc, "{s}0", .{scoped_participant});
    defer alloc.free(malformed);
    try std.testing.expect(parseParticipantRef(malformed) == null);
    const Capture = struct {
        fn ordinary(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return error.UnexpectedServingTableRoute;
        }
        fn apply(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_mod.types.BatchRequest) !?void {
            const calls: *usize = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 2), group_id);
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqualDeep(@as([32]u8, @splat(0xfe)), req.restore_staging_scope.?);
            try std.testing.expectEqualDeep(@as([16]u8, @splat(0x81)), req.restore_staging_plan_id.?);
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, req.transaction.?.resolve.status);
            calls.* += 1;
            return {};
        }
    };
    var calls: usize = 0;
    const writes: table_writes.TableWriteSource = .{ .ptr = &calls, .vtable = &.{ .batch = Capture.ordinary, .batch_group_local = Capture.apply } };
    try std.testing.expect(try resolveGroupLocalWithRequest(writes, alloc, 2, "docs", resolve, .none) != null);
    try std.testing.expectEqual(@as(usize, 1), calls);
    var unscoped = begin;
    unscoped.restore_staging_scope = null;
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnBeginRequest(alloc, unscoped));
    unscoped = begin;
    unscoped.restore_staging_plan_id = @splat(0);
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnBeginRequest(alloc, unscoped));

    const batch = @import("antfly_local_sources").api_internal_batch;
    const mutation: db_mod.types.BatchRequest = .{ .restore_staging_scope = scope, .restore_staging_plan_id = plan, .transaction = .{ .resolve = .{ .txn_id = begin.txn_id, .status = .committed, .commit_version = 2 } } };
    const bytes = try batch.encodeBatchRequest(alloc, mutation);
    defer alloc.free(bytes);
    var decoded = try batch.parseInternalBatchRequest(alloc, bytes);
    defer decoded.deinit(alloc);
    try std.testing.expectEqualDeep(mutation.restore_staging_plan_id, decoded.req.restore_staging_plan_id);
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, bytes));
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, "{\"_restore_staging_plan_id\":\"81818181818181818181818181818181\"}"));
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseInternalBatchRequest(alloc, "{\"_restore_staging_plan_id\":\"81818181818181818181818181818181\"}"));
}

test "distributed txn scoped participant recovery survives LSM reopen without resident authority" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/scoped-participant-recovery", .{tmp.sub_path});
    defer alloc.free(path);
    const txn_id: db_mod.types.TxnId = @splat(0x71);
    {
        var db = try db_mod.DB.open(alloc, path, .{ .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
        defer db.close();
        const participant = try participantIdForGroupScoped(alloc, "restored", 77, @splat(0xfe), @splat(0x81));
        defer alloc.free(participant);
        _ = try db.beginTransactionWithIdAndParticipantsCreatedAtAndRole(txn_id, 1_000, 1_000, &.{participant}, true);
        try db.writeTransaction(txn_id, .{ .writes = &.{.{ .key = "row", .value = "{}" }} });
        try db.resolveTransactionIntents(txn_id, .committed, 2_000);
    }
    const Recorder = struct {
        calls: usize = 0,
        fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {
            return error.UnexpectedCall;
        }
        fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {
            return error.UnexpectedCall;
        }
        fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
            return error.UnexpectedUnscopedStatus;
        }
        fn resolve(ptr: *anyopaque, allocator: std.mem.Allocator, group: u64, name: []const u8, req: TxnResolveRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 77), group);
            try std.testing.expectEqualStrings("restored", name);
            try std.testing.expectEqualDeep(@as([32]u8, @splat(0xfe)), req.restore_staging_scope.?);
            try std.testing.expectEqualDeep(@as([16]u8, @splat(0x81)), req.restore_staging_plan_id.?);
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, req.status);
            // Status and ACK recovery derive their authority only from the
            // deserialized durable participant, after all resident state died.
            const observation: TxnStatusRequest = .{ .txn_id = req.txn_id, .restore_staging_scope = req.restore_staging_scope, .restore_staging_plan_id = req.restore_staging_plan_id };
            const status_bytes = try encodeTxnStatusRequestWithScope(allocator, observation);
            defer allocator.free(status_bytes);
            try std.testing.expectEqualDeep(observation, try parseTxnStatusRequestWithScope(allocator, status_bytes));
            const participant = try participantIdForGroupScoped(allocator, name, group, req.restore_staging_scope, req.restore_staging_plan_id);
            defer allocator.free(participant);
            const acknowledgement: TxnAcknowledgeRequest = .{ .txn_id = req.txn_id, .participant = participant, .restore_staging_scope = req.restore_staging_scope, .restore_staging_plan_id = req.restore_staging_plan_id, .route_fence = req.route_fence, .external_decision_owner = req.external_decision_owner };
            const bytes = try encodeTxnAcknowledgeRequest(allocator, acknowledgement);
            defer allocator.free(bytes);
            var parsed = try parseTxnAcknowledgeRequest(allocator, bytes);
            defer freeTxnAcknowledgeRequest(allocator, &parsed);
            try std.testing.expectEqualDeep(acknowledgement, parsed);
            self.calls += 1;
        }
    };
    var recorder: Recorder = .{};
    var resolver: RecoveryResolver = .{ .alloc = alloc, .worker = .{ .ptr = &recorder, .vtable = &.{ .begin_group = Recorder.begin, .prepare_group = Recorder.prepare, .resolve_group = Recorder.resolve, .status_group = Recorder.status } }, .lease_owned = true };
    var reopened = try db_mod.DB.open(alloc, path, .{ .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
    defer reopened.close();
    const stats = try @import("../storage/server_transaction_recovery.zig").runDbRecoveryOnce(&reopened, resolver.serverConfig());
    try std.testing.expectEqual(@as(usize, 1), recorder.calls);
    try std.testing.expectEqual(@as(u64, 1), stats.notification_successes);
    try std.testing.expectError(error.TxnNotFound, reopened.getTransactionStatus(txn_id));
}

pub fn parseTxnResolveRequest(alloc: std.mem.Allocator, body: []const u8) !TxnResolveRequest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    const external = parsed.value == .array;
    const root = if (external) block: {
        const entries = parsed.value.array.items;
        if (entries.len != 2 or entries[0] != .string or !std.mem.eql(u8, entries[0].string, "external-resolve-v1")) return error.InvalidTxnRequest;
        break :block entries[1];
    } else parsed.value;
    const obj = switch (root) {
        .object => |obj| obj,
        else => return error.InvalidTxnRequest,
    };
    if (external != obj.contains("_external_decision_owner")) return error.InvalidTxnRequest;
    var owner: ?@import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = null;
    if (external) {
        var wire = std.json.parseFromValue(@import("antfly_local_sources").storage_transactions.ExternalDecisionOwner, alloc, obj.get("_external_decision_owner").?, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidTxnRequest,
        };
        defer wire.deinit();
        try wire.value.validate();
        owner = wire.value;
    }
    var route: ?@import("../metadata/api.zig").CatalogRouteFence = null;
    if (obj.get("route_fence")) |value| {
        const parsed_route = try std.json.parseFromValue(@import("../metadata/api.zig").CatalogRouteFence, alloc, value, .{});
        defer parsed_route.deinit();
        try parsed_route.value.validate();
        if (parsed_route.value.route.execution == .native_local and owner == null) return error.InvalidTxnRequest;
        route = parsed_route.value;
    }
    const restore_scope = if (obj.get("restore_staging_scope")) |value| try integrity_wire.parseGenerationSet(value) else null;
    const abort_group = try optionalU64(obj, "statement_abort_group");
    if (abort_group != 0 and (restore_scope != null or obj.contains("_external_decision_owner") or
        !std.mem.eql(u8, requireString(obj, "status"), "aborted"))) return error.InvalidTxnRequest;
    return .{
        .statement_abort_group = abort_group,
        .route_fence = route,
        .external_decision_owner = owner,
        .restore_staging_scope = restore_scope,
        .restore_staging_plan_id = try parseRestorePlan(obj, restore_scope),
        .txn_id = try parseTxnIdHex(requireString(obj, "txn_id")),
        .status = parseTxnStatus(requireString(obj, "status")) orelse return error.InvalidTxnRequest,
        .commit_version = try requireU64(obj, "commit_version"),
        .topology_epoch = try optionalU64(obj, "topology_epoch"),
        .sync_level = if (obj.get("sync_level")) |value| db_mod.types.parsePublicSyncLevelText(switch (value) {
            .string => |text| text,
            else => return error.InvalidTxnRequest,
        }) orelse return error.InvalidTxnRequest else .propose,
    };
}

pub fn parseTxnStatusRequest(alloc: std.mem.Allocator, body: []const u8) !db_mod.types.TxnId {
    const parsed = try parseTxnStatusRequestWithScope(alloc, body);
    if (parsed.restore_staging_scope != null or parsed.route_fence != null) return error.InvalidTxnRequest;
    return parsed.txn_id;
}

pub fn parseTxnStatusRequestWithScope(alloc: std.mem.Allocator, body: []const u8) !TxnStatusRequest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    const obj = switch (parsed.value) {
        .object => |obj| obj,
        else => return error.InvalidTxnRequest,
    };
    const native_control = try parseNativeDecisionControl(alloc, obj);
    const scope: ?[32]u8 = if (obj.get("restore_staging_scope")) |value| try integrity_wire.parseGenerationSet(value) else null;
    const plan_id = try parseRestorePlan(obj, scope);
    if (native_control != null and scope != null) return error.InvalidTxnRequest;
    if ((scope == null) != (plan_id == null)) return error.InvalidTxnRequest;
    return .{ .route_fence = if (native_control) |control| control.route_fence else null, .external_decision_owner = if (native_control) |control| control.owner else null, .txn_id = try parseTxnIdHex(requireString(obj, "txn_id")), .restore_staging_scope = scope, .restore_staging_plan_id = plan_id };
}

pub fn parseTxnAcknowledgeRequest(alloc: std.mem.Allocator, body: []const u8) !TxnAcknowledgeRequest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    const obj = switch (parsed.value) {
        .object => |obj| obj,
        else => return error.InvalidTxnRequest,
    };
    const participant = requireString(obj, "participant");
    if (participant.len == 0 or parseParticipantRef(participant) == null) return error.InvalidTxnRequest;
    const native_control = try parseNativeDecisionControl(alloc, obj);
    const scope: ?[32]u8 = if (obj.get("restore_staging_scope")) |value| try integrity_wire.parseGenerationSet(value) else null;
    const plan_id = try parseRestorePlan(obj, scope);
    if (native_control != null and scope != null) return error.InvalidTxnRequest;
    if ((scope == null) != (plan_id == null)) return error.InvalidTxnRequest;
    return .{
        .route_fence = if (native_control) |control| control.route_fence else null,
        .external_decision_owner = if (native_control) |control| control.owner else null,
        .restore_staging_scope = scope,
        .restore_staging_plan_id = plan_id,
        .txn_id = try parseTxnIdHex(requireString(obj, "txn_id")),
        .participant = try alloc.dupe(u8, participant),
    };
}

pub fn freeTxnAcknowledgeRequest(alloc: std.mem.Allocator, req: *TxnAcknowledgeRequest) void {
    alloc.free(@constCast(req.participant));
    req.* = undefined;
}

pub fn parseTxnAcknowledgeManyRequest(alloc: std.mem.Allocator, body: []const u8) !TxnAcknowledgeManyRequest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    const obj = switch (parsed.value) {
        .object => |value| value,
        else => return error.InvalidTxnRequest,
    };
    if (obj.get("participant") != null) return error.InvalidTxnRequest;
    const values = obj.get("participants") orelse return error.InvalidTxnRequest;
    if (values != .array or values.array.items.len == 0 or values.array.items.len > 64) return error.InvalidTxnRequest;
    for (values.array.items) |value| if (value != .string or parseParticipantRef(value.string) == null) return error.InvalidTxnRequest;
    const native_control = try parseNativeDecisionControl(alloc, obj);
    const scope: ?[32]u8 = if (obj.get("restore_staging_scope")) |value| try integrity_wire.parseGenerationSet(value) else null;
    const plan_id = try parseRestorePlan(obj, scope);
    if (native_control != null and scope != null) return error.InvalidTxnRequest;
    if ((scope == null) != (plan_id == null)) return error.InvalidTxnRequest;
    const txn_id = try parseTxnIdHex(requireString(obj, "txn_id"));
    const participants = try alloc.alloc([]const u8, values.array.items.len);
    var initialized: usize = 0;
    errdefer {
        for (participants[0..initialized]) |participant| alloc.free(participant);
        alloc.free(participants);
    }
    for (values.array.items, participants) |value, *participant| {
        participant.* = try alloc.dupe(u8, value.string);
        initialized += 1;
    }
    return .{ .route_fence = if (native_control) |control| control.route_fence else null, .external_decision_owner = if (native_control) |control| control.owner else null, .txn_id = txn_id, .participants = participants, .restore_staging_scope = scope, .restore_staging_plan_id = plan_id };
}

pub fn freeTxnAcknowledgeManyRequest(alloc: std.mem.Allocator, req: *TxnAcknowledgeManyRequest) void {
    for (req.participants) |participant| alloc.free(participant);
    alloc.free(req.participants);
    req.* = undefined;
}

pub fn parseTxnStatusResponse(alloc: std.mem.Allocator, body: []const u8) !TxnStatusResponse {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    const obj = switch (parsed.value) {
        .object => |obj| obj,
        else => return error.InvalidTxnRequest,
    };
    return .{ .status = parseTxnStatus(requireString(obj, "status")) orelse return error.InvalidTxnRequest };
}

fn parseTxnWrites(alloc: std.mem.Allocator, value: std.json.Value) ![]db_mod.types.TransactionWrite {
    const arr = switch (value) {
        .array => |arr| arr,
        else => return error.InvalidTxnRequest,
    };
    const out = try alloc.alloc(db_mod.types.TransactionWrite, arr.items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |write| {
            alloc.free(@constCast(write.key));
            alloc.free(@constCast(write.value));
            for (write.json_null_fields) |field| alloc.free(field);
            if (write.json_null_fields.len != 0) alloc.free(write.json_null_fields);
        }
        if (out.len > 0) alloc.free(out);
    }
    for (arr.items, 0..) |item, i| {
        const obj = switch (item) {
            .object => |obj| obj,
            else => return error.InvalidTxnRequest,
        };
        const key = try alloc.dupe(u8, requireString(obj, "key"));
        errdefer alloc.free(key);
        const raw_value = obj.get("value") orelse return error.InvalidTxnRequest;
        const encoded_value = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(raw_value, .{})});
        errdefer alloc.free(encoded_value);
        var fields: std.ArrayListUnmanaged([]const u8) = .empty;
        defer fields.deinit(alloc);
        if (obj.get("json_null_fields")) |names| {
            if (names != .array or names.array.items.len > 256 or raw_value != .object) return error.InvalidTxnRequest;
            for (names.array.items) |name| {
                if (name != .string or name.string.len == 0) return error.InvalidTxnRequest;
                const cell = raw_value.object.get(name.string) orelse return error.InvalidTxnRequest;
                if (cell != .null) return error.InvalidTxnRequest;
                for (fields.items) |prior| if (std.mem.eql(u8, prior, name.string)) return error.InvalidTxnRequest;
                try fields.append(alloc, name.string);
            }
        }
        const owned_fields = try db_mod.types.cloneJsonNullFields(alloc, fields.items);
        out[i] = .{
            .key = key,
            .value = encoded_value,
            .json_null_fields = owned_fields,
        };
        initialized += 1;
    }
    return out;
}

fn freeTxnWrites(alloc: std.mem.Allocator, writes: []const db_mod.types.TransactionWrite) void {
    for (writes) |write| {
        alloc.free(@constCast(write.key));
        alloc.free(@constCast(write.value));
        for (write.json_null_fields) |field| alloc.free(field);
        if (write.json_null_fields.len != 0) alloc.free(write.json_null_fields);
    }
    if (writes.len > 0) alloc.free(@constCast(writes));
}

fn parseTxnDeletes(alloc: std.mem.Allocator, value: std.json.Value) ![]const []const u8 {
    const arr = switch (value) {
        .array => |arr| arr,
        else => return error.InvalidTxnRequest,
    };
    const out = try alloc.alloc([]const u8, arr.items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |key| alloc.free(@constCast(key));
        if (out.len > 0) alloc.free(out);
    }
    for (arr.items, 0..) |item, i| {
        out[i] = try alloc.dupe(u8, switch (item) {
            .string => |s| s,
            else => return error.InvalidTxnRequest,
        });
        initialized += 1;
    }
    return out;
}

fn freeTxnDeletes(alloc: std.mem.Allocator, deletes: []const []const u8) void {
    for (deletes) |key| alloc.free(@constCast(key));
    if (deletes.len > 0) alloc.free(@constCast(deletes));
}

fn parseTxnTransforms(alloc: std.mem.Allocator, value: std.json.Value) ![]db_mod.types.DocumentTransform {
    const arr = switch (value) {
        .array => |arr| arr,
        else => return error.InvalidTxnRequest,
    };
    var out = try alloc.alloc(db_mod.types.DocumentTransform, arr.items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |transform| {
            alloc.free(@constCast(transform.key));
            for (transform.operations) |op| {
                alloc.free(@constCast(op.path));
                if (op.value_json) |value_json| alloc.free(@constCast(value_json));
            }
            if (transform.operations.len > 0) alloc.free(@constCast(transform.operations));
        }
        alloc.free(out);
    }
    for (arr.items) |item| {
        const obj = switch (item) {
            .object => |obj| obj,
            else => return error.InvalidTxnRequest,
        };
        const key = requireString(obj, "key");
        if (key.len == 0) return error.InvalidTxnRequest;
        const operations_value = obj.get("operations") orelse return error.InvalidTxnRequest;
        const operations_arr = switch (operations_value) {
            .array => |inner| inner,
            else => return error.InvalidTxnRequest,
        };
        var ops = try alloc.alloc(db_mod.types.TransformOp, operations_arr.items.len);
        var ops_initialized: usize = 0;
        errdefer {
            for (ops[0..ops_initialized]) |op| {
                alloc.free(@constCast(op.path));
                if (op.value_json) |value_json| alloc.free(@constCast(value_json));
            }
            if (ops.len > 0) alloc.free(ops);
        }
        for (operations_arr.items, 0..) |op_item, i| {
            const op_obj = switch (op_item) {
                .object => |inner| inner,
                else => return error.InvalidTxnRequest,
            };
            const op_text = requireString(op_obj, "op");
            const path = requireString(op_obj, "path");
            if (op_text.len == 0 or path.len == 0) return error.InvalidTxnRequest;
            ops[i] = .{
                .op = parseTransformOpType(op_text) orelse return error.InvalidTxnRequest,
                .path = try alloc.dupe(u8, path),
                .value_json = if (op_obj.get("value")) |raw_value| try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(raw_value, .{})}) else null,
            };
            ops_initialized += 1;
            db_mod.transform.validateDocumentTransform(alloc, .{
                .key = key,
                .operations = ops[i .. i + 1],
            }) catch return error.InvalidTxnRequest;
        }
        const upsert = if (obj.get("upsert")) |upsert_value| switch (upsert_value) {
            .bool => |flag| flag,
            .null => false,
            else => return error.InvalidTxnRequest,
        } else false;
        out[initialized] = .{
            .key = try alloc.dupe(u8, key),
            .operations = ops,
            .upsert = upsert,
        };
        initialized += 1;
    }
    return out;
}

fn freeTxnTransforms(alloc: std.mem.Allocator, transforms: []const db_mod.types.DocumentTransform) void {
    for (transforms) |transform| {
        alloc.free(@constCast(transform.key));
        for (transform.operations) |op| {
            alloc.free(@constCast(op.path));
            if (op.value_json) |value_json| alloc.free(@constCast(value_json));
        }
        if (transform.operations.len > 0) alloc.free(@constCast(transform.operations));
    }
    if (transforms.len > 0) alloc.free(@constCast(transforms));
}

fn parseTransformOpType(text: []const u8) ?db_mod.types.TransformOpType {
    if (std.mem.eql(u8, text, "$set")) return .set;
    if (std.mem.eql(u8, text, "$setOnInsert")) return .set_on_insert;
    if (std.mem.eql(u8, text, "$unset")) return .unset;
    if (std.mem.eql(u8, text, "$inc")) return .inc;
    if (std.mem.eql(u8, text, "$push")) return .push;
    if (std.mem.eql(u8, text, "$pull")) return .pull;
    if (std.mem.eql(u8, text, "$addToSet")) return .add_to_set;
    if (std.mem.eql(u8, text, "$min")) return .min;
    if (std.mem.eql(u8, text, "$max")) return .max;
    return null;
}

fn parseTxnPredicates(alloc: std.mem.Allocator, value: std.json.Value) ![]db_mod.types.TransactionVersionPredicate {
    const arr = switch (value) {
        .array => |arr| arr,
        else => return error.InvalidTxnRequest,
    };
    const out = try alloc.alloc(db_mod.types.TransactionVersionPredicate, arr.items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |predicate| alloc.free(@constCast(predicate.key));
        if (out.len > 0) alloc.free(out);
    }
    for (arr.items, 0..) |item, i| {
        const obj = switch (item) {
            .object => |obj| obj,
            else => return error.InvalidTxnRequest,
        };
        const expected_version = try requireU64(obj, "expected_version");
        var content_digest: ?[32]u8 = null;
        if (obj.get("expected_content_digest")) |encoded| {
            if (encoded != .string or encoded.string.len != 64 or expected_version == 0) return error.InvalidTxnRequest;
            var digest: [32]u8 = undefined;
            _ = std.fmt.hexToBytes(&digest, encoded.string) catch return error.InvalidTxnRequest;
            content_digest = digest;
        }
        const mutation_revision: ?u64 = if (obj.contains("expected_mutation_revision")) revision: {
            const revision = try requireU64(obj, "expected_mutation_revision");
            if (revision == 0 or content_digest == null) return error.InvalidTxnRequest;
            break :revision revision;
        } else null;
        const unique_absence = if (obj.get("unique_absence")) |flag| if (flag == .bool and (expected_version == 0 or !flag.bool)) flag.bool else return error.InvalidTxnRequest else false;
        const policy_requirement: @import("../usermgr/mod.zig").row_policy_authority.MutationRequirement = if (obj.get("row_policy_requirement")) |flag| requirement: {
            if (flag != .string) return error.InvalidTxnRequest;
            break :requirement std.meta.stringToEnum(@import("../usermgr/mod.zig").row_policy_authority.MutationRequirement, flag.string) orelse return error.InvalidTxnRequest;
        } else .native;
        out[i] = .{
            .key = try alloc.dupe(u8, requireString(obj, "key")),
            .expected_version = expected_version,
            .expected_content_digest = content_digest,
            .expected_mutation_revision = mutation_revision,
            .unique_absence = unique_absence,
            .row_policy_requirement = policy_requirement,
        };
        initialized += 1;
    }
    return out;
}

fn freeTxnPredicates(alloc: std.mem.Allocator, predicates: []const db_mod.types.TransactionVersionPredicate) void {
    for (predicates) |predicate| alloc.free(@constCast(predicate.key));
    if (predicates.len > 0) alloc.free(@constCast(predicates));
}

fn requireString(obj: std.json.ObjectMap, key: []const u8) []const u8 {
    const value = obj.get(key) orelse return "";
    return switch (value) {
        .string => |s| s,
        else => "",
    };
}

fn parseU64(value: std.json.Value) !u64 {
    return switch (value) {
        .integer => |integer| if (integer >= 0) @intCast(integer) else error.InvalidTxnRequest,
        .number_string => |text| std.fmt.parseUnsigned(u64, text, 10) catch error.InvalidTxnRequest,
        else => error.InvalidTxnRequest,
    };
}

fn requireU64(obj: std.json.ObjectMap, key: []const u8) !u64 {
    return try parseU64(obj.get(key) orelse return error.InvalidTxnRequest);
}

fn optionalU64(obj: std.json.ObjectMap, key: []const u8) !u64 {
    return try parseU64(obj.get(key) orelse return 0);
}

fn parseTxnStatus(text: []const u8) ?db_mod.types.TxnStatus {
    if (std.mem.eql(u8, text, "pending")) return .pending;
    if (std.mem.eql(u8, text, "committed")) return .committed;
    if (std.mem.eql(u8, text, "aborted")) return .aborted;
    return null;
}

fn abortParticipants(
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    timestamp: u64,
    participants: []const ParticipantTxn,
    participant_ids: []const []const u8,
    attempted_count: usize,
) !void {
    const slots = try alloc.alloc(ParticipantFanoutSlot, participants.len);
    defer alloc.free(slots);
    for (slots) |*slot| slot.reset();
    return abortParticipantsWithOptions(alloc, worker, txn_id, timestamp, participants, participant_ids, attempted_count, slots, .{});
}

// Never release participant intents until the coordinator has durably
// aborted. If delivery failed and the same transaction is still pending,
// retry only the original decision, never BEGIN, PREPARE or the user write.
fn confirmCoordinatorAbort(
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    coordinator: ParticipantTxn,
    txn_id: db_mod.types.TxnId,
    timestamp: u64,
) !void {
    const decision: TxnResolveRequest = .{
        .restore_staging_scope = coordinator.restore_staging_scope,
        .restore_staging_plan_id = coordinator.restore_staging_plan_id,
        .txn_id = txn_id,
        .status = .aborted,
        .commit_version = timestamp,
        .sync_level = .write,
    };
    const group = coordinator.group_id;
    const table = coordinator.table_name;
    worker.resolveGroup(alloc, group, table, decision) catch |err| {
        const probe = coordinator.statusRequest(txn_id);
        const bounded = if (probe.restore_staging_scope != null or probe.route_fence != null)
            worker.vtable.status_group_scoped != null
        else
            worker.vtable.status_group_until != null;
        const deadline = platform_time.monotonicNs() +| coordinator_resolution_timeout_ns;
        const status = worker.statusGroupWithRequest(alloc, group, table, probe, if (bounded) deadline else null) catch
            return error.AbortDecisionNotDurable;
        switch (status) {
            .aborted => return,
            .committed => return error.AbortDecisionNotDurable,
            .pending => {},
        }
        // Legacy workers can still confirm a lost reply. Only transports
        // enforcing the shared deadline can issue another decision.
        if (!bounded or worker.vtable.resolve_group_until == null) return error.AbortDecisionNotDurable;
        if (!HostedParticipantWorker.decisionRouteUnavailable(err) and err != error.Timeout and
            err != error.DeadlineExceeded and err != error.RaftBatchWriteOutcomeUnknown)
            return error.AbortDecisionNotDurable;
        worker.resolveGroupUntil(alloc, group, table, decision, deadline) catch {
            const final = worker.statusGroupWithRequest(alloc, group, table, probe, deadline) catch
                return error.AbortDecisionNotDurable;
            if (final != .aborted) return error.AbortDecisionNotDurable;
        };
    };
}

fn abortParticipantsWithOptions(
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    timestamp: u64,
    participants: []const ParticipantTxn,
    participant_ids: []const []const u8,
    attempted_count: usize,
    slots: []ParticipantFanoutSlot,
    options: ExecuteOptions,
) !void {
    if (participants.len == 0) return;
    std.debug.assert(participant_ids.len == participants.len);
    std.debug.assert(attempted_count > 0 and attempted_count <= participants.len);

    try confirmCoordinatorAbort(alloc, worker, participants[0], txn_id, timestamp);

    // The coordinator decision must be durable before any independent cleanup.
    runAbortFollowerFanout(worker, txn_id, timestamp, participants, participant_ids, attempted_count, false, slots, options);
}

fn abortParticipantsWithContactMask(
    alloc: std.mem.Allocator,
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    timestamp: u64,
    participants: []const ParticipantTxn,
    participant_ids: []const []const u8,
    slots: []ParticipantFanoutSlot,
    retained: bool,
    options: ExecuteOptions,
) !void {
    if (participants.len == 0) return;
    std.debug.assert(participant_ids.len == participants.len and slots.len == participants.len);
    // Contact evidence is invocation-local, not transaction-local. In a
    // retained replay even a definitely unproposed BEGIN can have old intents.
    // Resolve the entire durable cohort; unavailable followers remain enlisted.
    if (retained) return abortParticipantsWithOptions(alloc, worker, txn_id, timestamp, participants, participant_ids, participants.len, slots, options);

    try confirmCoordinatorAbort(alloc, worker, participants[0], txn_id, timestamp);
    runAbortFollowerFanout(worker, txn_id, timestamp, participants, participant_ids, null, true, slots, options);
}

// Do not hand a prepare conflict to a caller that could immediately
// start a replacement transaction while the previous intents are live.
// Retirement alone can lag once every participant has resolved its intent.
fn requireStatementAbortDelivery(participants: []const ParticipantTxn, slots: []const ParticipantFanoutSlot) !void {
    const route = participants[0].route_fence orelse return;
    if (route.statement_timeline == null) return;
    for (slots[1..]) |slot| if (!slot.acknowledgement_ready) return error.TransactionPrepareAbortedUnavailable;
}

const AbortFollowerFanoutTask = struct {
    fn run(
        worker: ParticipantWorker,
        coordinator: *const ParticipantTxn,
        participant: *const ParticipantTxn,
        retry: ?struct { deadline: u64, cancellation: db_mod.types.CancellationToken },
        txn_id: db_mod.types.TxnId,
        timestamp: u64,
        resolve: bool,
        allow_missing_state: bool,
        slot: *ParticipantFanoutSlot,
    ) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        slot.reset();
        const timeline = if (coordinator.route_fence) |fence| fence.statement_timeline != null else false;
        const req = TxnResolveRequest{
            .restore_staging_scope = participant.restore_staging_scope,
            .restore_staging_plan_id = participant.restore_staging_plan_id,
            .txn_id = txn_id,
            .statement_abort_group = if (timeline) coordinator.group_id else 0,
            .status = .aborted,
            .commit_version = timestamp,
            .sync_level = .write,
        };
        if (resolve or timeline) {
            const result = if (retry) |budget|
                worker.resolveBarrierUntil(arena.allocator(), participant.group_id, participant.table_name, req, budget.deadline, budget.cancellation)
            else
                deliverFollowerDecision(worker, arena.allocator(), participant.group_id, participant.table_name, req, .none);
            result catch |err| {
                if (timeline or !allow_missing_state or err != error.TxnNotFound) {
                    slot.err = err;
                    return;
                }
            };
        }
        // Join the independently proven resolutions before constructing a
        // bounded coordinator command. Failed followers retain recovery debt.
        slot.acknowledgement_ready = true;
    }
};

fn bindDecisionReceipt(options: ExecuteOptions, participants: []const ParticipantTxn, id: [16]u8, version: u64, ack: DecisionReceipt) void {
    const output = options.completion_context.batch_decision orelse return;
    if (participants.len == 0 or participants.len > 64) return;
    const fence = participants[0].route_fence orelse return;
    const timeline = fence.statement_timeline orelse return;
    var groups: [64]u64 = undefined;
    for (participants, 0..) |part, i| groups[i] = part.group_id;
    const instant = ack.instant(fence, id, version, groups[0..participants.len]) orelse return;
    output.* = .{ .table_id = fence.table_id, .lineage = timeline.lineage, .instant = instant };
}

fn wantsDecisionReceipt(options: ExecuteOptions, count: usize, level: db_mod.types.SyncLevel) bool {
    return level == .propose and !options.retain_terminal and !options.report_post_commit_failure and
        count >= 2 and count <= 64 and options.completion_context.batch_decision != null;
}

const DecisionBackgroundWork = enum { none, retirement, delivery };

fn tryDecisionHandoff(alloc: std.mem.Allocator, options: ExecuteOptions, participants: []const ParticipantTxn, id: [16]u8, version: u64, level: db_mod.types.SyncLevel) DecisionBackgroundWork {
    if (!wantsDecisionReceipt(options, participants.len, level)) return .none;
    const port = options.decision_handoff orelse return .none;
    const receipt = options.completion_context.batch_decision orelse return .none;
    const first = participants[0];
    const fence = first.route_fence orelse return .none;
    const timeline = fence.statement_timeline orelse return .none;
    const context = options.completion_context.platformDeadline() catch return .none;
    // The transport reserves part of this same deadline for the reply.
    const cap = platform_time.monotonicNs() +| (50 + contract.status_server_response_reserve_ms) * std.time.ns_per_ms;
    var groups: [64]u64 = undefined;
    for (participants, 0..) |participant, i| groups[i] = participant.group_id;
    const deadline = @min(context.deadline_ns orelse cap, options.external_deadline_ns orelse cap, cap);
    const roster = groups[0..participants.len];
    const accepted = DecisionHandoff.Boundary.call("submit", port.boundary_dispatch, port.submit, .{ port.ptr, alloc, first.table_name, fence, id, version, roster, deadline, options.post_commit_cancellation }) catch |err| failed: {
        if (StatementWriteTimer.trace) std.debug.print("statement_handoff side=coordinator stage=submit group={} cause={s}\n", .{ first.group_id, @errorName(err) });
        // Only an already verified coordinator receipt permits the usual
        // cleanup queue on a transient handoff failure. Still deliver every
        // follower at .write. acknowledgeStatementWindow checks each receipt
        // before offering the seal, and a refused queue falls back inline.
        if (receipt.* != null) return switch (err) {
            error.Timeout, error.ResourceBudgetExceeded, error.ReadUnavailable => .retirement,
            else => .none,
        };
        break :failed null;
    };
    // Verification establishes the floor even if the caller lost time
    // after the acknowledgement. A late proof cannot defer delivery.
    if (accepted) |instant| {
        if (instant == 0 or instant == std.math.maxInt(u128)) return .none;
        if (receipt.*) |confirmed| {
            if (confirmed.table_id != fence.table_id or !std.meta.eql(confirmed.lineage, timeline.lineage) or
                confirmed.instant != instant) return .none;
        }
        receipt.* = .{ .table_id = fence.table_id, .lineage = timeline.lineage, .instant = instant };
        return if (platform_time.monotonicNs() < deadline) .delivery else .none;
    }

    // A lost reply or saturated recovery lane says nothing about the
    // logical instant. Recover only that fact from the coordinator before
    // foreground completion can retire the decision. Never infer admission
    // from a successful read or substitute the physical commit_version.
    const observe = port.observe orelse return .none;
    allowStatementRediscovery(options) catch return .none;
    const limit = platform_time.monotonicNs() +| coordinator_resolution_timeout_ns;
    const until = @min(limit, context.deadline_ns orelse limit, options.external_deadline_ns orelse limit);
    const proven = DecisionHandoff.Boundary.call("observe", port.boundary_dispatch, observe, .{ port.ptr, alloc, first.table_name, fence, id, version, roster, until, options.post_commit_cancellation }) catch return .none;
    if (platform_time.monotonicNs() >= until or proven == 0 or proven == std.math.maxInt(u128)) return .none;
    receipt.* = .{ .table_id = fence.table_id, .lineage = timeline.lineage, .instant = proven };
    return .none;
}

fn statementParticipants(participants: []const ParticipantTxn) !bool {
    var activated: usize = 0;
    for (participants) |member| {
        const fence = member.route_fence orelse continue;
        const timeline = fence.statement_timeline orelse continue;
        const first = participants[0].route_fence orelse return error.IncompatibleTimeline;
        if (member.group_id != fence.route.group_id or fence.table_id != first.table_id or
            !std.mem.eql(u8, member.table_name, participants[0].table_name) or
            !std.meta.eql(first.statement_timeline orelse return error.IncompatibleTimeline, timeline) or
            member.restore_staging_scope != null or member.restore_staging_plan_id != null) return error.IncompatibleTimeline;
        activated += 1;
    }
    if (activated != 0 and (activated != participants.len or activated > 64)) return error.IncompatibleTimeline;
    return activated != 0;
}

/// All follower windows must finish before sealing the coordinator.
/// Each owner independently verifies its peers. A transport success
/// alone cannot authorize retirement. Never split a seal into ACKs.
fn finishStatementParticipants(worker: ParticipantWorker, txn_id: db_mod.types.TxnId, participants: []const ParticipantTxn, ids: []const []const u8, slots: []const ParticipantFanoutSlot, options: ExecuteOptions, pending: *usize) !void {
    pending.* = 0;
    if (participants.len == 0 or participants.len > 64 or participants.len != ids.len or slots.len != ids.len)
        return error.InvalidTxnRequest;
    for (slots[1..], 1..) |slot, i| if (!slot.acknowledgement_ready) {
        pending.* = i;
        return error.IncompleteDelivery;
    };
    if (worker.vtable.acknowledge_many_group == null) return error.TimelineDecisionRequired;
    const delivery = StatementDelivery{ .worker = worker, .txn_id = txn_id, .deadline_ns = terminalDeadline(options) };
    var timing = StatementWriteTimer.start();
    const trace_id = options.completion_context.write_trace_id;
    var sample: StatementRetirement.Observation = .{};
    const observation = if (timing.last != null and trace_id != 0) &sample else null;
    defer if (observation) |record| record.emit(trace_id);
    var targets: [64]StatementTarget = undefined;
    for (participants, 0..) |member, i| targets[i] = .{ .group_id = member.group_id, .table_name = member.table_name };
    // The seal certifies delivery only. Interrupted projection waits still
    // report pending visibility to the caller. Strict, retained, aborted
    // and incomplete deliveries cannot enter the asynchronous path.
    if (!options.retain_terminal and !options.report_post_commit_failure) {
        if (options.statement_retirement) |port| {
            if (StatementRetirement.handoff(port, txn_id, participants, observation)) {
                timing.lap("retirement_handoff", participants.len);
                return;
            }
        }
    }
    try sealAndRetireStatementParticipants(delivery, targets[0..participants.len], ids, options, pending);
}

const StatementTarget = struct { table_name: []const u8, group_id: u64 };

fn sealAndRetireStatementParticipants(delivery: StatementDelivery, participants: []const StatementTarget, ids: []const []const u8, options: ExecuteOptions, pending: *usize) !void {
    var timing = StatementWriteTimer.start();
    timing.background = delivery.background_budget != null;
    // Never send retirement after an unknown or failed coordinator seal.
    // Durable recovery will inspect the terminal record and resume in order.
    try delivery.ordered(participants[0], ids[0..1], options);
    timing.lap("seal", participants.len);
    // The seal certifies the entire roster. A follower can retire without
    // observing another follower's retirement. Join every dispatched RPC
    // before examining errors or letting the coordinator retire.
    const limit = fanoutWidth(options, participants.len - 1);
    var start: usize = 1;
    while (start < participants.len) {
        var failures: [64]?anyerror = @splat(null);
        const end = window: {
            // Reserve only between a confirmed seal and the join. Release
            // before rediscovery, coordinator retirement or cancellation.
            const requested = @min(limit, participants.len - start);
            // Maintenance already charged the parent. Let it deliver the
            // last member of the window while its children make progress.
            var borrowed = if (delivery.follower_lane) |lane|
                if (requested > 1) lane.borrow(lane.ptr, requested - 1) else 0
            else
                0;
            defer if (borrowed != 0) {
                const lane = delivery.follower_lane.?;
                lane.give_back(lane.ptr, borrowed);
            };
            const width = if (delivery.follower_lane == null) requested else 1 + @as(usize, borrowed);
            std.debug.assert(width <= requested);
            var stop = start + width;
            var group: std.Io.Group = .init;
            for (start..stop) |i| {
                if (width == 1 or (delivery.follower_lane != null and i + 1 == stop)) {
                    delivery.task(&participants[i], ids, &failures[i]);
                    break;
                }
                group.concurrent(options.fanout_io.?, StatementDelivery.task, .{ delivery, &participants[i], ids, &failures[i] }) catch {
                    if (delivery.follower_lane) |lane| {
                        // A saturated executor accepted only the prefix.
                        // Release the unsubmitted tail before the parent can
                        // block in delivery. Keep submitted children charged
                        // until the join and reserve a fresh window afterwards.
                        const submitted: u8 = @intCast(i - start);
                        lane.give_back(lane.ptr, borrowed - submitted);
                        borrowed = submitted;
                        stop = i + 1;
                        delivery.task(&participants[i], ids, &failures[i]);
                        break;
                    }
                    delivery.task(&participants[i], ids, &failures[i]);
                };
            }
            if (width > 1) awaitFanout(&group, options.fanout_io.?);
            break :window stop;
        };
        // Preserve deterministic attribution and serialize rediscovery
        // against the caller's cancellation and deadline context.
        for (start..end) |i| if (failures[i]) |err| {
            pending.* = i;
            try delivery.rediscover(participants[i], ids, options, err);
        };
        start = end;
    }
    pending.* = 0;
    timing.lap("retire_followers", participants.len);
    try delivery.ordered(participants[0], ids, options);
    timing.lap("retire_coordinator", participants.len);
}

const StatementDelivery = struct {
    deadline_ns: ?u64 = null,
    follower_lane: ?StatementRetirement.FollowerLane = null,
    background_budget: ?*const ExecuteOptions = null,
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,

    fn send(self: @This(), member: StatementTarget, ids: []const []const u8) !void {
        if (self.background_budget) |budget| try allowStatementRediscovery(budget.*);
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        try self.worker.vtable.acknowledge_many_group.?(self.worker.ptr, arena.allocator(), member.group_id, member.table_name, .{ .admission_deadline_ns = self.deadline_ns, .txn_id = self.txn_id, .participants = ids });
    }

    fn task(self: @This(), member: *const StatementTarget, ids: []const []const u8, failure: *?anyerror) void {
        self.send(member.*, ids) catch |err| {
            failure.* = err;
        };
    }

    fn rediscover(self: @This(), member: StatementTarget, ids: []const []const u8, options: ExecuteOptions, err: anyerror) !void {
        if (!retryStatementDelivery(err)) return err;
        try allowStatementRediscovery(options);
        try self.send(member, ids);
    }

    fn ordered(self: @This(), member: StatementTarget, ids: []const []const u8, options: ExecuteOptions) !void {
        self.send(member, ids) catch |err| try self.rediscover(member, ids, options, err);
    }
};

fn acknowledgeStatementWindow(worker: ParticipantWorker, txn_id: db_mod.types.TxnId, participants: []const ParticipantTxn, ids: []const []const u8, slots: []ParticipantFanoutSlot, end: usize, committed: bool, options: ExecuteOptions) bool {
    if (participants.len == 0 or participants[0].route_fence == null or participants[0].route_fence.?.statement_timeline == null) return false;
    if (end == participants.len) {
        var pending: usize = 0;
        var completion = options;
        if (!committed) completion.statement_retirement = null;
        for (slots) |slot| {
            // An interrupted or pending index wait may retire asynchronously.
            // Keep its error for the response. The same per-follower receipt
            // check and ordered fallback still apply if the queue declines.
            if (slot.propagation_pending or (slot.err != null and !slot.projection_pending_after_delivery))
                completion.statement_retirement = null;
        }
        finishStatementParticipants(worker, txn_id, participants, ids, slots, completion, &pending) catch |err| {
            // The decision has one outstanding delivery barrier. Attribute
            // the failure to its actual target, not every roster member.
            slots[pending].acknowledgement_err = err;
            if (committed) slots[pending].propagation_pending = true;
        };
    }
    return true;
}

fn acknowledgeFollowerWindow(worker: ParticipantWorker, txn_id: db_mod.types.TxnId, participants: []const ParticipantTxn, participant_ids: []const []const u8, slots: []ParticipantFanoutSlot, start: usize, end: usize, committed: bool, context: RequestContext) void {
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    var ids: [64][]const u8 = undefined;
    var indexes: [64]usize = undefined;
    var cursor = start;
    while (cursor < end) {
        var count: usize = 0;
        while (cursor < end and count < ids.len) : (cursor += 1) {
            if (!slots[cursor].acknowledgement_ready) continue;
            ids[count] = participant_ids[cursor];
            indexes[count] = cursor;
            count += 1;
        }
        if (count == 0) continue;
        worker.acknowledgeWindow(arena.allocator(), participants[0].group_id, participants[0].table_name, .{
            .admission_deadline_ns = context.deadline_ns,
            .txn_id = txn_id,
            .participants = ids[0..count],
            .restore_staging_scope = participants[0].restore_staging_scope,
            .restore_staging_plan_id = participants[0].restore_staging_plan_id,
        }, if (committed) context else null) catch |err| {
            for (indexes[0..count]) |index| {
                slots[index].acknowledgement_err = err;
                if (committed) slots[index].propagation_pending = true;
            }
        };
    }
}

fn runAbortFollowerFanout(
    worker: ParticipantWorker,
    txn_id: db_mod.types.TxnId,
    timestamp: u64,
    participants: []const ParticipantTxn,
    participant_ids: []const []const u8,
    attempted_count: ?usize,
    allow_missing_state: bool,
    slots: []ParticipantFanoutSlot,
    options: ExecuteOptions,
) void {
    std.debug.assert(participants.len == participant_ids.len and participants.len == slots.len);
    if (participants.len == 0) return;
    slots[0].reset();
    if (participants.len == 1) {
        _ = acknowledgeStatementWindow(worker, txn_id, participants, participant_ids, slots, participants.len, false, options);
    }
    const width = fanoutWidth(options, participants.len - 1);
    // All unavailable followers share a single bounded recovery budget.
    var retry_deadline: ?u64 = null;
    var start: usize = 1;
    while (start < participants.len) : (start += width) {
        const end = @min(start + width, participants.len);
        var group: std.Io.Group = .init;
        for (start..end) |i| {
            // Copy contact evidence before the worker resets its result slot.
            const resolve = if (attempted_count) |count| i < count else slots[i].may_have_transaction_state;
            if (options.fanout_io) |io| {
                group.concurrent(io, AbortFollowerFanoutTask.run, .{ worker, &participants[0], &participants[i], null, txn_id, timestamp, resolve, allow_missing_state, &slots[i] }) catch
                    AbortFollowerFanoutTask.run(worker, &participants[0], &participants[i], null, txn_id, timestamp, resolve, allow_missing_state, &slots[i]);
            } else {
                AbortFollowerFanoutTask.run(worker, &participants[0], &participants[i], null, txn_id, timestamp, resolve, allow_missing_state, &slots[i]);
            }
        }
        if (options.fanout_io) |io| awaitFanout(&group, io);
        // Timeline aborts resolve every enlisted owner, including owners
        // with no local intent. A durable abort alone does not remove a
        // prepared follower's conflicting intent before a topology replan.
        if (participants[0].route_fence) |route| if (route.statement_timeline != null) {
            for (start..end) |i| {
                if (!(rediscoverFollower(slots[i], options) catch break)) continue;
                const limit = platform_time.monotonicNs() +| coordinator_resolution_timeout_ns;
                if (retry_deadline == null) retry_deadline = @min(limit, options.external_deadline_ns orelse limit);
                AbortFollowerFanoutTask.run(worker, &participants[0], &participants[i], .{ .deadline = retry_deadline.?, .cancellation = options.post_commit_cancellation }, txn_id, timestamp, true, false, &slots[i]);
            }
        };
        if (!acknowledgeStatementWindow(worker, txn_id, participants, participant_ids, slots, end, false, options))
            acknowledgeFollowerWindow(worker, txn_id, participants, participant_ids, slots, start, end, false, .{ .deadline_ns = terminalDeadline(options) });
    }
    for (slots, 0..) |slot, i| {
        if (slot.err) |err| std.log.warn("transaction abort delivery failed table={s} group_id={} err={s}", .{ participants[i].table_name, participants[i].group_id, @errorName(err) });
        if (slot.acknowledgement_err) |err| {
            const target = if (participants[0].route_fence != null and participants[0].route_fence.?.statement_timeline != null) i else 0;
            std.log.warn("transaction abort acknowledgement deferred table={s} group_id={} err={s}", .{ participants[target].table_name, participants[target].group_id, @errorName(err) });
        }
    }
}

fn participantConflict(participant: ParticipantTxn, cause: anyerror) CommitConflict {
    const reason: ?contract.CommitConflictReason = switch (cause) {
        error.UniqueConstraintViolation => .unique_constraint_violation,
        error.ForeignKeyParentMissing => .foreign_key_parent_missing,
        error.ForeignKeyReferenced => .foreign_key_referenced,
        else => null,
    };
    if (reason != null or participant.integrity.items.len != 0 or participant.integrity_commands.items.len != 0 or participant.relational_activation != null or participant.relational_retirement != null or participant.relational_index_maintenance != null) return .{
        .table_name = participant.table_name,
        .key = "",
        .message = if (reason) |value| switch (value) {
            .unique_constraint_violation => "unique constraint violation",
            .foreign_key_parent_missing => "referenced parent does not exist",
            .foreign_key_referenced => "parent is still referenced",
        } else "relational dependency changed; retry the mutation",
        .group_id = participant.group_id,
        .phase = .prepare,
        .reason = reason,
        .retryable = reason == null,
    };
    if (participant.predicates.items.len > 0) {
        return .{
            .table_name = participant.table_name,
            .key = participant.predicates.items[0].key,
            .message = "version conflict",
            .group_id = participant.group_id,
            .phase = .prepare,
        };
    }
    if (participant.writes.items.len > 0) {
        return .{
            .table_name = participant.table_name,
            .key = participant.writes.items[0].key,
            .message = "intent conflict",
            .group_id = participant.group_id,
            .phase = .prepare,
        };
    }
    if (participant.deletes.items.len > 0) {
        return .{
            .table_name = participant.table_name,
            .key = participant.deletes.items[0],
            .message = "intent conflict",
            .group_id = participant.group_id,
            .phase = .prepare,
        };
    }
    return .{
        .table_name = participant.table_name,
        .key = "",
        .message = "transaction conflict",
        .group_id = participant.group_id,
        .phase = .prepare,
    };
}

fn participantUnavailableConflict(participant: ParticipantTxn, phase: ParticipantPhase) CommitConflict {
    return .{
        .table_name = participant.table_name,
        .key = "",
        .message = "participant unavailable",
        .participant_unavailable = true,
        .group_id = participant.group_id,
        .phase = phase,
    };
}

fn participantDecisionConflict(participant: ParticipantTxn, phase: ParticipantPhase) CommitConflict {
    return .{
        .table_name = participant.table_name,
        .key = "",
        .message = "decision conflict",
        .group_id = participant.group_id,
        .phase = phase,
    };
}

fn participantTornStateConflict(participant: ParticipantTxn, phase: ParticipantPhase) CommitConflict {
    return .{
        .table_name = participant.table_name,
        .key = "",
        .message = "transaction state missing",
        .group_id = participant.group_id,
        .phase = phase,
    };
}

fn sleepNs(duration_ns: u64) void {
    var req = std.posix.timespec{
        .sec = @intCast(duration_ns / std.time.ns_per_s),
        .nsec = @intCast(duration_ns % std.time.ns_per_s),
    };
    while (true) switch (std.posix.errno(std.posix.system.nanosleep(&req, &req))) {
        .SUCCESS => return,
        .INTR => continue,
        else => return,
    };
}

pub const implementation_tests = implementationTests();
fn implementationTests() type {
    if (!@import("builtin").is_test or @import("storage_source_options").control_only) return struct {};
    const Suite = struct {
        test "distributed txn acknowledgement windows reject misdirected and expired installations before dispatch" {
            const Receiver = struct {
                calls: usize = 0,
                wrong_reply: bool = false,
                moved: bool = false,

                fn receiveParent(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, name: []const u8, table_id: u64, digest: [32]u8, until: u64, retire: bool) !ParentReply {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    _ = try accept(ptr, alloc, group, name, table_id, digest, until);
                    const proof = OwnerProof{
                        .placement = .{
                            .node = std.math.maxInt(u64),
                            .store = std.math.maxInt(u64),
                            .replica = std.math.maxInt(u64),
                            .version = std.math.maxInt(u64),
                            .root = std.math.maxInt(u128),
                        },
                        .primary_root = std.math.maxInt(u128) - 1,
                        .term = std.math.maxInt(u64),
                        .signature = @splat(255),
                    };
                    if (self.moved) return .{ .moved = proof };
                    if (retire != self.wrong_reply) return .{ .retired = .{
                        .placement = proof.placement,
                        .primary_root = proof.primary_root,
                        .ack = .{ .term = proof.term, .index = std.math.maxInt(u64), .signature = proof.signature },
                    } };
                    return .{ .frozen = .{ .progress = .{
                        .owner = .{ .lineage = @splat(255), .incarnation = @splat(255) },
                        .position = .{ .term = std.math.maxInt(u64), .index = std.math.maxInt(u64) },
                        .last = @fromBackingInt(std.math.maxInt(u128) - 1),
                        .closed = @fromBackingInt(std.math.maxInt(u128) - 2),
                        .seal = .{ .plan = @splat(255), .bounds = @splat(255), .copy = @splat(255) },
                    }, .signature = @splat(255) } };
                }

                fn receiveSplit(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, name: []const u8, table_id: u64, digest: [32]u8, until: u64) !StatementSuccessorAck {
                    const ack = try accept(ptr, alloc, group, name, table_id, digest, until);
                    return .{
                        .mounted = .{ .group = group, .shard = 41, .range = 41, .primary_root = std.math.maxInt(u128), .bounds = @splat(255), .placement = .{ .node = 1, .store = 2, .replica = 3, .version = 4, .root = std.math.maxInt(u128) } },
                        .ack = .{ .term = ack.term, .index = ack.index, .signature = @splat(255) },
                    };
                }
                fn accept(ptr: *anyopaque, _: std.mem.Allocator, group: u64, name: []const u8, table_id: u64, digest: [32]u8, _: u64) !StatementInstallAck {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expect(group == 42 and table_id == 7 and std.mem.eql(u8, name, "docs"));
                    try std.testing.expectEqualDeep(@as([32]u8, @splat(9)), digest);
                    return .{ .term = 3, .index = 17, .signature = @splat(1) };
                }
            };
            var receiver = Receiver{};
            const installer = StatementInstaller{ .ptr = &receiver, .install = Receiver.accept, .boundary_dispatch = testOwnerDispatch(StatementInstaller) };
            const a = std.testing.allocator;
            const deadline = platform_time.monotonicNs() +| std.time.ns_per_s;
            const command = StatementInstallRequest{ .group = 42, .table = "docs", .table_id = 7, .digest = @splat(9) };
            const body = try std.json.Stringify.valueAlloc(a, command, .{});
            defer a.free(body);
            try std.testing.expectError(error.InvalidInstallRequest, installStatement(installer, a, 43, "docs", body, deadline));
            try std.testing.expectError(error.InvalidInstallRequest, installStatement(installer, a, 42, "other", body, deadline));
            try std.testing.expectError(error.Timeout, installStatement(installer, a, 42, "docs", body, 0));
            try std.testing.expectEqual(0, receiver.calls);
            const ack = try installStatement(installer, a, 42, "docs", body, deadline);
            try std.testing.expectEqual(17, ack.installed.index);
            var copy_request = command;
            copy_request.copy = true;
            try copy_request.validate(42, "docs");
            const copy_body = try std.json.Stringify.valueAlloc(a, copy_request, .{});
            defer a.free(copy_body);
            try std.testing.expectError(error.InvalidInstallRequest, installStatement(installer, a, 42, "docs", copy_body, deadline));
            for (0..4) |field| {
                var bad_copy = copy_request;
                switch (field) {
                    0 => bad_copy.parent = .freeze,
                    1 => bad_copy.successor = true,
                    2 => bad_copy.inspect = true,
                    else => bad_copy.drain = true,
                }
                try std.testing.expectError(error.InvalidInstallRequest, bad_copy.validate(42, "docs"));
            }
            var split_request = command;
            split_request.successor = true;
            const split_body = try std.json.Stringify.valueAlloc(a, split_request, .{});
            defer a.free(split_body);
            try std.testing.expectError(error.InvalidInstallRequest, installStatement(installer, a, 42, "docs", split_body, deadline));
            var enabled = installer;
            enabled.successor = Receiver.receiveSplit;
            for ([_]u2{ 1, 2, 3 }) |flags| {
                var invalid = split_request;
                invalid.inspect = flags & 1 != 0;
                invalid.drain = flags & 2 != 0;
                const mixed = try std.json.Stringify.valueAlloc(a, invalid, .{});
                defer a.free(mixed);
                try std.testing.expectError(error.InvalidInstallRequest, installStatement(enabled, a, 42, "docs", mixed, deadline));
            }
            try std.testing.expectError(error.InvalidInstallRequest, installStatement(enabled, a, 41, "docs", split_body, deadline));
            try std.testing.expectError(error.Timeout, installStatement(enabled, a, 42, "docs", split_body, 0));
            try std.testing.expectEqual(1, receiver.calls);
            const reply = try installStatement(enabled, a, 42, "docs", split_body, deadline);
            try std.testing.expectEqual(2, receiver.calls);
            try std.testing.expectEqual(42, reply.successor.mounted.group);
            const encoded = try std.json.Stringify.valueAlloc(a, reply, .{});
            defer a.free(encoded);
            try std.testing.expect(encoded.len <= 1024);
            const parsed = try std.json.parseFromSlice(InstallationReply, a, encoded, .{});
            defer parsed.deinit();
            try std.testing.expectEqualDeep(reply, parsed.value);
            {
                var full = reply;
                const max = std.math.maxInt(u64);
                const route = &full.successor.mounted;
                route.group = max;
                route.shard = max;
                route.range = max;
                route.placement = .{ .node = max, .store = max, .replica = max, .version = max, .root = std.math.maxInt(u128) };
                route.quepaxa = .{ .epoch = max, .application = max, .roster = @splat(255) };
                full.successor.copy_predecessor = max - 1;
                full.successor.ack = .{ .term = 0, .index = max, .signature = @splat(255), .quepaxa = .{ .config = route.quepaxa.?, .index = max, .hash = @splat(255) } };
                const payload = try std.json.Stringify.valueAlloc(a, full, .{});
                defer a.free(payload);
                try std.testing.expect(payload.len > 1024 and payload.len <= contract.max_split_install_reply_bytes);
                const received = try std.json.parseFromSlice(InstallationReply, a, payload, .{});
                defer received.deinit();
                try std.testing.expectEqualDeep(full, received.value);
            }
            enabled.parent = Receiver.receiveParent;
            for ([_]bool{ false, true }) |retire| {
                var parent = command;
                parent.parent = if (retire) .restore_and_retire else .freeze;
                const input = try std.json.Stringify.valueAlloc(a, parent, .{});
                defer a.free(input);
                const before = receiver.calls;
                try std.testing.expectError(error.InvalidInstallRequest, installStatement(installer, a, 42, "docs", input, deadline));
                try std.testing.expectError(error.Timeout, installStatement(enabled, a, 42, "docs", input, 0));
                for (1..8) |flags| {
                    var invalid = parent;
                    invalid.inspect = flags & 1 != 0;
                    invalid.drain = flags & 2 != 0;
                    invalid.successor = flags & 4 != 0;
                    const mixed = try std.json.Stringify.valueAlloc(a, invalid, .{});
                    defer a.free(mixed);
                    try std.testing.expectError(error.InvalidInstallRequest, installStatement(enabled, a, 42, "docs", mixed, deadline));
                }
                try std.testing.expectEqual(before, receiver.calls);
                const result = try installStatement(enabled, a, 42, "docs", input, deadline);
                const wire = try std.json.Stringify.valueAlloc(a, result, .{});
                defer a.free(wire);
                try std.testing.expect(wire.len <= 1024);
                const response = try std.json.parseFromSlice(InstallationReply, a, wire, .{});
                defer response.deinit();
                const received = try response.value.parentReply(retire);
                if (retire) {
                    try std.testing.expectEqualDeep(result.retired, received.retired);
                } else {
                    try std.testing.expectEqual(std.math.maxInt(u128) - 1, @backingInt(received.frozen.progress.last));
                    try std.testing.expectEqualDeep(result.frozen, try FrozenWire.encode(received.frozen));
                    var mounted = received.frozen;
                    mounted.prefix_hash = @as([32]u8, @splat(255));
                    const payload = try std.json.Stringify.valueAlloc(a, try InstallationReply.frozenReply(mounted), .{});
                    defer a.free(payload);
                    try std.testing.expect(payload.len <= contract.max_split_install_reply_bytes);
                    const parsed_mounted = try std.json.parseFromSlice(InstallationReply, a, payload, .{});
                    defer parsed_mounted.deinit();
                    try std.testing.expectEqualDeep(mounted, (try parsed_mounted.value.parentReply(false)).frozen);
                    try std.testing.expectError(error.InvalidInstallRequest, parsed_mounted.value.parentReply(true));
                }
                try std.testing.expectError(error.InvalidInstallRequest, response.value.parentReply(!retire));
                try std.testing.expectError(error.InvalidInstallRequest, ack.parentReply(retire));
                try std.testing.expectError(error.InvalidInstallRequest, reply.parentReply(retire));
                receiver.wrong_reply = true;
                try std.testing.expectError(error.InvalidInstallRequest, installStatement(enabled, a, 42, "docs", input, deadline));
                receiver.wrong_reply = false;
                receiver.moved = true;
                defer receiver.moved = false;
                if (retire) {
                    try std.testing.expectError(error.InvalidInstallRequest, installStatement(enabled, a, 42, "docs", input, deadline));
                } else {
                    const moved = try installStatement(enabled, a, 42, "docs", input, deadline);
                    const bytes = try std.json.Stringify.valueAlloc(a, moved, .{});
                    defer a.free(bytes);
                    try std.testing.expect(bytes.len <= 1024);
                    const decoded = try std.json.parseFromSlice(InstallationReply, a, bytes, .{});
                    defer decoded.deinit();
                    try std.testing.expectEqualDeep(moved.moved, (try decoded.value.parentReply(false)).moved);
                    try std.testing.expectError(error.InvalidInstallRequest, decoded.value.parentReply(true));
                    const advanced = InstallationReply{ .advanced = .{ .owner = moved.moved, .sequence = std.math.maxInt(u64) } };
                    const raw = try std.json.Stringify.valueAlloc(a, advanced, .{});
                    defer a.free(raw);
                    try std.testing.expect(raw.len <= 1024);
                    const back = try std.json.parseFromSlice(InstallationReply, a, raw, .{});
                    defer back.deinit();
                    try std.testing.expectEqualDeep(advanced.advanced, (try back.value.parentReply(false)).advanced);
                    try std.testing.expectError(error.InvalidInstallRequest, back.value.parentReply(true));
                    const inspection = InstallationReply{ .owner = moved.moved };
                    try std.testing.expectError(error.InvalidInstallRequest, inspection.parentReply(false));
                    try std.testing.expectError(error.InvalidInstallRequest, inspection.parentReply(true));
                }
            }
        }

        test "distributed txn acknowledgement windows bind writes and rediscover an unavailable abort follower" {
            const manager = @import("../metadata/table_manager.zig");
            const Fixture = struct {
                tables: [1]manager.TableRecord,
                delivered: usize = 0,
                barrier: ?db_mod.types.SyncLevel = null,
                barrier_failure: ?anyerror = null,
                decision: ?TxnResolveRequest = null,
                lose_decision_reply: bool = false,
                hosted_proposal: bool = false,
                handoff: enum { timeout, saturated, unavailable_owner, conflicting, rejected, no_receipt, lost_follower, queue_full } = .timeout,
                submissions: usize = 0,
                offers: usize = 0,
                job: ?StatementRetirement = null,
                receipt_fault: enum { none, empty, wrong_roster, lost_then_empty } = .none,
                decision_fence: ?StatementFence = null,
                status_probes: usize = 0,
                followers: [2]?TxnResolveRequest = @splat(null),
                follower_waited: [2]usize = .{ 0, 0 },
                waited: usize = 0,
                abort_failure: ?anyerror = null,
                prepare_error: anyerror = error.TopologyChanged,
                persistent: bool = false,
                decisions: usize = 0,
                deliveries: usize = 0,

                fn snapshot(ptr: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{
                        .status = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .metrics = .{} },
                        .tables = self.tables[0..],
                        .ranges = @constCast((&[_]manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                            .{ .group_id = 7003, .table_id = 7, .start_key = "doc:m", .end_key = "doc:t" },
                            .{ .group_id = 7002, .table_id = 7, .start_key = "doc:t", .end_key = null },
                        })[0..]),
                        .stores = &.{},
                        .placement_intents = &.{},
                        .split_transitions = &.{},
                        .merge_transitions = &.{},
                    };
                }

                fn release(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}

                fn begin(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnBeginRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(usize, if (self.barrier == null) 2 else 3), req.participants.len);
                }

                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnPrepareRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const route = req.route_fence orelse return error.MissingTimeline;
                    try std.testing.expectEqualDeep(self.tables[0].statement_timeline, route.statement_timeline);
                    try std.testing.expectEqual(group, route.route.group_id);
                    if (self.hosted_proposal and group == 7001) self.decision_fence = route;
                    if (self.abort_failure != null and group == 7002) return self.prepare_error;
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.abort_failure) |failure| {
                        try std.testing.expect(req.status == .aborted);
                        try std.testing.expectEqualDeep(@as(db_mod.types.TxnId, @splat(8)), req.txn_id);
                        if (group == 7001) {
                            self.decisions += 1;
                            return;
                        }
                        try std.testing.expectEqual(7002, group);
                        try std.testing.expectEqual(7001, req.statement_abort_group);
                        try std.testing.expectEqual(1, self.decisions);
                        self.deliveries += 1;
                        if (self.deliveries == 1 or self.persistent) return failure;
                        return;
                    }
                    try std.testing.expect(req.status == .committed);
                    if (self.hosted_proposal) {
                        try std.testing.expectEqual(db_mod.types.SyncLevel.write, req.sync_level);
                        if (group == 7002) {
                            try std.testing.expect(req.decision_receipt == null);
                            try std.testing.expect(self.decision != null);
                            self.deliveries += 1;
                            if (self.handoff == .lost_follower) return error.RaftBatchWriteOutcomeUnknown;
                            return;
                        }
                        try std.testing.expectEqual(7001, group);
                        const slot = req.decision_receipt orelse return error.MissingDecisionReceipt;
                        try std.testing.expect(slot.* == null);
                        if (self.decision) |saved| {
                            // The replacement leader may only replay the
                            // original commit within the remaining budget.
                            try std.testing.expectEqual(@as(usize, @intFromBool(self.lose_decision_reply)), self.status_probes);
                            try std.testing.expect(req.admission_deadline_ns != null);
                            try std.testing.expectEqual(0, self.deliveries);
                            try std.testing.expectEqualDeep(saved.txn_id, req.txn_id);
                            try std.testing.expectEqual(saved.commit_version, req.commit_version);
                            try std.testing.expectEqual(saved.topology_epoch, req.topology_epoch);
                        }
                        self.decisions += 1;
                        self.decision = req;
                        if (self.lose_decision_reply and self.decisions == 1)
                            return error.RaftBatchWriteOutcomeUnknown;
                        if ((self.receipt_fault == .empty and self.decisions == 1) or
                            (self.receipt_fault == .lost_then_empty and self.decisions == 2)) return;
                        var logical: [16]u8 = undefined;
                        const wrong = self.receipt_fault == .wrong_roster and self.decisions == 1;
                        std.mem.writeInt(u128, &logical, if (wrong) 888 else 123, .big);
                        const roster: []const u64 = if (wrong) &.{ 7001, 7003 } else &.{ 7001, 7002 };
                        slot.* = DecisionReceipt.fromCommitted(self.decision_fence orelse return error.MissingTimeline, req.txn_id, req.commit_version, roster, logical);
                        return;
                    }
                    const level = self.barrier orelse return;
                    try std.testing.expectEqual(0, self.delivered);
                    if (group == 7002 or group == 7003) {
                        const follower = &self.followers[@intCast(group - 7002)];
                        try std.testing.expect(self.decision != null);
                        if (req.sync_level == .write) {
                            try std.testing.expect(follower.* == null);
                            follower.* = req;
                            self.deliveries += 1;
                            return;
                        }
                        if (self.deliveries != 2) return error.EnrichmentWaitTimeout;
                        var expected = follower.* orelse return error.EnrichmentWaitTimeout;
                        expected.sync_level = level;
                        expected.admission_deadline_ns = req.admission_deadline_ns;
                        if (req.delivered_route) |bound| try std.testing.expectEqual(group, bound.route.group_id);
                        expected.delivered_route = req.delivered_route;
                        try std.testing.expectEqualDeep(expected, req);
                        self.follower_waited[@intCast(group - 7002)] += 1;
                        // The first follower already has its .write receipt.
                        // Its derived work may lag even when the coordinator
                        // and every other participant are fully indexed.
                        if (group == 7002 and self.barrier_failure != null and self.barrier_failure.? == error.EnrichmentRetryInProgress)
                            return error.EnrichmentRetryInProgress;
                        return;
                    }
                    try std.testing.expectEqual(7001, group);
                    if (req.sync_level == .write) {
                        try std.testing.expect(self.decision == null);
                        self.decision = req;
                        // The durable coordinator applied the write before the
                        // reply was lost. No projection has been checked yet.
                        if (self.lose_decision_reply) return error.RaftBatchWriteOutcomeUnknown;
                        return;
                    }
                    // Deterministic dependency on a follower with no
                    // parallel executor. A premature wait would time out.
                    if (self.deliveries != 2) return error.EnrichmentWaitTimeout;
                    var expected = self.decision.?;
                    expected.sync_level = level;
                    expected.admission_deadline_ns = req.admission_deadline_ns;
                    if (req.delivered_route) |bound| try std.testing.expectEqual(group, bound.route.group_id);
                    expected.delivered_route = req.delivered_route;
                    try std.testing.expectEqualDeep(expected, req);
                    self.waited += 1;
                    if (self.barrier_failure) |failure| {
                        if (failure == error.EnrichmentRetryInProgress) return;
                        if (failure == error.LeaderUnavailable and self.waited > 1) return;
                        return failure;
                    }
                }

                fn resolveUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, table: []const u8, req: TxnResolveRequest, deadline: u64, cancellation: db_mod.types.CancellationToken) !void {
                    try std.testing.expect(deadline > platform_time.monotonicNs());
                    try cancellation.check();
                    try resolve(ptr, alloc, group, table, req);
                }

                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }

                fn statusUntil(ptr: *anyopaque, _: std.mem.Allocator, group: u64, table: []const u8, id: db_mod.types.TxnId, deadline: u64) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (!self.lose_decision_reply) return .pending;
                    try std.testing.expect(deadline > platform_time.monotonicNs());
                    try std.testing.expectEqual(7001, group);
                    try std.testing.expectEqualStrings("docs", table);
                    try std.testing.expectEqualDeep(self.decision.?.txn_id, id);
                    try std.testing.expectEqual(0, self.deliveries);
                    self.status_probes += 1;
                    if (self.receipt_fault == .lost_then_empty) return .pending;
                    return .committed;
                }

                fn legacy(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnAcknowledgeRequest) !void {
                    return error.UnexpectedLegacyAck;
                }

                fn submit(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: StatementFence, _: [16]u8, _: u64, groups: []const u64, _: u64, _: db_mod.types.CancellationToken) !u128 {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualSlices(u64, &.{ 7001, 7002 }, groups);
                    try std.testing.expect(self.decisions == 1 and self.deliveries == 0);
                    self.submissions += 1;
                    return switch (self.handoff) {
                        .saturated => error.ResourceBudgetExceeded,
                        .unavailable_owner => error.ReadUnavailable,
                        .conflicting => 124,
                        .rejected => error.InvalidTimelineDecision,
                        else => error.Timeout,
                    };
                }

                fn unavailable(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: StatementFence, _: [16]u8, _: u64, _: []const u64, _: u64, _: db_mod.types.CancellationToken) !u128 {
                    return error.ReadUnavailable;
                }

                fn retire(ptr: *anyopaque, work: *const StatementRetirement) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(self.deliveries == 1 and self.delivered == 0);
                    try std.testing.expectEqualDeep(self.decision.?.txn_id, work.txn_id);
                    try std.testing.expectEqualSlices(u64, &.{ 7001, 7002 }, work.groups[0..work.count]);
                    self.offers += 1;
                    if (self.handoff == .queue_full) return error.ResourceBudgetExceeded;
                    self.job = work.*;
                }

                fn complete(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnAcknowledgeManyRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.barrier != null) {
                        try std.testing.expect(self.waited != 0);
                        try std.testing.expectEqual([2]usize{ 1, 1 }, self.follower_waited);
                        try std.testing.expect(self.delivered < 4);
                        try std.testing.expectEqual(self.delivered == 0 or self.delivered == 3, group == 7001);
                        try std.testing.expectEqual(@as(usize, if (self.delivered == 0) 1 else 3), req.participants.len);
                        self.delivered += 1;
                        return;
                    }
                    try std.testing.expect(self.delivered < 3);
                    try std.testing.expectEqual(@as(u64, if (self.delivered == 1) 7002 else 7001), group);
                    try std.testing.expectEqual(@as(usize, if (self.delivered == 0) 1 else 2), req.participants.len);
                    self.delivered += 1;
                }
            };
            var fixture = Fixture{ .tables = .{.{ .table_id = 7, .name = "docs", .placement_role = "data", .statement_timeline = try manager.TableRecord.StatementTimeline.derive(@splat('1'), 7, 1) }} };
            const source = table_catalog.CatalogSource{ .ptr = &fixture, .vtable = &.{ .admin_snapshot = Fixture.snapshot, .free_admin_snapshot = Fixture.release } };
            const worker = ParticipantWorker{ .ptr = &fixture, .vtable = &.{ .begin_group = Fixture.begin, .prepare_group = Fixture.prepare, .resolve_group = Fixture.resolve, .resolve_group_until = Fixture.resolveUntil, .status_group = Fixture.status, .status_group_until = Fixture.statusUntil, .acknowledge_group = Fixture.legacy, .acknowledge_many_group = Fixture.complete } };
            const outcome = try executeMultiTableCommitWithOptions(std.testing.allocator, source, worker, @splat(7), 10_000, 10_001, &.{.{
                .table_name = "docs",
                .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } },
            }}, .write, null, .{ .report_post_commit_failure = true });
            try std.testing.expect(outcome == .committed);
            try std.testing.expectEqual(3, fixture.delivered);
            // Hosted public proposals have a reply slot but no local
            // handoff callback. Exercise both first delivery and an
            // immediate committed status after reply loss.
            for ([_]struct { lost: bool = false, fault: @FieldType(Fixture, "receipt_fault") = .none, resolves: usize }{
                .{ .resolves = 1 },
                .{ .lost = true, .resolves = 2 },
                .{ .fault = .empty, .resolves = 2 },
                .{ .fault = .wrong_roster, .resolves = 2 },
                .{ .lost = true, .fault = .lost_then_empty, .resolves = 3 },
            }) |scenario| {
                const lost = scenario.lost;
                fixture = .{ .tables = fixture.tables, .hosted_proposal = true, .lose_decision_reply = lost, .receipt_fault = scenario.fault };
                var receipt: ?db_mod.types.StatementMinimum = null;
                const result = try executeMultiTableCommitWithOptions(std.testing.allocator, source, worker, @splat(7), 10_000, 10_001, &.{.{
                    .table_name = "docs",
                    .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } },
                }}, .propose, null, .{ .report_post_commit_failure = false, .completion_context = .{ .batch_decision = &receipt } });
                try std.testing.expect(result == .committed);
                try std.testing.expect(!result.committed.visibility_pending and !result.committed.propagation_pending);
                try std.testing.expectEqual(scenario.resolves, fixture.decisions);
                try std.testing.expectEqual(@as(usize, @intFromBool(lost)), fixture.status_probes);
                try std.testing.expectEqual(1, fixture.deliveries);
                try std.testing.expectEqual(3, fixture.delivered);
                const floor = receipt orelse return error.MissingDecisionReceipt;
                try std.testing.expectEqual(@as(u128, 123), floor.instant);
                try std.testing.expectEqualDeep(fixture.tables[0].statement_timeline.?.lineage, floor.lineage);
                const token = try @import("antfly_local_sources").api_query_contract.encodeStatementRevision(std.testing.allocator, "docs", floor);
                defer std.testing.allocator.free(token);
                try std.testing.expect(std.mem.startsWith(u8, token, "rev3_"));
            }
            // A failed handoff never authorizes skipping a follower. After
            // confirmed delivery, a queued seal owns a copy of the roster.
            for ([_]@FieldType(Fixture, "handoff"){ .timeout, .saturated, .unavailable_owner, .conflicting, .rejected, .no_receipt, .lost_follower, .queue_full }) |mode| {
                fixture = .{
                    .tables = fixture.tables,
                    .hosted_proposal = true,
                    .handoff = mode,
                    .receipt_fault = if (mode == .no_receipt) .wrong_roster else .none,
                };
                var receipt: ?db_mod.types.StatementMinimum = null;
                const result = try executeMultiTableCommitWithOptions(std.testing.allocator, source, worker, @splat(7), 10_000, 10_001, &.{.{
                    .table_name = "docs",
                    .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } },
                }}, .propose, null, .{
                    .report_post_commit_failure = false,
                    .completion_context = .{ .batch_decision = &receipt },
                    .decision_handoff = .{ .ptr = &fixture, .submit = Fixture.submit, .observe = Fixture.unavailable },
                    .statement_retirement = .{ .ptr = &fixture, .submit = Fixture.retire },
                });
                try std.testing.expect(result == .committed);
                try std.testing.expectEqual(mode == .lost_follower, result.committed.propagation_pending);
                try std.testing.expectEqual(mode == .no_receipt, receipt == null);
                if (receipt) |floor| try std.testing.expectEqual(@as(u128, 123), floor.instant);
                try std.testing.expectEqual(1, fixture.submissions);
                try std.testing.expectEqual(1, fixture.deliveries);
                const queued = mode == .timeout or mode == .saturated or mode == .unavailable_owner;
                try std.testing.expectEqual(@as(usize, @intFromBool(queued or mode == .queue_full)), fixture.offers);
                try std.testing.expectEqual(queued, fixture.job != null);
                if (fixture.job) |*job| {
                    try std.testing.expectEqual(0, fixture.delivered);
                    try job.run(std.testing.allocator, worker, null, std.math.maxInt(u64), .none);
                }
                try std.testing.expectEqual(@as(usize, if (mode == .lost_follower) 0 else 3), fixture.delivered);
            }
            for ([_]db_mod.types.SyncLevel{ .full_index, .enrichments, .full_text }) |level| {
                // A status probe proves durability only. The final barrier
                // receipts must decide visibility identically in both cases.
                for ([_]bool{ false, true }) |lost| {
                    for ([_]?anyerror{ null, error.EnrichmentRetryInProgress, error.LeaderUnavailable, error.EnrichmentWorkerFailed, error.RaftBatchWriteOutcomeUnknown }) |fault| {
                        fixture = .{ .tables = fixture.tables, .barrier = level, .barrier_failure = fault, .lose_decision_reply = lost };
                        const result = try executeMultiTableCommitWithOptions(std.testing.allocator, source, worker, @splat(7), 10_000, 10_001, &.{.{
                            .table_name = "docs",
                            .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:n", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } },
                        }}, level, null, .{ .report_post_commit_failure = false });
                        try std.testing.expect(result == .committed);
                        try std.testing.expectEqual(@as(usize, @intFromBool(lost)), fixture.status_probes);
                        try std.testing.expect(!result.committed.propagation_pending);
                        const repair = fault != null and fault.? == error.EnrichmentWorkerFailed;
                        const pending = fault != null and (fault.? == error.RaftBatchWriteOutcomeUnknown or fault.? == error.EnrichmentRetryInProgress);
                        const retry = fault != null and fault.? == error.LeaderUnavailable;
                        try std.testing.expectEqual(repair, result.committed.visibility_repair_required);
                        try std.testing.expectEqual(pending, result.committed.visibility_retry_pending);
                        try std.testing.expectEqual(pending or repair, result.committed.visibility_pending);
                        try std.testing.expectEqual(@as(usize, if (retry) 2 else 1), fixture.waited);
                        try std.testing.expectEqual(2, fixture.deliveries);
                        try std.testing.expectEqual([2]usize{ 1, 1 }, fixture.follower_waited);
                        try std.testing.expectEqual(4, fixture.delivered);
                    }
                }
            }
            // Cancellation and deadline expiry after commit only affect
            // projection. A missing participant receipt remains a delivery
            // failure, and a confirmed receipt remains acknowledged.
            const owners = [_]ParticipantTxn{
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 1 },
                .{ .table_name = "docs", .group_id = 7002, .topology_epoch = 1 },
                .{ .table_name = "docs", .group_id = 7003, .topology_epoch = 1 },
            };
            var stopped = std.atomic.Value(bool).init(true);
            const prior_decision = fixture.decision.?;
            const waits = fixture.waited;
            for ([_]ExecuteOptions{
                .{ .post_commit_cancellation = .fromAtomic(&stopped), .fanout_io = std.testing.io },
                .{ .external_deadline_ns = 1 },
            }) |budget| {
                var receipts = [_]ParticipantFanoutSlot{
                    .{},
                    .{ .acknowledgement_ready = true },
                    .{ .err = error.LeaderUnavailable, .propagation_pending = true },
                };
                runTerminalFanout(.project, worker, &owners, prior_decision.txn_id, prior_decision.commit_version, .full_index, &receipts, budget, null);
                try std.testing.expectEqual(error.CommitVisibilityNotSatisfied, receipts[0].err.?);
                try std.testing.expectEqual(error.CommitVisibilityNotSatisfied, receipts[1].err.?);
                try std.testing.expect(receipts[1].acknowledgement_ready);
                try std.testing.expectEqual(error.LeaderUnavailable, receipts[2].err.?);
                try std.testing.expect(receipts[2].propagation_pending);
                try std.testing.expectEqual(waits, fixture.waited);
            }
            for ([_]anyerror{ error.LeaderUnavailable, error.GroupLeaderUnavailable, error.RaftBatchWriteOutcomeUnknown }) |failure| {
                fixture = .{ .tables = fixture.tables, .abort_failure = failure };
                const expected: anyerror = if (failure == error.RaftBatchWriteOutcomeUnknown) error.TransactionPrepareAbortedUnavailable else error.TopologyChanged;
                try std.testing.expectError(expected, executeMultiTableCommitWithOptions(std.testing.allocator, source, worker, @splat(8), 10_000, 10_001, &.{.{
                    .table_name = "docs",
                    .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } },
                }}, .write, null, .{ .report_post_commit_failure = true }));
                try std.testing.expectEqual(1, fixture.decisions);
                const unknown = failure == error.RaftBatchWriteOutcomeUnknown;
                try std.testing.expectEqual(@as(usize, if (unknown) 1 else 2), fixture.deliveries);
                try std.testing.expectEqual(@as(usize, if (unknown) 0 else 3), fixture.delivered);
            }
            // A confirmed coordinator abort does not remove a tardy
            // participant's intents. No fresh stateless transaction may
            // race that participant when abort delivery is incomplete.
            for ([_]anyerror{ error.RowPolicyDenied, error.TopologyChanged, error.IntentConflict, error.VersionConflict, error.RaftBatchWriteOutcomeUnknown, error.UnknownGroup, error.ClientShuttingDown }) |cause| {
                fixture = .{ .tables = fixture.tables, .abort_failure = error.LeaderUnavailable, .persistent = true, .prepare_error = cause };
                const expected: anyerror = if (cause == error.RowPolicyDenied) error.TransactionPrepareAbortedRowPolicyDenied else error.TransactionPrepareAbortedUnavailable;
                try std.testing.expectError(expected, executeMultiTableCommitWithOptions(std.testing.allocator, source, worker, @splat(8), 10_000, 10_001, &.{.{
                    .table_name = "docs",
                    .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } },
                }}, .write, null, .{ .report_post_commit_failure = true }));
                try std.testing.expectEqual(1, fixture.decisions);
                try std.testing.expectEqual(2, fixture.deliveries);
                try std.testing.expectEqual(0, fixture.delivered);
            }
        }

        test "distributed txn acknowledgement windows preserve the abort routing hint only for ordinary aborts" {
            const a = std.testing.allocator;
            var request = TxnResolveRequest{ .txn_id = @splat(41), .status = .aborted, .commit_version = 25, .statement_abort_group = 21 };
            const payload = try encodeTxnResolveRequest(a, request);
            defer a.free(payload);
            const recovered = try parseTxnResolveRequest(a, payload);
            try std.testing.expectEqual(21, recovered.statement_abort_group);
            request.status = .committed;
            try std.testing.expectError(error.InvalidTxnRequest, encodeTxnResolveRequest(a, request));
            request.statement_abort_group = 0;
            const legacy = try encodeTxnResolveRequest(a, request);
            defer a.free(legacy);
            try std.testing.expect(std.mem.indexOf(u8, legacy, "statement_abort_group") == null);
            try std.testing.expectEqual(0, (try parseTxnResolveRequest(a, legacy)).statement_abort_group);
        }

        test "distributed txn acknowledgement windows drain followers before projection and sealing" {
            const Mode = enum { parallel, refused, serial, ambiguous };
            const Fixture = struct {
                io: std.Io,
                mode: Mode,
                held: std.Io.Event = .unset,
                reached: std.Io.Event = .unset,
                active: std.atomic.Value(u8) = .init(0),
                peak: std.atomic.Value(u8) = .init(0),
                finished: std.atomic.Value(u8) = .init(0),
                writes: [5]std.atomic.Value(u8) = @splat(.init(0)),
                projections: [5]std.atomic.Value(u8) = @splat(.init(0)),
                sealed: std.atomic.Value(bool) = .init(false),
                retired: std.atomic.Value(u8) = .init(0),

                fn resolve(raw: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const active = self.active.fetchAdd(1, .acq_rel) + 1;
                    defer _ = self.active.fetchSub(1, .acq_rel);
                    _ = self.peak.fetchMax(active, .monotonic);
                    try std.testing.expect(req.status == .committed and req.commit_version == 100);
                    if (req.sync_level == .full_index) {
                        try std.testing.expectEqual(self.mode != .ambiguous, req.delivered_route != null);
                        if (req.delivered_route) |bound| try std.testing.expectEqual(group, bound.route.group_id);
                        try std.testing.expectEqual(4, self.finished.load(.acquire));
                        _ = self.projections[group - 1].fetchAdd(1, .release);
                        return;
                    }
                    try std.testing.expect(req.sync_level == .write and group != 1);
                    const prior = self.writes[group - 1].fetchAdd(1, .acq_rel);
                    if (self.mode == .parallel) {
                        // At width two, group 4 can release group 2 only if
                        // the lane that finished group 3 starts another job.
                        const bound: std.Io.Timeout = .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } };
                        if (group == 2) {
                            self.held.set(self.io);
                            try self.reached.waitTimeout(self.io, bound);
                        }
                        if (group == 4) {
                            try self.held.waitTimeout(self.io, bound);
                            self.reached.set(self.io);
                        }
                    }
                    if (group == 5 and self.mode != .ambiguous) {
                        if (prior == 0) return error.LeaderUnavailable;
                        // Rediscovery runs after the joined first pass.
                        try std.testing.expectEqual(3, self.finished.load(.acquire));
                        try std.testing.expectEqual(1, active);
                    }
                    _ = self.finished.fetchAdd(1, .release);
                    if (group == 5 and self.mode == .ambiguous) return error.RaftBatchWriteOutcomeUnknown;
                }

                fn acknowledge(raw: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnAcknowledgeManyRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try std.testing.expectEqual(0, self.active.load(.acquire));
                    if (req.participants.len == 1) {
                        try std.testing.expectEqual(1, group);
                        for (&self.projections) |*count| try std.testing.expectEqual(1, count.load(.acquire));
                        try std.testing.expect(!self.sealed.swap(true, .acq_rel));
                        return;
                    }
                    try std.testing.expect(self.sealed.load(.acquire));
                    try std.testing.expectEqual(5, req.participants.len);
                    const prior = self.retired.fetchAdd(1, .acq_rel);
                    if (group == 1) try std.testing.expectEqual(4, prior);
                }
            };

            const CoverTimeline = @typeInfo(@FieldType(StatementFence, "statement_timeline")).optional.child;
            var members: [5]ParticipantTxn = undefined;
            for (&members, 1..) |*member, gid| member.* = .{
                .table_name = "docs",
                .group_id = gid,
                .topology_epoch = 1,
                .route_fence = .{
                    .metadata_group_id = 1,
                    .metadata_incarnation = @as([32]u8, @splat('a')),
                    .catalog_revision = 2,
                    .table_id = 3,
                    .topology_epoch = 1,
                    .statement_timeline = try CoverTimeline.derive(@splat('a'), 3, 1),
                    .route = .{ .group_id = gid, .range_id = gid, .identity_namespace = .{ .table_id = 3, .shard_id = gid, .range_id = gid } },
                },
            };
            // A projection hint cannot cross a peer or survive recovery.
            const alloc = std.testing.allocator;
            var local = members[0].commitRequest(@splat(1), 100, .full_index, false);
            const plain = try encodeTxnResolveRequest(alloc, local);
            defer alloc.free(plain);
            local.delivered_route = &members[0].route_fence.?;
            const transport = try encodeTxnResolveRequest(alloc, local);
            defer alloc.free(transport);
            try std.testing.expectEqualStrings(plain, transport);
            try std.testing.expect((try parseTxnResolveRequest(alloc, transport)).delivered_route == null);
            for ([_]Mode{ .parallel, .refused, .serial, .ambiguous }) |mode| {
                var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = if (mode == .refused) .nothing else .limited(1) });
                defer threaded.deinit();
                var fixture = Fixture{ .io = threaded.io(), .mode = mode };
                const worker: ParticipantWorker = .{ .ptr = &fixture, .vtable = &.{
                    .begin_group = undefined,
                    .prepare_group = undefined,
                    .resolve_group = Fixture.resolve,
                    .status_group = undefined,
                    .acknowledge_many_group = Fixture.acknowledge,
                } };
                var slots: [5]ParticipantFanoutSlot = undefined;
                var telemetry: CommitTelemetry.Commit = .{};
                runResolveFollowerFanout(worker, @splat(1), 100, &members, &.{ "1", "2", "3", "4", "5" }, .write, false, .full_index, &slots, .{
                    .fanout_io = if (mode == .serial) null else fixture.io,
                    .max_parallel_participants = 2,
                }, &telemetry);
                try std.testing.expectEqual(0, fixture.active.load(.acquire));
                try std.testing.expect(fixture.peak.load(.acquire) <= 2);
                if (mode == .parallel) try std.testing.expectEqual(2, fixture.peak.load(.acquire));
                if (mode == .refused or mode == .serial) try std.testing.expectEqual(1, fixture.peak.load(.acquire));
                try std.testing.expectEqual(mode == .parallel, fixture.reached.isSet());
                try std.testing.expectEqual(mode != .ambiguous, fixture.sealed.load(.acquire));
                try std.testing.expectEqual(@as(u8, if (mode == .ambiguous) 0 else 5), fixture.retired.load(.acquire));
                for (&slots, 0..) |*slot, i| {
                    const missing = i == 4 and mode == .ambiguous;
                    const writes: u8 = if (i == 0) 0 else if (i == 4 and !missing) 2 else 1;
                    try std.testing.expectEqual(writes, fixture.writes[i].load(.acquire));
                    try std.testing.expectEqual(@as(u8, @intFromBool(!missing)), fixture.projections[i].load(.acquire));
                    try std.testing.expectEqual(i != 0 and !missing, slot.acknowledgement_ready);
                    try std.testing.expectEqual(missing, slot.propagation_pending);
                    if (missing) {
                        try std.testing.expectEqual(@as(?anyerror, error.RaftBatchWriteOutcomeUnknown), slot.err);
                        try std.testing.expectEqual(@as(?anyerror, error.IncompleteDelivery), slot.acknowledgement_err);
                    } else try std.testing.expect(slot.err == null and slot.acknowledgement_err == null);
                }
                try std.testing.expect(telemetry.delivery_tail != null);
            }
        }

        test "distributed txn acknowledgement windows project delivered owners beyond a stalled lane" {
            const Fixture = struct {
                io: std.Io,
                hold: bool,
                calls: [6]std.atomic.Value(u8) = @splat(.init(0)),
                running: std.atomic.Value(u8) = .init(0),
                peak: std.atomic.Value(u8) = .init(0),
                arrived: std.Io.Event = .unset,
                resumed: std.Io.Event = .unset,

                fn resolve(raw: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const active = self.running.fetchAdd(1, .acq_rel) + 1;
                    defer _ = self.running.fetchSub(1, .acq_rel);
                    _ = self.peak.fetchMax(active, .monotonic);
                    _ = self.calls[group - 1].fetchAdd(1, .monotonic);
                    try std.testing.expect(req.sync_level == .full_index and req.status == .committed and req.commit_version == 100);
                    if (!self.hold) return;
                    const bound: std.Io.Timeout = .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } };
                    if (group == 1) {
                        self.arrived.set(self.io);
                        try self.resumed.waitTimeout(self.io, bound);
                    }
                    if (group == 3) {
                        try self.arrived.waitTimeout(self.io, bound);
                        self.resumed.set(self.io);
                    }
                }
            };
            for ([_]bool{ true, false }) |available| {
                var threaded = std.Io.Threaded.init(std.testing.allocator, .{
                    .concurrent_limit = if (available) .limited(1) else .nothing,
                });
                defer threaded.deinit();
                var f = Fixture{ .io = threaded.io(), .hold = available };
                const worker: ParticipantWorker = .{ .ptr = &f, .vtable = &.{
                    .begin_group = undefined,
                    .prepare_group = undefined,
                    .resolve_group = Fixture.resolve,
                    .status_group = undefined,
                } };
                var owners: [6]ParticipantTxn = undefined;
                for (&owners, 1..) |*owner, group| owner.* = .{ .table_name = "docs", .group_id = group, .topology_epoch = 1 };
                var receipts: [6]ParticipantFanoutSlot = @splat(.{ .acknowledgement_ready = true });
                receipts[0] = .{};
                receipts[3] = .{ .propagation_pending = true, .err = error.LeaderUnavailable };
                receipts[4] = .{};
                var telemetry = CommitTelemetry.Commit{};
                runTerminalFanout(.project, worker, &owners, @splat(1), 100, .full_index, &receipts, .{
                    .fanout_io = f.io,
                    .max_parallel_participants = 2,
                }, &telemetry);
                for (&f.calls, &receipts, 0..) |*calls, *receipt, i| {
                    const expected = i != 3 and i != 4;
                    try std.testing.expectEqual(@as(u8, @intFromBool(expected)), calls.load(.acquire));
                    try std.testing.expectEqual(expected, receipt.delivery != null);
                    if (expected) try std.testing.expect(receipt.err == null);
                }
                try std.testing.expect(receipts[3].err.? == error.LeaderUnavailable and receipts[3].propagation_pending);
                try std.testing.expectEqual(@as(u8, if (available) 2 else 1), f.peak.load(.acquire));
                try std.testing.expectEqual(0, f.running.load(.acquire));
                try std.testing.expectEqual(available, f.resumed.isSet());
                try std.testing.expect(telemetry.delivery_tail != null);
            }
        }

        test "distributed txn acknowledgement windows keep terminal lease checks on the submitting task" {
            const Mode = enum { parallel, check_only, expire_on_join };
            const Token = db_mod.types.CancellationToken;
            const Fixture = struct {
                io: std.Io,
                mode: Mode,
                caller: std.Thread.Id,
                deadline: u64,
                off_task: std.atomic.Value(bool) = .init(false),
                checks: std.atomic.Value(usize) = .init(0),
                probes: std.atomic.Value(usize) = .init(0),
                writes: std.atomic.Value(u8) = .init(0),
                projections: std.atomic.Value(u8) = .init(0),
                released: std.Io.Event = .unset,

                fn checkpoint(ptr: *const anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
                    _ = self.checks.fetchAdd(1, .monotonic);
                    if (std.Thread.getCurrentId() != self.caller) {
                        self.off_task.store(true, .release);
                        return error.Canceled;
                    }
                    // A successful probe does not guarantee a renewed lease.
                    if (self.mode == .expire_on_join and self.projections.load(.acquire) == 3) return error.DeadlineExceeded;
                }

                fn probe(ptr: *const anyopaque) bool {
                    const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
                    _ = self.probes.fetchAdd(1, .monotonic);
                    return false;
                }

                fn resolve(raw: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnResolveRequest, cancel: Token) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try cancel.check();
                    try std.testing.expectEqual(self.deadline, req.admission_deadline_ns.?);
                    if (self.mode == .check_only) {
                        try std.testing.expect(std.Thread.getCurrentId() == self.caller and cancel.check_fn != null);
                    } else try std.testing.expect(cancel.check_fn == null and cancel.is_cancelled_fn != null);
                    if (req.sync_level == .write) {
                        if (self.mode != .check_only) {
                            const bound: std.Io.Timeout = .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } };
                            if (group == 2) try self.released.waitTimeout(self.io, bound);
                            if (group == 3) self.released.set(self.io);
                        }
                        _ = self.writes.fetchAdd(1, .release);
                        return;
                    }
                    try std.testing.expectEqual(.full_index, req.sync_level);
                    try std.testing.expectEqual(2, self.writes.load(.acquire));
                    _ = self.projections.fetchAdd(1, .release);
                    if (self.mode == .expire_on_join and group == 3) return error.EnrichmentWorkerFailed;
                }

                fn until(raw: *anyopaque, alloc: std.mem.Allocator, group: u64, table: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancel: Token) !void {
                    try std.testing.expectEqual(req.admission_deadline_ns.?, deadline_ns);
                    return resolve(raw, alloc, group, table, req, cancel);
                }
            };
            var members: [3]ParticipantTxn = undefined;
            for (&members, 1..) |*owner, group| owner.* = .{ .table_name = "docs", .group_id = group, .topology_epoch = 1 };
            for ([_]Mode{ .parallel, .check_only, .expire_on_join }) |mode| {
                var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(1) });
                defer threaded.deinit();
                var fixture = Fixture{
                    .io = threaded.io(),
                    .mode = mode,
                    .caller = std.Thread.getCurrentId(),
                    .deadline = platform_time.monotonicNs() +| 10 * std.time.ns_per_s,
                };
                const context: @import("antfly_local_sources").api_operation.RequestContext = .{
                    .deadline_ns = fixture.deadline,
                    .cancellation = .{ .ptr = &fixture, .check_fn = Fixture.checkpoint, .is_cancelled_fn = if (mode == .check_only) null else Fixture.probe },
                };
                const options = ExecuteOptions{
                    .completion_context = context,
                    .post_commit_cancellation = terminalCancellation(&context),
                    .fanout_io = fixture.io,
                    .max_parallel_participants = 2,
                };
                try std.testing.expect(!options.post_commit_cancellation.isCancelled());
                try std.testing.expectEqual(0, fixture.checks.load(.acquire));
                var unbounded = context;
                unbounded.deadline_ns = null;
                try std.testing.expect(!terminalCancellation(&unbounded).isCancelled());
                var expired = context;
                expired.deadline_ns = 1;
                try std.testing.expect(terminalCancellation(&expired).isCancelled());
                try std.testing.expectEqual(0, fixture.checks.load(.acquire));
                const worker: ParticipantWorker = .{ .ptr = &fixture, .vtable = &.{
                    .begin_group = undefined,
                    .prepare_group = undefined,
                    .resolve_group = undefined,
                    .status_group = undefined,
                    .resolve_group_with_cancellation = Fixture.resolve,
                    .resolve_group_until = Fixture.until,
                } };
                var slots: [3]ParticipantFanoutSlot = @splat(.{});
                runTerminalFanout(.{ .deliver = .{ .deadline_ns = fixture.deadline, .resume_committed = false } }, worker, members[1..], @splat(1), 100, .write, slots[1..], options, null);
                try std.testing.expectEqual(2, fixture.writes.load(.acquire));
                runTerminalFanout(.project, worker, &members, @splat(1), 100, .full_index, &slots, options, null);
                try std.testing.expectEqual(3, fixture.projections.load(.acquire));
                try std.testing.expect(!fixture.off_task.load(.acquire));
                try std.testing.expect(fixture.checks.load(.acquire) >= 4);
                if (mode != .check_only) try std.testing.expect(fixture.probes.load(.acquire) >= 5);
                for (slots, 0..) |slot, i| {
                    try std.testing.expectEqual(i != 0, slot.acknowledgement_ready);
                    try std.testing.expect(!slot.propagation_pending);
                    try std.testing.expectEqual(mode == .expire_on_join and i != 2, slot.projection_pending_after_delivery);
                    const expected: ?anyerror = if (mode != .expire_on_join) null else if (i == 2) error.EnrichmentWorkerFailed else error.CommitVisibilityNotSatisfied;
                    try std.testing.expectEqual(expected, slot.err);
                }
            }
            // The combined legacy path may lose its lease after delivery.
            // Keep the receipt without granting asynchronous retirement.
            const delivery: TerminalPass = .{ .deliver = .{ .deadline_ns = null, .resume_committed = false } };
            var combined = [_]ParticipantFanoutSlot{ .{ .acknowledgement_ready = true }, .{} };
            delivery.interrupted(&combined, .full_index, error.DeadlineExceeded);
            try std.testing.expect(combined[0].acknowledgement_ready and !combined[0].propagation_pending);
            try std.testing.expectEqual(error.CommitVisibilityNotSatisfied, combined[0].err.?);
            try std.testing.expect(!combined[0].projection_pending_after_delivery);
            try std.testing.expect(!combined[1].acknowledgement_ready and combined[1].propagation_pending);
            try std.testing.expectEqual(error.DeadlineExceeded, combined[1].err.?);
        }

        test "distributed txn acknowledgement windows join owner checks before BEGIN" {
            const manager = @import("../metadata/table_manager.zig");
            const owners = @import("history_owner_operations.zig");
            const admission = @import("completion_admission.zig");
            const Fixture = struct {
                generation: *table_catalog.RoutingGeneration,
                io: std.Io,
                parallel: bool,
                fail: bool,
                arrived: std.atomic.Value(u8) = .init(0),
                paired: std.Io.Event = .unset,
                done: [2]bool = @splat(false),

                fn acquire(ptr: *anyopaque, _: table_catalog.RoutingBudget, authoritative: bool) !*table_catalog.RoutingGeneration {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(authoritative);
                    self.generation.retain();
                    return self.generation;
                }
                fn admin(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.TestUnexpectedResult;
                }
                fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
                fn read(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata_api.CatalogRouteFence, table: []const u8, _: owners.Request, context: @import("antfly_local_sources").api_operation.RequestContext) !owners.Reply {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const index: usize = @intCast(fence.route.group_id - 71);
                    const name = try a.dupe(u8, table);
                    defer a.free(name);
                    try std.testing.expect(context.deadline_ns != null);
                    if (self.parallel) {
                        if (self.arrived.fetchAdd(1, .acq_rel) == 1) self.paired.set(self.io);
                        try self.paired.waitTimeout(self.io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
                    } else if (index == 1) try std.testing.expect(self.done[0]);
                    try std.testing.expectEqualStrings("docs", name);
                    self.done[index] = true;
                    if (self.fail) return if (index == 0) error.TopologyChanged else error.ConnectionRefused;
                    return error.ChangefeedCapabilityUnsupported;
                }
            };
            var tables = [_]manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
            var ranges = [_]manager.RangeRecord{
                .{ .table_id = 7, .group_id = 71, .range_id = 1, .start_key = "", .end_key = "m" },
                .{ .table_id = 7, .group_id = 72, .range_id = 2, .start_key = "m" },
            };
            var snapshot: metadata_api.CatalogRoutingSnapshot = .{ .tables = &tables, .ranges = &ranges, .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 9 };
            snapshot.change_token = metadata_api.CatalogRoutingChangeToken.fromSnapshot(snapshot);
            const g = try table_catalog.RoutingGeneration.create(std.testing.allocator, snapshot, .{});
            defer g.release();
            const epoch = (try g.indexed.tableRoutingView("docs", .{})).topology_epoch;
            const inputs = [_]admission.Input{
                .{ .table_name = "docs", .group_id = 71, .topology_epoch = epoch, .intent = .{} },
                .{ .table_name = "docs", .group_id = 72, .topology_epoch = epoch, .intent = .{} },
            };
            var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(2) });
            defer threaded.deinit();
            for ([_]bool{ false, true }) |parallel| {
                for ([_]bool{ false, true }) |fail| {
                    var fixture: Fixture = .{ .generation = g, .io = threaded.io(), .parallel = parallel, .fail = fail };
                    const coordinator: admission.Coordinator = .{
                        .owners = .{ .ptr = &fixture, .read_fn = Fixture.read },
                        .owner_io = if (parallel) fixture.io else null,
                        .recovery = .{
                            .catalog = .{ .ptr = &fixture, .vtable = &.{ .acquire_routing_generation = Fixture.acquire, .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free } },
                            .decisions = undefined,
                            .resolutions = undefined,
                            .publications = undefined,
                            .participants = undefined,
                        },
                    };
                    // No decision or recovery callbacks are installed here.
                    // An expired discovery must return before dispatch.
                    const expired = @import("antfly_local_sources").api_operation.RequestContext{ .deadline_ns = 1 };
                    try std.testing.expectError(error.PreDispatchDecisionAdmissionUnavailable, coordinator.commit(std.testing.allocator, @splat(1), 1, 2, &inputs, .write, false, expired));
                    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, coordinator.commit(std.testing.allocator, @splat(1), 1, 2, &inputs, .write, true, expired));
                    try std.testing.expectEqualSlices(bool, &.{ false, false }, &fixture.done);
                    const result = coordinator.prepare(std.testing.allocator, @splat(1), 1, &inputs, .{});
                    if (fail) try std.testing.expectError(error.TopologyChanged, result) else try std.testing.expect(try result == null);
                    try std.testing.expectEqualSlices(bool, &.{ true, parallel or !fail }, &fixture.done);
                    try std.testing.expectEqual(1, g.refs.load(.acquire));
                }
            }
        }

        test "distributed txn acknowledgement windows require exact metadata admission for cached placement" {
            const Fixture = struct {
                generation: *table_catalog.RoutingGeneration,
                calls: usize = 0,
                timeout: bool = false,
                answer: metadata_api.DecisionAdmission = .{
                    .tables_checked = true,
                    .stable = true,
                    .metadata_group_id = 1,
                    .metadata_incarnation = @splat('1'),
                    .catalog_revision = 9,
                },
                fn cached(ptr: *anyopaque) ?*table_catalog.RoutingGeneration {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.generation.retain();
                    return self.generation;
                }
                fn admit(ptr: *anyopaque, req: AdmissionRequest, _: table_catalog.RoutingBudget) !metadata_api.DecisionAdmission {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    if (self.timeout) return error.CatalogRoutingSnapshotTimeout;
                    const batch = req.table_batch orelse return error.TestUnexpectedResult;
                    try std.testing.expectEqual(9, batch.verified_revision);
                    try std.testing.expectEqual(2, batch.tables.len);
                    try std.testing.expectEqual(7, batch.tables[0].table_id);
                    try std.testing.expectEqual(8, batch.tables[1].table_id);
                    return self.answer;
                }
                fn admin(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return error.TestUnexpectedResult;
                }
                fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
            };
            const manager = @import("../metadata/table_manager.zig");
            var tables = [_]manager.TableRecord{ .{ .table_id = 7, .name = "docs" }, .{ .table_id = 8, .name = "audit" } };
            var ranges = [_]manager.RangeRecord{ .{ .table_id = 7, .group_id = 71, .range_id = 1, .start_key = "" }, .{ .table_id = 8, .group_id = 81, .range_id = 2, .start_key = "" } };
            var snapshot: metadata_api.CatalogRoutingSnapshot = .{ .tables = &tables, .ranges = &ranges, .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 9 };
            snapshot.change_token = metadata_api.CatalogRoutingChangeToken.fromSnapshot(snapshot);
            const g = try table_catalog.RoutingGeneration.create(std.testing.allocator, snapshot, .{});
            defer g.release();
            var fixture: Fixture = .{ .generation = g };
            const source: table_catalog.CatalogSource = .{ .ptr = &fixture, .vtable = &.{ .cached_routing_generation = Fixture.cached, .decision_admission = Fixture.admit, .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free } };
            var checks: [2]AdmissionRequest.TableCheck = undefined;
            const names = &[_][]const u8{ "docs", "audit" };
            try std.testing.expect(try admittedCachedRoutes(source, &.{ "docs", "missing" }, &checks, null, .{}) == null);
            try std.testing.expect(try admittedCachedRoutes(source, names, &checks, @splat(0xaa), .{}) == null);
            try std.testing.expectEqual(0, fixture.calls);
            {
                var pending_tables = tables;
                pending_tables[1].requires_statement_timeline = true;
                var pending = snapshot;
                pending.tables = &pending_tables;
                pending.change_token = metadata_api.CatalogRoutingChangeToken.fromSnapshot(pending);
                const stale = try table_catalog.RoutingGeneration.create(std.testing.allocator, pending, .{});
                defer stale.release();
                fixture.generation = stale;
                defer fixture.generation = g;
                try std.testing.expect(try admittedCachedRoutes(source, names, &checks, null, .{}) == null);
                try std.testing.expectEqual(0, fixture.calls);
                try std.testing.expectEqual(1, stale.refs.load(.acquire));
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, stale.indexed.tableRoutingView("audit", .{}));
            }
            const exact = (try admittedCachedRoutes(source, names, &checks, @splat(0x11), .{})) orelse return error.TestUnexpectedResult;
            exact.release();
            try std.testing.expectEqual(1, fixture.calls);
            const good = fixture.answer;
            inline for (.{ .{ .catalog_revision = @as(u64, 10) }, .{ .metadata_group_id = @as(u64, 2) }, .{ .metadata_incarnation = @as(?metadata_api.MetadataClusterIncarnation, @splat('2')) }, .{ .tables_checked = false }, .{ .stable = false } }) |change| {
                fixture.answer = good;
                inline for (@typeInfo(@TypeOf(change)).@"struct".field_names) |field| @field(fixture.answer, field) = @field(change, field);
                try std.testing.expect(try admittedCachedRoutes(source, names, &checks, null, .{}) == null);
            }
            fixture.timeout = true;
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, admittedCachedRoutes(source, names, &checks, null, .{}));
            try std.testing.expectEqual(1, g.refs.load(.acquire));
        }

        test "distributed txn acknowledgement windows batch only proven followers and preserve recovery debt" {
            const Parallel = struct {
                io: std.Io,
                lose_reply: bool,
                sealed: bool = false,
                retired: bool = false,
                arrived: std.atomic.Value(u8) = .init(0),
                paired: std.Io.Event = .unset,
                members: usize = 3,
                done: [3]bool = @splat(false),
                borrowed: u8 = 0,
                returns: u8 = 0,

                fn borrow(raw: *anyopaque, requested: usize) u8 {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    std.debug.assert(self.sealed and !self.retired and self.borrowed == 0 and requested == 1);
                    self.borrowed = 1;
                    return 1;
                }

                fn giveBack(raw: *anyopaque, count: u8) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    std.debug.assert(self.done[0] and self.done[1] and !self.retired);
                    std.debug.assert(count == self.borrowed and count == 1);
                    self.borrowed = 0;
                    self.returns += 1;
                }

                fn send(self: *@This(), group: u64, count: usize) !void {
                    if (group == 7) {
                        if (count == 1) {
                            try std.testing.expect(!self.sealed);
                            self.sealed = true;
                        } else {
                            try std.testing.expect(count == self.members);
                            for (self.done[0 .. self.members - 1]) |finished| try std.testing.expect(finished);
                            self.retired = true;
                        }
                        return;
                    }
                    try std.testing.expect(self.sealed and !self.retired and count == self.members);
                    if (self.arrived.fetchAdd(1, .acq_rel) == 1) self.paired.set(self.io);
                    try self.paired.waitTimeout(self.io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
                    self.done[@intCast(group - 8)] = true;
                    if (self.lose_reply and group == 8) return error.ConnectionRefused;
                }
            };
            const Recorder = struct {
                parallel: ?*Parallel = null,
                order: [6]u64 = @splat(0),
                verify_ids: ?[]const []const u8 = null,
                unavailable: u8 = 0,
                other_unavailable: bool = false,
                leader_error: anyerror = error.GroupLeaderUnavailable,
                batches: usize = 0,
                singles: usize = 0,
                members: usize = 0,
                failure: ?anyerror = null,
                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{ .begin_group = begin, .prepare_group = prepare, .resolve_group = resolve, .status_group = status, .acknowledge_group = single, .acknowledge_many_group = many } };
                }
                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
                fn single(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnAcknowledgeRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.singles += 1;
                }
                fn many(ptr: *anyopaque, _: std.mem.Allocator, group: u64, name: []const u8, req: TxnAcknowledgeManyRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.verify_ids) |canonical| {
                        try std.testing.expectEqualStrings("docs", name);
                        try std.testing.expectEqual(@as([16]u8, @splat(1)), req.txn_id);
                        const expected_ids = if (self.batches == 0) canonical[0..1] else canonical;
                        try std.testing.expectEqual(expected_ids.len, req.participants.len);
                        for (expected_ids, req.participants) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
                    }
                    if (self.parallel) |parallel| return parallel.send(group, req.participants.len);
                    if (self.batches < self.order.len) self.order[self.batches] = group;
                    self.batches += 1;
                    if (group == 9 and self.other_unavailable) {
                        self.other_unavailable = false;
                        return self.leader_error;
                    }
                    if (group == 8 and self.unavailable != 0) {
                        self.unavailable -= 1;
                        return self.leader_error;
                    }
                    try std.testing.expect(req.participants.len <= 64);
                    for (req.participants) |id| try std.testing.expect(!std.mem.eql(u8, id, "excluded"));
                    if (self.failure) |err| return err;
                    self.members += req.participants.len;
                }
            };
            var recorder: Recorder = .{};
            const participants: [132]ParticipantTxn = @splat(.{ .table_name = "docs", .group_id = 7, .topology_epoch = 1 });
            var ids: [132][]const u8 = @splat("eligible");
            ids[2] = "excluded";
            var slots: [132]ParticipantFanoutSlot = @splat(.{ .acknowledgement_ready = true });
            slots[2] = .{ .err = error.GroupLeaderUnavailable };
            const txn: db_mod.types.TxnId = @splat(1);
            var pending: usize = 0;
            var ordered_recorder = Recorder{};
            var ordered_members = participants[0..3].*;
            ordered_members[1].group_id = 8;
            ordered_members[2].group_id = 9;
            const roster = [_][]const u8{ "leader", "one", "two" };
            try std.testing.expectError(error.IncompleteDelivery, finishStatementParticipants(ordered_recorder.worker(), txn, &ordered_members, &roster, slots[0..3], .{}, &pending));
            try std.testing.expectEqual(0, ordered_recorder.batches);
            const ready: [3]ParticipantFanoutSlot = @splat(.{ .acknowledgement_ready = true });
            try finishStatementParticipants(ordered_recorder.worker(), txn, &ordered_members, &roster, &ready, .{}, &pending);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, ordered_recorder.order[0..4]);
            const Queue = struct {
                job: ?StatementRetirement = null,
                fn submit(ptr: *anyopaque, job: *const StatementRetirement) !void {
                    const queue: *@This() = @ptrCast(@alignCast(ptr));
                    if (queue.job != null) return error.ResourceBudgetExceeded;
                    queue.job = job.*;
                }

                fn duplicate(_: *anyopaque, _: *const StatementRetirement, observation: ?*StatementRetirement.Observation) !void {
                    const sample = observation orelse return error.MissingObservation;
                    sample.* = .{ .outcome = .inline_duplicate, .occupied = 1, .capacity = 2 };
                    return error.ResourceBudgetExceeded;
                }

                fn deferredDuplicate(_: *anyopaque, _: *const StatementRetirement, observation: ?*StatementRetirement.Observation) !void {
                    const sample = observation orelse return error.MissingObservation;
                    sample.* = .{ .outcome = .deferred_duplicate, .occupied = 0, .capacity = 2 };
                }
            };
            var queue = Queue{};
            var opt = ExecuteOptions{ .report_post_commit_failure = false, .statement_retirement = .{ .ptr = &queue, .submit = Queue.submit, .boundary_dispatch = testOwnerDispatch(StatementRetirement.Port) } };
            var failed_seal = Recorder{ .failure = error.ConnectionRefused };
            try std.testing.expectError(error.ConnectionRefused, finishStatementParticipants(failed_seal.worker(), txn, &ordered_members, &roster, &ready, opt, &pending));
            try std.testing.expect(queue.job == null);
            var deferred = Recorder{};
            var owned_name = "docs".*;
            var live_members = ordered_members;
            const CoverTimeline = @typeInfo(@FieldType(StatementFence, "statement_timeline")).optional.child;
            var names = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer names.deinit();
            var canonical: [3][]const u8 = undefined;
            for (&live_members, &canonical) |*member, *identity| {
                member.table_name = &owned_name;
                const gid = member.group_id;
                identity.* = try participantIdForGroupScoped(names.allocator(), member.table_name, gid, null, null);
                member.route_fence = .{
                    .metadata_group_id = 1,
                    .metadata_incarnation = @as([32]u8, @splat('a')),
                    .catalog_revision = 2,
                    .table_id = 3,
                    .topology_epoch = 1,
                    .statement_timeline = try CoverTimeline.derive(@splat('a'), 3, 1),
                    .route = .{ .group_id = gid, .range_id = gid, .identity_namespace = .{ .table_id = 3, .shard_id = gid, .range_id = gid } },
                };
            }
            // Observing a handoff must submit exactly once. Never retry a
            // declined submission with the uninstrumented callback.
            var observation: StatementRetirement.Observation = .{};
            const port = opt.statement_retirement.?;
            try std.testing.expect(!StatementRetirement.handoff(port, txn, &ordered_members, &observation));
            try std.testing.expect(observation.outcome == .inline_unsupported);
            try std.testing.expect(StatementRetirement.handoff(port, txn, &live_members, &observation));
            try std.testing.expect(observation.outcome == .background);
            try std.testing.expect(!StatementRetirement.handoff(port, txn, &live_members, &observation));
            try std.testing.expect(observation.outcome == .inline_submission_failed);
            queue.job = null;
            var observed_port = port;
            observed_port.submit_observed = Queue.duplicate;
            try std.testing.expect(!StatementRetirement.handoff(observed_port, txn, &live_members, &observation));
            try std.testing.expect(queue.job == null and observation.outcome == .inline_duplicate);
            try std.testing.expect(observation.occupied == 1 and observation.capacity == 2);
            observed_port.submit_observed = Queue.deferredDuplicate;
            try std.testing.expect(StatementRetirement.handoff(observed_port, txn, &live_members, &observation));
            try std.testing.expect(queue.job == null and observation.outcome == .deferred_duplicate);
            try std.testing.expect(observation.occupied == 0 and observation.capacity == 2);
            var handoff_slots = ready;
            for (0..4) |case| {
                var direct = Recorder{};
                var strict = opt;
                if (case == 1) strict.report_post_commit_failure = true;
                if (case == 2) handoff_slots[1].err = error.CommitVisibilityNotSatisfied;
                const n: usize = if (case == 3) 1 else 3;
                try std.testing.expect(acknowledgeStatementWindow(direct.worker(), txn, live_members[0..n], canonical[0..n], handoff_slots[0..n], n, case != 0, strict));
                try std.testing.expect(queue.job == null and direct.batches == n + 1);
                handoff_slots = ready;
            }
            // The same wire status from participant delivery (above) and
            // a later projection wait (below) has different receipt semantics.
            for ([_]anyerror{ error.CommitVisibilityNotSatisfied, error.EnrichmentRetryInProgress, error.EnrichmentWorkerFailed, error.UnexpectedResponse }) |failure| {
                var receipts = ready;
                receipts[1].failProjection(failure);
                const expected = receipts[1].err.?;
                var cleanup = Recorder{ .verify_ids = &canonical };
                var incomplete = receipts;
                incomplete[2] = .{ .err = error.LeaderUnavailable, .propagation_pending = true };
                try std.testing.expect(acknowledgeStatementWindow(cleanup.worker(), txn, &live_members, &canonical, &incomplete, 3, true, opt));
                try std.testing.expect(queue.job == null and cleanup.batches == 0);
                try std.testing.expect(acknowledgeStatementWindow(cleanup.worker(), txn, &live_members, &canonical, &receipts, 3, true, opt));
                try std.testing.expectEqual(expected, receipts[1].err.?);
                try std.testing.expect(!receipts[1].propagation_pending and receipts[1].acknowledgement_err == null);
                if (failure == error.CommitVisibilityNotSatisfied or failure == error.EnrichmentRetryInProgress) {
                    try std.testing.expect(queue.job != null and cleanup.batches == 0);
                    try queue.job.?.run(std.testing.allocator, cleanup.worker(), null, std.math.maxInt(u64), .none);
                    queue.job = null;
                } else {
                    try std.testing.expect(queue.job == null);
                }
                try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, cleanup.order[0..cleanup.batches]);
            }
            // Expiry after durable delivery must leave visibility pending
            // without spending the expired request's budget on retirement.
            var canceled = std.atomic.Value(bool).init(true);
            for ([_]bool{ false, true }) |deadline| {
                var interrupted = opt;
                if (deadline) interrupted.external_deadline_ns = 1 else interrupted.post_commit_cancellation = .fromAtomic(&canceled);
                var receipts = ready;
                receipts[0] = .{};
                var cleanup = Recorder{ .verify_ids = &canonical };
                runTerminalFanout(.project, cleanup.worker(), &live_members, txn, 10_001, .full_index, &receipts, interrupted, null);
                var incomplete = receipts;
                incomplete[2] = .{ .err = error.LeaderUnavailable, .propagation_pending = true };
                try std.testing.expect(acknowledgeStatementWindow(cleanup.worker(), txn, &live_members, &canonical, &incomplete, 3, true, interrupted));
                try std.testing.expectEqual(error.IncompleteDelivery, incomplete[2].acknowledgement_err.?);
                try std.testing.expect(queue.job == null and cleanup.batches == 0);
                try std.testing.expect(acknowledgeStatementWindow(cleanup.worker(), txn, &live_members, &canonical, &receipts, 3, true, interrupted));
                try std.testing.expect(queue.job != null and cleanup.batches == 0);
                for (receipts) |receipt| {
                    try std.testing.expectEqual(error.CommitVisibilityNotSatisfied, receipt.err.?);
                    try std.testing.expect(!receipt.propagation_pending and receipt.acknowledgement_err == null);
                }
                // A declined submission still seals and retires in order.
                var denied = Recorder{ .verify_ids = &canonical };
                try std.testing.expect(acknowledgeStatementWindow(denied.worker(), txn, &live_members, &canonical, &receipts, 3, true, interrupted));
                try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, denied.order[0..denied.batches]);
                try queue.job.?.run(std.testing.allocator, cleanup.worker(), null, std.math.maxInt(u64), .none);
                try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, cleanup.order[0..cleanup.batches]);
                queue.job = null;
            }
            try std.testing.expect(acknowledgeStatementWindow(deferred.worker(), txn, &live_members, &canonical, &handoff_slots, 3, true, opt));
            // A full queue falls back to the same ordered protocol inline.
            var saturated = Recorder{};
            try finishStatementParticipants(saturated.worker(), txn, &live_members, &canonical, &ready, opt, &pending);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, saturated.order[0..4]);
            owned_name = "gone".*;
            live_members[1].group_id = 55;
            deferred.verify_ids = &canonical;
            try std.testing.expectEqual(0, deferred.batches);
            var fallback = Recorder{};
            try finishStatementParticipants(fallback.worker(), txn, &ordered_members, &roster, &ready, opt, &pending);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, fallback.order[0..4]);
            const until = std.math.maxInt(u64);
            var stopped = std.atomic.Value(bool).init(true);
            try std.testing.expectError(error.DeadlineExceeded, queue.job.?.run(std.testing.allocator, deferred.worker(), null, 1, .none));
            try std.testing.expectError(error.Canceled, queue.job.?.run(std.testing.allocator, deferred.worker(), null, until, .fromAtomic(&stopped)));
            try std.testing.expectEqual(0, deferred.batches);
            var uncertain = Recorder{ .failure = error.RaftBatchWriteOutcomeUnknown };
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, queue.job.?.run(std.testing.allocator, uncertain.worker(), null, until, .none));
            try std.testing.expectEqual(1, uncertain.batches);
            try std.testing.expectEqual(7, uncertain.order[0]);
            try queue.job.?.run(std.testing.allocator, deferred.worker(), null, until, .none);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, deferred.order[0..4]);
            const ack_job = queue.job.?;
            queue.job = null;
            opt.retain_terminal = true;
            var retained = Recorder{};
            try finishStatementParticipants(retained.worker(), txn, &ordered_members, &roster, &ready, opt, &pending);
            try std.testing.expect(queue.job == null and retained.batches == 4);
            var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(2) });
            defer threaded.deinit();
            for ([_]bool{ false, true }) |lose| {
                var parallel: Parallel = .{ .io = threaded.io(), .lose_reply = lose };
                var peer = Recorder{ .parallel = &parallel };
                const result = finishStatementParticipants(peer.worker(), txn, &ordered_members, &roster, &ready, .{ .fanout_io = parallel.io, .max_parallel_participants = 2 }, &pending);
                if (lose) {
                    try std.testing.expectError(error.ConnectionRefused, result);
                    try std.testing.expectEqual(1, pending);
                } else try result;
                try std.testing.expect(parallel.done[0] and parallel.done[1]);
                try std.testing.expectEqual(!lose, parallel.retired);

                // A foreground failure and a queued maintenance failure
                // must both join every child before returning. Only the
                // latter borrows a slot, after the seal is confirmed.
                var background: Parallel = .{ .io = threaded.io(), .lose_reply = lose };
                var observed = Recorder{ .parallel = &background };
                const lane: StatementRetirement.FollowerLane = .{ .ptr = &background, .io = background.io, .borrow = Parallel.borrow, .give_back = Parallel.giveBack };
                const delivered = ack_job.run(std.testing.allocator, observed.worker(), lane, until, .none);
                if (lose) try std.testing.expectError(error.ConnectionRefused, delivered) else try delivered;
                try std.testing.expectEqual(!lose, background.retired);
                try std.testing.expectEqual(0, background.borrowed);
                try std.testing.expectEqual(1, background.returns);
            }
            // A rejected child never owns a permit. Check the exact
            // release boundary, including cancellation before inline I/O.
            const Dispatch = struct {
                permits: u8 = 0,
                returns: u8 = 0,
                recorder: ?*Recorder = null,
                cancel: ?*std.atomic.Value(bool) = null,
                fn reserve(ptr: *anyopaque, requested: usize) u8 {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const expected: usize = if (self.recorder == null) 2 else 1;
                    std.debug.assert(requested == expected and self.permits == 0);
                    self.permits = @intCast(requested);
                    return self.permits;
                }
                fn release(ptr: *anyopaque, count: u8) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.recorder) |r| std.debug.assert(r.batches == 1);
                    self.permits -= count;
                    self.returns += 1;
                    if (self.cancel) |flag| flag.store(true, .release);
                }
                fn lane(self: *@This(), io: std.Io) StatementRetirement.FollowerLane {
                    return .{ .ptr = self, .io = io, .borrow = reserve, .give_back = release };
                }
            };
            {
                var unavailable = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .nothing });
                defer unavailable.deinit();
                for ([_]bool{ false, true }) |cancel| {
                    var declined = Recorder{};
                    var flag = std.atomic.Value(bool).init(false);
                    var dispatch = Dispatch{ .recorder = &declined, .cancel = if (cancel) &flag else null };
                    const result = ack_job.run(std.testing.allocator, declined.worker(), dispatch.lane(unavailable.io()), until, .fromAtomic(&flag));
                    if (cancel) {
                        try std.testing.expectError(error.Canceled, result);
                        try std.testing.expectEqual(1, declined.batches);
                    } else {
                        try result;
                        try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 7 }, declined.order[0..declined.batches]);
                    }
                    try std.testing.expectEqual(1, dispatch.returns);
                    try std.testing.expectEqual(0, dispatch.permits);
                }
            }
            {
                // The first child waits for the second in send(), forcing
                // one accepted child and one inline delivery. The third
                // follower must run in a new window after the join.
                var one = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(1) });
                defer one.deinit();
                var joined: Parallel = .{ .io = one.io(), .lose_reply = false, .members = 4 };
                var mixed = Recorder{ .parallel = &joined };
                var dispatch = Dispatch{};
                var wider = ack_job;
                wider.count = 4;
                wider.groups[3] = 10;
                try wider.run(std.testing.allocator, mixed.worker(), dispatch.lane(one.io()), until, .none);
                try std.testing.expectEqual(2, dispatch.returns);
                try std.testing.expectEqual(0, dispatch.permits);
                try std.testing.expect(joined.retired);
            }
            var transient = Recorder{ .unavailable = 1 };
            try finishStatementParticipants(transient.worker(), txn, &ordered_members, &roster, &ready, .{}, &pending);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 8, 9, 7 }, transient.order[0..transient.batches]);
            try std.testing.expectEqual(10, transient.members);
            try std.testing.expect(!retryStatementDelivery(error.RaftBatchWriteOutcomeUnknown));
            try std.testing.expect(!retryStatementDelivery(error.DecisionConflict));
            try std.testing.expectError(error.DeadlineExceeded, rediscoverFollower(.{ .err = error.LeaderUnavailable }, .{ .external_deadline_ns = 0 }));
            try std.testing.expect(!try rediscoverFollower(.{ .err = error.LeaderUnavailable, .acknowledgement_ready = true }, .{}));
            try std.testing.expect(!retryStatementDelivery(error.UnexpectedHttpStatus));
            var busy = Recorder{ .unavailable = 1, .leader_error = error.ReadUnavailable };
            try finishStatementParticipants(busy.worker(), txn, &ordered_members, &roster, &ready, .{}, &pending);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 8, 9, 7 }, busy.order[0..busy.batches]);
            var local_loss = Recorder{ .unavailable = 1, .leader_error = error.LeaderUnavailable };
            try finishStatementParticipants(local_loss.worker(), txn, &ordered_members, &roster, &ready, .{}, &pending);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 8, 9, 7 }, local_loss.order[0..local_loss.batches]);
            try std.testing.expectEqual(10, local_loss.members);
            var separate = Recorder{ .unavailable = 1, .other_unavailable = true, .leader_error = error.ReadUnavailable };
            try finishStatementParticipants(separate.worker(), txn, &ordered_members, &roster, &ready, .{}, &pending);
            try std.testing.expectEqualSlices(u64, &.{ 7, 8, 8, 9, 9, 7 }, &separate.order);
            try std.testing.expectEqual(10, separate.members);
            var offline = Recorder{ .unavailable = 2 };
            try std.testing.expectError(error.GroupLeaderUnavailable, finishStatementParticipants(offline.worker(), txn, &ordered_members, &roster, &ready, .{}, &pending));
            try std.testing.expectEqual(3, offline.batches);
            try std.testing.expectEqual(1, pending);
            var seal_lost = Recorder{ .failure = error.ConnectionRefused };
            try std.testing.expectError(error.ConnectionRefused, finishStatementParticipants(seal_lost.worker(), txn, ordered_members[0..1], roster[0..1], ready[0..1], .{}, &pending));
            try std.testing.expectEqual(0, pending);
            var expired = Recorder{ .unavailable = 1 };
            try std.testing.expectError(error.DeadlineExceeded, finishStatementParticipants(expired.worker(), txn, &ordered_members, &roster, &ready, .{ .external_deadline_ns = 1 }, &pending));
            try std.testing.expectEqual(2, expired.batches);
            try std.testing.expectEqual(10, ordered_recorder.members);
            acknowledgeFollowerWindow(recorder.worker(), txn, &participants, &ids, &slots, 1, slots.len, true, .{});
            try std.testing.expectEqual(@as(usize, 3), recorder.batches);
            try std.testing.expectEqual(@as(usize, 130), recorder.members);
            try std.testing.expectEqual(@as(usize, 0), recorder.singles);
            recorder.failure = error.ConnectionRefused;
            acknowledgeFollowerWindow(recorder.worker(), txn, &participants, &ids, &slots, 1, 4, true, .{});
            try std.testing.expectEqual(@as(?anyerror, error.ConnectionRefused), slots[1].acknowledgement_err);
            try std.testing.expect(slots[1].propagation_pending and slots[3].propagation_pending);
            try std.testing.expect(slots[2].acknowledgement_err == null);
            try std.testing.expectEqual(@as(usize, 0), recorder.singles);
            recorder.failure = error.UnsupportedOperation;
            try recorder.worker().acknowledgeManyGroup(std.testing.allocator, 7, "docs", .{ .txn_id = txn, .participants = &.{ "one", "two" } });
            try std.testing.expectEqual(@as(usize, 2), recorder.singles);
        }
        test "distributed txn prepare preserves exact content observations" {
            const alloc = std.testing.allocator;
            const encoded = try encodeTxnPrepareRequest(alloc, .{
                .txn_id = @splat(1),
                .req = .{ .predicates = &.{.{ .key = "row", .expected_version = std.math.maxInt(u64), .expected_content_digest = @splat(11), .expected_mutation_revision = std.math.maxInt(u64) }} },
            });
            defer alloc.free(encoded);
            var decoded = try parseTxnPrepareRequest(alloc, encoded);
            defer freeTxnPrepareRequest(alloc, &decoded);
            try std.testing.expectEqual(std.math.maxInt(u64), decoded.req.predicates[0].expected_version);
            try std.testing.expectEqual(@as([32]u8, @splat(11)), decoded.req.predicates[0].expected_content_digest.?);
            try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), decoded.req.predicates[0].expected_mutation_revision);
            for ([_][]const u8{ "null", "[]", "[256]", "\"not-a-digest\"" }) |digest| {
                const malformed = try std.fmt.allocPrint(alloc, "{{\"txn_id\":\"01010101010101010101010101010101\",\"writes\":[],\"deletes\":[],\"transforms\":[],\"predicates\":[{{\"key\":\"row\",\"expected_version\":1,\"expected_content_digest\":{s}}}]}}", .{digest});
                defer alloc.free(malformed);
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, malformed));
            }
        }

        test "db transaction recovery runtime resolves table-group participants through distributed txn resolver" {
            const alloc = std.testing.allocator;

            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/distributed-txn-recovery-db", .{tmp.sub_path});
            defer alloc.free(path);

            const Recorder = struct {
                calls: usize = 0,
                committed_calls: usize = 0,
                aborted_calls: usize = 0,
                last_group_id: u64 = 0,
                last_status: ?db_mod.types.TxnStatus = null,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqual(db_mod.types.SyncLevel.write, req.sync_level);
                    self.calls += 1;
                    self.last_group_id = group_id;
                    self.last_status = req.status;
                    switch (req.status) {
                        .committed => self.committed_calls += 1,
                        .aborted => self.aborted_calls += 1,
                        else => {},
                    }
                }
            };

            var recorder = Recorder{};
            var resolver = RecoveryResolver{
                .alloc = alloc,
                .worker = recorder.worker(),
                .lease_owned = true,
                .interval_ms = 250,
            };
            var db = try db_mod.DB.open(alloc, path, .{
                .transaction_recovery = resolver.config(),
            });
            defer db.close();

            const participant = try participantIdForGroup(alloc, "docs", 77);
            defer alloc.free(participant);
            const txn_id = try db.beginTransactionWithParticipants(1_000, &.{participant});
            try db.writeTransaction(txn_id, .{
                .writes = &.{.{ .key = "doc:recover", .value = "{\"title\":\"value\"}" }},
            });
            try db.resolveTransactionIntents(txn_id, .committed, 2_000);

            // Record cleanup occurs inside recovery, before the completed
            // page's counters are published. Wait for both observable effects
            // rather than racing the last worker instruction after GC.
            const deadline = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
            while (platform_time.monotonicNs() < deadline) {
                const absent = absent: {
                    _ = db.getTransactionStatus(txn_id) catch |err| {
                        if (err == transactions_mod.TxnError.TxnNotFound) break :absent true;
                        return err;
                    };
                    break :absent false;
                };
                const progress = try db.stats(alloc);
                const published = progress.transaction_recovery.notification_successes > 0;
                db_mod.types.freeDBStats(alloc, progress);
                if (absent and published) break;
                sleepNs(5 * std.time.ns_per_ms);
            }

            const stats = try db.stats(alloc);
            defer db_mod.types.freeDBStats(alloc, stats);
            try std.testing.expect(stats.transaction_recovery.notification_attempts > 0);
            try std.testing.expect(stats.transaction_recovery.notification_successes > 0);
            try std.testing.expect(recorder.calls > 0);
            try std.testing.expectEqual(@as(u64, 77), recorder.last_group_id);
            try std.testing.expect(recorder.committed_calls > 0);
            try std.testing.expectError(transactions_mod.TxnError.TxnNotFound, db.getTransactionStatus(txn_id));
        }

        test "db one-shot transaction recovery resolves table-group participants through distributed txn resolver" {
            const alloc = std.testing.allocator;

            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/distributed-txn-recovery-once-db", .{tmp.sub_path});
            defer alloc.free(path);

            const Recorder = struct {
                calls: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqual(@as(u64, 88), group_id);
                    try std.testing.expectEqual(db_mod.types.TxnStatus.committed, req.status);
                    try std.testing.expectEqual(db_mod.types.SyncLevel.write, req.sync_level);
                    self.calls += 1;
                }
            };

            var recorder = Recorder{};
            var resolver = RecoveryResolver{
                .alloc = alloc,
                .worker = recorder.worker(),
                .lease_owned = true,
            };
            var db = try db_mod.DB.open(alloc, path, .{});
            defer db.close();

            const participant = try participantIdForGroup(alloc, "docs", 88);
            defer alloc.free(participant);
            const txn_id = try db.beginTransactionWithParticipants(1_000, &.{participant});
            try db.writeTransaction(txn_id, .{
                .writes = &.{.{ .key = "doc:recover-once", .value = "{\"title\":\"value\"}" }},
            });
            try db.resolveTransactionIntents(txn_id, .committed, 2_000);

            const stats = try @import("../storage/server_transaction_recovery.zig").runDbRecoveryOnce(&db, resolver.serverConfig());
            try std.testing.expect(stats.notification_attempts > 0);
            try std.testing.expect(stats.notification_successes > 0);
            try std.testing.expectEqual(@as(usize, 1), recorder.calls);
            try std.testing.expectError(transactions_mod.TxnError.TxnNotFound, db.getTransactionStatus(txn_id));
        }

        test "db one-shot transaction recovery does not auto-abort fresh pending transactions by default" {
            const alloc = std.testing.allocator;

            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/distributed-txn-recovery-fresh-pending-db", .{tmp.sub_path});
            defer alloc.free(path);

            const Recorder = struct {
                calls: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                }
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
            };

            var recorder = Recorder{};
            var resolver = RecoveryResolver{
                .alloc = alloc,
                .worker = recorder.worker(),
                .lease_owned = true,
            };
            var db = try db_mod.DB.open(alloc, path, .{});
            defer db.close();

            const participant = try participantIdForGroup(alloc, "docs", 99);
            defer alloc.free(participant);
            const txn_id = try db.beginTransactionWithParticipants(1_000, &.{participant});
            try db.writeTransaction(txn_id, .{
                .writes = &.{.{ .key = "doc:fresh-pending", .value = "{\"title\":\"value\"}" }},
            });

            const stats = try @import("../storage/server_transaction_recovery.zig").runDbRecoveryOnce(&db, resolver.serverConfig());
            try std.testing.expectEqual(@as(u64, 0), stats.notification_attempts);
            try std.testing.expectEqual(@as(u64, 0), stats.auto_aborted);
            try std.testing.expectEqual(@as(usize, 0), recorder.calls);
            try std.testing.expectEqual(db_mod.types.TxnStatus.pending, try db.getTransactionStatus(txn_id));
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = implementation_tests;
}

// Shared control tests belong to the consumer root, even when the physical
// implementation imports these contracts to implement its own operations.
pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        fn unsupportedTestCatalog() table_catalog.CatalogSource {
            const NoCatalog = struct {
                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    return error.UnexpectedAdminSnapshot;
                }
                fn freeSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {
                    unreachable;
                }
            };
            return .{ .ptr = undefined, .vtable = &.{ .admin_snapshot = NoCatalog.adminSnapshot, .free_admin_snapshot = NoCatalog.freeSnapshot } };
        }

        test "distributed txn acknowledgement windows batch only proven followers and preserve recovery debt" {
            const Recorder = struct {
                batches: usize = 0,
                singles: usize = 0,
                members: usize = 0,
                failure: ?anyerror = null,
                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{ .begin_group = begin, .prepare_group = prepare, .resolve_group = resolve, .status_group = status, .acknowledge_group = single, .acknowledge_many_group = many } };
                }
                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
                fn single(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnAcknowledgeRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.singles += 1;
                }
                fn many(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnAcknowledgeManyRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.batches += 1;
                    try std.testing.expect(req.participants.len <= 64);
                    for (req.participants) |id| try std.testing.expect(!std.mem.eql(u8, id, "excluded"));
                    if (self.failure) |err| return err;
                    self.members += req.participants.len;
                }
            };
            var recorder: Recorder = .{};
            const participants: [132]ParticipantTxn = @splat(.{ .table_name = "docs", .group_id = 7, .topology_epoch = 1 });
            var ids: [132][]const u8 = @splat("eligible");
            ids[2] = "excluded";
            var slots: [132]ParticipantFanoutSlot = @splat(.{ .acknowledgement_ready = true });
            slots[2] = .{ .err = error.GroupLeaderUnavailable };
            const txn: db_mod.types.TxnId = @splat(1);
            acknowledgeFollowerWindow(recorder.worker(), txn, &participants, &ids, &slots, 1, slots.len, true, .{});
            try std.testing.expectEqual(@as(usize, 3), recorder.batches);
            try std.testing.expectEqual(@as(usize, 130), recorder.members);
            try std.testing.expectEqual(@as(usize, 0), recorder.singles);
            recorder.failure = error.ConnectionRefused;
            acknowledgeFollowerWindow(recorder.worker(), txn, &participants, &ids, &slots, 1, 4, true, .{});
            try std.testing.expectEqual(@as(?anyerror, error.ConnectionRefused), slots[1].acknowledgement_err);
            try std.testing.expect(slots[1].propagation_pending and slots[3].propagation_pending);
            try std.testing.expect(slots[2].acknowledgement_err == null);
            try std.testing.expectEqual(@as(usize, 0), recorder.singles);
            recorder.failure = error.UnsupportedOperation;
            try recorder.worker().acknowledgeManyGroup(std.testing.allocator, 7, "docs", .{ .txn_id = txn, .participants = &.{ "one", "two" } });
            try std.testing.expectEqual(@as(usize, 2), recorder.singles);
            const batches = recorder.batches;
            recorder.failure = null;
            acknowledgeFollowerWindow(recorder.worker(), txn, &participants, &ids, &slots, 4, 5, true, .{ .deadline_ns = 0 });
            try std.testing.expectEqual(@as(?anyerror, error.DeadlineExceeded), slots[4].acknowledgement_err);
            try std.testing.expect(slots[4].propagation_pending);
            try std.testing.expectEqual(batches, recorder.batches);
            try std.testing.expectEqual(@as(usize, 2), recorder.singles);
        }

        test "hosted participant bulk acknowledgements carry cancellation into local submission" {
            const Receiver = struct {
                cancelled: std.atomic.Value(bool) = .init(false),
                submissions: usize = 0,
                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
                    return error.UnexpectedBatch;
                }
                fn controlled(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: db_mod.types.BatchRequest, cancellation: db_mod.types.CancellationToken) !?void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(u64, 7), group);
                    try std.testing.expect(req.transaction.? == .acknowledge_many);
                    try cancellation.check();
                    self.submissions += 1;
                    self.cancelled.store(true, .release);
                    try cancellation.check();
                    return error.CancellationNotDelivered;
                }
            };
            var receiver: Receiver = .{};
            const writes: table_writes.TableWriteSource = .{ .ptr = &receiver, .vtable = &.{
                .batch = Receiver.batch,
                .batch_group_local_with_cancellation = Receiver.controlled,
            } };
            const req: TxnAcknowledgeManyRequest = .{ .txn_id = @splat(1), .participants = &.{"table2:00000004:docs:8"} };
            var scoped = LocalTableWriteParticipantWorker.init(writes);
            scoped.recovery_deadline_ns = platform_time.monotonicNs() +| 2 * std.time.ns_per_s;
            const context: RequestContext = .{ .cancellation = .fromAtomic(&receiver.cancelled) };
            try std.testing.expectError(error.Canceled, scoped.worker().acknowledgeWindow(std.testing.allocator, 7, "docs", req, context));
            try std.testing.expectError(error.Canceled, scoped.worker().acknowledgeWindow(std.testing.allocator, 7, "docs", req, context));
            try std.testing.expectEqual(@as(usize, 1), receiver.submissions);
        }

        test "hosted participant bulk acknowledgements use typed transport and only definite legacy fallback" {
            const FakeRouter = struct {
                fn iface() table_router.HostedGroupRouter {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .local_node_id = localNodeId,
                            .local_status = localStatus,
                            .group_leader_node_id = groupLeaderNodeId,
                            .group_node_ids = groupNodeIds,
                            .node_status = nodeStatus,
                            .node_base_uri = nodeBaseUri,
                        },
                    };
                }

                fn localNodeId(_: *anyopaque) u64 {
                    return 99;
                }

                fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                    return .absent;
                }

                fn groupLeaderNodeId(_: *anyopaque, _: u64) ?u64 {
                    return 1;
                }

                fn groupNodeIds(_: *anyopaque, alloc: std.mem.Allocator, _: u64, _: table_router.RouteBudget) ![]u64 {
                    return try alloc.dupe(u64, &.{ 1, 2, 3 });
                }

                fn nodeStatus(_: *anyopaque, node_id: u64, _: u64) raft_host.HostedReplicaStatus {
                    return if (node_id >= 1 and node_id <= 3) .active else .absent;
                }

                fn nodeBaseUri(_: *anyopaque, alloc: std.mem.Allocator, node_id: u64) !?[]u8 {
                    return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
                }
            };
            const Executor = struct {
                status: u16 = 200,
                unknown: bool = false,
                transport_failure: bool = false,
                cancel_during_rpc: ?*std.atomic.Value(bool) = null,
                many: usize = 0,
                singles: usize = 0,
                remaining_ms: ?u32 = null,
                fn iface(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }
                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    const timeout = req.timeout_ms orelse return error.MissingRecoveryDeadline;
                    try std.testing.expect(timeout > 0 and timeout <= 5_000);
                    try std.testing.expect(std.mem.indexOf(u8, req.body, "admission_deadline_ns") == null);
                    const bulk = std.mem.endsWith(u8, req.uri, "/txn-acknowledge-many");
                    const cancellation = req.cancellation orelse return error.MissingCancellation;
                    try std.testing.expect(!cancellation.isCancelled());
                    if (self.cancel_during_rpc) |signal| {
                        // First let a definite route miss reach the single-ACK
                        // fallback. Otherwise interrupt the original batch.
                        if (!bulk or self.status == 200) {
                            signal.store(true, .release);
                            try std.testing.expect(cancellation.isCancelled());
                            return error.Canceled;
                        }
                    }
                    if (self.remaining_ms) |limit| {
                        const remaining = timeout;
                        try std.testing.expect(remaining > 0 and remaining <= limit);
                        self.remaining_ms = remaining;
                    }
                    if (bulk) {
                        self.many += 1;
                        var decoded = try parseTxnAcknowledgeManyRequest(alloc, req.body);
                        defer freeTxnAcknowledgeManyRequest(alloc, &decoded);
                        try std.testing.expectEqual(@as(usize, 2), decoded.participants.len);
                        try std.testing.expectEqualStrings("table2:00000004:docs:8", decoded.participants[0]);
                        if (self.transport_failure) return error.ConnectionResetByPeer;
                        if (self.unknown) return http_route_helpers.textResponseWithHeaders(alloc, self.status, "write outcome unknown", &.{.{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_unknown_v1 }});
                        return .{ .status = self.status };
                    }
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, "/txn-acknowledge"));
                    self.singles += 1;
                    var decoded = try parseTxnAcknowledgeRequest(alloc, req.body);
                    defer freeTxnAcknowledgeRequest(alloc, &decoded);
                    try std.testing.expectEqualStrings(if (self.singles == 1) "table2:00000004:docs:8" else "table2:00000004:docs:9", decoded.participant);
                    return .{ .status = 200 };
                }
            };
            const req: TxnAcknowledgeManyRequest = .{ .admission_deadline_ns = platform_time.monotonicNs() +| 5 * std.time.ns_per_s, .txn_id = @splat(1), .participants = &.{ "table2:00000004:docs:8", "table2:00000004:docs:9" } };
            {
                var bounded: Executor = .{ .status = 404, .remaining_ms = 2000 };
                var hosted = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, bounded.iface());
                const original = platform_time.monotonicNs() +| 60 * std.time.ns_per_s;
                hosted.recovery_deadline_ns = original;
                try hosted.worker().acknowledgeWindow(std.testing.allocator, 7, "docs", req, .{ .deadline_ns = platform_time.monotonicNs() +| 2 * std.time.ns_per_s });
                try std.testing.expectEqual(@as(usize, 1), bounded.many);
                try std.testing.expectEqual(@as(usize, 2), bounded.singles);
                try std.testing.expectEqual(original, hosted.recovery_deadline_ns.?);
                hosted.recovery_deadline_ns = 0;
                try std.testing.expectError(error.DeadlineExceeded, hosted.worker().acknowledgeWindow(std.testing.allocator, 7, "docs", req, .{ .deadline_ns = original }));
                try std.testing.expectEqual(@as(usize, 1), bounded.many);
            }
            for ([_]u16{ 200, 404, 405, 400 }) |status| {
                var executor: Executor = .{ .status = status };
                var hosted = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, executor.iface());
                const result = hosted.worker().acknowledgeManyGroup(std.testing.allocator, 7, "docs", req);
                if (status == 400) try std.testing.expectError(error.UnexpectedHttpStatus, result) else try result;
                try std.testing.expectEqual(@as(usize, 1), executor.many);
                try std.testing.expectEqual(@as(usize, if (status == 404 or status == 405) 2 else 0), executor.singles);
            }
            for ([_]u16{ 200, 404 }) |status| {
                var stop = std.atomic.Value(bool).init(false);
                var probe: Executor = .{ .status = status, .cancel_during_rpc = &stop };
                var owner = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, probe.iface());
                owner.recovery_cancellation = .fromAtomic(&stop);
                try std.testing.expectError(error.Canceled, owner.worker().acknowledgeManyGroup(std.testing.allocator, 7, "docs", req));
                try std.testing.expect(stop.load(.acquire));
                try std.testing.expectEqual(@as(usize, if (status == 404) 1 else 0), probe.many);
                try std.testing.expectEqual(0, probe.singles);
            }
            for ([_]u16{ 404, 405, 409 }) |status| {
                var executor: Executor = .{ .status = status, .unknown = true };
                var hosted = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, executor.iface());
                try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, hosted.worker().acknowledgeManyGroup(std.testing.allocator, 7, "docs", req));
                try std.testing.expectEqual(@as(usize, 1), executor.many);
                try std.testing.expectEqual(@as(usize, 0), executor.singles);
            }
            var executor: Executor = .{ .transport_failure = true };
            var hosted = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, executor.iface());
            try std.testing.expectError(error.ConnectionResetByPeer, hosted.worker().acknowledgeManyGroup(std.testing.allocator, 7, "docs", req));
            try std.testing.expectEqual(@as(usize, 0), executor.singles);
        }

        test "distributed txn bulk acknowledgement codec owns bounded participant identities and restore authority" {
            const Harness = struct {
                fn roundTrip(alloc: std.mem.Allocator) !void {
                    const ids = [_][]const u8{ "table2:00000004:docs:8", "table2:00000004:docs:9", "table2:00000004:docs:8" };
                    const encoded = try encodeTxnAcknowledgeManyRequest(alloc, .{ .txn_id = @splat(1), .participants = &ids, .restore_staging_scope = @splat(2), .restore_staging_plan_id = @splat(3) });
                    defer alloc.free(encoded);
                    var decoded = try parseTxnAcknowledgeManyRequest(alloc, encoded);
                    defer freeTxnAcknowledgeManyRequest(alloc, &decoded);
                    try std.testing.expectEqualSlices(u8, &(@as([16]u8, @splat(1))), &decoded.txn_id);
                    try std.testing.expectEqual(@as([32]u8, @splat(2)), decoded.restore_staging_scope.?);
                    try std.testing.expectEqual(@as([16]u8, @splat(3)), decoded.restore_staging_plan_id.?);
                    for (ids, decoded.participants) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
                }
            };
            try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.roundTrip, .{});
            for ([_][]const u8{ "[]", "[1]", "[\"bad\"]" }) |participants| {
                const malformed = try std.fmt.allocPrint(std.testing.allocator, "{{\"txn_id\":\"01010101010101010101010101010101\",\"participants\":{s}}}", .{participants});
                defer std.testing.allocator.free(malformed);
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnAcknowledgeManyRequest(std.testing.allocator, malformed));
            }
            const oversized: [65][]const u8 = @splat("table2:00000004:docs:8");
            try std.testing.expectError(error.InvalidTxnRequest, encodeTxnAcknowledgeManyRequest(std.testing.allocator, .{ .txn_id = @splat(1), .participants = &oversized }));
            try std.testing.expectError(error.InvalidTxnRequest, parseTxnAcknowledgeManyRequest(std.testing.allocator, "{\"txn_id\":\"01010101010101010101010101010101\",\"participants\":[\"table2:00000004:docs:8\"],\"participant\":\"table2:00000004:docs:8\"}"));
        }

        test "transaction attempt budgets follow the borrowed transport clock" {
            var vopr_io = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 7 * std.time.ns_per_s });
            defer vopr_io.deinit();
            const borrow = @import("antfly_runtime_abi").io_abi.Borrow.init(&vopr_io.io());
            const worker = HostedParticipantWorker{
                .catalog = undefined,
                .router = undefined,
                .writes = undefined,
                .executor = .{ .ptr = undefined, .vtable = undefined, .clock_io = borrow },
                .pre_decision_timeout_ms = 4_000,
                .pre_decision_attempt_timeout_ms = 3_000,
            };
            const deadline = try worker.preDecisionDeadlineNs();
            try std.testing.expectEqual(@as(u64, 11 * std.time.ns_per_s), deadline);
            try std.testing.expectEqual(@as(u32, 2_000), (try worker.remainingPreDecisionAttemptBudget(deadline)).server_budget_ms);
            const local = try worker.localPreDecisionContext(deadline);
            try std.testing.expectEqual(@as(?u64, 9 * std.time.ns_per_s), local.deadline_ns);
            try std.testing.expect(local.deadline_io.?.userdata == borrow.userdata);
            vopr_io.monotonic_ns += 2 * std.time.ns_per_s;
            try std.testing.expectEqual(@as(u32, 1_000), (try worker.remainingPreDecisionAttemptBudget(deadline)).server_budget_ms);
            vopr_io.monotonic_ns += 2 * std.time.ns_per_s;
            try std.testing.expectError(error.Timeout, worker.remainingPreDecisionAttemptBudget(deadline));
        }

        test "distributed txn classifies local and transported visibility outcomes identically" {
            inline for (.{
                error.CommitVisibilityNotSatisfied,
                error.EnrichmentWaitCanceled,
                error.EnrichmentWaitTimeout,
                error.EnrichmentRetryInProgress,
                error.EnrichmentWorkerFailed,
            }) |err| {
                try std.testing.expect(isPostCommitVisibilityError(err));
            }
            try std.testing.expect(!isPostCommitVisibilityError(error.GroupLeaderUnavailable));
            try std.testing.expect(isTerminalVisibilityRepair(error.EnrichmentWorkerFailed));
            try std.testing.expect(!isTerminalVisibilityRepair(error.CommitVisibilityNotSatisfied));
        }

        test "hosted participant attempt deadline preserves the server outcome window" {
            try std.testing.expectEqual(
                contract.max_pre_decision_server_budget_ms,
                internal_batch_forwarding.max_remaining_ms,
            );
            try std.testing.expect(
                HostedParticipantWorker.default_pre_decision_attempt_timeout_ms >
                    contract.max_pre_decision_server_budget_ms,
            );
            try std.testing.expectEqual(
                HostedParticipantWorker.pre_decision_response_reserve_ms,
                HostedParticipantWorker.default_pre_decision_attempt_timeout_ms -
                    contract.max_pre_decision_server_budget_ms,
            );
        }

        const ParticipantTestRouter = struct {
            fn iface() table_router.HostedGroupRouter {
                return .{
                    .ptr = undefined,
                    .vtable = &.{
                        .local_node_id = localNodeId,
                        .local_status = localStatus,
                        .group_leader_node_id = groupLeaderNodeId,
                        .group_node_ids = groupNodeIds,
                        .node_status = nodeStatus,
                        .node_base_uri = nodeBaseUri,
                    },
                };
            }

            fn localNodeId(_: *anyopaque) u64 {
                return 99;
            }

            fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                return .absent;
            }

            fn groupLeaderNodeId(_: *anyopaque, _: u64) ?u64 {
                return 1;
            }

            fn groupNodeIds(_: *anyopaque, alloc: std.mem.Allocator, _: u64, _: table_router.RouteBudget) ![]u64 {
                return try alloc.dupe(u64, &.{ 1, 2, 3 });
            }

            fn nodeStatus(_: *anyopaque, node_id: u64, _: u64) raft_host.HostedReplicaStatus {
                return if (node_id >= 1 and node_id <= 3) .active else .absent;
            }

            fn nodeBaseUri(_: *anyopaque, alloc: std.mem.Allocator, node_id: u64) !?[]u8 {
                return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
            }
        };

        test "distributed txn metadata recovery uses the same decision and deadline on surviving voters" {
            try std.testing.expect(HostedParticipantWorker.decisionRouteUnavailable(error.StorageReadTemporarilyUnavailable));
            try std.testing.expect(!HostedParticipantWorker.decisionRouteUnavailable(error.RaftBatchWriteOutcomeUnknown));
            try std.testing.expect(!HostedParticipantWorker.decisionRouteUnavailable(error.DeadlineExceeded));
            const Fake = struct {
                calls: usize = 0,
                status: bool = false,
                denied: bool = false,
                lost_reply: bool = false,
                original: []const u8 = "",
                timeout: u32 = 0,
                publisher_deadline: ?u64 = null,
                discovery_deadline: ?u64 = null,

                fn publisher(ptr: *anyopaque, _: std.mem.Allocator, _: u64, budget: table_router.RouteBudget) !?table_router.GroupRoute {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.publisher_deadline = budget.clock.deadline_ns;
                    return error.GroupLeaderUnavailable;
                }

                fn voters(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, budget: table_router.RouteBudget) ![]u64 {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.discovery_deadline = budget.clock.deadline_ns;
                    return ParticipantTestRouter.groupNodeIds(ptr, alloc, group, budget);
                }

                fn snapshot(_: *anyopaque, _: []const u8, deadline: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    try std.testing.expect(deadline != null);
                    const tm = @import("../metadata/table_manager.zig");
                    return .{
                        .metadata_group_id = 1,
                        .catalog_revision = 1,
                        .tables = @constCast(&[_]tm.TableRecord{.{ .table_id = 1, .name = "docs", .placement_role = "data" }}),
                        .ranges = @constCast(&[_]tm.RangeRecord{.{ .group_id = 7, .table_id = 1, .start_key = "", .end_key = null }}),
                    };
                }
                fn freeSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
                fn metadata(_: *anyopaque) u64 {
                    return 0;
                }
                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expect(req.header("X-Antfly-Trusted-Principal") != null);
                    const ms = req.timeout_ms orelse return error.MissingRecoveryDeadline;
                    try std.testing.expect(ms > 0);
                    if (self.calls == 1) {
                        try std.testing.expect(std.mem.startsWith(u8, req.uri, "http://node-1/"));
                        self.original = req.body;
                        self.timeout = ms;
                        if (self.denied) return error.Unauthorized;
                        if (self.lost_reply) return error.ConnectionResetByPeer;
                        return error.ConnectionRefused;
                    }
                    try std.testing.expect(ms <= self.timeout);
                    try std.testing.expectEqualStrings(self.original, req.body);
                    if (self.lost_reply) return http_route_helpers.textResponseWithHeaders(alloc, 409, "decision not proposed", &.{.{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_not_proposed_v1 }});
                    if (self.calls == 2) {
                        try std.testing.expect(std.mem.startsWith(u8, req.uri, "http://node-2/"));
                        if (self.status) return .{ .status = 503 };
                        return .{ .status = 503, .body = try alloc.dupe(u8, "storage read temporarily unavailable") };
                    }
                    try std.testing.expect(std.mem.startsWith(u8, req.uri, "http://node-3/"));
                    if (self.status) return .{ .status = 200, .body = try encodeTxnStatusResponse(alloc, .{ .status = .committed }) };
                    return .{ .status = 200 };
                }
            };
            var router = ParticipantTestRouter.iface();
            var vtable = router.vtable.*;
            vtable.local_node_id = Fake.metadata;
            vtable.projection_work_route = Fake.publisher;
            vtable.group_node_ids = Fake.voters;
            router.vtable = &vtable;
            var fake = Fake{};
            router.ptr = &fake;
            var test_catalog = unsupportedTestCatalog();
            var callbacks = test_catalog.vtable.*;
            callbacks.linearizable_table_routing_snapshot = Fake.snapshot;
            callbacks.free_routing_snapshot = Fake.freeSnapshot;
            test_catalog.vtable = &callbacks;
            var worker = HostedParticipantWorker.init(test_catalog, router, undefined, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
            _ = worker.withInternalServiceAuth("recovery-service-test-secret", "cluster-a");
            const deadline = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
            const id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const decision: TxnResolveRequest = .{ .txn_id = id, .commit_version = 51, .status = .committed, .sync_level = .write };
            const stopped = std.atomic.Value(bool).init(true);
            worker.router.budget.clock.cancellation = .fromAtomic(&stopped);
            try std.testing.expectError(error.Canceled, worker.worker().resolveGroupUntil(std.testing.allocator, 7, "docs", decision, deadline));
            try std.testing.expectEqual(0, fake.calls);
            worker.router.budget.clock.cancellation = .none;
            try worker.worker().resolveGroupUntil(std.testing.allocator, 7, "docs", decision, deadline);
            try std.testing.expectEqual(3, fake.calls);
            try std.testing.expectEqual(deadline, fake.discovery_deadline.?);
            fake = .{};
            var visibility = decision;
            visibility.sync_level = .full_index;
            visibility.admission_deadline_ns = 0;
            try std.testing.expectError(error.DeadlineExceeded, worker.worker().resolveGroupUntil(std.testing.allocator, 7, "docs", visibility, deadline));
            try std.testing.expectEqual(0, fake.calls);
            visibility.admission_deadline_ns = deadline - 1;
            try worker.worker().resolveGroupUntil(std.testing.allocator, 7, "docs", visibility, deadline);
            try std.testing.expectEqual(3, fake.calls);
            try std.testing.expectEqual(deadline - 1, fake.publisher_deadline.?);
            try std.testing.expectEqual(deadline - 1, fake.discovery_deadline.?);
            try std.testing.expect(worker.router.budget.clock.deadline_ns == null);
            fake = .{ .status = true };
            const result = try worker.worker().statusGroupWithRequest(std.testing.allocator, 7, "docs", .{ .txn_id = id }, deadline);
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, result);
            try std.testing.expectEqual(3, fake.calls);
            try std.testing.expectEqual(deadline, fake.discovery_deadline.?);
            fake = .{ .lost_reply = true };
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, worker.worker().resolveGroupUntil(std.testing.allocator, 7, "docs", decision, deadline));
            try std.testing.expectEqual(2, fake.calls);
            fake = .{ .denied = true };
            try std.testing.expectError(error.Unauthorized, worker.worker().resolveGroupUntil(std.testing.allocator, 7, "docs", decision, deadline));
            try std.testing.expectEqual(1, fake.calls);
        }

        test "hosted participant rediscovery retries only pre-decision leader unavailability" {
            const FakeRouter = ParticipantTestRouter;
            const FakeExecutor = struct {
                const FirstOutcome = enum {
                    marked_not_proposed,
                    unmarked_unavailable,
                    not_sent_transport,
                    post_send_transport,
                    not_sent_timeout,
                    post_send_timeout,
                    unknown_timeout,
                    not_sent_local_failure,
                    post_send_local_failure,
                    unknown_group,
                    unmarked_unknown_group,
                    forged_leader_unavailable,
                    forged_unknown_group,
                };

                first_outcome: ?FirstOutcome = .marked_not_proposed,
                first_expected_node_id: u64 = 1,
                fallback_expected_node_id: u64 = 2,
                expect_service_auth: bool = false,
                calls: usize = 0,
                first_body: [4096]u8 = undefined,
                first_body_len: usize = 0,
                first_body_ptr: ?[*]const u8 = null,
                first_timeout_ms: ?u32 = null,

                fn iface(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    const timeout_ms = req.timeout_ms orelse return error.TestExpectedBoundedTimeout;
                    try std.testing.expect(timeout_ms > 0 and timeout_ms <= HostedParticipantWorker.default_pre_decision_attempt_timeout_ms);
                    const server_budget_raw = req.header(contract.pre_decision_remaining_ms_header) orelse
                        return error.TestExpectedServerBudget;
                    const server_budget_ms = try std.fmt.parseUnsigned(u32, server_budget_raw, 10);
                    try std.testing.expect(server_budget_ms > contract.pre_decision_server_response_reserve_ms);
                    try std.testing.expect(server_budget_ms <= contract.max_pre_decision_server_budget_ms);
                    try std.testing.expect(server_budget_ms + HostedParticipantWorker.pre_decision_response_reserve_ms <= timeout_ms);
                    var service_auth_headers: usize = 0;
                    for (req.headers) |header| {
                        if (!std.ascii.eqlIgnoreCase(header.name, "X-Antfly-Trusted-Principal")) continue;
                        service_auth_headers += 1;
                        try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, header.value, "."));
                    }
                    try std.testing.expectEqual(@as(usize, if (self.expect_service_auth) 1 else 0), service_auth_headers);
                    if (self.calls == 1) {
                        var expected_uri_buf: [64]u8 = undefined;
                        const expected_uri = try std.fmt.bufPrint(&expected_uri_buf, "http://node-{d}/", .{self.first_expected_node_id});
                        try std.testing.expect(std.mem.indexOf(u8, req.uri, expected_uri) != null);
                        try std.testing.expect(req.body.len <= self.first_body.len);
                        @memcpy(self.first_body[0..req.body.len], req.body);
                        self.first_body_len = req.body.len;
                        self.first_body_ptr = req.body.ptr;
                        self.first_timeout_ms = timeout_ms;
                        const first_outcome = self.first_outcome orelse return .{ .status = 200 };
                        return switch (first_outcome) {
                            .marked_not_proposed => try http_route_helpers.textResponseWithHeaders(
                                alloc,
                                503,
                                "group leader unavailable",
                                &.{.{
                                    .name = contract.pre_decision_outcome_header,
                                    .value = contract.pre_decision_not_proposed_v1,
                                }},
                            ),
                            .unmarked_unavailable => try http_route_helpers.textResponse(alloc, 503, "proxy unavailable"),
                            .not_sent_transport => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markNotSent();
                                return error.ConnectionRefused;
                            },
                            .post_send_transport => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markMayHaveBeenSent();
                                return error.ConnectionRefused;
                            },
                            .not_sent_timeout => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markNotSent();
                                return error.Timeout;
                            },
                            .post_send_timeout => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markMayHaveBeenSent();
                                return error.Timeout;
                            },
                            // A conforming executor may leave delivery unknown when
                            // it cannot identify its send boundary precisely.
                            .unknown_timeout => return error.Timeout,
                            .not_sent_local_failure => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markNotSent();
                                return error.TestPreDecisionSetupFailure;
                            },
                            .post_send_local_failure => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markMayHaveBeenSent();
                                return error.TestPreDecisionSetupFailure;
                            },
                            .unknown_group => try http_route_helpers.textResponseWithHeaders(
                                alloc,
                                404,
                                "not found",
                                &.{.{
                                    .name = contract.pre_decision_outcome_header,
                                    .value = contract.pre_decision_not_proposed_v1,
                                }},
                            ),
                            .unmarked_unknown_group => try http_route_helpers.textResponse(alloc, 404, "not found"),
                            .forged_leader_unavailable => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markMayHaveBeenSent();
                                return error.GroupLeaderUnavailable;
                            },
                            .forged_unknown_group => {
                                const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                                tracker.markMayHaveBeenSent();
                                return error.UnknownGroup;
                            },
                        };
                    }
                    try std.testing.expectEqual(@as(usize, 2), self.calls);
                    try std.testing.expect(timeout_ms <= self.first_timeout_ms.?);
                    var expected_uri_buf: [64]u8 = undefined;
                    const expected_uri = try std.fmt.bufPrint(&expected_uri_buf, "http://node-{d}/", .{self.fallback_expected_node_id});
                    try std.testing.expect(std.mem.indexOf(u8, req.uri, expected_uri) != null);
                    try std.testing.expectEqualStrings(self.first_body[0..self.first_body_len], req.body);
                    try std.testing.expect(req.body.ptr == self.first_body_ptr.?);
                    return .{ .status = 200 };
                }
            };

            const AllNotProposedExecutor = struct {
                calls: usize = 0,

                fn iface(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    _ = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                    _ = req.header(contract.pre_decision_remaining_ms_header) orelse
                        return error.TestExpectedServerBudget;
                    return try http_route_helpers.textResponseWithHeaders(
                        alloc,
                        503,
                        "group leader unavailable",
                        &.{.{
                            .name = contract.pre_decision_outcome_header,
                            .value = contract.pre_decision_not_proposed_v1,
                        }},
                    );
                }
            };

            const txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            var begin_executor = FakeExecutor{};
            var begin_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, begin_executor.iface());
            try begin_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 2), begin_executor.calls);

            var prepare_executor = FakeExecutor{};
            var prepare_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, prepare_executor.iface());
            try prepare_worker.worker().prepareGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .req = .{ .writes = &.{.{ .key = "doc:1", .value = "{}" }} },
            });
            try std.testing.expectEqual(@as(usize, 2), prepare_executor.calls);

            var authenticated_executor = FakeExecutor{ .expect_service_auth = true };
            var authenticated_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, authenticated_executor.iface());
            _ = authenticated_worker.withInternalServiceAuth("cluster-secret", "cluster-a");
            try authenticated_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 2), authenticated_executor.calls);

            var ambiguous_executor = FakeExecutor{ .first_outcome = .unmarked_unavailable };
            var ambiguous_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, ambiguous_executor.iface());
            try std.testing.expectError(error.UnexpectedHttpStatus, ambiguous_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), ambiguous_executor.calls);

            var not_sent_executor = FakeExecutor{ .first_outcome = .not_sent_transport };
            var not_sent_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, not_sent_executor.iface());
            try not_sent_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 2), not_sent_executor.calls);

            var post_send_executor = FakeExecutor{ .first_outcome = .post_send_transport };
            var post_send_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, post_send_executor.iface());
            try std.testing.expectError(error.ConnectionRefused, post_send_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), post_send_executor.calls);

            var not_sent_timeout_executor = FakeExecutor{ .first_outcome = .not_sent_timeout };
            var not_sent_timeout_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, not_sent_timeout_executor.iface());
            try not_sent_timeout_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 2), not_sent_timeout_executor.calls);

            var post_send_timeout_executor = FakeExecutor{ .first_outcome = .post_send_timeout };
            var post_send_timeout_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, post_send_timeout_executor.iface());
            try std.testing.expectError(error.Timeout, post_send_timeout_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), post_send_timeout_executor.calls);

            var unknown_timeout_executor = FakeExecutor{ .first_outcome = .unknown_timeout };
            var unknown_timeout_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, unknown_timeout_executor.iface());
            try std.testing.expectError(error.Timeout, unknown_timeout_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), unknown_timeout_executor.calls);

            var not_sent_local_failure_executor = FakeExecutor{ .first_outcome = .not_sent_local_failure };
            var not_sent_local_failure_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, not_sent_local_failure_executor.iface());
            try not_sent_local_failure_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 2), not_sent_local_failure_executor.calls);

            var post_send_local_failure_executor = FakeExecutor{ .first_outcome = .post_send_local_failure };
            var post_send_local_failure_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, post_send_local_failure_executor.iface());
            try std.testing.expectError(error.TestPreDecisionSetupFailure, post_send_local_failure_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), post_send_local_failure_executor.calls);

            var forged_leader_executor = FakeExecutor{ .first_outcome = .forged_leader_unavailable };
            var forged_leader_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, forged_leader_executor.iface());
            try std.testing.expectError(error.GroupLeaderUnavailable, forged_leader_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), forged_leader_executor.calls);

            var forged_missing_executor = FakeExecutor{ .first_outcome = .forged_unknown_group };
            var forged_missing_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, forged_missing_executor.iface());
            try std.testing.expectError(error.UnknownGroup, forged_missing_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), forged_missing_executor.calls);

            var missing_executor = FakeExecutor{ .first_outcome = .unknown_group };
            var missing_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, missing_executor.iface());
            try missing_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 2), missing_executor.calls);

            var unmarked_missing_executor = FakeExecutor{ .first_outcome = .unmarked_unknown_group };
            var unmarked_missing_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, unmarked_missing_executor.iface());
            try std.testing.expectError(error.UnexpectedHttpStatus, unmarked_missing_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), unmarked_missing_executor.calls);

            var exhausted_begin_executor = AllNotProposedExecutor{};
            var exhausted_begin_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, exhausted_begin_executor.iface());
            try std.testing.expectError(error.PreDecisionNotProposed, exhausted_begin_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 3), exhausted_begin_executor.calls);

            var expired_candidates_executor = AllNotProposedExecutor{};
            var expired_candidates_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, expired_candidates_executor.iface());
            try std.testing.expectError(error.PreDecisionNotProposed, expired_candidates_worker.beginGroupFromCandidates(
                std.testing.allocator,
                7,
                "docs",
                .{
                    .txn_id = txn_id,
                    .begin_timestamp = 42,
                    .participants = &.{"table2:docs:group:7"},
                },
                1,
                null,
                0,
            ));
            try std.testing.expectEqual(@as(usize, 0), expired_candidates_executor.calls);

            const CandidateSetupRouter = struct {
                fail_group_nodes: bool = false,
                fail_node_uri: ?u64 = null,

                fn iface(self: *@This()) table_router.HostedGroupRouter {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .local_node_id = localNodeId,
                            .local_status = localStatus,
                            .group_leader_node_id = groupLeaderNodeId,
                            .group_node_ids = groupNodeIds,
                            .node_status = nodeStatus,
                            .node_base_uri = nodeBaseUri,
                        },
                    };
                }

                fn localNodeId(_: *anyopaque) u64 {
                    return 99;
                }

                fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                    return .absent;
                }

                fn groupLeaderNodeId(_: *anyopaque, _: u64) ?u64 {
                    return 1;
                }

                fn groupNodeIds(ptr: *anyopaque, alloc: std.mem.Allocator, _: u64, _: table_router.RouteBudget) ![]u64 {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.fail_group_nodes) return error.TestCandidateDiscoveryFailure;
                    return try alloc.dupe(u64, &.{ 1, 2, 3 });
                }

                fn nodeStatus(_: *anyopaque, node_id: u64, _: u64) raft_host.HostedReplicaStatus {
                    return if (node_id >= 1 and node_id <= 3) .active else .absent;
                }

                fn nodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64) !?[]u8 {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.fail_node_uri == node_id) return error.TestCandidateRouteFailure;
                    return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
                }
            };

            var discovery_router = CandidateSetupRouter{ .fail_group_nodes = true };
            var discovery_executor = FakeExecutor{};
            var discovery_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), discovery_router.iface(), undefined, discovery_executor.iface());
            try std.testing.expectError(error.PreDecisionNotProposed, discovery_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 1), discovery_executor.calls);

            var initial_route_router = CandidateSetupRouter{ .fail_node_uri = 1 };
            var initial_route_executor = FakeExecutor{};
            var initial_route_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), initial_route_router.iface(), undefined, initial_route_executor.iface());
            try std.testing.expectError(error.PreDecisionNotProposed, initial_route_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 0), initial_route_executor.calls);

            var initial_encoding_executor = FakeExecutor{};
            var initial_encoding_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, initial_encoding_executor.iface());
            var initial_encoding_failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
            try std.testing.expectError(error.PreDecisionNotProposed, initial_encoding_worker.worker().beginGroup(initial_encoding_failing.allocator(), 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 0), initial_encoding_executor.calls);

            var candidate_route_router = CandidateSetupRouter{ .fail_node_uri = 2 };
            var candidate_route_executor = FakeExecutor{ .fallback_expected_node_id = 3 };
            var candidate_route_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), candidate_route_router.iface(), undefined, candidate_route_executor.iface());
            try candidate_route_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 2), candidate_route_executor.calls);

            var encoding_failure_executor = AllNotProposedExecutor{};
            var encoding_failure_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, encoding_failure_executor.iface());
            var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
            try std.testing.expectError(error.PreDecisionNotProposed, encoding_failure_worker.beginGroupFromCandidates(
                failing.allocator(),
                7,
                "docs",
                .{
                    .txn_id = txn_id,
                    .begin_timestamp = 42,
                    .participants = &.{"table2:docs:group:7"},
                },
                1,
                null,
                std.math.maxInt(u64),
            ));
            try std.testing.expectEqual(@as(usize, 0), encoding_failure_executor.calls);

            var exhausted_prepare_executor = AllNotProposedExecutor{};
            var exhausted_prepare_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, exhausted_prepare_executor.iface());
            try std.testing.expectError(error.GroupLeaderUnavailable, exhausted_prepare_worker.worker().prepareGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .req = .{ .writes = &.{.{ .key = "doc:1", .value = "{}" }} },
            }));
            try std.testing.expectEqual(@as(usize, 3), exhausted_prepare_executor.calls);

            const LocalMissRouter = struct {
                fn iface() table_router.HostedGroupRouter {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .local_node_id = localNodeId,
                            .local_status = localStatus,
                            .group_leader_node_id = groupLeaderNodeId,
                            .group_node_ids = groupNodeIds,
                            .node_status = nodeStatus,
                            .node_base_uri = nodeBaseUri,
                        },
                    };
                }

                fn localNodeId(_: *anyopaque) u64 {
                    return 99;
                }

                fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
                    return .active;
                }

                fn groupLeaderNodeId(_: *anyopaque, _: u64) ?u64 {
                    return 99;
                }

                fn groupNodeIds(_: *anyopaque, alloc: std.mem.Allocator, _: u64, _: table_router.RouteBudget) ![]u64 {
                    return try alloc.dupe(u64, &.{ 99, 2 });
                }

                fn nodeStatus(_: *anyopaque, node_id: u64, _: u64) raft_host.HostedReplicaStatus {
                    return if (node_id == 2) .active else .absent;
                }

                fn nodeBaseUri(_: *anyopaque, alloc: std.mem.Allocator, node_id: u64) !?[]u8 {
                    return try std.fmt.allocPrint(alloc, "http://node-{d}", .{node_id});
                }
            };

            const NullWrites = struct {
                fn source() table_writes.TableWriteSource {
                    return .{ .ptr = undefined, .vtable = &.{
                        .batch = batch,
                        .txn_begin_group_local_with_pre_decision_context = begin,
                        .txn_prepare_group_local_with_pre_decision_context = prepare,
                    } };
                }

                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
                    return null;
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: u64, _: bool, _: []const []const u8, context: PreDecisionContext) anyerror!?void {
                    try std.testing.expect(context.deadline_ns != null);
                    return null;
                }

                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: db_mod.types.TransactionIntentRequest, context: PreDecisionContext) anyerror!?void {
                    try std.testing.expect(context.deadline_ns != null);
                    return null;
                }
            };

            const DeadlineWrites = struct {
                fn source() table_writes.TableWriteSource {
                    return .{ .ptr = undefined, .vtable = &.{
                        .batch = batch,
                        .txn_begin_group_local = begin,
                        .txn_prepare_group_local = prepare,
                        .txn_begin_group_local_with_pre_decision_context = beginWithContext,
                        .txn_prepare_group_local_with_pre_decision_context = prepareWithContext,
                    } };
                }

                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
                    return null;
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: u64, _: bool, _: []const []const u8) anyerror!?void {
                    return error.TestExpectedContextAwareBegin;
                }

                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: db_mod.types.TransactionIntentRequest) anyerror!?void {
                    return error.TestExpectedContextAwarePrepare;
                }

                fn beginWithContext(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: u64, _: bool, _: []const []const u8, _: PreDecisionContext) anyerror!?void {
                    return error.PreDecisionDeadlineExceeded;
                }

                fn prepareWithContext(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: db_mod.types.TransactionIntentRequest, _: PreDecisionContext) anyerror!?void {
                    return error.PreDecisionDeadlineExceeded;
                }
            };

            const AmbiguousContextWrites = struct {
                failure: anyerror,

                fn source(self: *@This()) table_writes.TableWriteSource {
                    return .{ .ptr = self, .vtable = &.{
                        .batch = batch,
                        .txn_begin_group_local_with_pre_decision_context = beginWithContext,
                        .txn_prepare_group_local_with_pre_decision_context = prepareWithContext,
                    } };
                }

                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
                    return null;
                }

                fn beginWithContext(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: u64, _: bool, _: []const []const u8, _: PreDecisionContext) anyerror!?void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return self.failure;
                }

                fn prepareWithContext(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: db_mod.types.TransactionIntentRequest, _: PreDecisionContext) anyerror!?void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return self.failure;
                }
            };

            const LegacyWrites = struct {
                fn source() table_writes.TableWriteSource {
                    return .{ .ptr = undefined, .vtable = &.{
                        .batch = batch,
                        .txn_begin_group_local = begin,
                        .txn_prepare_group_local = prepare,
                    } };
                }

                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
                    return null;
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: u64, _: bool, _: []const []const u8) anyerror!?void {
                    return error.TestUnexpectedLegacyDispatch;
                }

                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: db_mod.types.TransactionIntentRequest) anyerror!?void {
                    return error.TestUnexpectedLegacyDispatch;
                }
            };

            var local_miss_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var local_miss_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), NullWrites.source(), local_miss_executor.iface());
            try local_miss_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 1), local_miss_executor.calls);

            var local_prepare_miss_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var local_prepare_miss_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), NullWrites.source(), local_prepare_miss_executor.iface());
            try local_prepare_miss_worker.worker().prepareGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .req = .{ .writes = &.{.{ .key = "doc:1", .value = "{}" }} },
            });
            try std.testing.expectEqual(@as(usize, 1), local_prepare_miss_executor.calls);

            var local_deadline_begin_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var local_deadline_begin_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), DeadlineWrites.source(), local_deadline_begin_executor.iface());
            try local_deadline_begin_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            });
            try std.testing.expectEqual(@as(usize, 1), local_deadline_begin_executor.calls);

            var local_deadline_prepare_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var local_deadline_prepare_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), DeadlineWrites.source(), local_deadline_prepare_executor.iface());
            try local_deadline_prepare_worker.worker().prepareGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .req = .{ .writes = &.{.{ .key = "doc:1", .value = "{}" }} },
            });
            try std.testing.expectEqual(@as(usize, 1), local_deadline_prepare_executor.calls);

            var ambiguous_context_writes = AmbiguousContextWrites{ .failure = error.DeadlineExceeded };
            var ambiguous_context_begin_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var ambiguous_context_begin_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), ambiguous_context_writes.source(), ambiguous_context_begin_executor.iface());
            try std.testing.expectError(error.DeadlineExceeded, ambiguous_context_begin_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 0), ambiguous_context_begin_executor.calls);

            ambiguous_context_writes.failure = error.Timeout;
            var ambiguous_context_prepare_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var ambiguous_context_prepare_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), ambiguous_context_writes.source(), ambiguous_context_prepare_executor.iface());
            try std.testing.expectError(error.Timeout, ambiguous_context_prepare_worker.worker().prepareGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .req = .{ .writes = &.{.{ .key = "doc:1", .value = "{}" }} },
            }));
            try std.testing.expectEqual(@as(usize, 0), ambiguous_context_prepare_executor.calls);

            var legacy_begin_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var legacy_begin_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), LegacyWrites.source(), legacy_begin_executor.iface());
            try std.testing.expectError(error.UnsupportedOperation, legacy_begin_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 0), legacy_begin_executor.calls);

            var legacy_prepare_executor = FakeExecutor{ .first_outcome = null, .first_expected_node_id = 2 };
            var legacy_prepare_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), LocalMissRouter.iface(), LegacyWrites.source(), legacy_prepare_executor.iface());
            try std.testing.expectError(error.UnsupportedOperation, legacy_prepare_worker.worker().prepareGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .req = .{ .writes = &.{.{ .key = "doc:1", .value = "{}" }} },
            }));
            try std.testing.expectEqual(@as(usize, 0), legacy_prepare_executor.calls);

            var expired_executor = FakeExecutor{};
            var expired_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, expired_executor.iface());
            expired_worker.pre_decision_timeout_ms = 0;
            try std.testing.expectError(error.PreDecisionNotProposed, expired_worker.worker().beginGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .begin_timestamp = 42,
                .participants = &.{"table2:docs:group:7"},
            }));
            try std.testing.expectEqual(@as(usize, 0), expired_executor.calls);

            var expired_prepare_executor = FakeExecutor{};
            var expired_prepare_worker = HostedParticipantWorker.init(unsupportedTestCatalog(), FakeRouter.iface(), undefined, expired_prepare_executor.iface());
            expired_prepare_worker.pre_decision_timeout_ms = 0;
            try std.testing.expectError(error.Timeout, expired_prepare_worker.worker().prepareGroup(std.testing.allocator, 7, "docs", .{
                .txn_id = txn_id,
                .req = .{},
            }));
            try std.testing.expectEqual(@as(usize, 0), expired_prepare_executor.calls);
        }

        test "distributed txn retries an ambiguous coordinator decision under the same id" {
            const Recorder = struct {
                resolve_calls: usize = 0,
                status_calls: usize = 0,
                probe_deadline: u64 = 0,
                retry_deadline: u64 = 0,
                lose_retry: bool = false,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{
                        .begin_group = begin,
                        .prepare_group = prepare,
                        .resolve_group = resolve,
                        .status_group = status,
                        .resolve_group_until = resolveUntil,
                        .status_group_until = statusUntil,
                    } };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.resolve_calls += 1;
                    try std.testing.expectEqual(db_mod.types.TxnStatus.committed, req.status);
                    try std.testing.expectEqual(@as(u64, 0), req.topology_epoch);
                    try std.testing.expectEqual(@as(u64, 10_001), req.commit_version);
                    try std.testing.expectEqual(db_mod.types.SyncLevel.write, req.sync_level);
                    try std.testing.expectEqualDeep(try parseTxnIdHex("00112233445566778899aabbccddeeff"), req.txn_id);
                    if (self.lose_retry) return error.RaftBatchWriteOutcomeUnknown;
                }
                fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.status_calls += 1;
                    if (self.status_calls == 2) return .committed;
                    return error.InjectedStatusFailure;
                }
                fn resolveUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !void {
                    try cancellation.check();
                    try ensureDecisionRecoveryDeadline(deadline_ns);
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.retry_deadline = deadline_ns;
                    return try resolve(ptr, alloc, group_id, table_name, req);
                }
                fn statusUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId, deadline_ns: u64) !db_mod.types.TxnStatus {
                    try ensureDecisionRecoveryDeadline(deadline_ns);
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.status_calls == 0) self.probe_deadline = deadline_ns;
                    return try status(ptr, alloc, group_id, table_name, txn_id);
                }
            };

            var recorder = Recorder{};
            const txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const status = try resolveCoordinatorDecisionAfterFailure(
                std.testing.allocator,
                recorder.worker(),
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 9 },
                .{ .txn_id = txn_id, .commit_version = 10_001, .status = .committed, .topology_epoch = 0, .sync_level = .write },
                error.InjectedResolveFailure,
            );
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, status.status);
            try std.testing.expect(status.barrier_failure == null);
            try std.testing.expectEqual(@as(usize, 1), recorder.status_calls);
            try std.testing.expectEqual(@as(usize, 1), recorder.resolve_calls);

            recorder = .{ .lose_retry = true };
            const deadline = platform_time.monotonicNs() + coordinator_resolution_timeout_ns;
            const confirmed = try resolveCoordinatorDecisionAfterFailureUntil(
                std.testing.allocator,
                recorder.worker(),
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 9 },
                .{ .txn_id = txn_id, .commit_version = 10_001, .status = .committed, .topology_epoch = 0, .sync_level = .enrichments },
                error.EnrichmentRetryInProgress,
                deadline,
            );
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, confirmed.status);
            try std.testing.expect((confirmed.barrier_failure orelse return error.TestUnexpectedResult) == error.EnrichmentRetryInProgress);
            try std.testing.expectEqual(@as(usize, 2), recorder.status_calls);
            try std.testing.expectEqual(@as(usize, 1), recorder.resolve_calls);
            try std.testing.expect(recorder.probe_deadline < recorder.retry_deadline);
            try std.testing.expect(recorder.retry_deadline < deadline);
        }

        test "distributed txn bounds unresolved coordinator decision retries" {
            const Recorder = struct {
                resolve_calls: usize = 0,
                status_calls: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{
                        .begin_group = begin,
                        .prepare_group = prepare,
                        .resolve_group = resolve,
                        .status_group = status,
                        .resolve_group_until = resolveUntil,
                        .status_group_until = statusUntil,
                    } };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.resolve_calls += 1;
                    return error.InjectedResolveFailure;
                }
                fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.status_calls += 1;
                    return error.InjectedStatusFailure;
                }
                fn resolveUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !void {
                    try cancellation.check();
                    try ensureDecisionRecoveryDeadline(deadline_ns);
                    return try resolve(ptr, alloc, group_id, table_name, req);
                }
                fn statusUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId, deadline_ns: u64) !db_mod.types.TxnStatus {
                    try ensureDecisionRecoveryDeadline(deadline_ns);
                    return try status(ptr, alloc, group_id, table_name, txn_id);
                }
            };

            var recorder = Recorder{};
            const txn_id = try parseTxnIdHex("ffeeddccbbaa99887766554433221100");
            try std.testing.expectError(error.CommitDecisionUnknown, resolveCoordinatorDecisionAfterFailureUntil(
                std.testing.allocator,
                recorder.worker(),
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 9 },
                .{ .txn_id = txn_id, .commit_version = 10_001, .status = .committed, .topology_epoch = 42, .sync_level = .write },
                error.InjectedResolveFailure,
                platform_time.monotonicNs() + 10 * std.time.ns_per_ms,
            ));
            try std.testing.expect(recorder.status_calls > 0);
            try std.testing.expect(recorder.resolve_calls > 0);
        }

        test "distributed txn propagates one absolute deadline through ambiguous decision recovery" {
            const Recorder = struct {
                expected_deadline_ns: u64,
                lose_ack: bool = false,
                retry_deadline_ns: u64 = 0,
                status_until_calls: usize = 0,
                resolve_until_calls: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{
                        .begin_group = begin,
                        .prepare_group = prepare,
                        .resolve_group = resolve,
                        .status_group = status,
                        .resolve_group_until = resolveUntil,
                        .status_group_until = statusUntil,
                    } };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {
                    return error.LegacyResolveMustNotRun;
                }
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return error.LegacyStatusMustNotRun;
                }
                fn statusUntil(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, deadline_ns: u64) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.status_until_calls += 1;
                    try std.testing.expectEqual(self.expected_deadline_ns, deadline_ns);
                    if (self.lose_ack) return if (self.resolve_until_calls == 0) .pending else .committed;
                    return error.InjectedStatusFailure;
                }
                fn resolveUntil(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !void {
                    try cancellation.check();
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.resolve_until_calls += 1;
                    self.retry_deadline_ns = deadline_ns;
                    try std.testing.expectEqual(deadline_ns, req.admission_deadline_ns.?);
                    const encoded = try encodeTxnResolveRequest(std.testing.allocator, req);
                    defer std.testing.allocator.free(encoded);
                    try std.testing.expect(std.mem.indexOf(u8, encoded, "deadline") == null);
                    try std.testing.expect(deadline_ns < self.expected_deadline_ns);
                    try std.testing.expectEqual(@as(u64, 42), req.topology_epoch);
                    try std.testing.expectEqual(db_mod.types.TxnStatus.committed, req.status);
                    if (self.lose_ack) return error.ReadUnavailable;
                }
            };

            const deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s;
            var recorder = Recorder{ .expected_deadline_ns = deadline_ns };
            const status = try resolveCoordinatorDecisionAfterFailureUntil(
                std.testing.allocator,
                recorder.worker(),
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 9 },
                .{ .txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff"), .commit_version = 10_001, .status = .committed, .topology_epoch = 42, .sync_level = .write },
                error.InjectedResolveFailure,
                deadline_ns,
            );
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, status.status);
            try std.testing.expect(status.barrier_failure == null);
            try std.testing.expectEqual(@as(usize, 1), recorder.status_until_calls);
            try std.testing.expectEqual(@as(usize, 1), recorder.resolve_until_calls);

            // A terminal probe proves the decision but cannot certify the barrier.
            var lost = Recorder{ .expected_deadline_ns = deadline_ns, .lose_ack = true };
            const recovered = try resolveCoordinatorDecisionAfterFailureUntil(
                std.testing.allocator,
                lost.worker(),
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 9 },
                .{ .txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff"), .commit_version = 10_001, .status = .committed, .topology_epoch = 42, .sync_level = .write },
                error.InjectedResolveFailure,
                deadline_ns,
            );
            try std.testing.expect(lost.retry_deadline_ns < deadline_ns);
            try std.testing.expectEqual(@as(usize, 2), lost.status_until_calls);
            try std.testing.expectEqual(@as(usize, 1), lost.resolve_until_calls);
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, recovered.status);
            try std.testing.expect((recovered.barrier_failure orelse return error.TestUnexpectedResult) == error.ReadUnavailable);

            const LocalProbe = struct {
                expected_deadline_ns: u64,
                calls: usize = 0,

                fn source(self: *@This()) table_writes.TableWriteSource {
                    return .{ .ptr = self, .vtable = &.{
                        .batch = batch,
                        .txn_status_group_linearizable_until = statusUntil,
                    } };
                }

                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
                    return error.TestUnexpectedBatch;
                }

                fn statusUntil(
                    ptr: *anyopaque,
                    _: std.mem.Allocator,
                    _: u64,
                    _: []const u8,
                    _: db_mod.types.TxnId,
                    observed_deadline_ns: u64,
                ) !?db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(self.expected_deadline_ns, observed_deadline_ns);
                    return .committed;
                }
            };
            var local_probe = LocalProbe{ .expected_deadline_ns = deadline_ns };
            var local_worker = LocalTableWriteParticipantWorker.init(local_probe.source());
            try std.testing.expectEqual(
                db_mod.types.TxnStatus.committed,
                try local_worker.worker().statusGroupUntil(
                    std.testing.allocator,
                    7001,
                    "docs",
                    try parseTxnIdHex("00112233445566778899aabbccddeeff"),
                    deadline_ns,
                ),
            );
            try std.testing.expectEqual(@as(usize, 1), local_probe.calls);
        }

        test "distributed txn coordinator abort retries only a confirmed pending decision within one deadline" {
            const Recorder = struct {
                const Status = db_mod.types.TxnStatus;
                first: Status = .pending,
                last: Status = .aborted,
                first_code: u16 = 504,
                first_body: []const u8 = "request deadline exceeded",
                unavailable: bool = false,
                lose_retry: bool = false,
                calls: usize = 0,
                remaining: u32 = 5000,
                scoped: bool = false,
                valid: bool = true,

                fn run(self: *@This()) !void {
                    var hosted = HostedParticipantWorker.init(unsupportedTestCatalog(), ParticipantTestRouter.iface(), undefined, .{ .ptr = self, .vtable = &.{ .execute = execute } });
                    _ = hosted.withInternalServiceAuth("recovery-service-test-secret", "cluster-a");
                    const coordinator: ParticipantTxn = .{
                        .table_name = "docs",
                        .group_id = 7,
                        .topology_epoch = 11,
                        .restore_staging_scope = if (self.scoped) @splat(1) else null,
                        .restore_staging_plan_id = if (self.scoped) @splat(2) else null,
                    };
                    const result = confirmCoordinatorAbort(std.testing.allocator, hosted.worker(), coordinator, @splat(3), 42);
                    try std.testing.expect(self.valid);
                    return result;
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    const probe = self.calls % 2 == 0;
                    const expected = if (probe)
                        try encodeTxnStatusRequestWithScope(alloc, .{
                            .txn_id = @splat(3),
                            .restore_staging_scope = if (self.scoped) @splat(1) else null,
                            .restore_staging_plan_id = if (self.scoped) @splat(2) else null,
                        })
                    else
                        try encodeTxnResolveRequest(alloc, .{
                            .txn_id = @splat(3),
                            .status = .aborted,
                            .commit_version = 42,
                            .sync_level = .write,
                            .restore_staging_scope = if (self.scoped) @splat(1) else null,
                            .restore_staging_plan_id = if (self.scoped) @splat(2) else null,
                        });
                    defer alloc.free(expected);
                    const suffix = if (probe) "/7/tables/docs/txn-status" else "/7/tables/docs/txn-resolve";
                    if (!std.mem.endsWith(u8, req.uri, suffix) or !std.mem.eql(u8, expected, req.body) or
                        req.header("X-Antfly-Trusted-Principal") == null) self.valid = false;
                    if (self.calls > 1) {
                        const remaining = req.timeout_ms orelse 0;
                        if (remaining == 0 or remaining > self.remaining) self.valid = false;
                        self.remaining = remaining;
                    }
                    if (self.calls == 1) return .{ .status = self.first_code, .body = try alloc.dupe(u8, self.first_body) };
                    if (probe) {
                        if (self.unavailable) return error.Timeout;
                        return .{ .status = 200, .body = try encodeTxnStatusResponse(alloc, .{ .status = if (self.calls == 2) self.first else self.last }) };
                    }
                    if (self.lose_retry) return error.Timeout;
                    return .{ .status = 200 };
                }
            };
            for ([_]bool{ false, true }) |scoped| {
                var recovered: Recorder = .{ .scoped = scoped };
                try recovered.run();
                try std.testing.expectEqual(@as(usize, 3), recovered.calls);
                for ([_]Recorder.Status{ .aborted, .pending, .committed }) |last| {
                    var lost: Recorder = .{ .scoped = scoped, .lose_retry = true, .last = last };
                    if (last == .aborted) try lost.run() else try std.testing.expectError(error.AbortDecisionNotDurable, lost.run());
                    try std.testing.expectEqual(@as(usize, 4), lost.calls);
                }
            }
            var aborted: Recorder = .{ .first = .aborted };
            try aborted.run();
            try std.testing.expectEqual(@as(usize, 2), aborted.calls);
            var failures = [_]Recorder{
                .{ .first = .committed },
                .{ .unavailable = true },
                .{ .first_code = 409, .first_body = "decision conflict" },
                .{ .first_code = 403 },
                .{ .first_body = "gateway timeout" },
            };
            for (&failures) |*failed| {
                try std.testing.expectError(error.AbortDecisionNotDurable, failed.run());
                try std.testing.expectEqual(@as(usize, 2), failed.calls);
            }
        }

        test "distributed txn scoped follower redelivery preserves the exact decision and bounds failure" {
            const Fixture = struct {
                expected: TxnResolveRequest,
                calls: usize = 0,
                failure: anyerror = error.UnexpectedHttpStatus,
                recovery_failure: ?anyerror = null,
                fn resolveGroupWithCancellation(self: *@This(), _: std.mem.Allocator, group: u64, table: []const u8, req: TxnResolveRequest, _: db_mod.types.CancellationToken) !void {
                    try std.testing.expectEqual(@as(u64, 42), group);
                    try std.testing.expectEqualStrings("hidden", table);
                    try std.testing.expectEqualDeep(self.expected, req);
                    self.calls += 1;
                    if (self.calls != 2 or self.failure != error.UnexpectedHttpStatus) return self.failure;
                }
                fn resolveGroupUntil(self: *@This(), _: std.mem.Allocator, group: u64, table: []const u8, req: TxnResolveRequest, deadline_ns: u64) !void {
                    const now = platform_time.monotonicNs();
                    try std.testing.expect(deadline_ns > now and deadline_ns - now <= coordinator_resolution_timeout_ns);
                    try std.testing.expectEqual(@as(u64, 42), group);
                    try std.testing.expectEqualStrings("hidden", table);
                    try std.testing.expectEqualDeep(self.expected, req);
                    self.calls += 1;
                    if (self.recovery_failure) |err| return err;
                }
                fn deliver(self: *@This()) !void {
                    self.calls = 0;
                    return deliverFollowerDecision(self, std.testing.allocator, 42, "hidden", self.expected, .none);
                }
            };
            var fixture: Fixture = .{ .expected = .{ .txn_id = @splat(1), .commit_version = 17, .status = .committed, .sync_level = .write, .restore_staging_scope = @splat(2), .restore_staging_plan_id = @splat(3) } };
            for ([_]db_mod.types.TxnStatus{ .committed, .aborted }) |status| {
                fixture.expected.status = status;
                try fixture.deliver();
                try std.testing.expectEqual(@as(usize, 2), fixture.calls);
            }
            fixture.failure = error.DecisionConflict;
            try std.testing.expectError(error.DecisionConflict, fixture.deliver());
            try std.testing.expectEqual(@as(usize, 1), fixture.calls);
            fixture.failure = error.ConnectionResetByPeer;
            try std.testing.expectError(error.ConnectionResetByPeer, fixture.deliver());
            try std.testing.expectEqual(@as(usize, 3), fixture.calls);
            for ([_]db_mod.types.TxnStatus{ .committed, .aborted }) |status| {
                fixture.expected.status = status;
                fixture.failure = error.Cancelled;
                fixture.recovery_failure = null;
                try fixture.deliver();
                try std.testing.expectEqual(@as(usize, 2), fixture.calls);
                fixture.failure = error.Canceled;
                fixture.recovery_failure = error.CommitDecisionUnknown;
                try std.testing.expectError(error.CommitDecisionUnknown, fixture.deliver());
                try std.testing.expectEqual(@as(usize, 2), fixture.calls);
            }
            fixture.expected.restore_staging_scope = null;
            fixture.expected.restore_staging_plan_id = null;
            try std.testing.expectError(error.Canceled, fixture.deliver());
            try std.testing.expectEqual(@as(usize, 1), fixture.calls);
            fixture.failure = error.ConnectionResetByPeer;
            try std.testing.expectError(error.ConnectionResetByPeer, fixture.deliver());
            try std.testing.expectEqual(@as(usize, 1), fixture.calls);
        }

        test "distributed txn abort fanout preserves durable ordering contact evidence and bounded recovery" {
            const vopr = @import("vopr");
            const alloc = std.testing.allocator;
            const Mode = enum { normal, lost_coordinator_reply, unconfirmed_coordinator, contact_mask, retained };
            for ([_]Mode{ .normal, .lost_coordinator_reply, .unconfirmed_coordinator, .contact_mask, .retained }) |mode| {
                var sim = try vopr.vopr_io.VoprIo.init(.{ .required = .of(&.{ .clock_read, .sleep, .task_scheduling, .synchronization }) });
                defer sim.deinit();
                const participants = [_]ParticipantTxn{
                    .{ .table_name = "docs", .group_id = 1001, .topology_epoch = 1 },
                    .{ .table_name = "docs", .group_id = 1002, .topology_epoch = 1 },
                    .{ .table_name = "docs", .group_id = 1003, .topology_epoch = 1 },
                    .{ .table_name = "docs", .group_id = 1004, .topology_epoch = 1 },
                    .{ .table_name = "docs", .group_id = 1005, .topology_epoch = 1 },
                };
                const ids = [_][]const u8{ "1", "2", "3", "4", "5" };
                var slots: [5]ParticipantFanoutSlot = @splat(.{ .may_have_transaction_state = true });
                slots[1].may_have_transaction_state = false;
                const Recorder = struct {
                    io: std.Io,
                    mode: Mode,
                    participants: []const ParticipantTxn,
                    ids: []const []const u8,
                    slots: []ParticipantFanoutSlot,
                    durable_coordinator: bool = false,
                    active: usize = 0,
                    peak: usize = 0,
                    overlap: std.Io.Event = .unset,
                    invoked: [5]bool = @splat(false),
                    resolved: [5]bool = @splat(false),
                    acknowledged: [5]bool = @splat(false),
                    failure: ?anyerror = null,
                    fn worker(self: *@This()) ParticipantWorker {
                        return .{ .ptr = self, .vtable = &.{ .begin_group = begin, .prepare_group = prepare, .resolve_group = resolve, .status_group = status, .acknowledge_group = acknowledge } };
                    }
                    fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                    fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                    fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnResolveRequest) !void {
                        const self: *@This() = @ptrCast(@alignCast(ptr));
                        try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, req.status);
                        try std.testing.expectEqual(db_mod.types.SyncLevel.write, req.sync_level);
                        const i: usize = @intCast(group - 1001);
                        self.invoked[i] = true;
                        if (i == 0) {
                            try self.io.sleep(.fromMilliseconds(5), .awake);
                            if (self.mode == .unconfirmed_coordinator) return error.Timeout;
                            self.durable_coordinator = true;
                            if (self.mode == .lost_coordinator_reply) return error.Timeout;
                            return;
                        }
                        try std.testing.expect(self.durable_coordinator);
                        self.active += 1;
                        defer self.active -= 1;
                        self.peak = @max(self.peak, self.active);
                        // Prove overlap through a handshake, not the scheduler's
                        // choice between a new task and an advancing timer.
                        // Sequential fanout now deadlocks this test explicitly.
                        // The first wave may contain a single contacted owner
                        // in contact-mask mode; the final wave always has two.
                        if (i >= 3) {
                            if (self.active == 2) self.overlap.set(self.io);
                            try self.overlap.wait(self.io);
                        }
                        try self.io.sleep(.fromMilliseconds(2), .awake);
                        if (i == 2) {
                            if (self.mode == .contact_mask) {
                                self.resolved[i] = true; // Definitely no participant state.
                                return error.TxnNotFound;
                            }
                            return error.LeaderUnavailable;
                        }
                        self.resolved[i] = true;
                    }
                    fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                        const self: *@This() = @ptrCast(@alignCast(ptr));
                        return if (self.durable_coordinator) .aborted else .pending;
                    }
                    fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnAcknowledgeRequest) !void {
                        const self: *@This() = @ptrCast(@alignCast(ptr));
                        try std.testing.expectEqual(@as(u64, 1001), group);
                        try std.testing.expect(self.durable_coordinator);
                        const i: usize = req.participant[0] - '1';
                        if (!(self.mode == .contact_mask and i == 1)) try std.testing.expect(self.resolved[i]);
                        if (i == 4) return error.TestAckLost;
                        self.acknowledged[i] = true;
                    }
                    fn run(self: *@This()) void {
                        const txn_id = parseTxnIdHex("00112233445566778899aabbccddeeff") catch unreachable;
                        const options: ExecuteOptions = .{ .fanout_io = self.io, .max_parallel_participants = 2 };
                        if (self.mode == .contact_mask or self.mode == .retained) {
                            abortParticipantsWithContactMask(alloc, self.worker(), txn_id, 77, self.participants, self.ids, self.slots, self.mode == .retained, options) catch |err| {
                                self.failure = err;
                            };
                        } else {
                            abortParticipantsWithOptions(alloc, self.worker(), txn_id, 77, self.participants, self.ids, self.participants.len, self.slots, options) catch |err| {
                                self.failure = err;
                            };
                        }
                    }
                };
                var recorder = Recorder{ .io = sim.io(), .mode = mode, .participants = &participants, .ids = &ids, .slots = &slots };
                _ = sim.io().async(Recorder.run, .{&recorder});
                var enabled: vopr.transition.List = .{};
                defer enabled.deinit(alloc);
                var events: vopr.event.Sink = .{};
                defer events.deinit(alloc);
                while (!sim.scheduler().quiescent()) {
                    enabled.items.clearRetainingCapacity();
                    try sim.scheduler().enumerateReady(&enabled, alloc);
                    try enabled.canonicalize();
                    if (enabled.items.items.len == 0) return error.VoprAbortFanoutDeadlock;
                    try sim.scheduler().executeReady(enabled.items.items[0].id, &events, alloc);
                }
                if (mode == .unconfirmed_coordinator) {
                    try std.testing.expectEqual(@as(?anyerror, error.AbortDecisionNotDurable), recorder.failure);
                    try std.testing.expectEqual(@as(usize, 0), recorder.peak);
                    for (recorder.invoked[1..]) |invoked| try std.testing.expect(!invoked);
                } else {
                    try std.testing.expectEqual(@as(?anyerror, null), recorder.failure);
                    try std.testing.expectEqual(@as(usize, 2), recorder.peak);
                    try std.testing.expectEqual(mode != .contact_mask, recorder.invoked[1]);
                    try std.testing.expectEqual(mode == .contact_mask, recorder.acknowledged[2]);
                    try std.testing.expect(recorder.acknowledged[1] and recorder.acknowledged[3]);
                    try std.testing.expect(!recorder.acknowledged[4]);
                    try std.testing.expectEqual(@as(?anyerror, error.TestAckLost), slots[4].acknowledgement_err);
                }
                try sim.ensureNoCapabilityViolation();
            }
        }

        test "distributed txn participant fanout is bounded and concurrent" {
            const Recorder = struct {
                active: std.atomic.Value(usize) = .init(0),
                peak: std.atomic.Value(usize) = .init(0),
                calls: std.atomic.Value(usize) = .init(0),
                source_votes: std.atomic.Value(usize) = .init(0),

                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{
                        .begin_group = begin,
                        .prepare_group = prepare,
                        .resolve_group = resolve,
                        .status_group = status,
                    } };
                }

                fn updatePeak(self: *@This(), current: usize) void {
                    var observed = self.peak.load(.monotonic);
                    while (current > observed) {
                        observed = self.peak.cmpxchgWeak(observed, current, .monotonic, .monotonic) orelse return;
                    }
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, request: TxnPrepareRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (request.req.dag_domains.len != 0) try std.testing.expectEqual(@as(usize, 2), self.source_votes.load(.acquire));
                    const current = self.active.fetchAdd(1, .acq_rel) + 1;
                    self.updatePeak(current);
                    _ = self.calls.fetchAdd(1, .monotonic);
                    sleepNs(10 * std.time.ns_per_ms);
                    _ = self.active.fetchSub(1, .acq_rel);
                    if (request.req.dag_domains.len == 0) _ = self.source_votes.fetchAdd(1, .release);
                }
                fn resolve(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
            };

            var recorder = Recorder{};
            const vote = db_mod.types.DagDomainPrepare.fromSourceEffects(@splat(1), 1, 0, @splat(2), @splat(3), &.{});
            const participants = [_]ParticipantTxn{
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 1, .dag_domains = &.{vote} },
                .{ .table_name = "docs", .group_id = 7002, .topology_epoch = 1 },
                .{ .table_name = "docs", .group_id = 7003, .topology_epoch = 1, .dag_domains = &.{vote} },
                .{ .table_name = "docs", .group_id = 7004, .topology_epoch = 1 },
            };
            var slots: [participants.len]ParticipantFanoutSlot = undefined;
            var io_impl = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(4) });
            defer io_impl.deinit();

            runPrepareFanout(
                recorder.worker(),
                try parseTxnIdHex("00112233445566778899aabbccddeeff"),
                &participants,
                &slots,
                .{ .fanout_io = io_impl.io(), .max_parallel_participants = 2 },
            );
            try std.testing.expectEqual(@as(usize, participants.len), recorder.calls.load(.acquire));
            try std.testing.expectEqual(@as(usize, 2), recorder.peak.load(.acquire));
            try std.testing.expect(firstFanoutError(&slots) == null);
        }

        test "distributed txn participant ids preserve embedded group markers" {
            const alloc = std.testing.allocator;

            const table_name = "docs:group:shadow";
            const participant = try participantIdForGroup(alloc, table_name, 42);
            defer alloc.free(participant);

            const parsed = parseParticipantRef(participant) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings(table_name, parsed.table_name);
            try std.testing.expectEqual(@as(u64, 42), parsed.group_id);

            const legacy = parseParticipantRef("table:docs:group:42") orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("docs", legacy.table_name);
            try std.testing.expectEqual(@as(u64, 42), legacy.group_id);
        }

        test "txn prepare parser preserves raw JSON object values" {
            const alloc = std.testing.allocator;
            const txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const body = try encodeTxnPrepareRequest(alloc, .{
                .txn_id = txn_id,
                .topology_epoch = 7,
                .req = .{
                    .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }},
                },
            });
            defer alloc.free(body);

            var parsed = try parseTxnPrepareRequest(alloc, body);
            defer freeTxnPrepareRequest(alloc, &parsed);

            try std.testing.expectEqual(@as(usize, 1), parsed.req.writes.len);
            try std.testing.expectEqualStrings("{\"title\":\"alpha\"}", parsed.req.writes[0].value);
        }

        test "txn prepare parser round-trips transforms" {
            const alloc = std.testing.allocator;
            const txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const body = try encodeTxnPrepareRequest(alloc, .{
                .txn_id = txn_id,
                .topology_epoch = 7,
                .req = .{
                    .transforms = &.{.{
                        .key = "doc:a",
                        .operations = &.{
                            .{ .op = .set, .path = "status", .value_json = "\"updated\"" },
                            .{ .op = .min, .path = "priority", .value_json = "2" },
                            .{ .op = .max, .path = "version", .value_json = "3" },
                        },
                        .upsert = true,
                    }},
                },
            });
            defer alloc.free(body);

            var parsed = try parseTxnPrepareRequest(alloc, body);
            defer freeTxnPrepareRequest(alloc, &parsed);

            try std.testing.expectEqual(@as(usize, 1), parsed.req.transforms.len);
            try std.testing.expect(parsed.req.transforms[0].upsert);
            try std.testing.expectEqualStrings("doc:a", parsed.req.transforms[0].key);
            try std.testing.expectEqual(db_mod.types.TransformOpType.set, parsed.req.transforms[0].operations[0].op);
            try std.testing.expectEqualStrings("\"updated\"", parsed.req.transforms[0].operations[0].value_json.?);
            try std.testing.expectEqual(db_mod.types.TransformOpType.min, parsed.req.transforms[0].operations[1].op);
            try std.testing.expectEqualStrings("2", parsed.req.transforms[0].operations[1].value_json.?);
        }

        test "transaction request parsers release owned prefixes after malformed input" {
            const alloc = std.testing.allocator;
            const malformed_begin_requests = [_][]const u8{
                \\{"txn_id":"00112233445566778899aabbccddeeff","begin_timestamp":1,"topology_epoch":2,"participants":["table2:4:docs:group:7",7]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","begin_timestamp":1,"topology_epoch":2,"retain_terminal":"invalid","participants":["table2:4:docs:group:7"]}
                ,
            };
            for (malformed_begin_requests) |body| {
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnBeginRequest(alloc, body));
            }

            const malformed_prepare_requests = [_][]const u8{
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":2,"writes":[{"key":"doc:a","value":{"title":"alpha"}},{"key":"doc:b"}],"deletes":[],"transforms":[],"predicates":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":2,"writes":[{"key":"doc:a","value":{"title":"alpha"}}],"deletes":["doc:b",7],"transforms":[],"predicates":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":2,"writes":[{"key":"doc:a","value":{"title":"alpha"}}],"deletes":["doc:b"],"transforms":[{"key":"doc:c","operations":[{"op":"$set","path":"status","value":"ready"}],"upsert":"invalid"}],"predicates":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":2,"writes":[{"key":"doc:a","value":{"title":"alpha"}}],"deletes":["doc:b"],"transforms":[{"key":"doc:c","operations":[{"op":"$set","path":"status","value":"ready"}],"upsert":true}],"predicates":[{"key":"doc:d","expected_version":1},7]}
                ,
            };
            for (malformed_prepare_requests) |body| {
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, body));
            }
        }

        test "transaction request parsers reject invalid unsigned integers and accept legacy epochs" {
            const alloc = std.testing.allocator;
            const malformed_begin_requests = [_][]const u8{
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":2,"participants":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","begin_timestamp":"1","topology_epoch":2,"participants":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","begin_timestamp":-1,"topology_epoch":2,"participants":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","begin_timestamp":1,"topology_epoch":-1,"participants":[]}
                ,
            };
            for (malformed_begin_requests) |body| {
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnBeginRequest(alloc, body));
            }

            const malformed_prepare_requests = [_][]const u8{
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":"2","writes":[],"deletes":[],"transforms":[],"predicates":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":-1,"writes":[],"deletes":[],"transforms":[],"predicates":[]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","writes":[],"deletes":[],"transforms":[],"predicates":[{"key":"doc:a"}]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","writes":[],"deletes":[],"transforms":[],"predicates":[{"key":"doc:a","expected_version":"1"}]}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","writes":[],"deletes":[],"transforms":[],"predicates":[{"key":"doc:a","expected_version":-1}]}
                ,
            };
            for (malformed_prepare_requests) |body| {
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, body));
            }

            const malformed_resolve_requests = [_][]const u8{
                \\{"txn_id":"00112233445566778899aabbccddeeff","status":"committed"}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","status":"committed","commit_version":"1"}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","status":"committed","commit_version":-1}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","status":"committed","commit_version":1,"topology_epoch":"2"}
                ,
                \\{"txn_id":"00112233445566778899aabbccddeeff","status":"committed","commit_version":1,"topology_epoch":-1}
                ,
            };
            for (malformed_resolve_requests) |body| {
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnResolveRequest(alloc, body));
            }

            var legacy_begin = try parseTxnBeginRequest(
                alloc,
                \\{"txn_id":"00112233445566778899aabbccddeeff","begin_timestamp":1,"participants":[]}
                ,
            );
            defer freeTxnBeginRequest(alloc, &legacy_begin);
            try std.testing.expectEqual(@as(u64, 0), legacy_begin.topology_epoch);

            var legacy_prepare = try parseTxnPrepareRequest(
                alloc,
                \\{"txn_id":"00112233445566778899aabbccddeeff","writes":[],"deletes":[],"transforms":[],"predicates":[]}
                ,
            );
            defer freeTxnPrepareRequest(alloc, &legacy_prepare);
            try std.testing.expectEqual(@as(u64, 0), legacy_prepare.topology_epoch);

            var max_begin = try parseTxnBeginRequest(
                alloc,
                \\{"txn_id":"00112233445566778899aabbccddeeff","begin_timestamp":18446744073709551615,"topology_epoch":18446744073709551615,"participants":[]}
                ,
            );
            defer freeTxnBeginRequest(alloc, &max_begin);
            try std.testing.expectEqual(std.math.maxInt(u64), max_begin.begin_timestamp);
            try std.testing.expectEqual(std.math.maxInt(u64), max_begin.topology_epoch);

            var max_prepare = try parseTxnPrepareRequest(
                alloc,
                \\{"txn_id":"00112233445566778899aabbccddeeff","topology_epoch":18446744073709551615,"writes":[],"deletes":[],"transforms":[],"predicates":[{"key":"doc:a","expected_version":18446744073709551615}]}
                ,
            );
            defer freeTxnPrepareRequest(alloc, &max_prepare);
            try std.testing.expectEqual(std.math.maxInt(u64), max_prepare.topology_epoch);
            try std.testing.expectEqual(std.math.maxInt(u64), max_prepare.req.predicates[0].expected_version);

            const max_resolve = try parseTxnResolveRequest(
                alloc,
                \\{"txn_id":"00112233445566778899aabbccddeeff","status":"committed","commit_version":18446744073709551615,"topology_epoch":18446744073709551615}
                ,
            );
            try std.testing.expectEqual(std.math.maxInt(u64), max_resolve.commit_version);
            try std.testing.expectEqual(std.math.maxInt(u64), max_resolve.topology_epoch);
        }

        test "txn resolve codec preserves sync level and accepts legacy requests" {
            const alloc = std.testing.allocator;
            const txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const encoded = try encodeTxnResolveRequest(alloc, .{
                .txn_id = txn_id,
                .status = .committed,
                .commit_version = 42,
                .topology_epoch = 7,
                .sync_level = .full_index,
            });
            defer alloc.free(encoded);
            const decoded = try parseTxnResolveRequest(alloc, encoded);
            try std.testing.expectEqual(@as(u64, 7), decoded.topology_epoch);
            try std.testing.expectEqual(db_mod.types.SyncLevel.full_index, decoded.sync_level);

            const legacy = try parseTxnResolveRequest(
                alloc,
                "{\"txn_id\":\"00112233445566778899aabbccddeeff\",\"status\":\"committed\",\"commit_version\":42}",
            );
            try std.testing.expectEqual(@as(u64, 0), legacy.topology_epoch);
            try std.testing.expectEqual(db_mod.types.SyncLevel.propose, legacy.sync_level);
        }

        test "txn acknowledgement codec preserves participant identity" {
            const alloc = std.testing.allocator;
            const txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const encoded = try encodeTxnAcknowledgeRequest(alloc, .{
                .txn_id = txn_id,
                .participant = "table2:00000004:docs:7002",
            });
            defer alloc.free(encoded);
            var decoded = try parseTxnAcknowledgeRequest(alloc, encoded);
            defer freeTxnAcknowledgeRequest(alloc, &decoded);
            try std.testing.expectEqualSlices(u8, &txn_id, &decoded.txn_id);
            try std.testing.expectEqualStrings("table2:00000004:docs:7002", decoded.participant);
        }

        test "distributed txn abort durably resolves attempted participants and acknowledges untouched participants" {
            const participants = [_]ParticipantTxn{
                .{ .table_name = "docs", .group_id = 7001, .topology_epoch = 1 },
                .{ .table_name = "docs", .group_id = 7002, .topology_epoch = 1 },
                .{ .table_name = "docs", .group_id = 7003, .topology_epoch = 1 },
            };
            const participant_ids = [_][]const u8{
                "table2:00000004:docs:7001",
                "table2:00000004:docs:7002",
                "table2:00000004:docs:7003",
            };
            const txn_id = try parseTxnIdHex("abcdefabcdefabcdefabcdefabcdefab");

            const Recorder = struct {
                resolved_groups: [3]u64 = undefined,
                resolved_count: usize = 0,
                acknowledgements: [2][]const u8 = undefined,
                acknowledgement_count: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{
                        .begin_group = begin,
                        .prepare_group = prepare,
                        .resolve_group = resolve,
                        .status_group = status,
                        .acknowledge_group = acknowledge,
                    } };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, req.status);
                    try std.testing.expectEqual(db_mod.types.SyncLevel.write, req.sync_level);
                    self.resolved_groups[self.resolved_count] = group_id;
                    self.resolved_count += 1;
                }
                fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, req: TxnAcknowledgeRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(u64, 7001), group_id);
                    self.acknowledgements[self.acknowledgement_count] = req.participant;
                    self.acknowledgement_count += 1;
                }
            };

            var partial = Recorder{};
            try abortParticipants(
                std.testing.allocator,
                partial.worker(),
                txn_id,
                10_001,
                &participants,
                &participant_ids,
                1,
            );
            try std.testing.expectEqual(@as(usize, 1), partial.resolved_count);
            try std.testing.expectEqual(@as(u64, 7001), partial.resolved_groups[0]);
            try std.testing.expectEqual(@as(usize, 2), partial.acknowledgement_count);
            try std.testing.expectEqualStrings(participant_ids[1], partial.acknowledgements[0]);
            try std.testing.expectEqualStrings(participant_ids[2], partial.acknowledgements[1]);

            var fully_begun = Recorder{};
            try abortParticipants(
                std.testing.allocator,
                fully_begun.worker(),
                txn_id,
                10_001,
                &participants,
                &participant_ids,
                participants.len,
            );
            try std.testing.expectEqual(@as(usize, 3), fully_begun.resolved_count);
            try std.testing.expectEqual(@as(usize, 2), fully_begun.acknowledgement_count);
        }

        test "data raft ordered history distributed txn coordinator groups by range and commits all participants" {
            const FakeCatalog = struct {
                var snapshots: usize = 0;
                var initial_snapshot_failure: ?anyerror = null;

                fn iface() table_catalog.CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    snapshots += 1;
                    if (initial_snapshot_failure) |err| return err;
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{ .{ .table_id = 7, .name = "docs", .placement_role = "data" }, .{ .table_id = 8, .name = "audit", .placement_role = "data" } })[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                            .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                            .{ .group_id = 8001, .table_id = 8, .start_key = "", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                reject_origin: bool = false,
                labelled_begin_failure: ?anyerror = null,
                status_calls: usize = 0,
                begins: std.ArrayListUnmanaged(u64) = .empty,
                prepares: std.ArrayListUnmanaged(u64) = .empty,
                read_only_prepares: usize = 0,
                integrity_prepares: usize = 0,
                semantic_prepares: usize = 0,
                activation_prepares: usize = 0,
                range_prepares: usize = 0,
                bound_prepares: usize = 0,
                includes_audit: bool = false,
                audit_only_peer: bool = false,
                coordinator_group: u64 = 7001,
                resolves: std.ArrayListUnmanaged(struct {
                    group_id: u64,
                    status: db_mod.types.TxnStatus,
                    sync_level: db_mod.types.SyncLevel,
                }) = .empty,
                acknowledgements: std.ArrayListUnmanaged(u64) = .empty,

                pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
                    self.begins.deinit(alloc);
                    self.prepares.deinit(alloc);
                    self.resolves.deinit(alloc);
                    self.acknowledgements.deinit(alloc);
                }

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .supports_transaction_producers = self.labelled_begin_failure != null,
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                            .acknowledge_group = acknowledge,
                        },
                    };
                }

                fn begin(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, req: TxnBeginRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.reject_origin) return error.SourceTransactionIdentityConflict;
                    if (self.labelled_begin_failure) |failure| return failure;
                    try std.testing.expectEqual(@as(usize, if (self.includes_audit) 3 else 2), req.participants.len);
                    if (self.includes_audit) {
                        try std.testing.expectEqualStrings("table2:00000004:docs:7002", req.participants[0]);
                        try std.testing.expectEqualStrings("table2:00000005:audit:8001", req.participants[1]);
                        try std.testing.expectEqualStrings("table2:00000004:docs:7001", req.participants[2]);
                    }
                    try self.begins.append(std.testing.allocator, group_id);
                }

                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, req: TxnPrepareRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (req.route_fence) |fence| {
                        try std.testing.expectEqual(group_id, fence.route.group_id);
                        try std.testing.expectEqual(@as(u64, if (group_id == 8001) 8 else 7), fence.table_id);
                        try std.testing.expectEqual(@as([32]u8, @splat('1')), fence.metadata_incarnation.?);
                        try std.testing.expectEqual(@as(?u32, if (group_id == 8001) null else 7), req.req.schema_version);
                        if (group_id != 8001) try std.testing.expectEqual(db_mod.types.CommitRequires.direct_enrichments, req.req.commit_requires.?);
                        self.bound_prepares += 1;
                    }
                    try std.testing.expect(req.req.writes.len + req.req.deletes.len + req.req.predicates.len + req.req.integrity.len + req.req.range_guards.len > 0);
                    if (req.req.graph_writes.len != 0 or req.req.graph_deletes.len != 0) {
                        try std.testing.expectEqual(@as(u64, 7002), group_id);
                        try std.testing.expectEqual(@as(usize, 1), req.req.graph_writes.len);
                        try std.testing.expectEqual(@as(usize, 1), req.req.graph_deletes.len);
                        try std.testing.expectEqualStrings("doc:z", req.req.graph_writes[0].producingDocument());
                        try std.testing.expectEqualStrings("doc:z", req.req.graph_deletes[0].producingDocument());
                    }
                    if (req.req.range_guards.len != 0) {
                        try std.testing.expectEqual(@as(usize, 1), req.req.range_guards.len);
                        try std.testing.expectEqual(@as(u64, 7002), group_id);
                        try std.testing.expectEqual(@as(?u64, 9007199254740993), req.req.range_guards[0].generation);
                        self.range_prepares += 1;
                    }
                    if (req.req.integrity.len != 0) {
                        // Physical metadata keys sort on the first range, but their
                        // explicit claim routing key must choose the second owner.
                        try std.testing.expectEqual(@as(u64, 7002), group_id);
                        try std.testing.expectEqualStrings("\x00\x00claim", req.req.integrity[0].key);
                        self.integrity_prepares += 1;
                    }
                    if (req.req.integrity_commands.len != 0) {
                        try std.testing.expectEqual(@as(u64, 7002), group_id);
                        try std.testing.expectEqual(@as(?u32, 77), req.req.relational_schema_version);
                        try std.testing.expectEqual(@as(?[32]u8, @as([32]u8, @splat(8))), req.req.relational_integrity_generation_set);
                        self.semantic_prepares += 1;
                    }
                    if (req.req.relational_activation) |checkpoint| {
                        try std.testing.expectEqual(@as(u64, 7002), group_id);
                        try std.testing.expectEqualStrings("doc:z", checkpoint.routing_key);
                        try std.testing.expectEqualStrings("progress", checkpoint.next);
                        self.activation_prepares += 1;
                    }
                    if (req.req.writes.len == 0 and req.req.deletes.len == 0) self.read_only_prepares += 1;
                    try self.prepares.append(std.testing.allocator, group_id);
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (req.status == .committed) try std.testing.expect(req.topology_epoch != 0);
                    try self.resolves.append(std.testing.allocator, .{
                        .group_id = group_id,
                        .status = req.status,
                        .sync_level = req.sync_level,
                    });
                }

                fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.status_calls += 1;
                    return if (self.reject_origin or self.labelled_begin_failure != null) .committed else .pending;
                }

                fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, req: TxnAcknowledgeRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(self.coordinator_group, group_id);
                    const other_docs = if (group_id == 7001) "table2:00000004:docs:7002" else "table2:00000004:docs:7001";
                    try std.testing.expect((!self.audit_only_peer and std.mem.eql(u8, req.participant, other_docs)) or
                        ((self.includes_audit or self.audit_only_peer) and std.mem.eql(u8, req.participant, "table2:00000005:audit:8001")));
                    try self.acknowledgements.append(std.testing.allocator, group_id);
                }
            };

            const a = std.testing.allocator;
            {
                var rejected: Recorder = .{ .reject_origin = true };
                defer rejected.deinit(a);
                try std.testing.expectError(error.SourceTransactionIdentityConflict, executeMultiTableCommitWithOptions(a, FakeCatalog.iface(), rejected.worker(), @splat(29), 100, 101, &.{.{ .table_name = "docs", .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } } }}, .write, null, .{ .retain_terminal = true }));
                try std.testing.expectEqual(@as(usize, 0), rejected.status_calls);
                try std.testing.expectEqual(@as(usize, 0), rejected.prepares.items.len);
                try std.testing.expectEqual(@as(usize, 0), rejected.resolves.items.len);
            }
            for ([_]@FieldType(db_mod.types.BatchRequest, "source_producer"){ .ordinary, .legacy_cdc }) |producer| {
                const labelled = [_]TableCommitRequest{.{ .table_name = "docs", .source_producer = producer, .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } } }};
                var routed = try routeCommitParticipants(a, FakeCatalog.iface(), &labelled);
                defer {
                    for (routed.items) |*participant| participant.deinit(a);
                    routed.deinit(a);
                }
                try std.testing.expectEqual(@as(usize, 2), routed.items.len);
                for (routed.items) |*participant| {
                    try std.testing.expectEqual(producer, participant.source_producer);
                    const intent = participant.intentRequest();
                    try std.testing.expectEqual(producer == .ordinary, intent.completion_ordinary_producer);
                    try std.testing.expectEqual(producer == .legacy_cdc, intent.completion_legacy_producer);
                }
                for ([_]anyerror{ error.PreDecisionNotProposed, error.UnknownGroup, error.UnexpectedHttpStatus }) |failure| {
                    for ([_]bool{ false, true }) |retain| {
                        var rec: Recorder = .{ .labelled_begin_failure = failure };
                        defer rec.deinit(a);
                        const outcome = executeMultiTableCommitWithOptions(a, FakeCatalog.iface(), rec.worker(), @splat(28), 10, 11, &labelled, .write, null, .{ .retain_terminal = retain });
                        if (retain or failure == error.UnexpectedHttpStatus) {
                            try std.testing.expectError(error.CommitDecisionUnknown, outcome);
                        } else {
                            try std.testing.expect((try outcome) == .conflict);
                        }
                        try std.testing.expectEqual(@as(usize, 0), rec.status_calls);
                        try std.testing.expectEqual(@as(usize, 0), rec.prepares.items.len);
                        try std.testing.expectEqual(@as(usize, 0), rec.resolves.items.len);
                    }
                }
                {
                    var unproposed: Recorder = .{ .labelled_begin_failure = error.PreDecisionNotProposed };
                    defer unproposed.deinit(a);
                    const conflict = try executeMultiTableCommitWithOptions(a, FakeCatalog.iface(), unproposed.worker(), @splat(28), 10, 11, &labelled, .write, null, .{});
                    try std.testing.expectEqual(.conflict, std.meta.activeTag(conflict));
                    try std.testing.expectEqual(.begin, conflict.conflict.phase.?);
                    try std.testing.expectEqual(@as(usize, 0), unproposed.status_calls);
                    try std.testing.expectEqual(@as(usize, 0), unproposed.prepares.items.len);
                    try std.testing.expectEqual(@as(usize, 0), unproposed.resolves.items.len);
                }
                if (producer == .ordinary) {
                    const Probe = struct {
                        probes: usize = 0,
                        fn choose(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: db_mod.types.CancellationToken) !bool {
                            const self: *@This() = @ptrCast(@alignCast(ptr));
                            self.probes += 1;
                            return self.probes == 1;
                        }
                    };
                    var probe = Probe{};
                    var blocked: Recorder = .{ .labelled_begin_failure = error.UnexpectedHttpStatus };
                    defer blocked.deinit(a);
                    var options: ExecuteOptions = .{ .transaction_protocol = .{ .ptr = &probe, .probe = Probe.choose } };
                    try std.testing.expectError(error.PreDispatchDecisionAdmissionUnavailable, executeMultiTableCommitWithOptions(a, FakeCatalog.iface(), blocked.worker(), @splat(30), 10, 11, &labelled, .write, null, options));
                    try std.testing.expectEqual(@as(usize, 2), probe.probes);
                    options.retain_terminal = true;
                    try std.testing.expectError(error.CommitDecisionUnknown, executeMultiTableCommitWithOptions(a, FakeCatalog.iface(), blocked.worker(), @splat(31), 10, 11, &labelled, .write, null, options));
                    try std.testing.expectEqual(@as(usize, 2), probe.probes);
                }
                var untouched = Recorder{};
                defer untouched.deinit(a);
                try std.testing.expectError(error.ChangefeedCapabilityUnsupported, executeMultiTableCommitWithOptions(a, FakeCatalog.iface(), untouched.worker(), @splat(2), 10, 11, &labelled, .write, null, .{}));
                try std.testing.expectEqual(@as(usize, 0), untouched.begins.items.len);
            }
            try std.testing.expectError(error.SourceTransactionIdentityConflict, routeCommitParticipants(a, undefined, &.{ .{ .table_name = "docs", .source_producer = .ordinary }, .{ .table_name = "other" } }));
            try std.testing.expectError(error.InvalidSourceAdmission, routeCommitParticipants(a, undefined, &.{.{ .table_name = "docs", .source_producer = .scoped_source }}));

            var recorder = Recorder{};
            defer recorder.deinit(std.testing.allocator);
            const txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const outcome = try executeMultiTableCommitWithOptions(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                txn_id,
                10_000,
                10_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                    .graph_writes = &.{.{
                        .index_name = "links",
                        .source = "doc:a",
                        .target = "doc:z",
                        .edge_type = "cites",
                        .edge_id = "new",
                        .owner_document = "doc:z",
                    }},
                    .graph_deletes = &.{.{
                        .index_name = "links",
                        .source = "doc:a",
                        .target = "doc:z",
                        .edge_type = "cites",
                        .owner = "doc:z",
                    }},
                    .predicates = &.{
                        .{ .key = "doc:a", .expected_version = 1 },
                        .{ .key = "doc:z", .expected_version = 2 },
                    },
                }},
                .propose,
                null,
                .{ .report_post_commit_failure = false },
            );
            const result = switch (outcome) {
                .committed => |committed| committed,
                .conflict => return error.TestUnexpectedResult,
            };
            try std.testing.expectEqual(@as(usize, 2), result.participant_count);
            try std.testing.expect(result.propagation_pending);
            try std.testing.expectEqual(@as(usize, 2), recorder.begins.items.len);
            try std.testing.expectEqual(@as(usize, 2), recorder.prepares.items.len);
            try std.testing.expectEqual(@as(usize, 2), recorder.resolves.items.len);
            try std.testing.expectEqual(@as(usize, 0), recorder.acknowledgements.items.len);
            for (recorder.resolves.items) |resolved| try std.testing.expectEqual(db_mod.types.TxnStatus.committed, resolved.status);
            try std.testing.expectEqual(db_mod.types.SyncLevel.write, recorder.resolves.items[0].sync_level);
            try std.testing.expectEqual(db_mod.types.SyncLevel.propose, recorder.resolves.items[1].sync_level);

            const durable_txn_id = try parseTxnIdHex("10112233445566778899aabbccddeeff");
            const durable_outcome = try executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                durable_txn_id,
                20_000,
                20_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .write,
                null,
            );
            try std.testing.expect(durable_outcome == .committed);
            try std.testing.expect(!durable_outcome.committed.propagation_pending);
            try std.testing.expectEqual(@as(usize, 1), recorder.acknowledgements.items.len);
            try std.testing.expectEqual(@as(usize, 4), recorder.resolves.items.len);
            try std.testing.expectEqual(db_mod.types.SyncLevel.write, recorder.resolves.items[2].sync_level);
            try std.testing.expectEqual(db_mod.types.SyncLevel.write, recorder.resolves.items[3].sync_level);

            // A parent dependency may route to a shard with no user writes. It still
            // needs a prepare vote and terminal resolution; dropping this participant
            // would bypass the durable shared read guard used by relational mutations.
            recorder.coordinator_group = 7002;
            const dependent_outcome = try executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                try parseTxnIdHex("20112233445566778899aabbccddeeff"),
                30_000,
                30_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{.{ .key = "doc:z", .value = "{\"child\":true}" }},
                    .predicates = &.{.{ .key = "doc:a", .expected_version = 500 }},
                }},
                .write,
                null,
            );
            try std.testing.expect(dependent_outcome == .committed);
            try std.testing.expectEqual(@as(usize, 2), dependent_outcome.committed.participant_count);
            try std.testing.expectEqual(@as(usize, 1), recorder.read_only_prepares);
            try std.testing.expectEqual(@as(usize, 6), recorder.resolves.items.len);

            recorder.coordinator_group = 7001;
            var routed_address = try @import("antfly_local_sources").storage_db_relational_integrity_contract.Address.init(@as([16]u8, @splat(1)), "tuple");
            // This transport test deliberately supplies an explicit routing digest;
            // native address validation is separately tested at the storage boundary.
            routed_address.routing = @as([32]u8, @splat('z'));
            const claim_outcome = try executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                try parseTxnIdHex("30112233445566778899aabbccddeeff"),
                40_000,
                40_001,
                &.{.{
                    .table_name = "docs",
                    .relational_schema_version = 77,
                    .relational_integrity_generation_set = @as([32]u8, @splat(8)),
                    .writes = &.{.{ .key = "doc:a", .value = "{}" }},
                    .integrity = &.{.{ .routing_key = "doc:z", .key = "\x00\x00claim", .kind = .guard, .expected_value = "live" }},
                    .integrity_commands = &.{.{ .address = routed_address, .operation = .{ .check_owner = .{ .parent_table = "docs", .parent_key = "doc:a" } } }},
                    .relational_activation = .{ .routing_key = "doc:z", .expected = null, .next = "progress" },
                }},
                .write,
                null,
            );
            try std.testing.expect(claim_outcome == .committed);
            try std.testing.expectEqual(@as(usize, 2), claim_outcome.committed.participant_count);
            try std.testing.expectEqual(@as(usize, 1), recorder.integrity_prepares);
            try std.testing.expectEqual(@as(usize, 1), recorder.semantic_prepares);
            try std.testing.expectEqual(@as(usize, 1), recorder.activation_prepares);
            try std.testing.expectError(error.PreDispatchCatalogGenerationChanged, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), @splat(2), 40_000, 40_001, &.{.{ .table_name = "docs", .bound_catalog_incarnation = @splat(0xaa), .writes = &.{.{ .key = "doc:a", .value = "{}" }} }}, .write, null));
            try std.testing.expectError(error.PreDispatchCatalogGenerationChanged, executeMultiTableCommitWithOptions(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), @splat(2), 40_000, 40_001, &.{.{ .table_name = "docs", .bound_catalog_incarnation = @splat(0xaa), .writes = &.{.{ .key = "doc:a", .value = "{}" }} }}, .write, null, .{ .retain_terminal = true, .fresh_retained_id = true }));
            var routing = (try table_catalog.transactionRoutingSnapshot(std.testing.allocator, FakeCatalog.iface(), "docs")).?;
            defer routing.deinit(std.testing.allocator);
            const manager = @import("../metadata/table_manager.zig");
            const owner = routing.ranges[1].*;
            var observation: @import("antfly_local_sources").api_range_read_guards.OwnerRangeProof = .{
                .fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 9, .table_id = 7, .topology_epoch = routing.topology_epoch, .route = .{ .group_id = 7002, .range_id = manager.rangeDocIdentityRangeId(owner), .identity_namespace = .{ .table_id = 7, .shard_id = manager.rangeDocIdentityShardId(owner), .range_id = manager.rangeDocIdentityRangeId(owner) } } },
                .proofs = &.{.{ .bucket = 100, .generation = 9007199254740993 }},
            };
            recorder.coordinator_group = 7002;
            recorder.includes_audit = true;
            const snapshots_before = FakeCatalog.snapshots;
            const guarded_tables: []const TableCommitRequest = &.{
                .{ .table_name = "docs", .commit_requires = .none, .schema_version = 7, .bound_catalog_incarnation = @splat(0x11), .range_guards = (&observation)[0..1] },
                .{ .table_name = "audit", .writes = &.{.{ .key = "log", .value = "{}" }} },
                .{ .table_name = "docs", .commit_requires = .direct_enrichments, .range_guards = &.{observation}, .writes = &.{.{ .key = "doc:a", .value = "{}" }} },
            };
            const guarded = try executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), try parseTxnIdHex("40112233445566778899aabbccddeeff"), 50_000, 50_001, guarded_tables, .write, null);
            try std.testing.expect(guarded == .committed);
            // Routing and the post-prepare fence each take one fresh catalog snapshot.
            try std.testing.expectEqual(snapshots_before + 2, FakeCatalog.snapshots);

            // A production-capable source must use one generation for placement
            // and a fresh, batched stability check on either side of prepare.
            const Compact = struct {
                generation: *table_catalog.RoutingGeneration,
                checks: usize = 0,
                recheck_failure: ?anyerror = null,
                initial_failure: ?anyerror = null,
                reject_on_check: ?usize = null,
                supports_batch: bool = true,
                supports_single: bool = true,
                fn acquire(ptr: *anyopaque, _: table_catalog.RoutingBudget, authoritative: bool) !*table_catalog.RoutingGeneration {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(authoritative);
                    self.generation.retain();
                    return self.generation;
                }
                fn check(ptr: *anyopaque, request: AdmissionRequest, _: table_catalog.RoutingBudget) !@import("../metadata/api.zig").DecisionAdmission {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (request.route_check != null and self.supports_single)
                        return .{ .route_checked = true, .stable = true, .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 10 };
                    if (!self.supports_batch) return error.UnsupportedOperation;
                    const batch = request.table_batch orelse return error.TestUnexpectedResult;
                    try std.testing.expectEqual(@as(usize, 2), batch.tables.len);
                    try std.testing.expectEqual(@as(u64, if (self.checks == 0) 9 else 10), batch.verified_revision);
                    self.checks += 1;
                    if (self.checks == 1) if (self.initial_failure) |err| return err;
                    if (self.checks == 2) if (self.recheck_failure) |err| return err;
                    const rejected = self.checks == self.reject_on_check;
                    return .{ .tables_checked = true, .stable = !rejected, .rejected_table_id = if (rejected) batch.tables[1].table_id else null, .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 10 };
                }
            };
            const original = try FakeCatalog.adminSnapshot(undefined);
            const generation = try table_catalog.RoutingGeneration.create(std.testing.allocator, .{ .tables = original.tables, .ranges = original.ranges, .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 9 }, .{});
            defer generation.release();
            var compact = Compact{ .generation = generation };
            const before_compact = FakeCatalog.snapshots;
            const compact_source: table_catalog.CatalogSource = .{ .ptr = &compact, .vtable = &.{ .admin_snapshot = FakeCatalog.adminSnapshot, .free_admin_snapshot = FakeCatalog.freeAdminSnapshot, .acquire_routing_generation = Compact.acquire, .decision_admission = Compact.check } };
            for ([_]bool{ true, false }) |supports_batch| {
                compact.supports_batch = supports_batch;
                var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
                defer arena.deinit();
                var enlisted_participants: std.ArrayListUnmanaged(ParticipantTxn) = .empty;
                const stamp = try routeParticipants(arena.allocator(), compact_source, &.{
                    .{ .table_name = "docs", .bound_catalog_incarnation = @splat(0x11), .writes = &.{.{ .key = "a", .value = "{}" }} },
                    .{ .table_name = "audit", .writes = &.{.{ .key = "b", .value = "{}" }} },
                }, &enlisted_participants, true, null, null);
                for (enlisted_participants.items) |participant| try std.testing.expectEqual(participant.group_id, participant.route_fence.?.route.group_id);
                try validateParticipantEpochs(arena.allocator(), compact_source, enlisted_participants.items, stamp, null);
                try std.testing.expectEqual(@as(usize, 2), compact.checks);
                try std.testing.expectEqual(before_compact + @as(usize, if (supports_batch) 0 else 2), FakeCatalog.snapshots);
            }
            {
                const Owner = struct {
                    calls: usize = 0,
                    compare: bool = false,
                    fn prepare(raw: *anyopaque, _: std.mem.Allocator, authority: @import("internal_group_operations.zig").RoutedBatchAuthority, group: u64, _: []const u8, batch: db_mod.types.BatchRequest, forward: @import("internal_batch_forwarding.zig").Context, _: @import("antfly_local_sources").api_operation.RequestContext) !?void {
                        const self: *@This() = @ptrCast(@alignCast(raw));
                        self.calls += 1;
                        try std.testing.expectEqual(@as(u64, 7001), group);
                        try std.testing.expectEqual(@as(u64, 7), authority.catalog.table_id);
                        if (self.compare) {
                            try std.testing.expectEqual(@as(usize, 0), batch.writes.len);
                            try std.testing.expectEqual(@as(usize, 0), batch.deletes.len);
                        } else try std.testing.expectEqualStrings("doc:a", batch.deletes[0]);
                        try std.testing.expectEqual(@as(u64, 1), batch.predicates[0].expected_version);
                        try std.testing.expectEqual(@as(u8, 0), forward.forwards_remaining);
                        return error.GroupLeaderUnavailable;
                    }
                };
                var owner_writer: Owner = .{};
                var owned_worker = Recorder{ .audit_only_peer = true };
                defer owned_worker.deinit(std.testing.allocator);
                var worker = owned_worker.worker();
                var scope: OwnedPrepare = .{ .group = 7001, .table_id = 7, .key = "doc:a", .writer = .{ .ptr = &owner_writer, .write_fn = Owner.prepare }, .context = .{} };
                worker.owned_prepare = &scope;
                const expiry = [_]TableCommitRequest{
                    .{ .table_name = "docs", .deletes = &.{"doc:a"}, .predicates = &.{.{ .key = "doc:a", .expected_version = 1 }} },
                    .{ .table_name = "audit", .deletes = &.{"child"} },
                };
                compact.supports_batch = true;
                compact.checks = 0;
                scope.group = 7002;
                try std.testing.expectError(error.TopologyChanged, executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, worker, @splat(35), 10, 11, &expiry, .write, null, .{}));
                try std.testing.expectEqual(@as(usize, 0), owned_worker.begins.items.len);
                scope.group = 7001;
                compact.checks = 0;
                // The owner failed during prepare. The coordinator has since
                // durably aborted, so a caller may start a fresh transaction.
                try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, worker, @splat(36), 10, 11, &expiry, .write, null, .{}));
                try std.testing.expectEqual(@as(usize, 1), owner_writer.calls);
                try std.testing.expectEqual(@as(usize, 2), owned_worker.resolves.items.len);
                for (owned_worker.resolves.items) |decision| try std.testing.expectEqual(.aborted, decision.status);
                compact.checks = 0;
                scope.requirement = .compare;
                const begins = owned_worker.begins.items.len;
                const unfenced = [_]TableCommitRequest{
                    .{ .table_name = "docs", .writes = &.{.{ .key = "doc:a", .value = "{}" }} },
                    .{ .table_name = "audit", .deletes = &.{"child"} },
                };
                try std.testing.expectError(error.TopologyChanged, executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, worker, @splat(37), 10, 11, &unfenced, .write, null, .{}));
                try std.testing.expectEqual(begins, owned_worker.begins.items.len);

                compact.checks = 0;
                // A control predicate or row write on the same shard cannot
                // stand in for the captured maintenance page.
                inline for (.{ .activation, .retirement }) |kind| {
                    scope.requirement = kind;
                    compact.checks = 0;
                    try std.testing.expectError(error.TopologyChanged, executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, worker, @splat(39), 10, 11, &expiry, .write, null, .{}));
                    try std.testing.expectEqual(begins, owned_worker.begins.items.len);
                }
                compact.checks = 0;
                scope.requirement = .compare;
                owner_writer.compare = true;
                const fenced = [_]TableCommitRequest{
                    .{ .table_name = "docs", .predicates = &.{.{ .key = "doc:a", .expected_version = 1 }} },
                    .{ .table_name = "audit", .deletes = &.{"child"} },
                };
                try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, worker, @splat(38), 10, 11, &fenced, .write, null, .{}));
                try std.testing.expectEqual(@as(usize, 2), owner_writer.calls);
                try std.testing.expectEqual(@as(usize, 4), owned_worker.resolves.items.len);
                try std.testing.expectEqual(@as(usize, 2), owned_worker.acknowledgements.items.len);
                for (owned_worker.resolves.items) |decision| try std.testing.expectEqual(.aborted, decision.status);
            }
            compact.supports_batch = false;
            compact.supports_single = false;
            const begins_before_probe = recorder.begins.items.len;
            try std.testing.expectError(error.PreDispatchDecisionAdmissionUnavailable, executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, recorder.worker(), @splat(2), 40_000, 40_001, &.{.{ .table_name = "docs", .writes = &.{.{ .key = "a", .value = "{}" }} }}, .write, null, .{ .retain_terminal = true, .fresh_retained_id = true }));
            try std.testing.expectEqual(begins_before_probe, recorder.begins.items.len);
            try std.testing.expectEqual(@as(usize, 3), guarded.committed.participant_count);
            try std.testing.expectEqual(@as(usize, 3), recorder.bound_prepares);
            try std.testing.expectEqual(@as(usize, 1), recorder.range_prepares);
            const prior_begins = recorder.begins.items.len;
            {
                var participants: std.ArrayListUnmanaged(ParticipantTxn) = .empty;
                defer {
                    for (participants.items) |*participant| participant.deinit(std.testing.allocator);
                    participants.deinit(std.testing.allocator);
                }
                _ = try routeParticipants(std.testing.allocator, FakeCatalog.iface(), &.{
                    .{ .table_name = "docs", .commit_requires = .direct_enrichments },
                    .{ .table_name = "docs", .commit_requires = .none, .writes = &.{.{ .key = "doc:z", .value = "{}" }} },
                }, &participants, false, null, null);
                try std.testing.expectEqual(@as(usize, 1), participants.items.len);
                try std.testing.expectEqual(@as(u64, 7002), participants.items[0].group_id);
                try std.testing.expectEqual(db_mod.types.CommitRequires.direct_enrichments, participants.items[0].commit_requires.?);
            }
            {
                var participants: std.ArrayListUnmanaged(ParticipantTxn) = .empty;
                defer {
                    for (participants.items) |*participant| participant.deinit(std.testing.allocator);
                    participants.deinit(std.testing.allocator);
                }
                _ = try routeParticipants(std.testing.allocator, FakeCatalog.iface(), &.{
                    .{ .table_name = "docs", .commit_requires = .direct_enrichments },
                    .{ .table_name = "audit", .writes = &.{.{ .key = "log", .value = "{}" }} },
                    .{ .table_name = "docs", .writes = &.{.{ .key = "doc:z", .value = "{}" }} },
                }, &participants, true, null, null);
                try std.testing.expectEqual(@as(usize, 3), participants.items.len);
                try std.testing.expectEqual(@as(u64, 7001), participants.items[0].group_id);
                try std.testing.expectEqual(@as(u64, 7002), participants.items[2].group_id);
            }
            var inconsistent = observation;
            inconsistent.proofs = &.{.{ .bucket = 100, .generation = 1 }};
            try std.testing.expectError(error.SqlWriteConflict, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), @splat(4), 60_000, 60_001, &.{
                .{ .table_name = "docs", .range_guards = &.{observation} },
                .{ .table_name = "docs", .range_guards = &.{inconsistent} },
            }, .write, null));
            const enlisted = [_]ParticipantTxn{.{ .group_id = 7002, .table_name = "docs", .topology_epoch = routing.topology_epoch }};
            try std.testing.expectError(error.CatalogGenerationChanged, validateParticipantEpochs(std.testing.allocator, FakeCatalog.iface(), &enlisted, .{ .group_id = 1, .incarnation = @splat('2') }, null));
            {
                var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
                defer arena.deinit();
                var names: RoutesByName = .empty;
                try names.put(arena.allocator(), "docs", .{ .requirements = .{ .table_name = "docs" } });
                var snapshot = routing.snapshot;
                var duplicate = [_]manager.TableRecord{ snapshot.tables[0], snapshot.tables[1] };
                duplicate[1].name = duplicate[0].name;
                snapshot.tables = &duplicate;
                try std.testing.expectError(error.CatalogGenerationChanged, loadTableRoutes(arena.allocator(), &names, &snapshot, null));
            }
            try std.testing.expectError(error.PreDispatchCatalogGenerationChanged, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), @splat(4), 60_000, 60_001, &.{
                .{ .table_name = "docs", .schema_version = 7, .writes = &.{.{ .key = "doc:a", .value = "{}" }} },
                .{ .table_name = "docs", .schema_version = 8, .writes = &.{.{ .key = "doc:z", .value = "{}" }} },
            }, .write, null));
            var stale = observation;
            stale.fence.route.range_id +%= 1;
            try std.testing.expectEqualStrings("docs", (try executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), @splat(3), 60_000, 60_001, &.{.{ .table_name = "docs", .range_guards = &.{ stale, observation } }}, .write, null)).conflict.table_name);
            observation.fence.metadata_incarnation = @splat('2');
            try std.testing.expectEqualStrings("docs", (try executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), try parseTxnIdHex("50112233445566778899aabbccddeeff"), 60_000, 60_001, &.{.{ .table_name = "docs", .range_guards = (&observation)[0..1] }}, .write, null)).conflict.table_name);
            try std.testing.expectEqual(prior_begins, recorder.begins.items.len);
            // Admit all three writes on the compact generation itself. The
            // post-prepare check is the only injected routing failure.
            const recheck_tables = [_]TableCommitRequest{
                .{ .table_name = "docs", .schema_version = 7, .bound_catalog_incarnation = @splat(0x11), .commit_requires = .direct_enrichments, .writes = &.{.{ .key = "doc:z", .value = "{}" }} },
                .{ .table_name = "audit", .writes = &.{.{ .key = "log", .value = "{}" }} },
                .{ .table_name = "docs", .writes = &.{.{ .key = "doc:a", .value = "{}" }} },
            };
            for ([_]bool{ true, false }) |fresh| {
                for ([_]anyerror{ error.CatalogRoutingSnapshotTimeout, error.TopologyChanged }) |failure| {
                    compact.supports_batch = true;
                    compact.checks = 0;
                    compact.recheck_failure = failure;
                    const rechecked = executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, recorder.worker(), @splat(7), 70_000, 70_001, &recheck_tables, .write, null, .{ .retain_terminal = true, .fresh_retained_id = fresh });
                    if (failure == error.TopologyChanged) {
                        try std.testing.expectEqualStrings("", (try rechecked).conflict.table_name);
                    } else try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, rechecked);
                    try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, recorder.resolves.items[recorder.resolves.items.len - 1].status);
                }
            }
            // Initial route admission failures cannot dispatch BEGIN.
            const before_timeout = recorder.begins.items.len;
            for ([_]bool{ true, false }) |fresh| {
                for ([_]anyerror{ error.CatalogRoutingSnapshotTimeout, error.StorageReadTemporarilyUnavailable }) |failure| {
                    compact.checks = 0;
                    compact.initial_failure = failure;
                    const unavailable = executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, recorder.worker(), @splat(9), 70_000, 70_001, &recheck_tables, .write, null, .{ .retain_terminal = true, .fresh_retained_id = fresh });
                    try std.testing.expectError(if (fresh) error.PreDispatchDecisionAdmissionUnavailable else error.StorageReadTemporarilyUnavailable, unavailable);
                }
            }
            for ([_]anyerror{ error.Timeout, error.DeadlineExceeded }) |failure| {
                for ([_]bool{ true, false }) |fresh| {
                    compact.checks = 0;
                    compact.initial_failure = failure;
                    const unavailable = executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, recorder.worker(), @splat(9), 70_000, 70_001, &recheck_tables, .write, null, .{ .retain_terminal = true, .fresh_retained_id = fresh });
                    try std.testing.expectError(if (fresh) error.PreDispatchDecisionAdmissionUnavailable else failure, unavailable);
                }
            }
            try std.testing.expectEqual(before_timeout, recorder.begins.items.len);
            {
                defer FakeCatalog.initial_snapshot_failure = null;
                const special: []const TableCommitRequest = &.{.{
                    .table_name = "docs",
                    .restore_staging_scope = @splat(4),
                    .writes = &.{.{ .key = "doc:a", .value = "{}" }},
                }};
                for ([_]anyerror{ error.StorageReadTemporarilyUnavailable, error.GroupLeaderUnavailable, error.MetadataSnapshotHeadMismatch }) |failure| {
                    FakeCatalog.initial_snapshot_failure = failure;
                    for ([_]bool{ true, false }) |fresh| {
                        const unavailable = executeMultiTableCommitWithOptions(a, FakeCatalog.iface(), recorder.worker(), @splat(10), 70_000, 70_001, special, .write, null, .{ .retain_terminal = true, .fresh_retained_id = fresh });
                        try std.testing.expectError(if (fresh) error.PreDispatchDecisionAdmissionUnavailable else error.StorageReadTemporarilyUnavailable, unavailable);
                    }
                }
                try std.testing.expectEqual(before_timeout, recorder.begins.items.len);
            }
            compact.initial_failure = null;
            compact.checks = 0;
            compact.recheck_failure = null;
            compact.reject_on_check = 2;
            const rejected = try executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, recorder.worker(), @splat(8), 80_000, 80_001, &recheck_tables, .write, null, .{ .retain_terminal = true, .fresh_retained_id = true });
            try std.testing.expectEqualStrings("audit", rejected.conflict.table_name);
            compact.reject_on_check = 1;
            const begins = recorder.begins.items.len;
            for ([_]bool{ false, true }) |retained| {
                compact.checks = 0;
                const early = try executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, recorder.worker(), @splat(9), 90_000, 90_001, &recheck_tables, .write, null, .{ .retain_terminal = retained, .fresh_retained_id = retained });
                try std.testing.expectEqualStrings("audit", early.conflict.table_name);
            }
            compact.checks = 0;
            try std.testing.expectError(error.TopologyChanged, executeMultiTableCommitWithOptions(std.testing.allocator, compact_source, recorder.worker(), @splat(9), 90_000, 90_001, &recheck_tables, .write, null, .{ .retain_terminal = true }));
            try std.testing.expectEqual(begins, recorder.begins.items.len);
        }

        test "stable distributed transaction retry resumes a durable commit decision" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                            .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                begin_error: anyerror = error.DecisionConflict,
                failed_begin_group: u64 = 7001,
                status_error: ?anyerror = null,
                observed_status: db_mod.types.TxnStatus = .committed,
                follower_resolve_error: ?anyerror = null,
                follower_resolved: bool = false,
                follower_acknowledged: bool = false,
                expect_live_topology: bool = false,
                begin_calls: usize = 0,
                prepare_calls: usize = 0,
                resolve_calls: usize = 0,
                status_calls: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                            .acknowledge_group = acknowledge,
                        },
                    };
                }

                fn begin(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnBeginRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.begin_calls += 1;
                    try std.testing.expect(req.retain_terminal);
                    if (group == self.failed_begin_group) return self.begin_error;
                }

                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.prepare_calls += 1;
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.resolve_calls += 1;
                    try std.testing.expectEqual(if (self.observed_status == .pending) db_mod.types.TxnStatus.aborted else self.observed_status, req.status);
                    if (self.expect_live_topology) {
                        try std.testing.expect(req.topology_epoch != 0);
                    } else {
                        try std.testing.expectEqual(@as(u64, 0), req.topology_epoch);
                    }
                    if (group == 7002) {
                        if (self.follower_resolve_error) |err| return err;
                        self.follower_resolved = true;
                    }
                }

                fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnAcknowledgeRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (std.mem.endsWith(u8, req.participant, ":7002")) {
                        try std.testing.expect(self.follower_resolved);
                        self.follower_acknowledged = true;
                    }
                }

                fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.status_calls += 1;
                    if (self.status_error) |err| return err;
                    return self.observed_status;
                }
            };

            for ([_]anyerror{ error.DecisionConflict, error.RaftBatchWriteOutcomeUnknown, error.UnexpectedHttpStatus, error.Timeout, error.UnknownGroup, error.PreDecisionNotProposed }) |begin_error| {
                var recorder = Recorder{ .begin_error = begin_error };
                const txn_id = try parseTxnIdHex("0123456789abcdeffedcba9876543210");
                const outcome = try executeMultiTableCommitWithOptions(
                    std.testing.allocator,
                    FakeCatalog.iface(),
                    recorder.worker(),
                    txn_id,
                    10_000,
                    10_001,
                    &.{.{
                        .table_name = "docs",
                        .transforms = &.{
                            .{
                                .key = "doc:a",
                                .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }},
                            },
                            .{
                                .key = "doc:z",
                                .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }},
                            },
                        },
                    }},
                    .write,
                    null,
                    .{ .retain_terminal = true },
                );
                try std.testing.expect(outcome == .committed);
                try std.testing.expectEqual(@as(usize, 1), recorder.begin_calls);
                try std.testing.expectEqual(@as(usize, 1), recorder.status_calls);
                try std.testing.expectEqual(@as(usize, 0), recorder.prepare_calls);
                try std.testing.expectEqual(@as(usize, 2), recorder.resolve_calls);
                // An unavailable decision is not permission to abort a possibly
                // committed stable transaction, even if BEGIN was not proposed.
                recorder = .{ .begin_error = begin_error, .status_error = error.LeaderUnavailable };
                try std.testing.expectError(error.CommitDecisionUnknown, executeMultiTableCommitWithOptions(
                    std.testing.allocator,
                    FakeCatalog.iface(),
                    recorder.worker(),
                    txn_id,
                    10_000,
                    10_001,
                    &.{.{ .table_name = "docs", .writes = &.{.{ .key = "doc:a", .value = "{}" }} }},
                    .write,
                    null,
                    .{ .retain_terminal = true },
                ));
                try std.testing.expectEqual(@as(usize, 1), recorder.status_calls);
                try std.testing.expectEqual(@as(usize, 0), recorder.prepare_calls);
                try std.testing.expectEqual(@as(usize, 0), recorder.resolve_calls);
            }
            // A lost BEGIN outcome on a stable session ID must remain
            // retryable. In particular, an unknown Raft apply result is not
            // evidence that the session should be durably aborted.
            for ([_]u64{ 7001, 7002 }) |failed_group| {
                var recorder = Recorder{
                    .failed_begin_group = failed_group,
                    .begin_error = error.RaftBatchWriteOutcomeUnknown,
                    .observed_status = .pending,
                };
                const txn_id = try parseTxnIdHex("0123456789abcdeffedcba9876543210");
                const request = &[_]TableCommitRequest{.{ .table_name = "docs", .writes = &.{
                    .{ .key = "doc:a", .value = "{}" },
                    .{ .key = "doc:z", .value = "{}" },
                } }};
                try std.testing.expectError(error.CommitDecisionUnknown, executeMultiTableCommitWithOptions(
                    std.testing.allocator,
                    FakeCatalog.iface(),
                    recorder.worker(),
                    txn_id,
                    10_000,
                    10_001,
                    request,
                    .write,
                    null,
                    .{ .retain_terminal = true },
                ));
                try std.testing.expectEqual(@as(usize, 0), recorder.resolve_calls);
                recorder.failed_begin_group = 0;
                recorder.observed_status = .committed;
                recorder.expect_live_topology = true;
                const resumed = try executeMultiTableCommitWithOptions(
                    std.testing.allocator,
                    FakeCatalog.iface(),
                    recorder.worker(),
                    txn_id,
                    10_000,
                    10_001,
                    request,
                    .write,
                    null,
                    .{ .retain_terminal = true },
                );
                try std.testing.expect(resumed == .committed);
            }
            // Model an earlier interrupted execution with a prepared follower.
            // Neither coordinator BEGIN failure nor a follower's explicit
            // not-proposed result proves that old participant has no intents.
            for ([_]u64{ 7001, 7002 }) |failed_group| {
                for ([_]?anyerror{ null, error.Timeout, error.TxnNotFound }) |resolve_error| {
                    var recorder = Recorder{ .failed_begin_group = failed_group, .begin_error = error.PreDecisionNotProposed, .observed_status = .pending, .follower_resolve_error = resolve_error };
                    const result = executeMultiTableCommitWithOptions(
                        std.testing.allocator,
                        FakeCatalog.iface(),
                        recorder.worker(),
                        @splat(7),
                        10_000,
                        10_001,
                        &.{.{ .table_name = "docs", .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } } }},
                        .write,
                        null,
                        .{ .retain_terminal = true },
                    );
                    if (failed_group == 7001) try std.testing.expectError(error.TransactionBeginFailed, result) else try std.testing.expect((try result) == .conflict);
                    try std.testing.expectEqual(@as(usize, 2), recorder.resolve_calls);
                    try std.testing.expectEqual(resolve_error == null, recorder.follower_resolved);
                    try std.testing.expectEqual(resolve_error == null, recorder.follower_acknowledged);
                }
            }
        }

        test "distributed txn coordinator aborts only participants that may have begun" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                            .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                fail_begin: bool = false,
                definite_begin_miss_group_id: ?u64 = null,
                prepare_failure: anyerror = error.IntentConflict,
                abort_failure: bool = false,
                observed_status: db_mod.types.TxnStatus = .pending,
                resolves: std.ArrayListUnmanaged(db_mod.types.TxnStatus) = .empty,

                pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
                    self.resolves.deinit(alloc);
                }

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, _: TxnBeginRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.definite_begin_miss_group_id == group_id) return error.PreDecisionNotProposed;
                    if (self.fail_begin and group_id == 7002) return error.InjectedBeginFailure;
                }

                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, _: TxnPrepareRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (!self.fail_begin and group_id == 7002) return self.prepare_failure;
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try self.resolves.append(std.testing.allocator, req.status);
                    try std.testing.expectEqual(.write, req.sync_level);
                    if (self.abort_failure) return error.InjectedAbortFailure;
                }

                fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return self.observed_status;
                }
            };

            var recorder = Recorder{};
            defer recorder.deinit(std.testing.allocator);
            const txn_id = try parseTxnIdHex("ffeeddccbbaa99887766554433221100");
            try std.testing.expectError(error.IntentConflict, executeCrossGroup(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                "docs",
                txn_id,
                10_000,
                10_001,
                .{
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                },
                null,
            ));
            try std.testing.expectEqual(@as(usize, 2), recorder.resolves.items.len);
            for (recorder.resolves.items) |status| try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, status);

            recorder.resolves.clearRetainingCapacity();
            recorder.fail_begin = true;
            try std.testing.expectError(error.TransactionBeginFailed, executeCrossGroup(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                "docs",
                txn_id,
                10_000,
                10_001,
                .{
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                },
                null,
            ));
            try std.testing.expectEqual(@as(usize, 2), recorder.resolves.items.len);
            for (recorder.resolves.items) |status| try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, status);

            recorder.resolves.clearRetainingCapacity();
            recorder.fail_begin = false;
            recorder.definite_begin_miss_group_id = 7001;
            try std.testing.expectError(error.IntentConflict, executeCrossGroup(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                "docs",
                txn_id,
                10_000,
                10_001,
                .{ .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"a\"}" }} },
                null,
            ));
            try std.testing.expectEqual(@as(usize, 0), recorder.resolves.items.len);

            recorder.definite_begin_miss_group_id = 7002;
            try std.testing.expectError(error.IntentConflict, executeCrossGroup(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                "docs",
                txn_id,
                10_000,
                10_001,
                .{ .writes = &.{
                    .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                    .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                } },
                null,
            ));
            // Only the coordinator, which did begin, receives the durable abort. The
            // follower's explicit not-proposed result must not create phase-two work.
            try std.testing.expectEqual(@as(usize, 1), recorder.resolves.items.len);
            try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, recorder.resolves.items[0]);

            recorder.definite_begin_miss_group_id = null;
            const tables = [_]TableCommitRequest{.{ .table_name = "docs", .writes = &.{
                .{ .key = "doc:a", .value = "{\"count\":0}" },
                .{ .key = "doc:z", .value = "{\"count\":0}" },
            } }};
            for ([_]anyerror{ error.UniqueConstraintViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced }, [_]contract.CommitConflictReason{ .unique_constraint_violation, .foreign_key_parent_missing, .foreign_key_referenced }) |failure, reason| {
                recorder.prepare_failure = failure;
                recorder.resolves.clearRetainingCapacity();
                recorder.abort_failure = false;
                recorder.observed_status = .aborted;
                const outcome = try executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null);
                try std.testing.expect(outcome == .conflict);
                try std.testing.expectEqual(reason, outcome.conflict.reason.?);
                try std.testing.expect(!outcome.conflict.retryable);
                try std.testing.expect(!outcome.conflict.participant_unavailable);
                try std.testing.expectEqual(@as(usize, 2), recorder.resolves.items.len);
                for (recorder.resolves.items) |status| try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, status);
            }
            for ([_]anyerror{ error.RowPolicyDenied, error.RowPolicyAuthenticationRequired, error.GraphCycle, error.GraphConstraintNotReady, error.GraphConstraintCapacity, error.GraphConstraintOwnerChanged, error.GraphConstraintRevisionChanged }) |failure| {
                recorder.prepare_failure = failure;
                recorder.abort_failure = false;
                recorder.observed_status = .aborted;
                recorder.resolves.clearRetainingCapacity();
                const expected = switch (failure) {
                    error.RowPolicyDenied => error.TransactionPrepareAbortedRowPolicyDenied,
                    error.GraphCycle => error.TransactionPrepareAbortedGraphCycle,
                    error.GraphConstraintCapacity => error.TransactionPrepareAbortedGraphCapacity,
                    error.GraphConstraintNotReady, error.GraphConstraintOwnerChanged, error.GraphConstraintRevisionChanged => error.TransactionPrepareAbortedGraphUnavailable,
                    else => failure,
                };
                try std.testing.expectError(expected, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null));
                try std.testing.expectEqual(@as(usize, 2), recorder.resolves.items.len);
                for (recorder.resolves.items) |status| try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, status);
                recorder.abort_failure = true;
                for ([_]db_mod.types.TxnStatus{ .pending, .committed }) |status| {
                    recorder.observed_status = status;
                    try std.testing.expectError(error.AbortDecisionNotDurable, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null));
                }
            }
            for ([_]anyerror{ error.RaftBatchWriteOutcomeUnknown, error.ClientShuttingDown }) |prepare_failure| {
                recorder.prepare_failure = prepare_failure;
                for ([_]bool{ false, true }) |abort_failure| {
                    recorder.resolves.clearRetainingCapacity();
                    recorder.abort_failure = abort_failure;
                    recorder.observed_status = .aborted;
                    const outcome = try executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null);
                    try std.testing.expect(outcome == .conflict);
                    try std.testing.expectEqual(.prepare, outcome.conflict.phase.?);
                    try std.testing.expectEqual(@as(?u64, 7002), outcome.conflict.group_id);
                    for (recorder.resolves.items) |status| try std.testing.expectEqual(db_mod.types.TxnStatus.aborted, status);
                }
                // An ambiguous abort or a committed decision can never authorize a
                // fresh transaction, even when the original failure was in prepare.
                for ([_]db_mod.types.TxnStatus{ .pending, .committed }) |observed_status| {
                    recorder.observed_status = observed_status;
                    try std.testing.expectError(error.AbortDecisionNotDurable, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null));
                }
            }
            for ([_]anyerror{ error.UnknownGroup, error.RaftBatchWriteOutcomeUnknown, error.ClientShuttingDown, error.IntentConflict, error.VersionConflict }) |failure| {
                recorder.prepare_failure = failure;
                recorder.abort_failure = false;
                recorder.observed_status = .aborted;
                recorder.resolves.clearRetainingCapacity();
                const outcome = try executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null);
                try std.testing.expect(outcome == .conflict);
                try std.testing.expectEqual(failure != error.IntentConflict and failure != error.VersionConflict, outcome.conflict.participant_unavailable);
                try std.testing.expectEqual(.prepare, outcome.conflict.phase.?);
                recorder.abort_failure = true;
                recorder.observed_status = .pending;
                try std.testing.expectError(error.AbortDecisionNotDurable, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null));
            }
            for ([_]anyerror{
                error.StorageReadTemporarilyUnavailable,
                error.ConstraintActivationInProgress,
                error.IntegrityTopologyBusy,
                error.CatalogRoutingSnapshotTimeout,
                error.CatalogRoutingUnavailable,
                error.CatalogProjectionRefreshRequired,
                error.ReadUnavailable,
                error.GroupLeaderUnavailable,
                error.LeaderUnavailable,
                error.NotLeader,
            }) |prepare_failure| {
                recorder.prepare_failure = prepare_failure;
                recorder.abort_failure = false;
                recorder.observed_status = .aborted;
                recorder.resolves.clearRetainingCapacity();
                try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null));
                try std.testing.expectEqual(@as(usize, 2), recorder.resolves.items.len);
                recorder.abort_failure = true;
                recorder.observed_status = .pending;
                try std.testing.expectError(error.AbortDecisionNotDurable, executeMultiTableCommit(std.testing.allocator, FakeCatalog.iface(), recorder.worker(), txn_id, 10_000, 10_001, &tables, .write, null));
            }
        }

        test "distributed txn coordinator never restarts a transaction id on topology change" {
            const FakeCatalog = struct {
                call_count: usize = 0,

                fn iface(self: *@This()) table_catalog.CatalogSource {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(ptr: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.call_count += 1;
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        // Transaction admission now checks active transitions before
                        // pinning and resolving the range epoch.
                        .ranges = if (self.call_count <= 3)
                            @constCast((&[_]metadata_table_manager.RangeRecord{
                                .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                                .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                            })[0..])
                        else
                            @constCast((&[_]metadata_table_manager.RangeRecord{
                                .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:n" },
                                .{ .group_id = 7002, .table_id = 7, .start_key = "doc:n", .end_key = null },
                            })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                prepare_calls: usize = 0,
                resolved_sync_level: db_mod.types.SyncLevel = .propose,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}

                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnPrepareRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.prepare_calls += 1;
                    if (self.prepare_calls == 1) {
                        try std.testing.expect(req.topology_epoch != 0);
                        return error.TopologyChanged;
                    }
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.resolved_sync_level = req.sync_level;
                }

                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
            };

            var catalog = FakeCatalog{};
            var recorder = Recorder{};
            const txn_id = try parseTxnIdHex("11112222333344445555666677778888");
            try std.testing.expectError(error.TopologyChanged, executeMultiTableCommit(
                std.testing.allocator,
                catalog.iface(),
                recorder.worker(),
                txn_id,
                10_000,
                10_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{.{ .key = "doc:z", .value = "{\"title\":\"z\"}" }},
                }},
                .full_index,
                null,
            ));
            try std.testing.expectEqual(@as(usize, 1), recorder.prepare_calls);
            // Abort decisions must be durable before the coordinator reports the
            // prepare failure; an earlier participant may already have begun.
            try std.testing.expectEqual(db_mod.types.SyncLevel.write, recorder.resolved_sync_level);
        }

        test "distributed txn coordinator returns topology failure without retry" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                fn worker() ParticipantWorker {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {
                    return error.TopologyChanged;
                }
                fn resolve(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
            };

            const txn_id = try parseTxnIdHex("99990000111122223333444455556666");
            try std.testing.expectError(error.TopologyChanged, executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                Recorder.worker(),
                txn_id,
                10_000,
                10_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"a\"}" }},
                }},
                .propose,
                null,
            ));
            const Rejected = struct {
                commits: usize = 0,
                aborts: usize = 0,
                probes: usize = 0,
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (req.status == .aborted) {
                        self.aborts += 1;
                        return;
                    }
                    self.commits += 1;
                    return error.DecisionNotProposed;
                }
                fn probe(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.probes += 1;
                    return .committed;
                }
            };
            for ([_]ExecuteOptions{ .{}, .{ .retain_terminal = true, .fresh_retained_id = true }, .{ .retain_terminal = true } }, 0..) |options, index| {
                var rejected = Rejected{};
                const worker = ParticipantWorker{ .ptr = &rejected, .vtable = &.{ .begin_group = Recorder.begin, .prepare_group = Rejected.prepare, .resolve_group = Rejected.resolve, .status_group = Recorder.status, .status_group_until = Rejected.probe } };
                const result = executeMultiTableCommitWithOptions(std.testing.allocator, FakeCatalog.iface(), worker, txn_id, 10_000, 10_001, &.{.{ .table_name = "docs", .writes = &.{.{ .key = "doc:a", .value = "{}" }} }}, .write, null, options);
                try std.testing.expectEqual(@as(usize, 1), rejected.commits);
                if (index == 2) {
                    try std.testing.expectError(error.CommitVisibilityNotSatisfied, result);
                    try std.testing.expectEqual(@as(usize, 0), rejected.aborts);
                    try std.testing.expect(rejected.probes > 0);
                } else {
                    try std.testing.expectError(error.TopologyChanged, result);
                    try std.testing.expectEqual(@as(usize, 1), rejected.aborts);
                    try std.testing.expectEqual(@as(usize, 0), rejected.probes);
                }
            }
        }

        test "distributed txn coordinator returns unknown group without restarting the transaction" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                begin_calls: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.begin_calls += 1;
                    return error.UnknownGroup;
                }

                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnResolveRequest) !void {}
                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
            };

            var recorder = Recorder{};
            const txn_id = try parseTxnIdHex("aaaabbbbccccddddeeeeffff00001111");
            const outcome = try executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                txn_id,
                10_000,
                10_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"a\"}" }},
                }},
                .propose,
                null,
            );
            try std.testing.expect(outcome == .conflict);
            try std.testing.expectEqualStrings("participant unavailable", outcome.conflict.message);
            try std.testing.expect(outcome.conflict.participant_unavailable);
            try std.testing.expectEqualStrings("docs", outcome.conflict.table_name);
            try std.testing.expectEqual(@as(?u64, 7001), outcome.conflict.group_id);
            try std.testing.expectEqual(.begin, outcome.conflict.phase.?);
            try std.testing.expectEqual(@as(usize, 1), recorder.begin_calls);
        }

        test "distributed txn coordinator never aborts after durable commit decision" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
                    return .{ .ptr = undefined, .vtable = &.{
                        .admin_snapshot = adminSnapshot,
                        .free_admin_snapshot = freeAdminSnapshot,
                    } };
                }

                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                            .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                first_committed: bool = false,
                abort_calls: usize = 0,
                second_conflict: bool = false,
                retry_ambiguous_coordinator: bool = false,
                lost_leader: bool = false,
                worker_failure: bool = false,
                post_commit_policy_failure: ?anyerror = null,
                follower_retry_pending: bool = false,
                follower_transported_visibility_pending: bool = false,
                acknowledgement_failure: bool = false,
                acknowledgement_calls: usize = 0,
                coordinator_resolve_calls: usize = 0,
                coordinator_retry_sync_level: ?db_mod.types.SyncLevel = null,
                follower_sync_level: ?db_mod.types.SyncLevel = null,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{ .ptr = self, .vtable = &.{
                        .begin_group = begin,
                        .prepare_group = prepare,
                        .resolve_group = resolve,
                        .status_group = status,
                        .resolve_group_until = resolveUntil,
                        .status_group_until = statusUntil,
                        .acknowledge_group = acknowledge,
                    } };
                }

                fn begin(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {}
                fn prepare(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {}
                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (req.status == .aborted) {
                        self.abort_calls += 1;
                        return;
                    }
                    if (group_id == 7001) {
                        self.coordinator_resolve_calls += 1;
                        if (self.lost_leader) {
                            self.first_committed = true;
                            if (self.coordinator_resolve_calls == 1) return error.LeaderUnavailable;
                            self.coordinator_retry_sync_level = req.sync_level;
                            if (self.worker_failure) return error.EnrichmentWorkerFailed;
                            return;
                        }
                        if (self.retry_ambiguous_coordinator) {
                            if (self.coordinator_resolve_calls == 1)
                                return self.post_commit_policy_failure orelse error.InjectedPostCommitAckFailure;
                            self.coordinator_retry_sync_level = req.sync_level;
                            self.first_committed = true;
                            return;
                        }
                        self.first_committed = true;
                        if (self.post_commit_policy_failure) |failure| return failure;
                        if (self.worker_failure) return error.EnrichmentWorkerFailed;
                        return error.InjectedPostCommitAckFailure;
                    }
                    self.follower_sync_level = req.sync_level;
                    if (self.second_conflict) return error.DecisionConflict;
                    if (self.follower_retry_pending) return error.EnrichmentRetryInProgress;
                    if (self.follower_transported_visibility_pending) return error.CommitVisibilityNotSatisfied;
                }
                fn status(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (group_id == 7001 and self.retry_ambiguous_coordinator) return .pending;
                    if (group_id == 7001 and self.first_committed) return .committed;
                    return .pending;
                }
                fn resolveUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest, deadline_ns: u64, cancellation: db_mod.types.CancellationToken) !void {
                    try cancellation.check();
                    try ensureDecisionRecoveryDeadline(deadline_ns);
                    return try resolve(ptr, alloc, group_id, table_name, req);
                }
                fn statusUntil(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, txn_id: db_mod.types.TxnId, deadline_ns: u64) !db_mod.types.TxnStatus {
                    try ensureDecisionRecoveryDeadline(deadline_ns);
                    return try status(ptr, alloc, group_id, table_name, txn_id);
                }
                fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnAcknowledgeRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.acknowledgement_calls += 1;
                    if (self.acknowledgement_failure) return error.InjectedAcknowledgementFailure;
                }
            };

            var recorder = Recorder{};
            const txn_id = try parseTxnIdHex("1234567890abcdef1234567890abcdef");
            for ([_]anyerror{ error.RowPolicyDenied, error.RowPolicyAuthenticationRequired }) |failure| {
                recorder = .{ .post_commit_policy_failure = failure };
                try std.testing.expectError(error.CommitVisibilityNotSatisfied, executeMultiTableCommit(
                    std.testing.allocator,
                    FakeCatalog.iface(),
                    recorder.worker(),
                    txn_id,
                    9_000,
                    9_001,
                    &.{.{ .table_name = "docs", .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } } }},
                    .write,
                    null,
                ));
                try std.testing.expect(recorder.first_committed);
                try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);
            }
            recorder = .{};
            // Proposal-only follower delivery remains live propagation debt and takes
            // precedence over the coordinator's retryable visibility result.
            try std.testing.expectError(error.CommitPropagationIncomplete, executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                txn_id,
                10_000,
                10_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .propose,
                null,
            ));
            try std.testing.expect(recorder.first_committed);
            try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);

            // Permanent visibility failure remains distinct from ordinary deferred
            // visibility so clients can request repair instead of polling forever.
            recorder = .{ .worker_failure = true };
            const repair_txn_id = try parseTxnIdHex("1234567890abcdef0011223344556677");
            const repair = try executeMultiTableCommitWithOptions(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                repair_txn_id,
                15_000,
                15_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .enrichments,
                null,
                .{ .report_post_commit_failure = false },
            );
            try std.testing.expect(repair == .committed);
            try std.testing.expect(repair.committed.visibility_pending);
            try std.testing.expect(!repair.committed.visibility_retry_pending);
            try std.testing.expect(repair.committed.visibility_repair_required);
            try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);

            // Repair on one participant must not hide retryable visibility debt on
            // another. Stable sessions keep recovery active until that live barrier
            // clears, while retaining the independent repair signal.
            recorder = .{ .worker_failure = true, .follower_retry_pending = true };
            const mixed_txn_id = try parseTxnIdHex("1234567890abcdef8899aabbccddeeff");
            const mixed = try executeMultiTableCommitWithOptions(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                mixed_txn_id,
                17_000,
                17_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .enrichments,
                null,
                .{ .report_post_commit_failure = false },
            );
            try std.testing.expect(mixed == .committed);
            try std.testing.expect(mixed.committed.visibility_retry_pending);
            try std.testing.expect(mixed.committed.visibility_repair_required);
            try std.testing.expect(!mixed.committed.propagation_pending);
            try std.testing.expectEqual(@as(usize, 1), recorder.acknowledgement_calls);

            // A remote participant normalizes its typed HTTP 202 to
            // CommitVisibilityNotSatisfied. It is the same durable visibility outcome
            // as the local EnrichmentRetryInProgress spelling and must still release
            // the coordinator enlistment.
            recorder = .{ .follower_transported_visibility_pending = true };
            const transported_txn_id = try parseTxnIdHex("1234567890abcdeffedcba0987654321");
            const transported = try executeMultiTableCommitWithOptions(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                transported_txn_id,
                17_500,
                17_501,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .enrichments,
                null,
                .{ .report_post_commit_failure = false },
            );
            try std.testing.expect(transported == .committed);
            try std.testing.expect(transported.committed.visibility_retry_pending);
            try std.testing.expect(!transported.committed.propagation_pending);
            try std.testing.expectEqual(@as(usize, 1), recorder.acknowledgement_calls);

            // The durable follower is still acknowledged when its visibility wait is
            // pending. If acknowledgement itself fails, propagation recovery takes
            // precedence over the retryable visibility result.
            recorder = .{ .follower_retry_pending = true, .acknowledgement_failure = true };
            const acknowledgement_txn_id = try parseTxnIdHex("1234567890abcdef7766554433221100");
            try std.testing.expectError(error.CommitPropagationIncomplete, executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                acknowledgement_txn_id,
                18_000,
                18_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .enrichments,
                null,
            ));
            try std.testing.expectEqual(@as(usize, 1), recorder.acknowledgement_calls);

            // A contradictory/missing follower after the coordinator decision is a
            // committed transaction with incomplete propagation, never an abort.
            recorder = .{ .second_conflict = true };
            const second_txn_id = try parseTxnIdHex("abcdef1234567890abcdef1234567890");
            try std.testing.expectError(error.CommitPropagationIncomplete, executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                second_txn_id,
                20_000,
                20_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .propose,
                null,
            ));
            try std.testing.expect(recorder.first_committed);
            try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);

            // Callers using an ephemeral server-generated ID must not receive a
            // retryable failure after the decision is durable: a retry would use a new
            // ID and could apply transforms twice.
            recorder = .{ .second_conflict = true };
            const ephemeral_txn_id = try parseTxnIdHex("00112233445566778899aabbccddeeff");
            const ephemeral = try executeMultiTableCommitWithOptions(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                ephemeral_txn_id,
                30_000,
                30_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .propose,
                null,
                .{ .report_post_commit_failure = false },
            );
            try std.testing.expect(ephemeral == .committed);
            try std.testing.expect(ephemeral.committed.propagation_pending);
            try std.testing.expect(ephemeral.committed.visibility_pending);
            try std.testing.expect(recorder.first_committed);
            try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);

            // An ambiguous proposal-only coordinator submission is retried under the
            // effective write barrier. Treating proposal acceptance as committed here
            // could let a follower commit after leadership loss discards the decision.
            recorder = .{ .retry_ambiguous_coordinator = true };
            const ambiguous_txn_id = try parseTxnIdHex("fedcba0987654321fedcba0987654321");
            const ambiguous = try executeMultiTableCommitWithOptions(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                ambiguous_txn_id,
                40_000,
                40_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{
                        .{ .key = "doc:a", .value = "{\"title\":\"a\"}" },
                        .{ .key = "doc:z", .value = "{\"title\":\"z\"}" },
                    },
                }},
                .propose,
                null,
                .{ .report_post_commit_failure = false },
            );
            try std.testing.expect(ambiguous == .committed);
            try std.testing.expect(!ambiguous.committed.visibility_pending);
            try std.testing.expectEqual(@as(?db_mod.types.SyncLevel, .write), recorder.coordinator_retry_sync_level);
            for ([_]bool{ false, true }) |repair_required| {
                recorder = .{ .lost_leader = true, .worker_failure = repair_required };
                const recovered = try executeMultiTableCommitWithOptions(
                    std.testing.allocator,
                    FakeCatalog.iface(),
                    recorder.worker(),
                    ambiguous_txn_id,
                    40_000,
                    40_001,
                    &.{.{ .table_name = "docs", .writes = &.{
                        .{ .key = "doc:a", .value = "{}" },
                        .{ .key = "doc:z", .value = "{}" },
                    } }},
                    .enrichments,
                    null,
                    .{ .report_post_commit_failure = false },
                );
                try std.testing.expectEqual(repair_required, recovered.committed.visibility_pending);
                try std.testing.expectEqual(repair_required, recovered.committed.visibility_repair_required);
                try std.testing.expectEqual(@as(usize, 2), recorder.coordinator_resolve_calls);
                try std.testing.expectEqual(@as(?db_mod.types.SyncLevel, .enrichments), recorder.coordinator_retry_sync_level);
                try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);
            }
            try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);

            for ([_]db_mod.types.SyncLevel{ .enrichments, .full_index }) |level| {
                recorder = .{ .retry_ambiguous_coordinator = true, .post_commit_policy_failure = error.EnrichmentRetryInProgress };
                const deferred = try executeMultiTableCommitWithOptions(
                    std.testing.allocator,
                    FakeCatalog.iface(),
                    recorder.worker(),
                    ambiguous_txn_id,
                    40_000,
                    40_001,
                    &.{.{ .table_name = "docs", .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{}" } } }},
                    level,
                    null,
                    .{ .report_post_commit_failure = false },
                );
                try std.testing.expect(deferred == .committed);
                try std.testing.expect(deferred.committed.visibility_retry_pending);
                try std.testing.expect(deferred.committed.visibility_pending);
                try std.testing.expectEqual(@as(?db_mod.types.SyncLevel, .write), recorder.coordinator_retry_sync_level);
                try std.testing.expectEqual(@as(?db_mod.types.SyncLevel, level), recorder.follower_sync_level);
                try std.testing.expectEqual(@as(usize, 0), recorder.abort_calls);
            }
        }

        test "distributed txn coordinator surfaces resolve decision conflicts deterministically" {
            const FakeCatalog = struct {
                fn iface() table_catalog.CatalogSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                        },
                    };
                }

                fn adminSnapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
                    const metadata_table_manager = @import("../metadata/table_manager.zig");
                    const raft_reconciler = @import("../raft/reconciler.zig");
                    const metadata_transition_state = @import("../metadata/transition_state.zig");
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                            .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null },
                        })[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
            };

            const Recorder = struct {
                begin_calls: usize = 0,
                prepare_calls: usize = 0,
                resolve_calls: usize = 0,
                abort_calls: usize = 0,

                fn worker(self: *@This()) ParticipantWorker {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .begin_group = begin,
                            .prepare_group = prepare,
                            .resolve_group = resolve,
                            .status_group = status,
                        },
                    };
                }

                fn begin(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnBeginRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.begin_calls += 1;
                }

                fn prepare(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: TxnPrepareRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.prepare_calls += 1;
                }

                fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group_id: u64, table_name: []const u8, req: TxnResolveRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(u64, 7001), group_id);
                    try std.testing.expectEqualStrings("docs", table_name);
                    if (req.status == .aborted) {
                        self.abort_calls += 1;
                        return;
                    }
                    self.resolve_calls += 1;
                    return error.DecisionConflict;
                }

                fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) !db_mod.types.TxnStatus {
                    return .pending;
                }
            };

            var recorder = Recorder{};
            const txn_id = try parseTxnIdHex("11112222333344445555666677778888");
            const outcome = try executeMultiTableCommit(
                std.testing.allocator,
                FakeCatalog.iface(),
                recorder.worker(),
                txn_id,
                10_000,
                10_001,
                &.{.{
                    .table_name = "docs",
                    .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"a\"}" }},
                }},
                .propose,
                null,
            );
            try std.testing.expect(outcome == .conflict);
            try std.testing.expectEqualStrings("decision conflict", outcome.conflict.message);
            try std.testing.expectEqualStrings("docs", outcome.conflict.table_name);
            try std.testing.expectEqual(@as(?u64, 7001), outcome.conflict.group_id);
            try std.testing.expectEqual(.resolve, outcome.conflict.phase.?);
            try std.testing.expectEqual(@as(usize, 1), recorder.begin_calls);
            try std.testing.expectEqual(@as(usize, 1), recorder.prepare_calls);
            try std.testing.expectEqual(@as(usize, 1), recorder.resolve_calls);
            try std.testing.expectEqual(@as(usize, 1), recorder.abort_calls);
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

test "distributed txn prepare JSON null and insert preconditions survive allocation failures" {
    const Harness = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const encoded = try encodeTxnPrepareRequest(alloc, .{ .txn_id = @splat(1), .req = .{ .writes = &.{.{ .key = "row", .value = "{\"j\":null}", .json_null_fields = &.{"j"} }}, .predicates = &.{.{ .key = "row", .expected_version = 0, .unique_absence = true }} } });
            defer alloc.free(encoded);
            var parsed = try parseTxnPrepareRequest(alloc, encoded);
            defer freeTxnPrepareRequest(alloc, &parsed);
            try std.testing.expectEqualStrings("j", parsed.req.writes[0].json_null_fields[0]);
            try std.testing.expect(parsed.req.predicates[0].unique_absence);
            const prefix = "[\"row-semantics-prepare-v1\",";
            try std.testing.expect(std.mem.startsWith(u8, encoded, prefix));
            // Released decoders accept only an object (or the known range
            // marker); they reject this new envelope before parsing writes.
            var legacy = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
            defer legacy.deinit();
            try std.testing.expect(legacy.value == .array);
            if (parseTxnPrepareRequest(alloc, encoded[prefix.len .. encoded.len - 1])) |value| {
                var unexpected = value;
                freeTxnPrepareRequest(alloc, &unexpected);
                return error.TestExpectedError;
            } else |err| if (err != error.InvalidTxnRequest) return err;
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "SQL domain distributed prepare owns shared handoffs and rejects envelope downgrade" {
    const a = std.testing.allocator;
    const handoff = @import("antfly_local_sources").api_internal_batch.DomainHandoff;
    const prepared_contract: handoff.Contract = .{ .schema_version = 7, .domain_digest = @splat(8) };
    for ([_]bool{ false, true }) |with_policy| {
        const bytes = try encodeTxnPrepareRequest(a, .{ .txn_id = @splat(1), .req = .{
            .writes = &.{ .{ .key = "a", .value = "{\"v\":null}", .prepared_domain = &prepared_contract }, .{ .key = "b", .value = "{}" } },
            .row_policy_principal_proof = if (with_policy) "internal-proof" else "",
            .row_policy_database = if (with_policy) "default" else "",
            .row_policy_admitted_at_seconds = if (with_policy) 1 else 0,
        } });
        defer a.free(bytes);
        const Check = struct {
            fn run(alloc: std.mem.Allocator, encoded: []const u8) !void {
                var request = try parseTxnPrepareRequest(alloc, encoded);
                defer freeTxnPrepareRequest(alloc, &request);
                try std.testing.expect(request.req.writes[0].prepared_domain != null);
                try std.testing.expect(request.req.writes[1].prepared_domain == null);
            }
        };
        try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Check.run, .{bytes});
        var parsed = try parseTxnPrepareRequest(a, bytes);
        defer freeTxnPrepareRequest(a, &parsed);
        try std.testing.expect(prepared_contract.eql(parsed.req.writes[0].prepared_domain.?.*));
        try std.testing.expect(parsed.req.writes[0].prepared_domain != &prepared_contract);
        var json = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
        defer json.deinit();
        json.value.array.items[0] = .{ .string = if (with_policy) "row-policy-prepare-v1" else "row-semantics-prepare-v1" };
        const downgraded = try std.json.Stringify.valueAlloc(a, json.value, .{});
        defer a.free(downgraded);
        try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(a, downgraded));
    }
}

test "distributed txn external authority envelopes retain provenance and reject downgrade under allocation failures" {
    const Harness = struct {
        fn run(a: std.mem.Allocator) !void {
            const owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 };
            for ([_]bool{ false, true }) |activation| {
                for ([_]bool{ false, true }) |policy| {
                    const request: TxnPrepareRequest = .{ .txn_id = @splat(9), .topology_epoch = 7, .req = .{
                        .external_decision_owner = owner,
                        .external_activation = activation,
                        .row_policy_principal_proof = if (policy) "v1:opaque:signature" else "",
                        .row_policy_database = if (policy) "db" else "",
                        .row_policy_admitted_at_seconds = if (policy) 100 else 0,
                        .writes = if (activation) &.{} else &.{.{ .key = "row", .value = "{\"j\":null}", .json_null_fields = &.{"j"} }},
                        .predicates = if (activation) &.{} else &.{.{ .key = "row", .expected_version = 0, .unique_absence = true }},
                    } };
                    const bytes = try encodeTxnPrepareRequest(a, request);
                    defer a.free(bytes);
                    var parsed = try parseTxnPrepareRequest(a, bytes);
                    defer freeTxnPrepareRequest(a, &parsed);
                    try std.testing.expect(owner.eql(parsed.req.external_decision_owner.?));
                    try std.testing.expectEqual(activation, parsed.req.external_activation);
                    try std.testing.expectEqual(@as(u64, 7), parsed.topology_epoch);
                    try std.testing.expectEqualStrings(request.req.row_policy_principal_proof, parsed.req.row_policy_principal_proof);
                    if (!activation) {
                        try std.testing.expectEqualStrings("j", parsed.req.writes[0].json_null_fields[0]);
                        try std.testing.expect(parsed.req.predicates[0].unique_absence);
                    }
                    const prefix = "[\"external-prepare-v1\",";
                    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(std.testing.allocator, bytes[prefix.len .. bytes.len - 1]));
                    const downgraded = try std.mem.replaceOwned(u8, a, bytes, "external-prepare-v1", "row-semantics-prepare-v1");
                    defer a.free(downgraded);
                    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(std.testing.allocator, downgraded));
                }
            }
            const resolve: TxnResolveRequest = .{ .txn_id = @splat(9), .status = .committed, .commit_version = 11, .sync_level = .write, .topology_epoch = 7, .external_decision_owner = owner };
            const bytes = try encodeTxnResolveRequest(a, resolve);
            defer a.free(bytes);
            try std.testing.expectEqualDeep(resolve, try parseTxnResolveRequest(a, bytes));
            const prefix = "[\"external-resolve-v1\",";
            try std.testing.expectError(error.InvalidTxnRequest, parseTxnResolveRequest(std.testing.allocator, bytes[prefix.len .. bytes.len - 1]));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "distributed txn external structured callback preserves topology cancellation and exact authority" {
    const owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 };
    const Probe = struct {
        calls: usize = 0,
        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return error.UnexpectedBatch;
        }
        fn resolve(ptr: *anyopaque, _: std.mem.Allocator, group: u64, table: []const u8, request: TxnResolveRequest, cancellation: db_mod.types.CancellationToken) !?void {
            try cancellation.check();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 71), group);
            try std.testing.expectEqualStrings("rows", table);
            try std.testing.expectEqual(@as(u64, 17), request.topology_epoch);
            try std.testing.expect(owner.eql(request.external_decision_owner.?));
            self.calls += 1;
            return {};
        }
    };
    var probe: Probe = .{};
    const req: TxnResolveRequest = .{ .txn_id = @splat(9), .status = .committed, .commit_version = 11, .topology_epoch = 17, .external_decision_owner = owner };
    const writes: table_writes.TableWriteSource = .{ .ptr = &probe, .vtable = &.{ .batch = Probe.batch, .txn_resolve_group_local_with_request = Probe.resolve } };
    try std.testing.expect((try resolveGroupLocalWithRequest(writes, std.testing.allocator, 71, "rows", req, .none)) != null);
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    const old: table_writes.TableWriteSource = .{ .ptr = &probe, .vtable = &.{ .batch = Probe.batch } };
    try std.testing.expectError(error.ExternalTransactionDecisionRequired, resolveGroupLocalWithRequest(old, std.testing.allocator, 71, "rows", req, .none));
}

test "raft batch round trips external transaction enlistment authority without downgrading" {
    const Harness = struct {
        fn run(a: std.mem.Allocator) !void {
            const owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 };
            const request: TxnBeginRequest = .{ .txn_id = @splat(4), .begin_timestamp = 10, .topology_epoch = 2, .retain_terminal = true, .participants = &.{"table:docs:group:2"}, .external_decision_owner = owner };
            const encoded = try encodeTxnBeginRequest(a, request);
            defer a.free(encoded);
            var parsed = try parseTxnBeginRequest(a, encoded);
            defer freeTxnBeginRequest(a, &parsed);
            try std.testing.expectEqualDeep(request, parsed);
            const batch: db_mod.types.BatchRequest = .{ .transaction = .{ .begin = .{ .txn_id = request.txn_id, .begin_timestamp = 10, .created_at_ns = 11, .topology_epoch = 2, .retain_terminal = true, .participants = request.participants, .external_decision_owner = owner } } };
            const wire = @import("antfly_local_sources").api_internal_batch;
            const bytes = try wire.encodeBatchRequest(a, batch);
            defer a.free(bytes);
            var decoded = try wire.parseInternalBatchRequest(a, bytes);
            defer decoded.deinit(a);
            try std.testing.expectEqualDeep(batch.transaction.?, decoded.req.transaction.?);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
    const a = std.testing.allocator;
    const owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 };
    const encoded = try encodeTxnBeginRequest(a, .{ .txn_id = @splat(4), .begin_timestamp = 10, .retain_terminal = true, .participants = &.{"table:docs:group:2"}, .external_decision_owner = owner });
    defer a.free(encoded);
    const prefix = "[\"external-begin-v1\",";
    try std.testing.expect(std.mem.startsWith(u8, encoded, prefix));
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnBeginRequest(a, encoded[prefix.len .. encoded.len - 1]));
}
test "distributed txn external recovery pass retains a sendable hosted budget" {
    const deadline = platform_time.monotonicNs() +| external_recovery_pass_timeout_ns;
    const worker: HostedParticipantWorker = .{
        .catalog = undefined,
        .router = undefined,
        .writes = undefined,
        .executor = .{ .ptr = undefined, .vtable = undefined },
        .recovery_deadline_ns = deadline,
    };
    const attempt = try worker.preDecisionDeadlineNs();
    const context = try worker.localPreDecisionContext(attempt);
    const native_budget = context.deadline_ns.? -| platform_time.monotonicNs();
    try std.testing.expect(native_budget > contract.pre_decision_server_response_reserve_ms * std.time.ns_per_ms);
    try std.testing.expect(context.deadline_ns.? <= deadline);
}

test "distributed txn external coordinator freezes authority and resumes every lost phase reply" {
    const Harness = struct {
        record: ExternalRecord,
        catalog_binding: ?external_registry.CatalogBinding = null,
        catalog_proof: bool = false,
        catalog_owner_steps: usize = 0,
        catalog_attempts: usize = 0,
        fail_advance: ?ExternalAction = null,
        fail_activation: bool = false,
        vote_failures: [2]?anyerror = .{ null, null },
        unsupported_ack: bool = false,
        unsupported_single_ack: bool = false,
        unsupported_many_ack: bool = false,
        activated: u64 = 0,
        resolved: u64 = 0,
        acknowledgements: usize = 0,
        local_acknowledgements: usize = 0,
        lose_local_ack: bool = false,
        unknown_local_ack: bool = false,
        admissions: usize = 0,
        begins: usize = 0,
        votes: usize = 0,
        visibility_calls: usize = 0,
        row_resolution_calls: usize = 0,
        visibility_retry: u64 = 0,
        visibility_repair: u64 = 0,

        fn driveCatalog(raw: *anyopaque, _: std.mem.Allocator, _: ExternalRecord, _: external_registry.CatalogOutcome) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.catalog_owner_steps == 0) return false;
            self.catalog_owner_steps -= 1;
            return true;
        }

        fn authority(self: *@This()) ExternalAuthority {
            return .{ .ptr = self, .read = read, .admit = admit, .drive_catalog = driveCatalog, .advance = advance, .next_version = nextVersion };
        }
        fn read(raw: *anyopaque, _: std.mem.Allocator, id: [16]u8) anyerror!?ExternalRecord {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.record.identity.operation_id, id);
            return self.record;
        }
        fn admit(raw: *anyopaque, a: std.mem.Allocator, identity: ExternalIdentity, manifest: []const ExternalParticipant) anyerror!ExternalRecord {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.admissions += 1;
            try std.testing.expect((try identity.owner(a)).eql(try self.record.identity.owner(a)));
            try std.testing.expectEqualDeep(self.record.participants, manifest);
            return self.record;
        }
        fn advance(raw: *anyopaque, a: std.mem.Allocator, prior: ExternalRecord, action: ExternalAction) anyerror!ExternalRecord {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const owner = try prior.identity.owner(a);
            self.record = if (action == .catalog_complete) catalog: {
                self.catalog_attempts += 1;
                if (!self.catalog_proof) return error.CatalogPublicationProofPending;
                break :catalog try external_registry.completeCatalog(a, 1, self.record, prior.revision, owner, self.catalog_binding.?, self.record.identity.catalog_participant.?, action.catalog_complete);
            } else try external_registry.advance(a, self.record, prior.revision, owner, action);
            if (self.fail_advance) |selected| if (std.meta.activeTag(selected) == std.meta.activeTag(action)) {
                self.fail_advance = null;
                return error.ConnectionResetByPeer;
            };
            return self.record;
        }
        fn nextVersion(_: *anyopaque, floor: u64) anyerror!u64 {
            return floor + 1;
        }
        fn begin(raw: *anyopaque, a: std.mem.Allocator, _: u64, _: []const u8, request: TxnBeginRequest) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualDeep(self.record.identity.txn_id, request.txn_id);
            try std.testing.expectEqual(@as(usize, 2), request.participants.len);
            try std.testing.expect(request.retain_terminal);
            try std.testing.expect((try self.record.identity.owner(a)).eql(request.external_decision_owner.?));
            self.begins += 1;
        }
        fn prepare(raw: *anyopaque, a: std.mem.Allocator, group: u64, _: []const u8, request: TxnPrepareRequest) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualDeep(self.record.identity.txn_id, request.txn_id);
            try std.testing.expect((try self.record.identity.owner(a)).eql(request.req.external_decision_owner.?));
            try std.testing.expectEqual(group, request.route_fence.?.route.group_id);
            if (request.req.external_activation) {
                try std.testing.expect(self.record.decision.?.status == .committed);
                self.activated |= @as(u64, 1) << @intCast(group - 1);
                if (group == 2 and self.fail_activation) {
                    self.fail_activation = false;
                    return error.ConnectionResetByPeer;
                }
            } else {
                try std.testing.expectEqual(@as(usize, 1), request.req.writes.len);
                try std.testing.expectEqualStrings("policy-proof", request.req.row_policy_principal_proof);
                try std.testing.expectEqualStrings("db", request.req.row_policy_database);
                try std.testing.expectEqual(@as(i64, 12), request.req.row_policy_admitted_at_seconds);
                self.votes += 1;
                if (self.vote_failures[group - 1]) |err| return err;
            }
        }
        fn resolve(raw: *anyopaque, a: std.mem.Allocator, group: u64, _: []const u8, request: TxnResolveRequest) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (request.status == .committed) {
                const retired = self.record.nativeRetirementMask();
                try std.testing.expectEqual(@as(u64, 0), self.activated & retired);
                try std.testing.expectEqual(self.record.mask(), self.activated | retired);
                try std.testing.expectEqual(self.record.mask(), self.record.activations);
            } else try std.testing.expect(self.record.decision.?.status == .aborted);
            try std.testing.expect((try self.record.identity.owner(a)).eql(request.external_decision_owner.?));
            try std.testing.expectEqual(self.record.decision.?.version, request.commit_version);
            const index_barrier = self.record.identity.kind == .session_commit and self.record.phase == .resolved;
            if (!index_barrier) self.row_resolution_calls += 1;
            try std.testing.expectEqual(if (self.record.identity.kind == .session_commit and !index_barrier) db_mod.types.SyncLevel.write else self.record.decision.?.sync_level, request.sync_level);
            if (index_barrier) {
                self.visibility_calls += 1;
                const bit = @as(u64, 1) << @intCast(group - 1);
                if (self.visibility_retry & bit != 0) return error.EnrichmentWaitTimeout;
                if (self.visibility_repair & bit != 0) return error.EnrichmentWorkerFailed;
            }
            try std.testing.expectEqual(@as(u64, 0), request.topology_epoch);
            self.resolved |= @as(u64, 1) << @intCast(group - 1);
        }
        fn status(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) anyerror!db_mod.types.TxnStatus {
            // Bare native status must never become authority for external IDs.
            return error.TestUnexpectedStatusProbe;
        }
        fn acknowledge(raw: *anyopaque, allocator: std.mem.Allocator, group: u64, table: []const u8, request: TxnAcknowledgeManyRequest) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.unsupported_ack or self.unsupported_many_ack) return error.UnsupportedOperation;
            if (request.route_fence != null and group == 2 and request.participants.len == 1) {
                return acknowledgeOne(raw, allocator, group, table, .{ .txn_id = request.txn_id, .participant = request.participants[0], .route_fence = request.route_fence, .external_decision_owner = request.external_decision_owner });
            }
            const retired = self.record.nativeRetirementMask();
            try std.testing.expectEqual(@as(u64, 0), self.resolved & retired);
            try std.testing.expectEqual(self.record.mask(), self.resolved | retired);
            try std.testing.expect(self.record.phase == .resolved);
            try std.testing.expectEqual(@as(usize, 2), request.participants.len);
            if (self.unsupported_ack) return error.UnsupportedOperation;
            self.acknowledgements += 1;
        }
        fn acknowledgeLocal(raw: *anyopaque, allocator: std.mem.Allocator, group: u64, table: []const u8, request: TxnAcknowledgeRequest) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.unsupported_ack or self.unsupported_single_ack) return error.UnsupportedOperation;
            return acknowledgeOne(raw, allocator, group, table, request);
        }
        fn acknowledgeOne(raw: *anyopaque, allocator: std.mem.Allocator, group: u64, table: []const u8, request: TxnAcknowledgeRequest) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(.resolved, self.record.phase);
            try std.testing.expectEqual(self.record.mask(), self.record.resolutions);
            try std.testing.expectEqual(self.record.nativeLockMask(), self.record.native_lock_releases);
            if (group == self.record.participants[0].route.route.group_id) {
                var member = false;
                for (self.record.participants) |part| {
                    const candidate = try participantIdForGroupScoped(allocator, part.table_name, part.route.route.group_id, null, null);
                    defer allocator.free(candidate);
                    if (std.mem.eql(u8, request.participant, candidate)) member = true;
                }
                try std.testing.expect(member);
                if (self.record.participants[0].route.route.execution == .native_local) {
                    try std.testing.expect((try self.record.identity.owner(allocator)).eql(request.external_decision_owner.?));
                    try std.testing.expectEqualDeep(self.record.participants[0].route.native_participant, request.route_fence.?.native_participant);
                } else try std.testing.expect(request.route_fence == null and request.external_decision_owner == null);
                self.acknowledgements += 1;
                return;
            }
            try std.testing.expectEqual(@as(u64, 2), group);
            const id = try participantIdForGroupScoped(allocator, table, group, null, null);
            defer allocator.free(id);
            try std.testing.expectEqualStrings(id, request.participant);
            try std.testing.expect((try self.record.identity.owner(allocator)).eql(request.external_decision_owner.?));
            try std.testing.expectEqualDeep(self.record.participants[1].route.native_participant, request.route_fence.?.native_participant);
            self.local_acknowledgements += 1;
            if (self.unknown_local_ack) {
                self.unknown_local_ack = false;
                return error.CommitDecisionUnknown;
            }
            if (self.lose_local_ack) {
                self.lose_local_ack = false;
                return error.ConnectionResetByPeer;
            }
        }
        fn worker(self: *@This()) ParticipantWorker {
            return .{ .ptr = self, .vtable = &.{ .begin_group = begin, .prepare_group = prepare, .resolve_group = resolve, .status_group = status, .acknowledge_many_group = acknowledge, .acknowledge_group = acknowledgeLocal } };
        }
    };
    const a = std.testing.allocator;
    var manifest: [2]ExternalParticipant = undefined;
    for (&manifest, 1..) |*p, group| p.* = .{ .table_name = "docs", .route = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 7, .topology_epoch = 3, .route = .{ .group_id = group, .range_id = group, .identity_namespace = .{ .table_id = 7, .shard_id = group, .range_id = group } } } };
    const identity: ExternalIdentity = .{ .gid = "external", .database_id = 1, .principal = .bootstrap, .txn_id = @splat(2), .operation_id = @splat(3), .metadata_incarnation = @splat('1'), .begin_timestamp = 10, .expires_at_unix_ns = 100, .plan_digest = @splat(5), .manifest_digest = try external_registry.manifestDigest(a, &manifest, @splat('1')) };
    var participants = [_]ParticipantTxn{
        .{ .table_name = "docs", .group_id = 1, .topology_epoch = 3, .route_fence = manifest[0].route },
        .{ .table_name = "docs", .group_id = 2, .topology_epoch = 3, .route_fence = manifest[1].route },
    };
    defer for (&participants) |*p| p.deinit(a);
    for (&participants) |*p| {
        p.row_policy_principal_proof = "policy-proof";
        p.row_policy_database = "db";
        p.row_policy_admitted_at_seconds = 12;
        try p.writes.append(a, .{ .key = "key", .value = "{}" });
    }
    var ids = [_][]const u8{ "table:docs:group:1", "table:docs:group:2" };
    var participant_list: std.ArrayListUnmanaged(ParticipantTxn) = .empty;
    participant_list.items = &participants;
    participant_list.capacity = 2;
    const preparation: ExternalPreparation = .{ .participants = participant_list, .manifest = &manifest, .participant_ids = &ids };
    {
        var scoped = identity;
        scoped.kind = .session_commit;
        scoped.gid = "";
        scoped.session = .{ .owner_node_id = 9, .connection_id = @splat('a') };
        scoped.lock_scope = .{
            .backend = .{ .incarnation = @splat(0x11), .id = @splat(8), .fence = 1 },
            .command = .{ .sequence = 1, .nonce = @splat(9), .executor = @splat(10) },
        };
        scoped.catalog_participant = .{ .staging_id = @splat(6), .intent_digest = @splat(7), .plan_digest = @splat(8) };
        const binding: external_registry.CatalogBinding = .{
            .fence = .{
                .group = 1,
                .backend = scoped.lock_scope.?.backend,
                .command = scoped.lock_scope.?.command,
                .database = scoped.database_id,
                .principal = try @import("../system_catalog/lock_authority.zig").principalDigest(a, scoped.principal),
                .standalone = false,
            },
            .transaction = scoped.txn_id,
            .operation = scoped.operation_id,
            .intent_digest = scoped.catalog_participant.?.intent_digest,
        };
        const owner = try scoped.owner(a);
        var pending: ExternalRecord = .{ .identity = scoped, .participants = &manifest, .phase = .prepared, .was_prepared = true, .votes = 3 };
        pending = try external_registry.advance(a, pending, pending.revision, owner, .{ .commit = .{ .version = 20 } });
        var harness: Harness = .{ .record = pending, .catalog_owner_steps = 2, .catalog_binding = binding };
        const before = try recoverExternalTransaction(a, harness.worker(), harness.authority(), scoped.operation_id, 1000, .{});
        try std.testing.expectEqual(external_registry.Phase.decided, before.phase);
        try std.testing.expectEqual(@as(u64, 3), before.activations);
        try std.testing.expectEqual(@as(usize, 0), harness.catalog_owner_steps);
        try std.testing.expectEqual(@as(usize, 0), harness.row_resolution_calls);
        try std.testing.expectEqual(@as(usize, 1), harness.catalog_attempts);
        harness.catalog_proof = true;
        harness.fail_advance = .{ .catalog_complete = .published };
        try std.testing.expectError(error.ConnectionResetByPeer, recoverExternalTransaction(a, harness.worker(), harness.authority(), scoped.operation_id, 1000, .{}));
        try std.testing.expectEqual(external_registry.CatalogOutcome.published, harness.record.catalog_outcome);
        try std.testing.expectEqual(@as(usize, 0), harness.row_resolution_calls);
        const resumed = try recoverExternalTransaction(a, harness.worker(), harness.authority(), scoped.operation_id, 1000, .{});
        try std.testing.expectEqual(external_registry.Phase.retired, resumed.phase);
        try std.testing.expectEqual(@as(usize, 2), harness.catalog_attempts);
    }
    {
        var expired: Harness = .{ .record = .{ .identity = identity, .participants = &manifest } };
        try std.testing.expectError(error.CommitDecisionUnknown, preparation.prepare(a, expired.worker(), expired.authority(), identity, .{ .external_deadline_ns = 0 }));
        try std.testing.expectEqual(@as(usize, 0), expired.admissions);
        try std.testing.expectEqual(@as(usize, 0), expired.begins);
    }
    const losses = [_]?ExternalAction{ null, .prepare, .{ .activate = 3 }, .{ .resolve = 3 }, .handoff };
    for (losses) |loss| {
        var harness: Harness = .{ .record = .{ .identity = identity, .participants = &manifest }, .fail_advance = loss };
        const prepared = preparation.prepare(a, harness.worker(), harness.authority(), identity, .{});
        if (loss != null and loss.? == .prepare) {
            try std.testing.expectError(error.ConnectionResetByPeer, prepared);
        } else _ = try prepared;
        try std.testing.expectEqual(@as(usize, 2), harness.begins);
        try std.testing.expectEqual(@as(usize, 2), harness.votes);
        // Expiration is never permission to abort a durable prepared vote.
        _ = try recoverExternalTransaction(a, harness.worker(), harness.authority(), identity.operation_id, 1000, .{});
        try std.testing.expect(harness.record.phase == .prepared);
        harness.record = try external_registry.advance(a, harness.record, harness.record.revision, try identity.owner(a), .{ .commit = .{ .version = 20, .sync_level = .full_index } });
        const first = recoverExternalTransaction(a, harness.worker(), harness.authority(), identity.operation_id, 1000, .{});
        if (loss != null and loss.? != .prepare) try std.testing.expectError(error.ConnectionResetByPeer, first) else _ = try first;
        _ = try recoverExternalTransaction(a, harness.worker(), harness.authority(), identity.operation_id, 1000, .{});
        try std.testing.expect(harness.record.phase == .retired);
        try std.testing.expect(harness.acknowledgements >= 1);
    }
    var session_identity = identity;
    session_identity.kind = .session_commit;
    session_identity.commit_sync_level = .full_index;
    session_identity.gid = "";
    session_identity.session = .{ .owner_node_id = 9, .connection_id = @splat('2') };
    // A lost vote reply alone cannot decide the transaction. A definite no
    // from a different participant can, even if the abort reply itself is lost.
    {
        var uncertain: Harness = .{ .record = .{ .identity = session_identity, .participants = &manifest }, .vote_failures = .{ error.ConnectionResetByPeer, null } };
        try std.testing.expectError(error.ConnectionResetByPeer, preparation.prepare(a, uncertain.worker(), uncertain.authority(), session_identity, .{}));
        try std.testing.expect(uncertain.record.decision == null);
        uncertain.vote_failures[1] = error.VersionConflict;
        uncertain.fail_advance = .{ .abort = 0 };
        try std.testing.expectError(error.ConnectionResetByPeer, preparation.prepare(a, uncertain.worker(), uncertain.authority(), session_identity, .{}));
        try std.testing.expectEqual(.aborted, uncertain.record.decision.?.status);
        const recovered = try recoverExternalTransaction(a, uncertain.worker(), uncertain.authority(), session_identity.operation_id, 0, .{});
        try std.testing.expectEqual(external_registry.Phase.retired, recovered.phase);
        try std.testing.expectEqual(.aborted, recovered.decision.?.status);
    }
    {
        var rejected: Harness = .{ .record = .{ .identity = session_identity, .participants = &manifest }, .vote_failures = .{ error.VersionConflict, error.ConnectionResetByPeer } };
        try std.testing.expectError(error.VersionConflict, preparation.prepare(a, rejected.worker(), rejected.authority(), session_identity, .{}));
        try std.testing.expectEqual(@as(usize, 1), rejected.votes);
        try std.testing.expectEqual(.aborted, rejected.record.decision.?.status);
    }
    const commit_losses = [_]?ExternalAction{ null, .prepare, .{ .commit = .{ .version = 20 } }, .{ .activate = 3 }, .{ .resolve = 3 }, .{ .visibility = .{ .complete = 3 } }, .handoff };
    for (commit_losses) |loss| {
        var harness: Harness = .{ .record = .{ .identity = session_identity, .participants = &manifest }, .fail_advance = loss };
        const prepared = preparation.prepare(a, harness.worker(), harness.authority(), session_identity, .{});
        if (loss != null and loss.? == .prepare) try std.testing.expectError(error.ConnectionResetByPeer, prepared) else _ = try prepared;
        const first = recoverExternalTransaction(a, harness.worker(), harness.authority(), session_identity.operation_id, 1000, .{});
        if (loss != null and loss.? != .prepare) try std.testing.expectError(error.ConnectionResetByPeer, first) else _ = try first;
        _ = try recoverExternalTransaction(a, harness.worker(), harness.authority(), session_identity.operation_id, 1000, .{});
        try std.testing.expectEqual(.retired, harness.record.phase);
        try std.testing.expectEqual(.committed, harness.record.decision.?.status);
        try std.testing.expectEqual(db_mod.types.SyncLevel.full_index, harness.record.decision.?.sync_level);
        try std.testing.expectEqual(@as(usize, 2), harness.begins);
        try std.testing.expectEqual(@as(usize, 2), harness.votes);
        try std.testing.expectEqual(@as(u64, 3), harness.activated);
        try std.testing.expectEqual(@as(u64, 3), harness.resolved);
        try std.testing.expect(harness.acknowledgements != 0);
    }
    // Real row resolution must complete at write durability before any index
    // wait. Persist partial index progress, skip successful owners on retry and
    // retain permanent failures as repair debt without replaying row writes.
    for ([_]bool{ false, true }) |repair| {
        var visibility: Harness = .{ .record = .{ .identity = session_identity, .participants = &manifest }, .visibility_retry = 2, .visibility_repair = if (repair) 1 else 0 };
        _ = try preparation.prepare(a, visibility.worker(), visibility.authority(), session_identity, .{});
        try std.testing.expectError(error.EnrichmentWaitTimeout, recoverExternalTransaction(a, visibility.worker(), visibility.authority(), session_identity.operation_id, 1000, .{}));
        try std.testing.expectEqual(.resolved, visibility.record.phase);
        try std.testing.expectEqual(@as(u64, 3), visibility.record.resolutions);
        try std.testing.expectEqual(@as(u64, 1), visibility.record.visibility);
        try std.testing.expectEqual(@as(u64, if (repair) 1 else 0), visibility.record.visibility_repairs);
        try std.testing.expectEqual(.indexing, visibility.record.commitProgress());
        try std.testing.expect(!@import("../sql/session_completion.zig").sessionRequiresPhysicalRecovery(.indexing, visibility.record));
        try std.testing.expectEqual(@as(usize, 0), visibility.acknowledgements);
        const calls = visibility.visibility_calls;
        visibility.visibility_retry = 0;
        // Crash/lost reply after visibility is durably ready but BEFORE the
        // coordinator's physical ACK tail. The original session selector must
        // retain this manifest rather than acknowledging its ready receipt.
        visibility.fail_advance = .{ .visibility = .{ .complete = 3 } };
        try std.testing.expectError(error.ConnectionResetByPeer, recoverExternalTransaction(a, visibility.worker(), visibility.authority(), session_identity.operation_id, 1000, .{}));
        try std.testing.expectEqual(.resolved, visibility.record.phase);
        try std.testing.expectEqual(if (repair) external_registry.CommitProgress.repair_required else .ready, visibility.record.commitProgress());
        try std.testing.expect(@import("../sql/session_completion.zig").sessionRequiresPhysicalRecovery(visibility.record.commitProgress(), visibility.record));
        try std.testing.expectEqual(@as(usize, 0), visibility.acknowledgements);
        _ = try recoverExternalTransaction(a, visibility.worker(), visibility.authority(), session_identity.operation_id, 1000, .{});
        try std.testing.expectEqual(.retired, visibility.record.phase);
        try std.testing.expect(!@import("../sql/session_completion.zig").sessionRequiresPhysicalRecovery(visibility.record.commitProgress(), visibility.record));
        try std.testing.expectEqual(@as(usize, 1), visibility.visibility_calls - calls);
        try std.testing.expectEqual(if (repair) external_registry.CommitProgress.repair_required else .ready, visibility.record.commitProgress());
    }
    var unvoted: Harness = .{ .record = .{ .identity = session_identity, .participants = &manifest } };
    _ = try recoverExternalTransaction(a, unvoted.worker(), unvoted.authority(), session_identity.operation_id, 1000, .{});
    try std.testing.expectEqual(.retired, unvoted.record.phase);
    try std.testing.expectEqual(.aborted, unvoted.record.decision.?.status);
    try std.testing.expectEqual(@as(u64, 0), unvoted.activated);
    try std.testing.expectEqual(@as(usize, 0), unvoted.begins);
    var private_activation_loss: Harness = .{ .record = .{ .identity = session_identity, .participants = &manifest }, .fail_activation = true };
    _ = try preparation.prepare(a, private_activation_loss.worker(), private_activation_loss.authority(), session_identity, .{});
    try std.testing.expectError(error.ConnectionResetByPeer, recoverExternalTransaction(a, private_activation_loss.worker(), private_activation_loss.authority(), session_identity.operation_id, 1000, .{}));
    try std.testing.expectEqual(@as(u64, 1), private_activation_loss.record.activations);
    try std.testing.expectEqual(@as(u64, 0), private_activation_loss.resolved);
    _ = try recoverExternalTransaction(a, private_activation_loss.worker(), private_activation_loss.authority(), session_identity.operation_id, 1000, .{});
    try std.testing.expectEqual(.retired, private_activation_loss.record.phase);
    var partial: Harness = .{ .record = .{ .identity = identity, .participants = &manifest }, .fail_activation = true };
    _ = try preparation.prepare(a, partial.worker(), partial.authority(), identity, .{});
    partial.record = try external_registry.advance(a, partial.record, partial.record.revision, try identity.owner(a), .{ .commit = .{ .version = 20 } });
    try std.testing.expectError(error.ConnectionResetByPeer, recoverExternalTransaction(a, partial.worker(), partial.authority(), identity.operation_id, 1000, .{}));
    try std.testing.expectEqual(@as(u64, 1), partial.record.activations);
    try std.testing.expectEqual(@as(u64, 0), partial.resolved);
    _ = try recoverExternalTransaction(a, partial.worker(), partial.authority(), identity.operation_id, 1000, .{});
    try std.testing.expect(partial.record.phase == .retired);
    var unfinished: Harness = .{ .record = .{ .identity = identity, .participants = &manifest } };
    _ = try recoverExternalTransaction(a, unfinished.worker(), unfinished.authority(), identity.operation_id, 99, .{});
    try std.testing.expect(unfinished.record.phase == .preparing);
    _ = try recoverExternalTransaction(a, unfinished.worker(), unfinished.authority(), identity.operation_id, 100, .{});
    try std.testing.expect(unfinished.record.phase == .retired);
    try std.testing.expectEqual(@as(usize, 0), unfinished.begins);
    try std.testing.expectEqual(@as(usize, 0), unfinished.votes);
    try std.testing.expectEqual(@as(u64, 3), unfinished.resolved);
    var unsupported: Harness = .{ .record = .{ .identity = identity, .participants = &manifest }, .unsupported_ack = true };
    try std.testing.expectError(error.UnsupportedOperation, recoverExternalTransaction(a, unsupported.worker(), unsupported.authority(), identity.operation_id, 100, .{}));
    try std.testing.expect(unsupported.record.phase == .resolved);
    unsupported.unsupported_ack = false;
    _ = try recoverExternalTransaction(a, unsupported.worker(), unsupported.authority(), identity.operation_id, 100, .{});
    try std.testing.expect(unsupported.record.phase == .retired);
    // A real metadata retirement marker is a different completion lane from
    // a native ACK. The healthy permanent participant still receives COMMIT;
    // the retired native coordinator is never reopened, activated or ACKed.
    {
        var loss_arena = std.heap.ArenaAllocator.init(a);
        defer loss_arena.deinit();
        const loss_a = loss_arena.allocator();
        var lost_manifest = manifest;
        lost_manifest[0].route.route.execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 5, .owner_store_id = 6, .generation_instance = @splat(1), .data_generation = 2 } };
        lost_manifest[0].route.native_participant = .{ .table_id = 7, .shard_id = 1, .range_id = 1, .physical_root_incarnation = 9, .data_generation = 2 };
        var lost_identity = identity;
        lost_identity.manifest_digest = try external_registry.manifestDigest(loss_a, &lost_manifest, lost_identity.metadata_incarnation);
        var lost: Harness = .{ .record = .{ .identity = lost_identity, .participants = &lost_manifest, .phase = .prepared, .was_prepared = true, .votes = 3 }, .unsupported_ack = true };
        const lost_owner = try lost_identity.owner(loss_a);
        lost.record = try external_registry.advance(loss_a, lost.record, lost.record.revision, lost_owner, .{ .native_retired = &.{.{ .member = 0, .digest = @splat(4) }} });
        _ = try recoverExternalTransaction(loss_a, lost.worker(), lost.authority(), lost_identity.operation_id, 1000, .{});
        try std.testing.expect(lost.record.phase == .prepared and lost.record.decision == null);
        try std.testing.expectEqual(@as(u64, 0), lost.activated | lost.resolved);
        lost.record = try external_registry.advance(loss_a, lost.record, lost.record.revision, lost_owner, .{ .commit = .{ .version = 20 } });
        _ = try recoverExternalTransaction(loss_a, lost.worker(), lost.authority(), lost_identity.operation_id, 1000, .{});
        try std.testing.expectEqual(.retired, lost.record.phase);
        try std.testing.expectEqual(@as(u64, 2), lost.activated);
        try std.testing.expectEqual(@as(u64, 2), lost.resolved);
        try std.testing.expectEqual(@as(usize, 0), lost.acknowledgements);
        try std.testing.expectEqual(@as(usize, 0), lost.begins | lost.votes);
        const native_only_manifest = lost_manifest[0..1];
        var native_only_identity = lost_identity;
        native_only_identity.manifest_digest = try external_registry.manifestDigest(loss_a, native_only_manifest, native_only_identity.metadata_incarnation);
        var native_only: Harness = .{ .record = .{ .identity = native_only_identity, .participants = native_only_manifest, .phase = .prepared, .was_prepared = true, .votes = 1 }, .unsupported_ack = true };
        const native_only_owner = try native_only_identity.owner(loss_a);
        native_only.record = try external_registry.advance(loss_a, native_only.record, native_only.record.revision, native_only_owner, .{ .native_retired = &.{.{ .member = 0, .digest = @splat(6) }} });
        _ = try recoverExternalTransaction(loss_a, native_only.worker(), native_only.authority(), native_only_identity.operation_id, 1000, .{});
        try std.testing.expect(native_only.record.phase == .prepared and native_only.record.decision == null);
        native_only.record = try external_registry.advance(loss_a, native_only.record, native_only.record.revision, native_only_owner, .{ .commit = .{ .version = 20 } });
        _ = try recoverExternalTransaction(loss_a, native_only.worker(), native_only.authority(), native_only_identity.operation_id, 1000, .{});
        try std.testing.expectEqual(.retired, native_only.record.phase);
        try std.testing.expectEqual(@as(u64, 0), native_only.activated | native_only.resolved);
        try std.testing.expectEqual(@as(usize, 0), native_only.acknowledgements | native_only.begins | native_only.votes);
    }
    {
        var peer_manifest = manifest;
        peer_manifest[1].route.route.execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 5, .owner_store_id = 6, .generation_instance = @splat(1), .data_generation = 2 } };
        peer_manifest[1].route.native_participant = .{ .table_id = 7, .shard_id = 2, .range_id = 2, .physical_root_incarnation = 9, .data_generation = 2 };
        var peer_identity = identity;
        peer_identity.manifest_digest = try external_registry.manifestDigest(a, &peer_manifest, peer_identity.metadata_incarnation);
        var peer: Harness = .{ .record = .{ .identity = peer_identity, .participants = &peer_manifest, .phase = .decided, .decision = .{ .status = .aborted, .version = 20 } }, .lose_local_ack = true };
        try std.testing.expectError(error.ConnectionResetByPeer, recoverExternalTransaction(a, peer.worker(), peer.authority(), peer_identity.operation_id, 1000, .{}));
        try std.testing.expectEqual(.resolved, peer.record.phase);
        try std.testing.expectEqual(@as(usize, 0), peer.acknowledgements);
        _ = try recoverExternalTransaction(a, peer.worker(), peer.authority(), peer_identity.operation_id, 1000, .{});
        try std.testing.expectEqual(.retired, peer.record.phase);
        try std.testing.expectEqual(@as(usize, 2), peer.local_acknowledgements);
        try std.testing.expectEqual(@as(usize, 1), peer.acknowledgements);
        try std.testing.expectEqual(@as(u64, 3), peer.resolved);
        try std.testing.expectEqual(@as(usize, 0), peer.begins | peer.votes);
        for (0..7) |capability| {
            var offered: Harness = .{ .record = .{ .identity = peer_identity, .participants = &peer_manifest, .phase = .decided, .decision = .{ .status = .aborted, .version = 20 } }, .unsupported_single_ack = capability == 2 or capability == 6, .unsupported_many_ack = capability == 3 or capability == 5 };
            var worker = offered.worker();
            var callbacks = worker.vtable.*;
            if (capability == 0 or capability == 4 or capability == 6) callbacks.acknowledge_many_group = null;
            if (capability == 1 or capability == 4 or capability == 5) callbacks.acknowledge_group = null;
            worker.vtable = &callbacks;
            const result = recoverExternalTransaction(a, worker, offered.authority(), peer_identity.operation_id, 1000, .{});
            if (capability >= 4) {
                try std.testing.expectError(error.UnsupportedOperation, result);
                try std.testing.expectEqual(.resolved, offered.record.phase);
                try std.testing.expectEqual(@as(usize, 0), offered.local_acknowledgements | offered.acknowledgements);
            } else {
                _ = try result;
                try std.testing.expectEqual(.retired, offered.record.phase);
                try std.testing.expectEqual(@as(usize, 1), offered.local_acknowledgements);
                try std.testing.expectEqual(@as(usize, if (capability == 0 or capability == 3) 2 else 1), offered.acknowledgements);
            }
            try std.testing.expectEqual(@as(u64, 3), offered.resolved);
            try std.testing.expectEqual(@as(usize, 0), offered.begins | offered.votes);
        }
    }
    // Actual existing coordinator progression for a private session ABORT:
    // rows resolve once, absent ACK capability and lost native ACK reply keep
    // the exact terminal manifest, and only ACK retry reaches handoff.
    {
        var private_manifest = manifest;
        private_manifest[1].route.route.execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 5, .owner_store_id = 6, .generation_instance = @splat(1), .data_generation = 2 } };
        private_manifest[1].route.native_participant = .{ .table_id = 7, .shard_id = 2, .range_id = 2, .physical_root_incarnation = 9, .data_generation = 2 };
        var private_identity = session_identity;
        private_identity.manifest_digest = try external_registry.manifestDigest(a, &private_manifest, private_identity.metadata_incarnation);
        var private: Harness = .{ .record = .{ .identity = private_identity, .participants = &private_manifest, .phase = .decided, .decision = .{ .status = .aborted, .version = 20 } }, .unsupported_ack = true };
        const immutable_owner = try private_identity.owner(a);
        try std.testing.expectError(error.UnsupportedOperation, recoverExternalTransaction(a, private.worker(), private.authority(), private_identity.operation_id, 1000, .{}));
        try std.testing.expectEqual(.resolved, private.record.phase);
        try std.testing.expectEqual(@as(usize, 2), private.row_resolution_calls);
        try std.testing.expect(@import("../sql/session_completion.zig").sessionRequiresPhysicalRecovery(.ready, private.record));
        private.unsupported_ack = false;
        private.unknown_local_ack = true;
        const unknown = recoverExternalTransaction(a, private.worker(), private.authority(), private_identity.operation_id, 1000, .{});
        try std.testing.expectError(error.CommitDecisionUnknown, unknown);
        try std.testing.expectEqual(error.MetadataMutationOutcomeUnknown, @import("../sql/session_completion.zig").sessionPhysicalRecoveryFailure(error.CommitDecisionUnknown));
        try std.testing.expectEqual(error.UnsupportedOperation, @import("../sql/session_completion.zig").sessionPhysicalRecoveryFailure(error.UnsupportedOperation));
        try std.testing.expect(@import("../sql/session_completion.zig").sessionRequiresPhysicalRecovery(.ready, private.record));
        try std.testing.expectEqual(.resolved, private.record.phase);
        private.lose_local_ack = true;
        try std.testing.expectError(error.ConnectionResetByPeer, recoverExternalTransaction(a, private.worker(), private.authority(), private_identity.operation_id, 1000, .{}));
        try std.testing.expectEqual(.resolved, private.record.phase);
        try std.testing.expect(@import("../sql/session_completion.zig").sessionRequiresPhysicalRecovery(.ready, private.record));
        try std.testing.expectEqual(@as(usize, 0), private.acknowledgements);
        _ = try recoverExternalTransaction(a, private.worker(), private.authority(), private_identity.operation_id, 1000, .{});
        try std.testing.expectEqual(.retired, private.record.phase);
        try std.testing.expect(!@import("../sql/session_completion.zig").sessionRequiresPhysicalRecovery(.ready, private.record));
        try std.testing.expectEqual(@as(usize, 3), private.local_acknowledgements);
        try std.testing.expectEqual(@as(usize, 1), private.acknowledgements);
        try std.testing.expectEqual(@as(usize, 2), private.row_resolution_calls);
        try std.testing.expectEqual(@as(usize, 0), private.begins | private.votes);
        try std.testing.expect((try private.record.identity.owner(a)).eql(immutable_owner));
        try std.testing.expectEqualDeep(private_identity.txn_id, private.record.identity.txn_id);
    }
    // Instantiate the shared allocation/routing owner on an empty cohort too.
    var empty = try ExternalPreparation.init(a, .{ .ptr = &unfinished, .vtable = &.{ .admin_snapshot = undefined, .free_admin_snapshot = undefined } }, &.{});
    defer empty.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), empty.manifest.len);
}

test "SQL relation lifetime native transaction participant capture preserves exact staged owner epoch" {
    try qualifyNativeParticipantCapture(false);
}

test "SQL relation lifetime native atomic mutation preserves checked intent without a first participant decision" {
    try qualifyNativeParticipantCapture(true);
}

fn qualifyNativeParticipantCapture(atomic: bool) !void {
    const manager = @import("../metadata/table_manager.zig");
    const persistence: @import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 8, .generation_instance = @splat(9), .data_generation = 10 };
    const Catalog = struct {
        tables: [1]manager.TableRecord,
        ranges: [1]manager.RangeRecord,
        fn admin(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
            return error.UnexpectedAdminRead;
        }
        fn freeAdmin(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
        fn snapshot(ptr: *anyopaque, _: ?u64) !@import("../metadata/api.zig").CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .tables = &self.tables, .ranges = &self.ranges };
        }
        fn freeSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").CatalogRoutingSnapshot) void {}
        fn boot(_: *anyopaque, _: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, _: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
            if (query.node != 7 or query.binding_table != 17) return error.SqlRelationOwnerChanged;
            const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(7));
            const root: @import("antfly_local_sources").storage_db_root_signing_identity.State = .{ .root_incarnation = 1, .seed = @splat(7), .public_key = pair.public_key.toBytes() };
            const identity: @import("../metadata/store_root_enrollment.zig").Identity = .{ .metadata_incarnation = @splat('1'), .node_id = 7, .store_id = 8, .root_incarnation = 1, .public_key = root.public_key };
            return .{ .registration_current = true, .record = .{ .node_id = 7, .identity = identity, .reporter_incarnation = 1, .generation = 1, .instance = @splat(9), .claim_digest = @splat(1), .unclean_restart = false, .phase = .ready }, .initialized = try @import("../metadata/sql/relation_lifecycle/attestation.zig").SignedBinding.sign(.{ .kind = .initialized, .metadata_group_id = 1, .boot_generation = 1, .identity = identity, .reporter_incarnation = 1, .binding = .{ .descriptor = persistence, .native_instance = @splat(9), .table_id = 17, .shard_id = 19, .range_id = 19, .physical_root_incarnation = std.math.maxInt(u128), .schema_version = 1, .schema_digest = @splat(2), .catalog_generation = 1, .catalog_fingerprint = @splat(3) } }, root) };
        }
        fn source(self: *@This()) table_catalog.CatalogSource {
            return .{ .ptr = self, .vtable = &.{ .admin_snapshot = admin, .free_admin_snapshot = freeAdmin, .routing_snapshot = snapshot, .linearizable_routing_snapshot = snapshot, .sql_relation_boot = boot, .free_routing_snapshot = freeSnapshot } };
        }
    };
    var catalog: Catalog = .{ .tables = .{.{ .table_id = 17, .name = "scratch", .sql_persistence = persistence }}, .ranges = .{.{ .group_id = 19, .table_id = 17, .start_key = "", .end_key = null }} };
    const a = std.testing.allocator;
    const writes = [_]db_mod.types.TransactionWrite{.{ .key = "key", .value = "{}" }};
    var tables = [_]TableCommitRequest{.{ .table_name = "scratch", .sql_persistence = persistence, .writes = &writes, .source_producer = .ordinary }};
    var captured = try ExternalPreparation.init(a, catalog.source(), &tables);
    defer captured.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), captured.manifest.len);
    try std.testing.expect(!captured.intentAt(0).completion_ordinary_producer);
    try std.testing.expect(captured.manifest[0].route.route.execution == .native_local);
    try std.testing.expect(captured.manifest[0].route.route.execution.native_local.eql(persistence));
    const pin = captured.manifest[0].route.native_participant orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(std.math.maxInt(u128), pin.physical_root_incarnation);
    try std.testing.expectEqual(@as(u64, 10), pin.data_generation);
    // Lock attachment must retain the exact initialized image for both row
    // participants and a cohort containing only locks. A fresh catalog fence
    // without that pin may never replace the recoverable native identity.
    const locks = @import("antfly_local_sources").storage_pessimistic_lock_authority;
    const admission_mod = @import("antfly_local_sources").storage_pessimistic_lock_participant;
    const ns: locks.ledger.Namespace = .{ .home = .metadata, .group = 1, .incarnation = @splat(0x11) };
    var spec: locks.Data.Spec = .{ .table_name = "scratch", .route = captured.manifest[0].route, .schema_version = captured.manifest[0].schema_version };
    const admission: admission_mod.Admission = .{
        .purpose = .resolution,
        .binding = try spec.binding(ns),
        .source = .{ .group = 1, .connection = @splat('a'), .nonce = @splat(4), .standalone = false, .lease = .{ .backend = .{ .incarnation = ns.incarnation, .id = @splat(2), .fence = 1 }, .database = 1, .node = 7, .principal = @splat(3), .expires_at_ms = 1000 } },
        .transaction = @splat(7),
        .generation = 1,
        .parent_command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(6) },
        .serial = 1,
    };
    spec.route.native_participant = null;
    try std.testing.expectError(error.SqlRelationRecoveryIncomplete, captured.attachLocks(a, spec, admission));
    spec.route.native_participant = pin;
    spec.route.native_participant.?.physical_root_incarnation = 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, captured.attachLocks(a, spec, admission));
    try std.testing.expect(captured.manifest[0].route.native_participant.?.eql(pin));
    spec.route.native_participant = pin;
    try captured.attachLocks(a, spec, admission);
    _ = try external_registry.manifestDigest(a, captured.manifest, @splat('1'));
    var locks_only = try ExternalPreparation.init(a, catalog.source(), &.{});
    defer locks_only.deinit(a);
    try locks_only.attachLocks(a, spec, admission);
    try std.testing.expectEqual(@as(usize, 1), locks_only.manifest.len);
    try std.testing.expect(locks_only.manifest[0].route.native_participant.?.eql(pin));
    _ = try external_registry.manifestDigest(a, locks_only.manifest, @splat('1'));
    var rechecked = spec.route;
    try catalog.source().pinNativeParticipant(a, &rechecked, null);
    rechecked.native_participant.?.physical_root_incarnation = 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, catalog.source().pinNativeParticipant(a, &rechecked, null));
    if (atomic) {
        const Effects = struct {
            calls: usize = 0,
            failure: ?anyerror = null,
            fn apply(ptr: *anyopaque, _: std.mem.Allocator, fence: @import("../metadata/api.zig").CatalogRouteFence, table: []const u8, request: db_mod.types.BatchRequest, _: db_mod.types.CancellationToken) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.calls += 1;
                try std.testing.expectEqualStrings("scratch", table);
                try std.testing.expect(fence.route.execution == .native_local and fence.native_participant != null);
                try std.testing.expect(request.transaction == null);
                try std.testing.expect(request.reject_graph_transform_projections);
                try request.requireAtomicIntentShape();
                var invalid = request;
                invalid.activate_range_tracking = true;
                try std.testing.expectError(error.InvalidBatchRequest, invalid.requireAtomicIntentShape());
                invalid = request;
                invalid.row_policy_install_bundle = "administrative-control";
                try std.testing.expectError(error.InvalidBatchRequest, invalid.requireAtomicIntentShape());
                invalid = request;
                invalid.reject_graph_transform_projections = false;
                try std.testing.expectError(error.InvalidBatchRequest, invalid.requireAtomicIntentShape());
                try std.testing.expectEqual(@as(?u32, 3), request.schema_version);
                try std.testing.expectEqual(@as(?u32, 5), request.relational_schema_version);
                try std.testing.expectEqual(@as(u64, 71), request.timestamp_ns);
                try std.testing.expectEqual(@as(?[32]u8, @splat(6)), request.relational_integrity_generation_set);
                try std.testing.expectEqual(@as(usize, 1), request.writes.len);
                try std.testing.expectEqual(@as(usize, 1), request.predicates.len);
                try std.testing.expectEqual(@as(?u64, 7), request.predicates[0].expected_version);
                if (self.failure) |err| return err;
            }
        };
        tables[0].schema_version = 3;
        tables[0].relational_schema_version = 5;
        tables[0].relational_integrity_generation_set = @splat(6);
        tables[0].predicates = &.{.{ .key = "key", .expected_version = 7 }};
        var effects: Effects = .{};
        const result = (try executeNativeAtomicBatch(a, catalog.source(), .{ .ptr = &effects, .apply = Effects.apply }, &tables, 71, .write, .{})).?;
        try std.testing.expect(result == .committed);
        try std.testing.expectEqual(@as(usize, 1), result.committed.participant_count);
        effects.failure = error.UniqueConstraintViolation;
        try std.testing.expectError(error.UniqueConstraintViolation, executeNativeAtomicBatch(a, catalog.source(), .{ .ptr = &effects, .apply = Effects.apply }, &tables, 71, .write, .{}));
        try std.testing.expectEqual(@as(usize, 2), effects.calls);
        effects.failure = error.EnrichmentWorkerFailed;
        const pending = (try executeNativeAtomicBatch(a, catalog.source(), .{ .ptr = &effects, .apply = Effects.apply }, &tables, 71, .write, .{})).?;
        try std.testing.expect(pending.committed.visibility_repair_required and pending.committed.visibility_pending);
    }
    catalog.tables[0].sql_persistence.?.data_generation += 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, ExternalPreparation.init(a, catalog.source(), &tables));
    catalog.tables[0].sql_persistence = null;
    try std.testing.expectError(error.SqlRelationOwnerChanged, ExternalPreparation.init(a, catalog.source(), &tables));
    tables[0].sql_persistence = null;
    var logged = try ExternalPreparation.init(a, catalog.source(), &tables);
    defer logged.deinit(a);
    try std.testing.expect(logged.manifest[0].route.route.execution == .replicated);
}

test "SQL relation lifetime lock refresh preserves exact row trigger authority and fresh owner signer with independent command digests" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const local = @import("antfly_local_sources");
    const persistence = local.common_topology_records.RelationPersistence;
    const trigger = local.common_trigger_preparation_authority;
    const owner_authority = local.common_relation_owner_authority;
    const handoff = local.sql_catalog.trigger_handoff;
    const captured = try local.sql_catalog.trigger_native_admission_tests.configuredAuthorityFixture(a);
    const Signer = struct {
        fn triggerSign(_: *anyopaque, alloc: std.mem.Allocator, scope: trigger.Scope) anyerror![]u8 {
            return trigger.sign(alloc, "actual-user-authority-key", "issuer", scope, 100);
        }
        fn ownerSign(_: *anyopaque, alloc: std.mem.Allocator, owner: persistence.Owner, scope: owner_authority.Scope) anyerror![]u8 {
            return owner_authority.sign(alloc, "owner-authority-key", "issuer", owner, scope, 100);
        }
    };
    var marker: u8 = 0;
    const owner: persistence.Owner = .{ .issuer_node_id = 1, .connection_id = @splat(1), .wire_epoch = @splat(2), .execution_instance = @splat(3), .connection_generation = 4, .principal_digest = @splat(5) };
    const descriptor: persistence.Descriptor = .{ .kind = .temporary, .owner_node_id = 7, .owner_store_id = 8, .generation_instance = @splat(9), .data_generation = 10, .owner = owner };
    const trigger_minter: trigger.Minter = .{ .ptr = &marker, .sign_fn = Signer.triggerSign, .table_id = 7, .table_fingerprint = try captured.captured.program.table.fingerprint(), .receipts_digest = try handoff.receiptsDigest(a, &.{captured.captured}), .command_fence_digest = @splat(11) };
    const original: metadata_api.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = @splat('1'),
        .catalog_revision = 2,
        .table_id = 7,
        .topology_epoch = 3,
        .route = .{ .group_id = 11, .range_id = 13, .identity_namespace = .{ .table_id = 7, .shard_id = 12, .range_id = 13 }, .execution = .{ .native_local = descriptor } },
        .native_participant = .{ .physical_root_incarnation = std.math.maxInt(u128), .table_id = 7, .shard_id = 12, .range_id = 13, .data_generation = 10 },
        .admission_relation_minter = .{ .ptr = &marker, .sign_fn = Signer.ownerSign, .owner = owner, .command_fence_digest = @splat(10) },
        .admission_sql_relation_owner = owner,
        .admission_trigger_minter = trigger_minter,
        .admission_relation_grant = "old-body-grant",
        .admission_trigger_grant = "old-trigger-grant",
        .admission_body_digest = @splat(12),
        .admission_command_digest = @splat(13),
    };
    var participant: ParticipantTxn = .{ .table_name = "docs", .group_id = 11, .topology_epoch = 3, .schema_version = 3, .route_fence = original, .trigger_receipts = try a.dupe(handoff.Receipt, &.{captured.captured}) };
    try participant.writes.append(a, .{ .key = "row", .value = "{\"n\":42}" });
    try participant.predicates.append(a, .{ .key = "row", .expected_version = 7, .expected_content_digest = @splat(3) });
    var participants: std.ArrayList(ParticipantTxn) = .empty;
    try participants.append(a, participant);
    const manifest = try a.dupe(ExternalParticipant, &.{.{ .table_name = "docs", .route = original, .schema_version = 3 }});
    var preparation: ExternalPreparation = .{ .participants = participants, .manifest = manifest, .participant_ids = try a.dupe([]const u8, &.{"docs:11"}) };
    const locks = local.storage_pessimistic_lock_authority;
    const ns: locks.ledger.Namespace = .{ .home = .metadata, .group = 1, .incarnation = @splat(0x11) };
    // A serialized/fresh metadata route deliberately carries no old grants or
    // trigger callback. Only the authenticated current COMMIT owner is fresh.
    const encoded = try std.json.Stringify.valueAlloc(a, original, .{});
    var refreshed = try std.json.parseFromSliceLeaky(metadata_api.CatalogRouteFence, a, encoded, .{});
    refreshed.catalog_revision = 4;
    refreshed.admission_relation_minter = .{ .ptr = &marker, .sign_fn = Signer.ownerSign, .owner = owner, .command_fence_digest = @splat(22) };
    refreshed.admission_sql_relation_owner = owner;
    var spec: locks.Data.Spec = .{ .table_name = "docs", .route = refreshed, .schema_version = 3 };
    const admission: local.storage_pessimistic_lock_participant.Admission = .{
        .purpose = .resolution,
        .binding = try spec.binding(ns),
        .source = .{ .group = 1, .connection = @splat('a'), .nonce = @splat(4), .standalone = false, .lease = .{ .backend = .{ .incarnation = ns.incarnation, .id = @splat(2), .fence = 1 }, .database = 1, .node = 7, .principal = @splat(3), .expires_at_ms = 1000 } },
        .transaction = @splat(7),
        .generation = 1,
        .parent_command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(6) },
        .serial = 1,
    };
    try preparation.attachLocks(a, spec, admission);
    const merged = preparation.manifest[0].route;
    try std.testing.expectEqual(@as(u64, 2), merged.catalog_revision);
    try std.testing.expectEqual(@as(?[32]u8, @splat(22)), merged.admission_relation_minter.?.command_fence_digest);
    try std.testing.expectEqual(@as(?[32]u8, @splat(11)), merged.admission_trigger_minter.?.command_fence_digest);
    try std.testing.expect(merged.admission_relation_grant.len == 0 and merged.admission_trigger_grant.len == 0);
    try std.testing.expect(merged.admission_body_digest == null and merged.admission_command_digest == null);
    try std.testing.expectEqualDeep(merged, preparation.participants.items[0].route_fence.?);
    // A stale enrollment must not regress the row cohort's cut; a newer
    // lock snapshot cannot certify authorization or policy changes for it.
    const encoded_manifest = try std.json.Stringify.valueAlloc(a, preparation.manifest, .{});
    for ([_]u64{ 1, 19 }) |lock_revision| {
        spec.route = refreshed;
        spec.route.catalog_revision = lock_revision;
        try preparation.attachLocks(a, spec, admission);
        try std.testing.expectEqualDeep(merged, preparation.manifest[0].route);
        try std.testing.expectEqualDeep(merged, preparation.participants.items[0].route_fence.?);
        const after_manifest = try std.json.Stringify.valueAlloc(a, preparation.manifest, .{});
        try std.testing.expectEqualStrings(encoded_manifest, after_manifest);
        try std.testing.expectEqualStrings("row", preparation.participants.items[0].writes.items[0].key);
        try std.testing.expectEqual(@as(u64, 7), preparation.participants.items[0].predicates.items[0].expected_version);
    }
    spec.route = refreshed;
    // The preserved trigger callback still produces a real valid native
    // preparation envelope for this exact program/row/predicate image.
    const sealed = try local.sql_catalog.trigger_native_admission.seal(a, merged.admission_trigger_minter.?, 11, 100, preparation.participants.items[0].intentRequest().asBatch(@splat(7), 3));
    try local.sql_catalog.trigger_native_admission.verify(a, captured.view, sealed, "actual-user-authority-key", "issuer", 101, false);
    const owner_scope: owner_authority.Scope = .{ .purpose = .prepare, .table_id = 7, .group_id = 11, .descriptor_fingerprint = try descriptor.fingerprint(), .body_digest = owner_authority.bodyDigest("final body"), .command_fence_digest = @splat(22) };
    const grant = try merged.admission_relation_minter.?.mint(a, owner_scope);
    try std.testing.expect(owner.eql(try owner_authority.verify(a, "owner-authority-key", "issuer", owner_scope, descriptor, 101, grant)));
    // A substituted new signer never overwrites either route on rejection.
    inline for (.{ "table_id", "table_fingerprint", "receipts_digest" }) |field| {
        spec.route.admission_trigger_minter = trigger_minter;
        if (comptime std.mem.eql(u8, field, "table_id")) spec.route.admission_trigger_minter.?.table_id += 1 else @field(spec.route.admission_trigger_minter.?, field) = @splat(99);
        try std.testing.expectError(error.InvalidSqlTriggerManifest, preparation.attachLocks(a, spec, admission));
        try std.testing.expectEqualDeep(merged, preparation.manifest[0].route);
        try std.testing.expectEqualDeep(merged, preparation.participants.items[0].route_fence.?);
    }
    spec.route = refreshed;
    spec.route.metadata_incarnation = @splat('2');
    try std.testing.expectError(error.CatalogGenerationChanged, preparation.attachLocks(a, spec, admission));
    spec.route = refreshed;
    spec.route.admission_relation_minter.?.owner.wire_epoch = @splat(99);
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, preparation.attachLocks(a, spec, admission));
    try std.testing.expectEqualDeep(merged, preparation.manifest[0].route);
    spec.route = refreshed;
    preparation.manifest[0].route.admission_trigger_minter = null;
    try std.testing.expectError(error.SqlTriggerContextRequired, preparation.attachLocks(a, spec, admission));
}

test "distributed txn SQL relation lifetime local participant seals trigger effects before actual native prepare encoding" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const local = @import("antfly_local_sources");
    const authority = local.common_trigger_preparation_authority;
    const captured = try local.sql_catalog.trigger_native_admission_tests.configuredAuthorityFixture(a);
    const Fixture = struct {
        view: @TypeOf(captured.view),
        calls: usize = 0,
        fn sign(_: *anyopaque, alloc: std.mem.Allocator, scope: authority.Scope) anyerror![]u8 {
            return authority.sign(alloc, "actual-local-user-key", "local-issuer", scope, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
        }
        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
            return error.TestUnexpectedCall;
        }
        fn prepare(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, _: []const u8, id: db_mod.types.TxnId, epoch: u64, request: db_mod.types.TransactionIntentRequest, context: PreDecisionContext) anyerror!?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(@as(u64, 11), group);
            try std.testing.expect(context.route_fence != null);
            try std.testing.expect(request.trigger_preparation_proof.len != 0);
            try std.testing.expectEqual(group, request.trigger_preparation_group_id);
            const prepared = request.asBatch(id, epoch);
            const bytes = try local.api_internal_batch.encodeOwnerBatchRequest(alloc, prepared);
            defer alloc.free(bytes);
            var parsed = try local.api_internal_batch.parseInternalBatchRequest(alloc, bytes);
            defer parsed.deinit(alloc);
            try local.sql_catalog.trigger_native_admission.verify(alloc, self.view, parsed.req, "actual-local-user-key", "local-issuer", @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), false);
            return {};
        }
    };
    var fixture: Fixture = .{ .view = captured.view };
    const minter: authority.Minter = .{ .ptr = &fixture, .sign_fn = Fixture.sign, .table_id = 7, .table_fingerprint = try captured.captured.program.table.fingerprint(), .receipts_digest = try local.sql_catalog.trigger_handoff.receiptsDigest(a, &.{captured.captured}) };
    const route: metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 7, .topology_epoch = 3, .route = .{ .group_id = 11, .range_id = 13, .identity_namespace = .{ .table_id = 7, .shard_id = 12, .range_id = 13 } }, .admission_trigger_minter = minter };
    var worker = LocalTableWriteParticipantWorker.init(.{ .ptr = &fixture, .vtable = &.{ .batch = Fixture.batch, .txn_prepare_group_local_with_pre_decision_context = Fixture.prepare } });
    const request: TxnPrepareRequest = .{ .txn_id = @splat(7), .topology_epoch = 3, .route_fence = route, .req = .{ .schema_version = 3, .trigger_receipts = &.{captured.captured}, .writes = &.{.{ .key = "row", .value = "{\"n\":42}" }}, .predicates = &.{.{ .key = "row", .expected_version = 7, .expected_content_digest = @splat(3) }} } };
    try worker.worker().prepareGroup(a, 11, "docs", request);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    var missing = request;
    missing.route_fence.?.admission_trigger_minter = null;
    try std.testing.expectError(error.SqlTriggerContextRequired, worker.worker().prepareGroup(a, 11, "docs", missing));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);

    var ordinary = request;
    ordinary.req.completion_ordinary_producer = true;
    const sealed = try sealTriggerPrepare(a, 11, ordinary);
    defer sealed.deinit(a);
    const bytes = try encodeTxnPrepareRequest(a, sealed.request);
    defer a.free(bytes);
    var received = try parseTxnPrepareRequest(a, bytes);
    defer freeTxnPrepareRequest(a, &received);
    try std.testing.expect(received.req.completion_ordinary_producer);
    try std.testing.expect(!received.req.completion_legacy_producer);
    try local.sql_catalog.trigger_native_admission.verify(a, fixture.view, received.req.asBatch(received.txn_id, received.topology_epoch), "actual-local-user-key", "local-issuer", @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), false);
}

test "SQL native graph fanout keeps the witness with each row or graph receipt and preserves read guards" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const local = @import("antfly_local_sources");
    const authority = local.common_trigger_preparation_authority;
    const Fixture = struct {
        fn snapshot(_: *anyopaque, _: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const tm = @import("../metadata/table_manager.zig");
            return .{
                .metadata_group_id = 1,
                .metadata_incarnation = @splat('1'),
                .catalog_revision = 1,
                .tables = @constCast(&[_]tm.TableRecord{.{ .table_id = 7, .name = "docs" }}),
                .ranges = @constCast(&[_]tm.RangeRecord{
                    .{ .group_id = 11, .table_id = 7, .start_key = "", .end_key = "m" },
                    .{ .group_id = 12, .table_id = 7, .start_key = "m", .end_key = "r" },
                    .{ .group_id = 13, .table_id = 7, .start_key = "r", .end_key = null },
                }),
            };
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
        fn sign(_: *anyopaque, _: std.mem.Allocator, _: authority.Scope) anyerror![]u8 {
            return error.TestUnexpectedCall;
        }
    };
    var catalog = table_catalog.emptyCatalogSource();
    var callbacks = catalog.vtable.*;
    callbacks.linearizable_table_routing_snapshot = Fixture.snapshot;
    callbacks.free_routing_snapshot = Fixture.freeSnapshot;
    catalog.vtable = &callbacks;
    const receipt = (try local.sql_catalog.trigger_native_admission_tests.configuredAuthorityFixture(a)).captured;
    const table: TableCommitRequest = .{
        .table_name = "docs",
        .normalized_graph_rows = true,
        .writes = &.{.{ .key = "row", .value = "{\"n\":42}" }},
        .predicates = &.{ .{ .key = "row", .expected_version = 7, .expected_content_digest = @splat(3) }, .{ .key = "n", .expected_version = 5 } },
        .graph_writes = &.{.{ .index_name = "g", .source = "a", .target = "n", .edge_type = "R" }},
        .graph_preparation = .{ .metadata_group_id = 1, .incarnation = @splat(1), .source_revision = 1, .table_id = 7, .schema_digest = @splat(2), .indexes = &.{.{ .name = "g", .digest = @splat(4) }} },
        .trigger_receipts = &.{receipt},
        .trigger_minter = .{ .ptr = &catalog, .sign_fn = Fixture.sign, .table_id = 7, .table_fingerprint = try receipt.program.table.fingerprint(), .receipts_digest = try local.sql_catalog.trigger_handoff.receiptsDigest(a, &.{receipt}) },
    };
    const participants = try buildParticipantTxns(a, catalog, &.{table}, false);
    try std.testing.expectEqual(3, participants.items.len);
    for (participants.items) |*participant| {
        const request = participant.intentRequest();
        const fence = participant.route_fence.?;
        if (participant.group_id == 12) {
            try std.testing.expectEqualDeep(table.predicates[1..], request.predicates);
            try std.testing.expectEqual(0, request.trigger_receipts.len);
            try std.testing.expect(fence.admission_trigger_minter == null);
            try std.testing.expect(request.graph_preparation == null);
            _ = try encodeTxnPrepareRequest(a, .{ .txn_id = @splat(1), .route_fence = fence, .topology_epoch = fence.topology_epoch, .req = request });
        } else {
            try std.testing.expectEqualDeep(table.graph_preparation, request.graph_preparation);
            try std.testing.expect(fence.admission_trigger_minter != null);
            try std.testing.expectEqual(1, request.trigger_receipts.len);
            try std.testing.expectEqual(@intFromBool(participant.group_id == 13), request.trigger_receipts[0].processed.rows.len);
        }
    }

    // A no-op still needs one real owner to retain its statement receipt.
    var empty = receipt;
    empty.processed.rows = &.{};
    var statement = table;
    statement.writes = &.{};
    statement.predicates = &.{};
    statement.graph_writes = &.{};
    statement.trigger_receipts = &.{empty};
    statement.trigger_minter.?.receipts_digest = try local.sql_catalog.trigger_handoff.receiptsDigest(a, statement.trigger_receipts);
    const anchors = try buildParticipantTxns(a, catalog, &.{statement}, false);
    try std.testing.expectEqual(1, anchors.items.len);
    const anchor = anchors.items[0];
    try std.testing.expectEqual(11, anchor.group_id);
    try std.testing.expectEqualDeep(statement.graph_preparation, anchor.graph_preparation);
    try std.testing.expectEqual(1, anchor.trigger_receipts.len);
    try std.testing.expectEqual(0, anchor.trigger_receipts[0].processed.rows.len);
    try std.testing.expect(anchor.route_fence.?.admission_trigger_minter != null);
}

test "distributed txn prepare retains signed graph mutations and normalized rows" {
    const alloc = std.testing.allocator;
    const request: TxnPrepareRequest = .{ .txn_id = @splat(1), .req = .{
        .row_policy_principal_proof = "signed-admission",
        .row_policy_database = "default",
        .row_policy_admitted_at_seconds = 1800000000,
        .normalized_graph_rows = true,
        .graph_writes = &.{.{ .index_name = "links", .source = "a", .target = "b", .edge_type = "CITES", .edge_id = "edge", .metadata_json = "{}" }},
        .graph_deletes = &.{.{ .index_name = "links", .source = "a", .target = "c", .edge_type = "CITES", .edge_id = "old" }},
    } };
    const encoded = try encodeTxnPrepareRequest(alloc, request);
    defer alloc.free(encoded);
    var decoded = try parseTxnPrepareRequest(alloc, encoded);
    defer freeTxnPrepareRequest(alloc, &decoded);
    try std.testing.expectEqualDeep(request.req, decoded.req);
}

test "distributed txn DAG prepare preserves binary contributions on both private transports" {
    const alloc = std.testing.allocator;
    const id: db_mod.types.TxnId = @splat(6);
    const domains: []const db_mod.types.DagDomainPrepare = &.{.{
        .domain = @splat(1),
        .epoch = 2,
        .revision = 3,
        .attempt = .{ .id = @splat(4), .transaction = id, .candidate = @splat(5) },
        .producer_versions = @splat(7),
        .replacements = &.{.{ .owner = @splat(8), .source = "\xff\x00", .targets = &.{"\x00\xfe"} }},
    }};
    const fence: @import("../metadata/api.zig").CatalogRouteFence = .{
        .metadata_group_id = 1,
        .catalog_revision = 2,
        .table_id = 3,
        .topology_epoch = 9,
        .route = .{ .group_id = 4, .range_id = 5, .identity_namespace = .{ .table_id = 3, .shard_id = 4, .range_id = 5 } },
    };
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnPrepareRequest(alloc, .{ .txn_id = id, .topology_epoch = 9, .req = .{ .dag_domains = domains } }));
    const encoded = try encodeTxnPrepareRequest(alloc, .{ .txn_id = id, .topology_epoch = 9, .route_fence = fence, .req = .{ .dag_domains = domains } });
    defer alloc.free(encoded);
    var parsed = try parseTxnPrepareRequest(alloc, encoded);
    defer freeTxnPrepareRequest(alloc, &parsed);
    try std.testing.expectEqualDeep(domains, parsed.req.dag_domains);
    try std.testing.expectEqualDeep(fence.nativeJsonProjection(), parsed.route_fence.?.nativeJsonProjection());
    const policy_wire = try encodeTxnPrepareRequest(alloc, .{ .txn_id = id, .topology_epoch = 9, .route_fence = fence, .req = .{
        .dag_domains = domains,
        .row_policy_principal_proof = "proof",
        .row_policy_database = "main",
        .row_policy_admitted_at_seconds = 1,
        .writes = &.{.{ .key = "doc", .value = "{\"field\":null}", .json_null_fields = &.{"field"} }},
    } });
    defer alloc.free(policy_wire);
    var parsed_policy = try parseTxnPrepareRequest(alloc, policy_wire);
    defer freeTxnPrepareRequest(alloc, &parsed_policy);
    try std.testing.expectEqualDeep(domains, parsed_policy.req.dag_domains);
    try std.testing.expectEqualStrings("proof", parsed_policy.req.row_policy_principal_proof);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{"field"}), parsed_policy.req.writes[0].json_null_fields);
    const head = "[\"dag-prepare-v1\",";
    try std.testing.expect(std.mem.startsWith(u8, encoded, head));
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(alloc, encoded[head.len .. encoded.len - 1]));

    const batch = @import("antfly_local_sources").api_internal_batch;
    const batch_wire = try batch.encodeBatchRequest(alloc, .{
        .transaction = .{ .prepare = .{ .txn_id = id, .topology_epoch = 9, .dag_domains = domains } },
    });
    defer alloc.free(batch_wire);
    var batch_parsed = try batch.parseInternalBatchRequest(alloc, batch_wire);
    defer batch_parsed.deinit(alloc);
    try std.testing.expectEqualDeep(domains, batch_parsed.req.transaction.?.prepare.dag_domains);
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, batch_wire));
    const journaled: TxnPrepareRequest = .{
        .txn_id = id,
        .topology_epoch = 9,
        .route_fence = fence,
        .req = .{
            .dag_domains = domains,
            .dag_authority_journal = true,
            .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 100 },
        },
    };
    const journal_wire = try encodeTxnPrepareRequest(alloc, journaled);
    defer alloc.free(journal_wire);
    var journal_parsed = try parseTxnPrepareRequest(alloc, journal_wire);
    defer freeTxnPrepareRequest(alloc, &journal_parsed);
    try std.testing.expect(journal_parsed.req.dag_authority_journal);
    try std.testing.expectEqualDeep(domains, journal_parsed.req.dag_domains);
    const journal_batch_wire = try batch.encodeBatchRequest(alloc, journal_parsed.req.asBatch(id, 9));
    defer alloc.free(journal_batch_wire);
    var journal_batch = try batch.parseInternalBatchRequest(alloc, journal_batch_wire);
    defer journal_batch.deinit(alloc);
    const journal_intents = try db_mod.types.TransactionIntentRequest.fromBatch(journal_batch.req);
    try std.testing.expect(journal_intents.dag_authority_journal);
    try std.testing.expectEqualDeep(domains, journal_intents.dag_domains);
    try std.testing.expectEqual(
        @import("../common/data_raft_protocol.zig").batch_graph_authority_journal_protocol_version,
        @import("internal_batch_forwarding.zig").externalTransactionProtocol(journal_batch.req).?,
    );
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, journal_batch_wire));
    const authority_terminal_wire = try batch.encodeBatchRequest(alloc, .{ .transaction = .{ .resolve = .{
        .txn_id = id,
        .status = .aborted,
        .commit_version = 20,
        .external_decision_owner = journaled.req.external_decision_owner,
        .dag_authority_terminal_journal = true,
    } } });
    defer alloc.free(authority_terminal_wire);
    var authority_terminal_batch = try batch.parseInternalBatchRequest(alloc, authority_terminal_wire);
    defer authority_terminal_batch.deinit(alloc);
    try std.testing.expect(authority_terminal_batch.req.transaction.?.resolve.dag_authority_terminal_journal);
    try std.testing.expectEqual(
        @import("../common/data_raft_protocol.zig").batch_graph_authority_terminal_protocol_version,
        @import("internal_batch_forwarding.zig").externalTransactionProtocol(authority_terminal_batch.req).?,
    );
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, authority_terminal_wire));
    const release: db_mod.types.DagReceiptReleaseControl = .{ .commit_version = 20, .upload = null };
    const release_wire = try batch.encodeBatchRequest(alloc, .{ .transaction = .{ .acknowledge_many = .{
        .txn_id = id,
        .participants = &.{"authority"},
        .external_decision_owner = journaled.req.external_decision_owner,
        .dag_receipt_release = release,
    } } });
    defer alloc.free(release_wire);
    var release_batch = try batch.parseInternalBatchRequest(alloc, release_wire);
    defer release_batch.deinit(alloc);
    try std.testing.expectEqualDeep(release, release_batch.req.transaction.?.acknowledge_many.dag_receipt_release.?);
    try std.testing.expectEqual(
        @import("../common/data_raft_protocol.zig").batch_graph_receipt_release_protocol_version,
        @import("internal_batch_forwarding.zig").externalTransactionProtocol(release_batch.req).?,
    );
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, release_wire));
    const acceptances: []const db_mod.types.DagSourceAcceptance = &.{.{
        .vote = domains[0],
        .remote_receipt = .{ .domain = domains[0].domain, .attempt = domains[0].attempt, .revision = 4, .outcome = .accepted },
    }};
    const resolve_wire = try batch.encodeBatchRequest(alloc, .{ .transaction = .{ .resolve = .{
        .txn_id = id,
        .status = .committed,
        .commit_version = 20,
        .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 100 },
        .dag_source_acceptances = acceptances,
    } } });
    defer alloc.free(resolve_wire);
    var resolve_parsed = try batch.parseInternalBatchRequest(alloc, resolve_wire);
    defer resolve_parsed.deinit(alloc);
    try std.testing.expectEqualDeep(acceptances, resolve_parsed.req.transaction.?.resolve.dag_source_acceptances);
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, resolve_wire));
    const seal_wire = try batch.encodeBatchRequest(alloc, .{ .transaction = .{ .prepare = .{
        .txn_id = id,
        .topology_epoch = 9,
        .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 100 },
        .dag_source_seal_version = 20,
    } } });
    defer alloc.free(seal_wire);
    var seal_parsed = try batch.parseInternalBatchRequest(alloc, seal_wire);
    defer seal_parsed.deinit(alloc);
    try std.testing.expectEqual(@as(?u64, 20), seal_parsed.req.transaction.?.prepare.dag_source_seal_version);
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, seal_wire));
    var generated = seal_parsed.req.transaction.?.prepare;
    generated.dag_publication_upload = .{ .upload = .{ .namespace = @splat(1), .digest = @splat(2), .root = @splat(3), .created_index = 7 }, .source_binding_digest = @splat(4) };
    const generated_wire = try batch.encodeBatchRequest(alloc, .{ .transaction = .{ .prepare = generated } });
    defer alloc.free(generated_wire);
    var generated_parsed = try batch.parseInternalBatchRequest(alloc, generated_wire);
    defer generated_parsed.deinit(alloc);
    try std.testing.expectEqualDeep(generated.dag_publication_upload, generated_parsed.req.transaction.?.prepare.dag_publication_upload);
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(alloc, generated_wire));
    const provisional = db_mod.types.TransactionIntentRequest{
        .external_decision_owner = seal_parsed.req.transaction.?.prepare.external_decision_owner,
        .dag_source_provisional = true,
        .writes = &.{.{ .key = "doc", .value = "{}" }},
    };
    const provisional_rpc = try encodeTxnPrepareRequest(alloc, .{ .txn_id = id, .topology_epoch = 9, .route_fence = fence, .req = provisional });
    defer alloc.free(provisional_rpc);
    var rpc = try parseTxnPrepareRequest(alloc, provisional_rpc);
    defer freeTxnPrepareRequest(alloc, &rpc);
    try std.testing.expect(rpc.req.dag_source_provisional);
    const provisional_wire = try batch.encodeBatchRequest(alloc, rpc.req.asBatch(id, 9));
    defer alloc.free(provisional_wire);
    var provisional_parsed = try batch.parseInternalBatchRequest(alloc, provisional_wire);
    defer provisional_parsed.deinit(alloc);
    try std.testing.expect((try db_mod.types.TransactionIntentRequest.fromBatch(provisional_parsed.req)).dag_source_provisional);
    const external_vote = db_mod.types.TransactionIntentRequest{
        .external_decision_owner = provisional.external_decision_owner,
        .dag_domains = domains,
    };
    const vote_rpc = try encodeTxnPrepareRequest(alloc, .{ .txn_id = id, .topology_epoch = 9, .route_fence = fence, .req = external_vote });
    defer alloc.free(vote_rpc);
    var prepared_vote = try parseTxnPrepareRequest(alloc, vote_rpc);
    defer freeTxnPrepareRequest(alloc, &prepared_vote);
    const vote_wire = try batch.encodeBatchRequest(alloc, prepared_vote.req.asBatch(id, 9));
    defer alloc.free(vote_wire);
    var parsed_vote = try batch.parseInternalBatchRequest(alloc, vote_wire);
    defer parsed_vote.deinit(alloc);
    try std.testing.expectEqualDeep(domains, parsed_vote.req.transaction.?.prepare.dag_domains);
    try std.testing.expectEqualDeep(external_vote.external_decision_owner, parsed_vote.req.transaction.?.prepare.external_decision_owner);
}

test "distributed txn document revision begin preserves routed adoption and refuses downgrade" {
    const Harness = struct {
        fn run(a: std.mem.Allocator) !void {
            const revisions = @import("antfly_local_sources").storage_document_revision_reservation;
            const id: db_mod.types.TxnId = @splat(49);
            const scope: revisions.Scope = .{ .metadata_incarnation = @splat('1'), .transaction_id = id, .principal_digest = @splat(3), .begin_timestamp = 9007199254740993, .table_id = 1, .shard_id = 2, .range_id = 3 };
            const request: TxnBeginRequest = .{
                .txn_id = id,
                .begin_timestamp = scope.begin_timestamp,
                .topology_epoch = 7,
                .retain_terminal = true,
                .participants = &.{"table:docs:group:2"},
                .document_revision_scope = scope,
                .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 },
                .route_fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 9, .table_id = 1, .topology_epoch = 7, .route = .{ .group_id = 2, .range_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } } },
            };
            const bytes = try encodeTxnBeginRequest(a, request);
            defer a.free(bytes);
            var parsed = try parseTxnBeginRequest(a, bytes);
            defer freeTxnBeginRequest(a, &parsed);
            try std.testing.expectEqualDeep(request, parsed);
            const cold = try encodeTxnBeginRequest(a, parsed);
            defer a.free(cold);
            try std.testing.expectEqualStrings(bytes, cold);
            const downgraded = try std.mem.replaceOwned(u8, a, bytes, "document-revision-begin-v1", "external-begin-v1");
            defer a.free(downgraded);
            try std.testing.expectError(error.InvalidTxnRequest, parseTxnBeginRequest(std.testing.allocator, downgraded));
            var wrong = request;
            wrong.route_fence.?.metadata_incarnation = null;
            try std.testing.expectError(error.InvalidTxnRequest, encodeTxnBeginRequest(std.testing.allocator, wrong));
            wrong = request;
            wrong.route_fence.?.route.identity_namespace.range_id += 1;
            try std.testing.expectError(error.InvalidTxnRequest, encodeTxnBeginRequest(std.testing.allocator, wrong));
            wrong = request;
            wrong.external_decision_owner = null;
            try std.testing.expectError(error.InvalidTxnRequest, encodeTxnBeginRequest(std.testing.allocator, wrong));
            wrong = request;
            wrong.begin_timestamp += 1;
            try std.testing.expectError(error.InvalidTxnRequest, encodeTxnBeginRequest(std.testing.allocator, wrong));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "distributed txn cold publication recovery requires every durable vote" {
    const backing = std.testing.allocator;
    var region: std.heap.ArenaAllocator = .init(backing);
    defer region.deinit();
    const a = region.allocator();
    const incarnation = @as([32]u8, @splat('1'));
    const reference: publication_wire.Capture.DemandReference = .{
        .realm = .{ .group_id = 7, .incarnation = incarnation, .database_id = 1 },
        .guard_digest = @splat(11),
        .roster_digest = @splat(12),
        .pregrant_body_digest = @splat(13),
        .request_digest = @splat(14),
    };
    var members: [2]ExternalParticipant = undefined;
    for (&members, 0..) |*part, ordinal| part.* = .{
        .table_name = "rows",
        .schema_version = 1,
        .publication_capture = if (ordinal == 0) reference else null,
        .route = .{ .metadata_group_id = 7, .metadata_incarnation = incarnation, .catalog_revision = 4, .table_id = 30, .topology_epoch = 5, .route = .{
            .group_id = 60 + ordinal,
            .range_id = 80 + ordinal,
            .identity_namespace = .{ .table_id = 30, .shard_id = 70 + ordinal, .range_id = 80 + ordinal },
        } },
    };
    var record: ExternalRecord = .{ .identity = .{
        .gid = "cold-capture",
        .database_id = 1,
        .principal = .bootstrap,
        .txn_id = @splat(21),
        .operation_id = @splat(22),
        .metadata_incarnation = incarnation,
        .begin_timestamp = 1,
        .expires_at_unix_ns = 1000,
        .plan_digest = @splat(23),
        .manifest_digest = try external_registry.manifestDigest(a, &members, incarnation),
    }, .participants = &members };
    const owner = try record.identity.owner(a);
    const capacity: publication_wire.Capacity.Observation = .{
        .owner = owner,
        .transaction_id = record.identity.txn_id,
        .member = 0,
        .owner_group_id = 60,
        .topology_epoch = 5,
        .namespace = .{ .table_id = 30, .shard_id = 70, .range_id = 80 },
        .physical_root_incarnation = 44,
        .position = .{ .raft = .{ .term = 2, .index = 9 } },
        .reference = reference,
        .demand_digest = @splat(24),
        .before_digest = @splat(25),
        .max_payload_bytes = 1000,
    };
    record.publication_capacities = &.{capacity};
    const seed: [32]u8 = @splat(8);
    const key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: @import("antfly_local_sources").storage_db_root_signing_identity.State = .{ .seed = seed, .root_incarnation = 9, .public_key = key.public_key.toBytes() };
    const receipt = try (publication_wire.Proofs.OutboxReceipt{
        .reference = .{
            .owner = owner,
            .transaction_id = record.identity.txn_id,
            .participant = 0,
            .group_id = 60,
            .namespace = capacity.namespace,
            .physical_root_incarnation = 44,
            .position = .{ .raft = .{ .term = 2, .index = 10 } },
            .capacity_digest = try capacity.digest(a),
            .before_digest = capacity.before_digest,
            .guard_digest = reference.guard_digest,
            .roster_digest = reference.roster_digest,
            .pregrant_body_digest = reference.pregrant_body_digest,
            .changes_digest = @splat(26),
            .change_count = 1,
            .encoded_bytes = 500,
        },
        .proof = .{ .identity = .{ .metadata_incarnation = incarnation, .node_id = 2, .store_id = 3, .root_incarnation = 9, .public_key = root.public_key }, .reporter_incarnation = 1, .root_generation = 1, .authority = .{ .raft = 4 }, .signature = undefined },
    }).sign(root, a);
    const Recovery = struct {
        record: ExternalRecord,
        receipt: publication_wire.Proofs.OutboxReceipt,
        probes: usize = 0,
        fn read(raw: *anyopaque, _: std.mem.Allocator, _: [16]u8) anyerror!?ExternalRecord {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.record;
        }
        fn admit(_: *anyopaque, _: std.mem.Allocator, _: ExternalIdentity, _: []const ExternalParticipant) anyerror!ExternalRecord {
            return error.UnexpectedAdmission;
        }
        fn advance(raw: *anyopaque, alloc: std.mem.Allocator, prior: ExternalRecord, action: ExternalAction) anyerror!ExternalRecord {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.record = try external_registry.advance(alloc, prior, prior.revision, try prior.identity.owner(alloc), action);
            return self.record;
        }
        fn version(_: *anyopaque, _: u64) anyerror!u64 {
            return error.UnexpectedDecision;
        }
        fn observe(raw: *anyopaque, _: std.mem.Allocator, part: ExternalParticipant, bound: publication_wire.Capacity.Observation) anyerror!?publication_wire.Proofs.OutboxReceipt {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(part.route.route.group_id, bound.owner_group_id);
            self.probes += 1;
            return self.receipt;
        }
    };
    var recovery: Recovery = .{ .record = record, .receipt = receipt };
    const authority: ExternalAuthority = .{ .ptr = &recovery, .read = Recovery.read, .admit = Recovery.admit, .advance = Recovery.advance, .next_version = Recovery.version, .observe_capture = Recovery.observe };
    const operation = record.identity.operation_id;
    const partial = try recoverExternalTransaction(a, undefined, authority, operation, 20, .{});
    try std.testing.expectEqual(.preparing, partial.phase);
    try std.testing.expectEqual(@as(u64, 1), partial.votes);
    recovery.record = try Recovery.advance(&recovery, a, partial, .{ .vote = 2 });
    const prepared = try recoverExternalTransaction(a, undefined, authority, operation, 1001, .{});
    try std.testing.expectEqual(.prepared, prepared.phase);
    try std.testing.expectEqual(@as(usize, 1), recovery.probes);
}

test "distributed txn publication prepare preserves exact intent and rejects a different bound row or route" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const publisher = local.system_catalog_logical_replication_publisher;
    const capture = local.system_catalog_logical_replication_capture;
    const hash = local.storage_db_logical_replication_request;
    const owner: db_mod.types.TransactionIntentRequest = .{
        .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 },
        .writes = &.{.{ .key = "row\x00\xff", .value = "{\"n\":9007199254740993}" }},
    };
    var request: TxnPrepareRequest = .{
        .txn_id = @splat(4),
        .topology_epoch = 7,
        .route_fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 9, .table_id = 21, .topology_epoch = 7, .route = .{ .group_id = 2, .range_id = 3, .identity_namespace = .{ .table_id = 21, .shard_id = 2, .range_id = 3 } } },
        .req = owner,
    };
    const roster: publisher.PublishedRelation = .{
        .relation = .{ .logical_relation_id = 20, .physical_table_id = 21, .database_id = 1, .namespace_id = 2, .relation_oid = 20, .namespace = "public", .name = "usage", .schema_version = 1, .schema_digest = @splat(11), .replica_identity = .default_key, .columns = &.{.{ .attnum = 1, .name = "id", .type_oid = 20, .key = true }} },
        .memberships = &.{.{ .publication = .{ .id = 5, .generation = 2, .digest = @splat(15) }, .parameters = .{} }},
    };
    request.req.publication_capture = .{
        .owner = owner.external_decision_owner.?,
        .transaction_id = request.txn_id,
        .member = 0,
        .owner_group_id = 2,
        .topology_epoch = 7,
        .roster = roster,
        .reference = .{
            .realm = .{ .group_id = 1, .incarnation = @splat('1'), .database_id = 1 },
            .guard_digest = @splat(19),
            .roster_digest = try capture.canonicalDigest(a, "antfly/logical-capture-roster/v1\x00", roster),
            .pregrant_body_digest = try hash.pregrantBodyDigest(a, .{ .namespace = .{ .table_id = 21, .shard_id = 2, .range_id = 3 }, .owner_group_id = 2, .transaction_id = request.txn_id, .member = 0, .topology_epoch = 7 }, owner),
            .request_digest = try hash.digest(a, request.txn_id, owner),
        },
    };
    const encoded = try encodeTxnPrepareRequest(a, request);
    defer a.free(encoded);
    var decoded = try parseTxnPrepareRequest(a, encoded);
    defer freeTxnPrepareRequest(a, &decoded);
    try std.testing.expect(request.req.publication_capture.?.reference.eql(decoded.req.publication_capture.?.reference));
    try std.testing.expectEqualSlices(u8, owner.writes[0].key, decoded.req.writes[0].key);
    try std.testing.expectEqualStrings(owner.writes[0].value, decoded.req.writes[0].value);
    const changed = try std.mem.replaceOwned(u8, a, encoded, "9007199254740993", "9007199254740994");
    defer a.free(changed);
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(a, changed));
    const batch = request.req.asBatch(request.txn_id, request.topology_epoch);
    const native = try local.api_internal_batch.encodeBatchRequest(a, batch);
    defer a.free(native);
    try std.testing.expectError(error.InvalidBatchRequest, local.api_internal_batch.parseBatchRequest(a, native));
    var parsed_native = try local.api_internal_batch.parseOwnerBatchRequest(a, native);
    defer parsed_native.deinit(a);
    const restored = try db_mod.types.TransactionIntentRequest.fromBatch(parsed_native.req);
    try std.testing.expect(request.req.publication_capture.?.reference.eql(restored.publication_capture.?.reference));
    try std.testing.expectError(error.InvalidTxnRequest, restored.asAtomicBatch());
    var mixed = batch;
    mixed.activate_range_tracking = true;
    try std.testing.expectError(error.InvalidBatchRequest, local.api_internal_batch.encodeBatchRequest(a, mixed));
    request.route_fence.?.route.identity_namespace.shard_id += 1;
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnPrepareRequest(a, request));
}

test "distributed txn document revision prepare owns exact routed references and refuses envelope downgrade" {
    const a = std.testing.allocator;
    const revisions = @import("antfly_local_sources").storage_document_revision_reservation;
    const id: db_mod.types.TxnId = @splat(48);
    const scope: revisions.Scope = .{ .metadata_incarnation = @splat('1'), .transaction_id = id, .principal_digest = @splat(3), .begin_timestamp = 10, .table_id = 1, .shard_id = 2, .range_id = 3 };
    const request: TxnPrepareRequest = .{
        .txn_id = id,
        .topology_epoch = 7,
        .route_fence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 9, .table_id = 1, .topology_epoch = 7, .route = .{ .group_id = 2, .range_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } } },
        .req = .{ .document_version_scheme = .revision_v1, .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 }, .document_revision_handoff = .{ .scope = scope, .references = &.{.{ .key = "row\x00\xc3\xbf", .version = 9007199254740993 }} }, .writes = &.{.{ .key = "row\x00\xc3\xbf", .value = "{}" }} },
    };
    const encoded = try encodeTxnPrepareRequest(a, request);
    defer a.free(encoded);
    try std.testing.expect(std.mem.startsWith(u8, encoded, "[\"document-revision-prepare-v1\","));
    var decoded = try parseTxnPrepareRequest(a, encoded);
    defer freeTxnPrepareRequest(a, &decoded);
    try std.testing.expect(scope.eql(decoded.req.document_revision_handoff.?.scope));
    try std.testing.expectEqualStrings("row\x00\xc3\xbf", decoded.req.document_revision_handoff.?.references[0].key);
    try std.testing.expectEqual(@as(u64, 9007199254740993), decoded.req.document_revision_handoff.?.references[0].version);
    const again = try encodeTxnPrepareRequest(a, decoded);
    defer a.free(again);
    try std.testing.expectEqualSlices(u8, encoded, again);
    var wrong = request;
    wrong.route_fence.?.metadata_incarnation = null;
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnPrepareRequest(a, wrong));
    wrong = request;
    wrong.route_fence.?.route.identity_namespace.range_id += 1;
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnPrepareRequest(a, wrong));
    const prefix = "[\"document-revision-prepare-v1\",";
    const downgraded = try std.fmt.allocPrint(a, "[\"trigger-prepare-v1\",{s}]", .{encoded[prefix.len .. encoded.len - 1]});
    defer a.free(downgraded);
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(a, downgraded));
    try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(a, encoded[prefix.len .. encoded.len - 1]));
    const Check = struct {
        fn run(failing: std.mem.Allocator, bytes: []const u8) !void {
            var value = try parseTxnPrepareRequest(failing, bytes);
            defer freeTxnPrepareRequest(failing, &value);
            try std.testing.expectEqual(@as(u64, 9007199254740993), value.req.document_revision_handoff.?.references[0].version);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{encoded});
}

test "distributed txn producer RPC envelopes preserve origin through nested row semantics and refuse downgrade" {
    const a = std.testing.allocator;
    for ([_]TransactionProducer{ .ordinary, .legacy_cdc }) |producer| {
        const begin: TxnBeginRequest = .{ .source_producer = producer, .txn_id = @splat(19), .begin_timestamp = 100, .topology_epoch = 3, .participants = &.{"participant"}, .restore_staging_scope = @splat(21), .restore_staging_plan_id = @splat(22) };
        const begin_bytes = try encodeTxnBeginRequest(a, begin);
        defer a.free(begin_bytes);
        var begin_decoded = try parseTxnBeginRequest(a, begin_bytes);
        defer freeTxnBeginRequest(a, &begin_decoded);
        try std.testing.expectEqualDeep(begin, begin_decoded);
        const prepare: TxnPrepareRequest = .{ .txn_id = begin.txn_id, .topology_epoch = begin.topology_epoch, .req = .{ .completion_ordinary_producer = producer == .ordinary, .completion_legacy_producer = producer == .legacy_cdc, .writes = &.{.{ .key = "row", .value = "{\"j\":null}", .json_null_fields = &.{"j"} }} } };
        const prepare_bytes = try encodeTxnPrepareRequest(a, prepare);
        defer a.free(prepare_bytes);
        var prepare_decoded = try parseTxnPrepareRequest(a, prepare_bytes);
        defer freeTxnPrepareRequest(a, &prepare_decoded);
        try std.testing.expectEqual(producer == .ordinary, prepare_decoded.req.completion_ordinary_producer);
        try std.testing.expectEqual(producer == .legacy_cdc, prepare_decoded.req.completion_legacy_producer);
        try std.testing.expectEqualDeep(prepare.req.writes[0].json_null_fields, prepare_decoded.req.writes[0].json_null_fields);
        var empty = prepare;
        empty.req.writes = &.{};
        const empty_bytes = try encodeTxnPrepareRequest(a, empty);
        defer a.free(empty_bytes);
        var empty_decoded = try parseTxnPrepareRequest(a, empty_bytes);
        defer freeTxnPrepareRequest(a, &empty_decoded);
        try std.testing.expectEqual(producer == .ordinary, empty_decoded.req.completion_ordinary_producer);
        try std.testing.expectEqual(producer == .legacy_cdc, empty_decoded.req.completion_legacy_producer);
        for ([_][]const u8{ begin_bytes, prepare_bytes }, [_]bool{ true, false }) |bytes, is_begin| {
            var json = try std.json.parseFromSlice(std.json.Value, a, bytes, .{ .allocate = .alloc_always });
            defer json.deinit();
            const inner_bytes = try std.json.Stringify.valueAlloc(a, json.value.array.items[2], .{});
            defer a.free(inner_bytes);
            if (is_begin)
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnBeginRequest(a, inner_bytes))
            else
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(a, inner_bytes));
            json.value.array.items[1] = .{ .string = if (producer == .ordinary) "legacy_cdc" else "ordinary" };
            const substituted = try std.json.Stringify.valueAlloc(a, json.value, .{});
            defer a.free(substituted);
            if (is_begin)
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnBeginRequest(a, substituted))
            else
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(a, substituted));
            json.value.array.items[1] = .{ .string = @tagName(producer) };
            const body = if (is_begin) &json.value.array.items[2] else &json.value.array.items[2].array.items[1];
            _ = body.object.swapRemove("source_producer");
            const stripped = try std.json.Stringify.valueAlloc(a, json.value, .{});
            defer a.free(stripped);
            if (is_begin)
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnBeginRequest(a, stripped))
            else
                try std.testing.expectError(error.InvalidTxnRequest, parseTxnPrepareRequest(a, stripped));
        }
        var invalid = prepare;
        invalid.req.completion_input_digest = @splat(1);
        try std.testing.expectError(error.InvalidTxnRequest, encodeTxnPrepareRequest(a, invalid));
    }
    const older: TxnBeginRequest = .{ .txn_id = @splat(1), .begin_timestamp = 10, .participants = &.{"participant"} };
    const bytes = try encodeTxnBeginRequest(a, older);
    defer a.free(bytes);
    try std.testing.expect(bytes[0] == '{');
    var decoded = try parseTxnBeginRequest(a, bytes);
    defer freeTxnBeginRequest(a, &decoded);
    try std.testing.expectEqual(TransactionProducer.unlabelled, decoded.source_producer);
    var invalid = older;
    invalid.source_producer = .scoped_source;
    try std.testing.expectError(error.InvalidTxnRequest, encodeTxnBeginRequest(a, invalid));
}

test "distributed txn native producers span physical participants" {
    try @import("transaction_producer_native_test.zig").run(std.testing.allocator);
}
