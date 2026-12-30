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

//! One source batch, one remote operation per scheduling turn. The coordinator
//! owns leadership cancellation, a bounded allocator, and the immutable cohort
//! for this object's lifetime. Never hold a catalog/apply lock across step().
//! Losing this local preparation is safe: a new producer first resolves the
//! durable metadata head, then obtains independently signed native consumption.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const execution = @import("owner_execution.zig");
const journal = @import("../../metadata/relational_index/delivery_journal.zig");
const closure = @import("../../metadata/relational_index/source_delivery.zig");
const jobs = local.storage_db_relational_index_owner_job;
const delivery = jobs.private_claims.delivery;
const native = local.storage_db_relational_index_owner_control;
const operation = local.api_operation;
const calls = @import("../../system_catalog/server_call.zig");

pub const SignedClosure = struct {
    owned: closure.Owned,
    proof: @import("../../metadata/relational_index/publication.zig").RootProof,
    pub fn deinit(self: *SignedClosure) void {
        self.owned.deinit();
        self.* = undefined;
    }
};

pub const Phase = enum { status, consume_prefix, source, target, close, accept, resolve_accept, consume_batch, complete, resolve_completion, done };
/// Advanced evidence borrows its detached signature from the producer.
pub const Result = union(enum) {
    pending: Phase,
    idle,
    advanced: struct { consumed: journal.Consumed, eof: bool, drained: bool = false },
};

pub const Producer = struct {
    alloc: std.mem.Allocator,
    /// Borrowed immutable inputs; the scheduling owner pins their lifetime.
    cohort: *const delivery.Cohort,
    table_name: []const u8,
    request: execution.Request,
    context: operation.RequestContext,
    phase: Phase = .status,
    failed: bool = false,
    head: ?journal.Head = null,
    prefix: ?journal.Consumed = null,
    read: ?native.SourceRead = null,
    plan: ?*delivery.Plan = null,
    delivered: ?[]closure.Delivered = null,
    next_target: usize = 0,
    closed: ?SignedClosure = null,
    result: ?Result = null,

    pub fn init(alloc: std.mem.Allocator, cohort: *const delivery.Cohort, table_name: []const u8, request: execution.Request, context: operation.RequestContext) !Producer {
        try context.ensureActive();
        try request.validate(request.group_id);
        // A background scheduler must supply its shared end-to-end budget;
        // per-RPC timeout resets cannot bound retained source/proof memory.
        if (request.operation != .source or table_name.len == 0 or table_name.len > 1024 or context.deadline_ns == null) return error.InvalidGenerationPublication;
        const owner = cohort.targets[cohort.by_ordinal[0]].owner;
        if (owner.namespace.table_id != request.table_id or !std.mem.eql(u8, &owner.plan_id, &request.id)) return error.PrivateIndexOwnerJobChanged;
        var found = false;
        for (cohort.targets) |target| if (target.owner.group_id == request.group_id) {
            found = true;
            break;
        };
        if (!found) return error.PrivateIndexOwnerJobChanged;
        return .{ .alloc = alloc, .cohort = cohort, .table_name = table_name, .request = request, .context = context };
    }

    pub fn deinit(self: *Producer) void {
        self.releaseBatch();
        self.releaseClosure();
        self.releasePrefix();
        self.* = undefined;
    }
    fn releasePrefix(self: *Producer) void {
        if (self.prefix) |old| if (old.consumption_mldsa87) |signature| self.alloc.free(signature);
        self.prefix = null;
    }
    fn releaseBatch(self: *Producer) void {
        if (self.read) |*read| read.deinit();
        self.read = null;
        if (self.plan) |plan| self.alloc.destroy(plan);
        self.plan = null;
        if (self.delivered) |values| {
            for (values[0..self.next_target]) |target| target.signed.freeCountersignature(self.alloc);
            self.alloc.free(values);
        }
        self.delivered = null;
    }
    fn releaseClosure(self: *Producer) void {
        if (self.closed) |*value| value.deinit();
        self.closed = null;
    }
    fn query(self: *const Producer) journal.Query {
        return .{ .table_id = self.request.table_id, .group_id = self.request.group_id, .id = self.request.id };
    }
    fn metadataCall(self: *Producer, metadata: anytype, call: calls.Call) !journal.Status {
        try self.context.ensureActive();
        var authority = self.context;
        authority.index_publication_authority = true;
        const bytes = try metadata.systemCatalog(self.alloc, authority, call);
        defer self.alloc.free(bytes);
        if (bytes.len == 0 or bytes.len > 16 * 1024) return error.InvalidPrivateIndexClaimReceipt;
        var parsed = try record_reader.parseFromSlice(journal.Status, self.alloc, bytes, .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
        defer parsed.deinit();
        if (!std.meta.eql(parsed.value.query, self.query())) return error.InvalidPrivateIndexClaimReceipt;
        if (parsed.value.head) |head| _ = try head.encode();
        return parsed.value;
    }
    fn consume(self: *Producer, transport: anytype) !?journal.Consumed {
        const head = self.head orelse return error.InvalidPrivateIndexClaimReceipt;
        const request: execution.ClaimRequest = .{ .table_id = self.request.table_id, .group_id = self.request.group_id, .id = self.request.id, .consume = .{ .ordinal = head.ordinal, .batch_digest = head.batch_digest } };
        var response = try transport.claims(self.alloc, self.table_name, request, self.context);
        defer response.deinit();
        try response.value.validate(request);
        if (response.value == .acknowledged) return null;
        switch (response.value) {
            .consumed => |value| if (value.outcome.replication_pending or value.outcome.error_name != null or value.proof == null) return null,
            .raft_consumed => |value| if (value.proof == null) return null,
            else => return error.InvalidPrivateIndexClaimReceipt,
        }
        var consumed = try response.value.requireSignedConsumption(request);
        if (consumed.ordinal != head.ordinal or consumed.rows != head.rows or journal.orderedValue(consumed.position) <= head.source_sequence or
            !std.mem.eql(u8, &consumed.metadata_incarnation, &head.metadata_incarnation) or !std.mem.eql(u8, &consumed.binding_digest, &head.binding_digest) or
            !std.mem.eql(u8, &consumed.batch_digest, &head.batch_digest) or !std.mem.eql(u8, &consumed.decision_digest, &head.decision_digest)) return error.InvalidPrivateIndexClaimReceipt;
        if (consumed.consumption_mldsa87) |bytes| consumed.consumption_mldsa87 = try self.alloc.dupe(u8, bytes);
        self.releasePrefix();
        return consumed;
    }
    fn acceptance(self: *const Producer) journal.Request {
        const value = self.closed.?;
        return .{ .signed = value.owned.signed(value.proof), .consumed = self.prefix };
    }
    fn completion(self: *const Producer) journal.CompletionRequest {
        return .{ .query = self.query(), .consumed = self.prefix.? };
    }
    fn observeCompletion(self: *Producer, status: journal.Status) !void {
        if (status.replication_pending) {
            self.phase = .resolve_completion;
        } else if (try status.isCompleted(self.completion())) {
            self.result = .{ .advanced = .{ .consumed = self.prefix.?, .eof = true, .drained = true } };
            self.phase = .done;
        } else self.phase = .complete;
    }
    fn observeAcceptance(self: *Producer, status: journal.Status) !void {
        if (status.replication_pending) {
            self.phase = .resolve_accept;
            return;
        }
        if (try status.isAccepted(self.acceptance())) {
            self.head = status.head.?;
            self.releaseClosure();
            self.phase = .consume_batch;
            return;
        }
        // A linearizable read may precede a still-in-flight proposal. Reissue
        // only the exact logical decision; metadata deduplicates it atomically.
        if (status.head) |head| {
            const previous = self.head orelse return error.GenerationPublicationChanged;
            if (head.ordinal != previous.ordinal or !std.mem.eql(u8, &head.decision_digest, &previous.decision_digest)) return error.GenerationPublicationChanged;
        } else if (self.head != null) return error.GenerationPublicationChanged;
        self.phase = .accept;
    }

    /// The host interleaves owners between turns and backs off pending states.
    /// Any uncaught error seals this local attempt; restart from durable status,
    /// never skip a target or infer that an uncertain mutation did not commit.
    pub fn step(self: *Producer, transport: anytype, metadata: anytype) !Result {
        if (self.failed) return error.PrivateIndexOwnerJobChanged;
        if (self.phase == .done) return self.result.?;
        errdefer self.failed = true;
        try self.context.ensureActive();
        switch (self.phase) {
            .done => return self.result.?,
            .status => {
                const status = try self.metadataCall(metadata, .{ .relational_index_source_accept_status = self.query() });
                if (status.replication_pending) return .{ .pending = self.phase };
                self.head = status.head;
                self.phase = if (self.head != null) .consume_prefix else .source;
            },
            .consume_prefix => {
                self.prefix = (try self.consume(transport)) orelse return .{ .pending = self.phase };
                self.phase = if (self.head.?.state == .ready) .complete else .source;
            },
            .source => {
                var response = try transport.control(self.alloc, self.table_name, self.request, self.context);
                defer response.deinit();
                try response.value.validate(self.request);
                if (response.value == .raft_recovery) return error.PrivateIndexRootRecoveryRequired;
                if (response.value == .acknowledged) {
                    self.result = .idle;
                    self.phase = .done;
                    return self.result.?;
                }
                const value = switch (response.value) {
                    .source => |source| source,
                    .raft_source => |source| source,
                    else => return error.InvalidPrivateIndexClaimReceipt,
                };
                try self.cohort.requireBinding(value.observation.binding);
                if (value.observation.replication_pending) return .{ .pending = self.phase };
                if (value.observation.header == null) {
                    self.result = if (self.head != null and self.head.?.state == .ready) .{ .advanced = .{ .consumed = self.prefix.?, .eof = true, .drained = true } } else .idle;
                    self.phase = .done;
                    return self.result.?;
                }
                // Failure stops this local attempt; this observation does not
                // authorize consumption, a metadata failure ACK or publication.
                // Failed batches intentionally have no deliverable-source proof.
                if (value.observation.header.?.bytes[184] == @backingInt(jobs.private_claims.SourceStream.State.failed)) return error.PrivateIndexBuildFailed;
                if (value.signed_source == null) return .{ .pending = self.phase };
                self.read = if (response.value == .raft_source) try value.decodeSignedRaft(self.alloc, self.request) else if (comptime @hasDecl(@TypeOf(response), "takeSource")) try response.takeSource(self.request) else try value.decodeSigned(self.alloc, self.request);
                const batch = &self.read.?.batch.?;
                const ordinal = std.mem.readInt(u64, batch.header.bytes[104..112], .little);
                if (self.head) |head| {
                    if (head.state != .building or head.ordinal == std.math.maxInt(u64) or ordinal != head.ordinal + 1 or
                        !std.mem.eql(u8, batch.header.bytes[256..288], &head.batch_digest)) return error.GenerationPublicationChanged;
                } else if (ordinal != 1) return error.GenerationPublicationChanged;
                if (!std.mem.eql(u8, batch.scope.table_name, self.table_name)) return error.PrivateIndexOwnerJobChanged;
                self.plan = try self.alloc.create(delivery.Plan);
                self.plan.?.* = try delivery.Plan.prepareControlled(self.cohort, self.read.?.binding, delivery.View.fromBatch(batch), self.context);
                self.delivered = try self.alloc.alloc(closure.Delivered, self.plan.?.group_count);
                self.phase = if (self.plan.?.group_count == 0) .close else .target;
            },
            .target => {
                const request = try execution.ClaimRequest.fromDelivery(self.plan.?, self.cohort, self.next_target);
                var response = try transport.claims(self.alloc, self.table_name, request, self.context);
                defer response.deinit();
                try response.value.validate(request);
                if (response.value == .acknowledged) return .{ .pending = self.phase };
                switch (response.value) {
                    .applied => |value| if (value.outcome.replication_pending or value.outcome.error_name != null or value.signed_delivery == null) return .{ .pending = self.phase },
                    // A Raft reply contains the committed, ordered outcome,
                    // not a native outbox obligation. Require its real proof;
                    // never cast that position to a native source sequence.
                    .raft_applied => |value| if (value.signed_delivery == null) return .{ .pending = self.phase },
                    else => return error.InvalidPrivateIndexClaimReceipt,
                }
                const signed = try response.value.requireSignedDelivery(request);
                try signed.verifyPartition(self.plan.?, self.cohort, self.next_target);
                self.delivered.?[self.next_target] = .{ .index = @intCast(self.next_target), .signed = try signed.clone(self.alloc) };
                self.next_target += 1;
                if (self.next_target == self.plan.?.group_count) self.phase = .close;
            },
            .close => {
                const batch = self.read.?.batch.?;
                const request: execution.ClaimRequest = .{ .table_id = self.request.table_id, .group_id = self.request.group_id, .id = self.request.id, .closure = .{ .ordinal = std.mem.readInt(u64, batch.header.bytes[104..112], .little), .batch_digest = batch.header.digest(), .targets = .{ .items = self.delivered.? } } };
                var response = try transport.claims(self.alloc, self.table_name, request, self.context);
                defer response.deinit();
                try response.value.validate(request);
                if (response.value == .acknowledged or (response.value == .closed and response.value.closed.proof == null)) {
                    return .{ .pending = self.phase };
                }
                if (response.value != .closed or !std.mem.eql(u8, &try response.value.closed.data.source.encode(), &try self.read.?.binding.encode()) or
                    !std.mem.eql(u8, &response.value.closed.data.header.bytes, &batch.header.bytes)) return error.InvalidPrivateIndexClaimReceipt;
                self.closed = if (comptime @hasDecl(@TypeOf(response), "takeClosed")) try response.takeClosed() else blk: {
                    var owned = try closure.own(self.alloc, response.value.closed.data);
                    errdefer owned.deinit();
                    if (response.value.closed.closure_mldsa87) |bytes| owned.closure_mldsa87 = try self.alloc.dupe(u8, bytes);
                    break :blk .{ .owned = owned, .proof = response.value.closed.proof.? };
                };
                // The compact signed closure owns all subsequent authority.
                // Drop decoded rows and target reply storage before proposing.
                self.releaseBatch();
                self.phase = .accept;
            },
            .accept => {
                const status = self.metadataCall(metadata, .{ .relational_index_source_accept = self.acceptance() }) catch |err| switch (@as(anyerror, err)) {
                    error.MetadataMutationOutcomeUnknown, error.Timeout => {
                        self.phase = .resolve_accept;
                        return .{ .pending = self.phase };
                    },
                    else => return err,
                };
                try self.observeAcceptance(status);
            },
            .resolve_accept => try self.observeAcceptance(try self.metadataCall(metadata, .{ .relational_index_source_accept_status = self.query() })),
            .consume_batch => {
                const consumed = (try self.consume(transport)) orelse return .{ .pending = self.phase };
                self.prefix = consumed;
                if (self.head.?.state == .ready) self.phase = .complete else {
                    self.result = .{ .advanced = .{ .consumed = consumed, .eof = false } };
                    self.phase = .done;
                    return self.result.?;
                }
            },
            .complete => {
                const status = self.metadataCall(metadata, .{ .relational_index_source_complete = self.completion() }) catch |err| switch (@as(anyerror, err)) {
                    error.MetadataMutationOutcomeUnknown, error.Timeout => {
                        self.phase = .resolve_completion;
                        return .{ .pending = self.phase };
                    },
                    else => return err,
                };
                try self.observeCompletion(status);
                if (self.phase == .done) return self.result.?;
            },
            .resolve_completion => {
                try self.observeCompletion(try self.metadataCall(metadata, .{ .relational_index_source_accept_status = self.query() }));
                if (self.phase == .done) return self.result.?;
            },
        }
        return .{ .pending = self.phase };
    }
};

/// Protocol test data only: this does not perform metadata authority, placement,
/// native-cut or durable transaction verification. Real acceptance uses journal.
pub const testing = struct {
    pub fn acceptedHead(request: journal.Request, previous: ?journal.Head) !journal.Head {
        if (!@import("builtin").is_test) return error.TestUnexpectedResult;
        try request.signed.verify();
        const data = request.signed.data;
        const header = &data.header.bytes;
        const ordinal = std.mem.readInt(u64, header[104..112], .little);
        const logical = try data.logicalDigest();
        if (previous) |prior| if (prior.ordinal == ordinal) {
            if (!std.mem.eql(u8, &prior.batch_digest, &data.header.digest()) or !std.mem.eql(u8, &prior.logical_digest, &logical)) return error.GenerationPublicationChanged;
            return prior;
        };
        var binding_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(&try data.source.encode(), &binding_digest, .{});
        var head: journal.Head = .{
            .metadata_incarnation = request.signed.proof.identity.metadata_incarnation,
            .binding_digest = binding_digest,
            .scope_digest = header[40..72].*,
            .ordinal = ordinal,
            .rows = (if (previous) |prior| prior.rows else @as(u64, 0)) + std.mem.readInt(u32, header[96..100], .little),
            .batch_rows = std.mem.readInt(u32, header[96..100], .little),
            .source_sequence = switch (try data.header.orderedPosition()) {
                .native => |value| value.sequence,
                .raft => |value| value.index,
            },
            .batch_digest = data.header.digest(),
            .logical_digest = logical,
            .previous_decision = if (previous) |prior| prior.decision_digest else @splat(0),
            .decision_digest = @splat(0),
            .accepted_root = try request.signed.commitment(),
            .provenance = @splat(0),
            .previous_rows = if (previous) |prior| prior.rows else 0,
            .previous_provenance = if (previous) |prior| prior.provenance else @splat(0),
            .state = @fromBackingInt(@intCast(header[184])),
        };
        head.decision_digest = head.accepted().computedDigest();
        var provenance = std.crypto.hash.Blake3.init(.{});
        provenance.update("antfly/private-unique-accepted-provenance/v1");
        provenance.update(&head.previous_provenance);
        provenance.update(&head.decision_digest);
        provenance.update(&head.accepted_root);
        provenance.final(&head.provenance);
        _ = try head.encode();
        return head;
    }
};
