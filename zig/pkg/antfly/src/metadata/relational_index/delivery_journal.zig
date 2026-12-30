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

//! Ordered complete-delivery acceptance postimages. One source head and one
//! inventory per touched target, not a historical row/body log. This module
//! never commits transactions or enables source deletion. Metadata acceptance
//! and data-owner consumption are separate durable decisions.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const jobs = local.storage_db_relational_index_owner_job;
const Source = jobs.private_claims.SourceStream;
const positions = local.storage_db_receipt_position;
const delivery = @import("source_delivery.zig");
const publication = @import("publication.zig");
const progress = local.storage_db_relational_index_publication_progress;
const Digest = [32]u8;
const prefix = "\x00\x00__metadata__:relational_index_delivery:v1:";
const consumption_family = @import("../hybrid_proof.zig").Family.index_source_consumption;
pub const max_command_bytes = delivery.max_wire_bytes + max_completion_bytes;
pub const max_completion_bytes = 16 * 1024 + consumption_family.jsonBytes();
pub fn allGroupsPrefix() []const u8 {
    return prefix;
}
pub fn sourcesPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}source:{d}:", .{ prefix, group });
}
pub fn targetsPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}target:{d}:", .{ prefix, group });
}
pub const Key = struct {
    kind: enum { source, target },
    group: u64,
    table: u64,
    ordinal: u16,
    pub fn parse(bytes: []const u8) !?Key {
        if (!std.mem.startsWith(u8, bytes, prefix)) return null;
        var parts = std.mem.splitScalar(u8, bytes[prefix.len..], ':');
        const kind = parts.next() orelse return error.InvalidCatalogRecord;
        const result: Key = .{
            .kind = if (std.mem.eql(u8, kind, "source")) .source else if (std.mem.eql(u8, kind, "target")) .target else return error.InvalidCatalogRecord,
            .group = std.fmt.parseInt(u64, parts.next() orelse return error.InvalidCatalogRecord, 10) catch return error.InvalidCatalogRecord,
            .table = std.fmt.parseInt(u64, parts.next() orelse return error.InvalidCatalogRecord, 16) catch return error.InvalidCatalogRecord,
            .ordinal = std.fmt.parseInt(u16, parts.next() orelse return error.InvalidCatalogRecord, 16) catch return error.InvalidCatalogRecord,
        };
        if (parts.next() != null or result.group == 0 or result.table == 0 or result.ordinal >= progress.max_owners) return error.InvalidCatalogRecord;
        var buf: [192]u8 = undefined;
        const canonical = if (result.kind == .source) try sourceKey(&buf, result.group, result.table, result.ordinal) else try targetKey(&buf, result.group, result.table, result.ordinal);
        if (!std.mem.eql(u8, canonical, bytes)) return error.InvalidCatalogRecord;
        return result;
    }
};

fn hash(bytes: []const u8) Digest {
    var result: Digest = undefined;
    std.crypto.hash.Blake3.hash(bytes, &result, .{});
    return result;
}
fn nonzero(bytes: []const u8) bool {
    return !std.mem.allEqual(u8, bytes, 0);
}
fn equal(a: Digest, b: Digest) bool {
    return std.mem.eql(u8, &a, &b);
}
pub fn bindingDigest(binding: jobs.Binding) !Digest {
    return hash(&try binding.encode());
}
pub fn sourceKey(buf: []u8, group: u64, table: u64, ordinal: u16) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}source:{d}:{x:0>16}:{x:0>4}", .{ prefix, group, table, ordinal });
}
pub fn targetKey(buf: []u8, group: u64, table: u64, ordinal: u16) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}target:{d}:{x:0>16}:{x:0>4}", .{ prefix, group, table, ordinal });
}
fn optional(reader: anytype, key: []const u8) !?[]const u8 {
    return reader.get(key) catch |err| {
        if (err == error.NotFound) return null;
        return err;
    };
}

/// A consumer must derive this statement from its retained consumption
/// journal, never from a request or a mirror ACK. Signature verification here
/// is not current ownership: metadata repeats enrollment/cut checks separately.
pub const Consumed = struct {
    metadata_incarnation: Digest,
    binding_digest: Digest,
    ordinal: u64,
    batch_digest: Digest,
    decision_digest: Digest,
    rows: u64,
    position: positions.Position,
    proof: publication.RootProof,

    consumption_mldsa87: ?[]const u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return consumption_family.skipAbsent(self, field);
    }
    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("../store_root_enrollment.zig").writeFields(self, writer);
    }
    pub fn countersign(self: *Consumed, a: std.mem.Allocator, pq: *const local.storage_db_root_signing_identity.PqIdentity) !void {
        if (self.consumption_mldsa87 != null) return error.InvalidPrivateIndexClaimReceipt;
        const logical = try self.digest();
        self.consumption_mldsa87 = try @import("../hybrid_proof.zig").signAlloc(.index_source_consumption, a, pq, self.proof, logical, logical);
    }
    pub fn requireVerifier(self: Consumed, public: ?*const local.storage_db_root_signing_identity.PqPublicKey) !void {
        @import("../hybrid_proof.zig").requireVerifier(self.consumption_mldsa87, public) catch return error.InvalidPrivateIndexClaimReceipt;
    }
    pub fn fromSignedRecord(record: Source.Consumption, proof: publication.RootProof, encoded: ?[]const u8) !Consumed {
        var result = try fromRecord(record, proof);
        result.consumption_mldsa87 = encoded;
        try result.verify();
        return result;
    }

    pub fn fromRecord(record: Source.Consumption, proof: publication.RootProof) !Consumed {
        const consumed_prefix = record.prefix();
        const result: Consumed = .{ .metadata_incarnation = consumed_prefix.metadata_incarnation, .binding_digest = consumed_prefix.binding_digest, .ordinal = consumed_prefix.ordinal, .batch_digest = consumed_prefix.batch_digest, .decision_digest = consumed_prefix.decision_digest, .rows = consumed_prefix.rows, .position = consumed_prefix.position, .proof = proof };
        _ = try result.digest();
        return result;
    }

    pub fn digest(self: Consumed) !Digest {
        if (self.proof.quepaxa_prefix) |cut| if (!cut.covers(self.position)) return error.InvalidPrivateIndexClaimReceipt;
        if (self.ordinal == 0 or (self.proof.authority == .native) != (self.position == .native) or
            !nonzero(&self.metadata_incarnation) or !nonzero(&self.binding_digest) or
            !nonzero(&self.batch_digest) or !nonzero(&self.decision_digest) or
            !equal(self.metadata_incarnation, self.proof.identity.metadata_incarnation)) return error.InvalidPrivateIndexClaimReceipt;
        return (Source.ConsumedPrefix{ .metadata_incarnation = self.metadata_incarnation, .binding_digest = self.binding_digest, .ordinal = self.ordinal, .batch_digest = self.batch_digest, .decision_digest = self.decision_digest, .rows = self.rows, .position = self.position }).digest();
    }
    pub fn verify(self: Consumed) !void {
        @import("../hybrid_proof.zig").verifyDelivery(.index_source_consumption, self.proof, try self.digest(), self.consumption_mldsa87) catch return error.InvalidPrivateIndexClaimReceipt;
    }
    pub fn requireHead(self: Consumed, head: Head) !void {
        _ = try head.encode();
        if (head.state != .ready or !equal(self.metadata_incarnation, head.metadata_incarnation) or
            !equal(self.binding_digest, head.binding_digest) or self.ordinal != head.ordinal or self.rows != head.rows or
            !equal(self.batch_digest, head.batch_digest) or !equal(self.decision_digest, head.decision_digest) or
            orderedValue(self.position) <= head.source_sequence) return error.InvalidPrivateIndexClaimReceipt;
    }
    pub fn requireSource(self: Consumed, binding: jobs.Binding, header: Source.Header) !void {
        if ((binding.authority == .native) != (self.position == .native) or
            !equal(self.binding_digest, try bindingDigest(binding)) or
            !self.position.strictlyAfter(try header.orderedPosition())) return error.InvalidPrivateIndexClaimReceipt;
        self.position.requireNamespace(binding.fence.namespace) catch return error.InvalidPrivateIndexClaimReceipt;
    }
};

/// The head's ordered scalar is interpreted only with its authority-bound
/// binding/header. This never constructs a native clock from a Raft index.
pub fn orderedValue(position: positions.Position) u64 {
    return switch (position) {
        .native => |cut| cut.sequence,
        .raft => |cut| cut.index,
    };
}

pub const Head = struct {
    pub const encoded_len = 416;
    metadata_incarnation: Digest,
    binding_digest: Digest,
    scope_digest: Digest,
    ordinal: u64,
    rows: u64,
    batch_rows: u64,
    source_sequence: u64,
    batch_digest: Digest,
    logical_digest: Digest,
    previous_decision: Digest,
    decision_digest: Digest,
    accepted_root: Digest,
    provenance: Digest,
    previous_rows: u64,
    previous_provenance: Digest,
    state: Source.State,

    pub fn accepted(self: Head) Source.Accepted {
        return .{ .metadata_incarnation = self.metadata_incarnation, .binding_digest = self.binding_digest, .scope_digest = self.scope_digest, .ordinal = self.ordinal, .rows = self.rows, .batch_rows = self.batch_rows, .source_sequence = self.source_sequence, .batch_digest = self.batch_digest, .logical_digest = self.logical_digest, .previous_decision = self.previous_decision, .decision_digest = self.decision_digest, .state = self.state };
    }
    fn decision(self: Head) Digest {
        return self.accepted().computedDigest();
    }
    fn prefixDigest(self: Head) Digest {
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/private-unique-accepted-provenance/v1");
        state.update(&self.previous_provenance);
        state.update(&self.decision_digest);
        state.update(&self.accepted_root);
        var result: Digest = undefined;
        state.final(&result);
        return result;
    }
    fn validate(self: Head) !void {
        inline for (.{ "metadata_incarnation", "binding_digest", "scope_digest", "batch_digest", "logical_digest", "accepted_root" }) |field| if (!nonzero(&@field(self, field))) return error.InvalidPrivateIndexClaimInventory;
        if (self.ordinal == 0 or self.source_sequence == 0 or self.batch_rows > jobs.private_claims.max_claims or self.state == .failed or
            @as(u128, self.rows) > @as(u128, self.ordinal) * jobs.private_claims.max_claims or
            (std.math.add(u64, self.previous_rows, self.batch_rows) catch return error.InvalidPrivateIndexClaimInventory) != self.rows or
            (self.ordinal == 1 and (self.previous_rows != 0 or nonzero(&self.previous_decision) or nonzero(&self.previous_provenance))) or
            (self.ordinal > 1 and (!nonzero(&self.previous_decision) or !nonzero(&self.previous_provenance))) or
            !equal(self.decision(), self.decision_digest) or !equal(self.prefixDigest(), self.provenance)) return error.InvalidPrivateIndexClaimInventory;
    }
    pub fn encode(self: Head) ![encoded_len]u8 {
        try self.validate();
        var bytes: [encoded_len]u8 = @splat(0);
        @memcpy(bytes[0..8], "AIDA\x03\x00\x00\x00");
        inline for (.{ "metadata_incarnation", "binding_digest", "scope_digest" }, 0..) |field, i| @memcpy(bytes[8 + i * 32 ..][0..32], &@field(self, field));
        inline for (.{ "ordinal", "rows", "batch_rows", "source_sequence" }, 0..) |field, i| std.mem.writeInt(u64, bytes[104 + i * 8 ..][0..8], @field(self, field), .little);
        inline for (.{ "batch_digest", "logical_digest", "previous_decision", "decision_digest", "accepted_root", "provenance" }, 0..) |field, i| @memcpy(bytes[136 + i * 32 ..][0..32], &@field(self, field));
        std.mem.writeInt(u64, bytes[328..336], self.previous_rows, .little);
        @memcpy(bytes[336..368], &self.previous_provenance);
        bytes[368] = @backingInt(self.state);
        @memcpy(bytes[384..416], &hash(bytes[0..384]));
        return bytes;
    }
    pub fn decode(bytes: []const u8) !Head {
        if (bytes.len != encoded_len or !std.mem.eql(u8, bytes[0..8], "AIDA\x03\x00\x00\x00") or !std.mem.allEqual(u8, bytes[369..384], 0) or
            !std.mem.eql(u8, bytes[384..416], &hash(bytes[0..384]))) return error.InvalidPrivateIndexClaimInventory;
        var result: Head = undefined;
        inline for (.{ "metadata_incarnation", "binding_digest", "scope_digest" }, 0..) |field, i| @field(result, field) = bytes[8 + i * 32 ..][0..32].*;
        inline for (.{ "ordinal", "rows", "batch_rows", "source_sequence" }, 0..) |field, i| @field(result, field) = std.mem.readInt(u64, bytes[104 + i * 8 ..][0..8], .little);
        inline for (.{ "batch_digest", "logical_digest", "previous_decision", "decision_digest", "accepted_root", "provenance" }, 0..) |field, i| @field(result, field) = bytes[136 + i * 32 ..][0..32].*;
        result.previous_rows = std.mem.readInt(u64, bytes[328..336], .little);
        result.previous_provenance = bytes[336..368].*;
        result.state = std.enums.fromInt(Source.State, bytes[368]) orelse return error.InvalidPrivateIndexClaimInventory;
        try result.validate();
        return result;
    }
};

/// Expected logical inventory, not an EOF seal or physical target validation.
/// XOR is only diagnostic; provenance commits exact accepted target proofs.
pub const Inventory = struct {
    pub const encoded_len = 184;
    metadata_incarnation: Digest,
    binding_digest: Digest,
    rows: u64,
    batches: u64,
    inventory_xor: Digest,
    provenance: Digest,
    pub fn encode(self: Inventory) ![encoded_len]u8 {
        if (!nonzero(&self.metadata_incarnation) or !nonzero(&self.binding_digest) or self.batches == 0 or self.rows < self.batches or !nonzero(&self.provenance)) return error.InvalidPrivateIndexClaimInventory;
        var bytes: [encoded_len]u8 = @splat(0);
        @memcpy(bytes[0..8], "AIDI\x01\x00\x00\x00");
        @memcpy(bytes[8..40], &self.metadata_incarnation);
        @memcpy(bytes[40..72], &self.binding_digest);
        std.mem.writeInt(u64, bytes[72..80], self.rows, .little);
        std.mem.writeInt(u64, bytes[80..88], self.batches, .little);
        @memcpy(bytes[88..120], &self.inventory_xor);
        @memcpy(bytes[120..152], &self.provenance);
        @memcpy(bytes[152..184], &hash(bytes[0..152]));
        return bytes;
    }
    pub fn decode(bytes: []const u8) !Inventory {
        if (bytes.len != encoded_len or !std.mem.eql(u8, bytes[0..8], "AIDI\x01\x00\x00\x00") or !std.mem.eql(u8, bytes[152..184], &hash(bytes[0..152]))) return error.InvalidPrivateIndexClaimInventory;
        const result: Inventory = .{ .metadata_incarnation = bytes[8..40].*, .binding_digest = bytes[40..72].*, .rows = std.mem.readInt(u64, bytes[72..80], .little), .batches = std.mem.readInt(u64, bytes[80..88], .little), .inventory_xor = bytes[88..120].*, .provenance = bytes[120..152].* };
        _ = try result.encode();
        return result;
    }
};

pub const SourceRecord = struct {
    pub const prefix_len = Head.encoded_len + jobs.Binding.encoded_len + Source.header_len + 4;
    pub const max_bytes = prefix_len + max_completion_bytes + delivery.max_wire_bytes;
    head: Head,
    signed: std.json.Parsed(delivery.Signed),
    completion: ?Consumed = null,
    pub fn deinit(self: *SourceRecord) void {
        self.signed.deinit();
        self.* = undefined;
    }
    fn requireHead(head: Head, signed: delivery.Signed) !void {
        const data = signed.data;
        data.requireTargetPolicy(signed.closure_mldsa87 != null) catch return error.InvalidCatalogRecord;
        const raw = &data.header.bytes;
        if (!equal(head.metadata_incarnation, signed.proof.identity.metadata_incarnation) or !equal(head.binding_digest, try bindingDigest(data.source)) or
            !equal(head.scope_digest, raw[40..72].*) or head.ordinal != std.mem.readInt(u64, raw[104..112], .little) or
            head.batch_rows != std.mem.readInt(u32, raw[96..100], .little) or head.source_sequence != orderedValue(try data.header.orderedPosition()) or
            @backingInt(head.state) != raw[184] or !equal(head.batch_digest, data.header.digest()) or !equal(head.logical_digest, try data.logicalDigest()) or
            !equal(head.accepted_root, try signed.commitment())) return error.InvalidCatalogRecord;
    }
    pub fn encode(alloc: std.mem.Allocator, head: Head, signed: delivery.Signed) ![]u8 {
        try requireHead(head, signed);
        const json = try std.json.Stringify.valueAlloc(alloc, signed, .{});
        defer alloc.free(json);
        if (json.len == 0 or json.len > delivery.max_wire_bytes) return error.InvalidCatalogRecord;
        return std.mem.concat(alloc, u8, &.{ &try head.encode(), &try signed.data.source.encode(), &signed.data.header.bytes, &.{ 0, 0, 0, 0 }, json });
    }
    const WireParts = struct { completion: []const u8, signed: []const u8 };

    fn wireParts(bytes: []const u8) !WireParts {
        if (bytes.len <= prefix_len or bytes.len > max_bytes) return error.InvalidCatalogRecord;
        const len = std.mem.readInt(u32, bytes[prefix_len - 4 ..][0..4], .little);
        if (len > max_completion_bytes or len >= bytes.len - prefix_len) return error.InvalidCatalogRecord;
        const signed = bytes[prefix_len + len ..];
        if (signed.len > delivery.max_wire_bytes) return error.InvalidCatalogRecord;
        return .{ .completion = bytes[prefix_len..][0..len], .signed = signed };
    }

    /// The snapshot decoder checks the two independent JSON values without
    /// verifying the signature twice. verifyOwner authenticates the complete
    /// anchored record, including the immutable binary prefix.
    pub fn snapshotDecoderVersion(bytes: []const u8) !u16 {
        const parts = try wireParts(bytes);
        const reader = @import("../schema_reader_wire.zig");
        const version = @max(reader.indexDeliveryDecoderVersion(parts.signed), if (parts.completion.len == 0) 0 else reader.indexDeliveryDecoderVersion(parts.completion));
        // Released classical rows predate the delivery command decoder.
        return if (version == @import("../topology_protocol.zig").index_delivery_version) 0 else version;
    }

    pub const Prefix = struct { head: Head, binding: jobs.Binding, header: Source.Header, completion: ?Consumed, signed_bytes: []const u8 };

    /// Completion may have been signed after a protocol upgrade. A classical
    /// completion can only follow a classical closure. Use the same bounded
    /// marker scan as decoder admission without materializing target proofs.
    fn requireCompletionPolicy(signed_bytes: []const u8, consumption_mldsa87: ?[]const u8) !void {
        if (consumption_mldsa87 != null) return;
        if (@import("../schema_reader_wire.zig").requiresHybridIndexDelivery(signed_bytes)) return error.InvalidCatalogRecord;
    }

    /// Bounded completion lookup never reparses all target delivery proofs.
    /// The owner directory independently anchors the complete retained bytes.
    pub fn peek(alloc: std.mem.Allocator, bytes: []const u8) !Prefix {
        const parts = try wireParts(bytes);
        const head = try Head.decode(bytes[0..Head.encoded_len]);
        const binding = try jobs.Binding.decode(bytes[Head.encoded_len..][0..jobs.Binding.encoded_len]);
        if (!equal(head.binding_digest, try bindingDigest(binding))) return error.InvalidCatalogRecord;
        const header = try Source.Header.decode(bytes[Head.encoded_len + jobs.Binding.encoded_len ..][0..Source.header_len], binding, head.ordinal);
        if (!equal(head.batch_digest, header.digest()) or !equal(head.scope_digest, header.bytes[40..72].*) or head.batch_rows != std.mem.readInt(u32, header.bytes[96..100], .little) or
            head.source_sequence != orderedValue(try header.orderedPosition()) or @backingInt(head.state) != header.bytes[184]) return error.InvalidCatalogRecord;
        var complete: ?Consumed = null;
        if (parts.completion.len != 0) {
            var parsed = try record_reader.parseFromSlice(Consumed, alloc, parts.completion, .{ .ignore_unknown_fields = false, .max_value_len = @import("../hybrid_proof.zig").encoded_len });
            defer parsed.deinit();
            complete = parsed.value;
            try complete.?.verify();
            try complete.?.requireHead(head);
            complete.?.requireSource(binding, header) catch return error.InvalidCatalogRecord;
            const canonical = try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
            defer alloc.free(canonical);
            const original = parts.completion;
            if (!std.mem.eql(u8, canonical, original)) return error.InvalidCatalogRecord;
            // A prefix borrows only the retained bytes, never the parser arena.
            if (complete.?.consumption_mldsa87) |signature| {
                const offset = std.mem.indexOf(u8, original, signature) orelse return error.InvalidCatalogRecord;
                complete.?.consumption_mldsa87 = original[offset..][0..signature.len];
            }
        }
        const signed_bytes = parts.signed;
        if (complete) |item| try requireCompletionPolicy(signed_bytes, item.consumption_mldsa87);
        return .{ .head = head, .binding = binding, .header = header, .completion = complete, .signed_bytes = signed_bytes };
    }
    pub fn completed(alloc: std.mem.Allocator, bytes: []const u8, consumed: Consumed) ![]u8 {
        const prefix_ = try peek(alloc, bytes);
        try requireCompletionPolicy(prefix_.signed_bytes, consumed.consumption_mldsa87);
        try consumed.requireHead(prefix_.head);
        try consumed.requireSource(prefix_.binding, prefix_.header);
        try consumed.verify();
        const json = try std.json.Stringify.valueAlloc(alloc, consumed, .{});
        defer alloc.free(json);
        if (json.len > max_completion_bytes) return error.InvalidPrivateIndexClaimReceipt;
        var len: [4]u8 = undefined;
        std.mem.writeInt(u32, &len, @intCast(json.len), .little);
        return std.mem.concat(alloc, u8, &.{ bytes[0 .. prefix_len - 4], &len, json, prefix_.signed_bytes });
    }
    pub fn decode(alloc: std.mem.Allocator, bytes: []const u8) !SourceRecord {
        const prefix_ = try peek(alloc, bytes);
        const head = prefix_.head;
        var signed = try record_reader.parseFromSlice(delivery.Signed, alloc, prefix_.signed_bytes, .{ .allocate = .alloc_always, .ignore_unknown_fields = false, .max_value_len = publication.SignedClaimDelivery.signature_bytes });
        errdefer signed.deinit();
        try signed.value.verify();
        for (signed.value.data.parts.items) |part| try part.target.verifyRecorded(part.rows);
        try requireHead(head, signed.value);
        if (!std.mem.eql(u8, &try prefix_.binding.encode(), &try signed.value.data.source.encode())) return error.InvalidCatalogRecord;
        if (!std.mem.eql(u8, &prefix_.header.bytes, &signed.value.data.header.bytes)) return error.InvalidCatalogRecord;
        const canonical = try std.json.Stringify.valueAlloc(alloc, signed.value, .{});
        defer alloc.free(canonical);
        if (!std.mem.eql(u8, canonical, prefix_.signed_bytes)) return error.InvalidCatalogRecord;
        var completion = prefix_.completion;
        if (completion) |*item| if (item.consumption_mldsa87) |bytes_| {
            item.consumption_mldsa87 = try signed.arena.allocator().dupe(u8, bytes_);
        };
        return .{ .head = head, .signed = signed, .completion = completion };
    }
};

pub const TargetRecord = struct {
    pub const encoded_len = jobs.Binding.encoded_len + Inventory.encoded_len;
    binding: jobs.Binding,
    inventory: Inventory,
    pub fn encode(self: TargetRecord) ![encoded_len]u8 {
        if (!equal(try bindingDigest(self.binding), self.inventory.binding_digest) or self.binding.phase != .reserved) return error.InvalidCatalogRecord;
        var bytes: [encoded_len]u8 = undefined;
        @memcpy(bytes[0..jobs.Binding.encoded_len], &try self.binding.encode());
        @memcpy(bytes[jobs.Binding.encoded_len..], &try self.inventory.encode());
        return bytes;
    }
    pub fn decode(bytes: []const u8) !TargetRecord {
        if (bytes.len != encoded_len) return error.InvalidCatalogRecord;
        const result: TargetRecord = .{ .binding = try jobs.Binding.decode(bytes[0..jobs.Binding.encoded_len]), .inventory = try Inventory.decode(bytes[jobs.Binding.encoded_len..]) };
        _ = try result.encode();
        return result;
    }
};

pub const Query = struct {
    table_id: u64,
    group_id: u64,
    id: [16]u8,
    pub fn from(request: Request) Query {
        const binding = request.signed.data.source;
        return .{ .table_id = binding.fence.namespace.table_id, .group_id = binding.fence.owner_group_id, .id = binding.id };
    }
    pub fn validate(self: Query) !void {
        if (self.table_id == 0 or self.group_id == 0 or !nonzero(&self.id)) return error.InvalidGenerationPublication;
    }
};
pub const Status = struct {
    query: Query,
    head: ?Head,
    replication_pending: bool = false,
    completed: bool = false,
    pub fn isCompleted(self: Status, request: CompletionRequest) !bool {
        try request.validate();
        if (!std.meta.eql(self.query, request.query)) return error.GenerationPublicationChanged;
        if (self.replication_pending or !self.completed) return false;
        const head = self.head orelse return error.InvalidCatalogRecord;
        try request.consumed.requireHead(head);
        return true;
    }
    pub fn isAccepted(self: Status, request: Request) !bool {
        if (!std.meta.eql(self.query, Query.from(request))) return error.InvalidGenerationPublication;
        if (self.replication_pending) return false;
        const head = self.head orelse return false;
        _ = try head.encode();
        return equal(head.metadata_incarnation, request.signed.proof.identity.metadata_incarnation) and equal(head.binding_digest, try bindingDigest(request.signed.data.source)) and
            equal(head.batch_digest, request.signed.data.header.digest()) and equal(head.logical_digest, try request.signed.data.logicalDigest());
    }
};
/// Only the storage owner can distinguish a validated historical retry
/// from new evidence at its current catalog cut. Carry that decision
/// through the private owner projection so retries never enter a new log.
pub const Preflight = struct { submit: bool };

pub const Request = struct {
    signed: delivery.Signed,
    consumed: ?Consumed = null,

    pub fn decoderVersion(self: Request) u16 {
        const protocol = @import("../topology_protocol.zig");
        if (self.signed.proof.native_pin != null or (self.consumed != null and self.consumed.?.proof.native_pin != null)) return protocol.index_command_fence_version;
        for (self.signed.data.parts.items) |part| if (part.target.proof.native_pin != null) return protocol.index_command_fence_version;
        const hybrid = @import("../hybrid_proof.zig").Policy.index_publication.version();
        if (self.signed.closure_mldsa87 != null or (self.consumed != null and self.consumed.?.consumption_mldsa87 != null)) return hybrid;
        for (self.signed.data.parts.items) |part| if (part.target.claim_mldsa87 != null) return hybrid;
        const consumed_prefix = if (self.consumed) |consumed| consumed.proof.quepaxa_prefix != null else false;
        return if (self.signed.hasQuePaxaPrefix() or consumed_prefix) protocol.quepaxa_index_delivery_version else protocol.index_delivery_version;
    }
};
pub const CompletionRequest = struct {
    query: Query,
    consumed: Consumed,
    pub fn decoderVersion(self: CompletionRequest) u16 {
        const protocol = @import("../topology_protocol.zig");
        if (self.consumed.proof.native_pin != null) return protocol.index_command_fence_version;
        if (self.consumed.consumption_mldsa87 != null) return @import("../hybrid_proof.zig").Policy.index_publication.version();
        return if (self.consumed.proof.quepaxa_prefix != null) protocol.quepaxa_index_delivery_version else protocol.index_delivery_version;
    }

    pub fn validate(self: CompletionRequest) !void {
        try self.query.validate();
        try self.consumed.verify();
        if (self.consumed.position == .native and self.consumed.position.native.namespace.table_id != self.query.table_id) return error.InvalidPrivateIndexClaimReceipt;
    }
};

pub const PreparedCompletion = struct {
    alloc: std.mem.Allocator,
    table_id: u64,
    ordinal: u16,
    expected_head: [progress.Head.encoded_len]u8,
    expected_owner: [progress.OwnerState.encoded_len]u8,
    expected_source: Digest,
    next_head: [progress.Head.encoded_len]u8,
    next_owner: [progress.OwnerState.encoded_len]u8,
    source_bytes: ?[]u8,
    pub fn deinit(self: *@This()) void {
        if (self.source_bytes) |bytes| self.alloc.free(bytes);
        self.* = undefined;
    }
    pub fn stage(self: *const @This(), txn: anytype, group: u64) !void {
        const source = self.source_bytes orelse return;
        var buf: [192]u8 = undefined;
        if (!std.mem.eql(u8, try txn.get(try publication.headKey(&buf, group, self.table_id)), &self.expected_head) or
            !std.mem.eql(u8, try txn.get(try publication.ownerKey(&buf, group, self.table_id, self.ordinal)), &self.expected_owner) or
            !equal(hash(try txn.get(try sourceKey(&buf, group, self.table_id, self.ordinal))), self.expected_source)) return error.GenerationPublicationChanged;
        try txn.put(try sourceKey(&buf, group, self.table_id, self.ordinal), source);
        try txn.put(try publication.ownerKey(&buf, group, self.table_id, self.ordinal), &self.next_owner);
        try txn.put(try publication.headKey(&buf, group, self.table_id), &self.next_head);
    }
};

pub fn prepareCompletion(alloc: std.mem.Allocator, txn: anytype, group: u64, request: CompletionRequest, authority: anytype) !PreparedCompletion {
    try request.validate();
    var buf: [192]u8 = undefined;
    const query = request.query;
    const head = try progress.Head.decode(try txn.get(try publication.headKey(&buf, group, query.table_id)));
    if (!std.mem.eql(u8, &head.plan_id, &query.id) or head.phase != .building) return error.GenerationPublicationChanged;
    const ordinal = try publication.ownerOrdinal(txn, group, query.table_id, query.group_id);
    var owner = try progress.OwnerState.decode(try txn.get(try publication.ownerKey(&buf, group, query.table_id, ordinal)));
    const expected_owner = try owner.encode();
    const expected_source = owner.source_delivery;
    const raw = try txn.get(try sourceKey(&buf, group, query.table_id, ordinal));
    if (!equal(hash(raw), owner.source_delivery)) return error.InvalidCatalogRecord;
    const prefix_ = try SourceRecord.peek(alloc, raw);
    if (prefix_.binding.ordinal != ordinal or prefix_.binding.fence.owner_group_id != query.group_id or
        !std.mem.eql(u8, &prefix_.binding.id, &query.id) or prefix_.binding.fence.namespace.table_id != query.table_id or
        owner.source_completed != (prefix_.completion != null) or
        (owner.source_completed and head.completed_sources == 0) or (!owner.source_completed and head.completed_sources == head.owner_count)) return error.InvalidCatalogRecord;
    try request.consumed.requireHead(prefix_.head);
    try request.consumed.requireSource(prefix_.binding, prefix_.header);
    var next = head;
    var source_bytes: ?[]u8 = null;
    errdefer if (source_bytes) |bytes| alloc.free(bytes);
    if (owner.source_completed) {
        if (!equal(try prefix_.completion.?.digest(), try request.consumed.digest())) return error.GenerationPublicationChanged;
    } else {
        next = try head.completeSource(owner);
        source_bytes = try SourceRecord.completed(alloc, raw, request.consumed);
        owner.source_delivery = hash(source_bytes.?);
        owner.source_completed = true;
    }
    // All borrowed bytes have been consumed/copied before independent reads.
    try authority.verifyConsumption(txn, group, prefix_.binding, request.consumed);
    return .{ .alloc = alloc, .table_id = query.table_id, .ordinal = ordinal, .expected_head = try head.encode(), .expected_owner = expected_owner, .expected_source = expected_source, .next_head = try next.encode(), .next_owner = try owner.encode(), .source_bytes = source_bytes };
}
const TargetUpdate = struct { ordinal: u16, bytes: [TargetRecord.encoded_len]u8 };
const OwnerUpdate = struct { ordinal: u16, bytes: [progress.OwnerState.encoded_len]u8 };
pub const Prepared = struct {
    alloc: std.mem.Allocator,
    table_id: u64,
    ordinal: u16,
    head: Head,
    head_bytes: [Head.encoded_len]u8,
    targets: []TargetUpdate,
    source_bytes: ?[]u8 = null,
    owners: []OwnerUpdate = &.{},
    changed: bool,
    pub fn deinit(self: *Prepared) void {
        self.alloc.free(self.targets);
        if (self.source_bytes) |bytes| self.alloc.free(bytes);
        self.alloc.free(self.owners);
        self.* = undefined;
    }
    /// The outer transaction MUST abort on any failure, including the last put.
    /// Preparation performs all reads/validation before this first write.
    pub fn stage(self: *const Prepared, txn: anytype, group: u64) !void {
        if (!self.changed) return;
        var buf: [192]u8 = undefined;
        for (self.targets) |target| try txn.put(try targetKey(&buf, group, self.table_id, target.ordinal), &target.bytes);
        try txn.put(try sourceKey(&buf, group, self.table_id, self.ordinal), self.source_bytes orelse &self.head_bytes);
        for (self.owners, 0..) |owner, i| {
            if (owner.ordinal == self.ordinal and i + 1 != self.owners.len) continue;
            try txn.put(try publication.ownerKey(&buf, group, self.table_id, owner.ordinal), &owner.bytes);
        }
    }
};

/// `authority` performs actual current metadata reads in this same transaction;
/// it is not a boolean supplied by a client. No writes occur until stage().
pub fn prepare(alloc: std.mem.Allocator, txn: anytype, group: u64, request: Request, authority: anytype) !Prepared {
    const accepted_root = try authority.verifyDelivery(txn, group, request.signed);
    const data = request.signed.data;
    const incarnation = request.signed.proof.identity.metadata_incarnation;
    const binding_digest = try bindingDigest(data.source);
    const logical_digest = try data.logicalDigest();
    const raw = &data.header.bytes;
    const ordinal = std.mem.readInt(u64, raw[104..112], .little);
    const sequence = orderedValue(try data.header.orderedPosition());
    var buf: [192]u8 = undefined;
    var source_owner = try progress.OwnerState.decode(try txn.get(try publication.ownerKey(&buf, group, data.source.fence.namespace.table_id, data.source.ordinal)));
    // Decode/hash borrowed native buffers before the next read.
    var previous_header: ?Source.Header = null;
    const previous = if (try optional(txn, try sourceKey(&buf, group, data.source.fence.namespace.table_id, data.source.ordinal))) |bytes| blk: {
        if (bytes.len <= SourceRecord.prefix_len or bytes.len > SourceRecord.max_bytes or !equal(hash(bytes), source_owner.source_delivery)) return error.InvalidCatalogRecord;
        const retained = try Head.decode(bytes[0..Head.encoded_len]);
        previous_header = try Source.Header.decode(bytes[Head.encoded_len + jobs.Binding.encoded_len ..][0..Source.header_len], data.source, retained.ordinal);
        if (!equal(previous_header.?.digest(), retained.batch_digest)) return error.InvalidCatalogRecord;
        break :blk retained;
    } else blk: {
        if (nonzero(&source_owner.source_delivery)) return error.InvalidCatalogRecord;
        break :blk null;
    };
    if (previous) |head| {
        if (!equal(head.metadata_incarnation, incarnation) or !equal(head.binding_digest, binding_digest) or !equal(head.scope_digest, raw[40..72].*)) return error.PrivateIndexOwnerJobChanged;
        if (ordinal == head.ordinal) {
            if (!equal(head.batch_digest, data.header.digest()) or !equal(head.logical_digest, logical_digest)) return error.GenerationPublicationChanged;
            return .{ .alloc = alloc, .table_id = data.source.fence.namespace.table_id, .ordinal = data.source.ordinal, .head = head, .head_bytes = try head.encode(), .targets = try alloc.alloc(TargetUpdate, 0), .changed = false };
        }
        if (head.state != .building or head.ordinal == std.math.maxInt(u64) or ordinal != head.ordinal + 1 or
            !(try data.header.orderedPosition()).strictlyAfter(try previous_header.?.orderedPosition()) or !equal(raw[256..288].*, head.batch_digest)) return error.GenerationPublicationChanged;
        const consumed = request.consumed orelse return error.PrivateIndexSourceConsumptionRequired;
        if (!equal(consumed.metadata_incarnation, incarnation) or !equal(consumed.binding_digest, binding_digest) or consumed.ordinal != head.ordinal or
            !equal(consumed.batch_digest, head.batch_digest) or !equal(consumed.decision_digest, head.decision_digest) or consumed.rows != head.rows or
            orderedValue(consumed.position) <= head.source_sequence or
            !std.meta.eql(consumed.proof.identity, request.signed.proof.identity) or consumed.proof.root_generation != request.signed.proof.root_generation or
            consumed.proof.reporter_incarnation != request.signed.proof.reporter_incarnation or !std.meta.eql(consumed.proof.authority, request.signed.proof.authority)) return error.InvalidPrivateIndexClaimReceipt;
        try consumed.requireSource(data.source, previous_header.?);
        try authority.verifyConsumption(txn, group, data.source, consumed);
    } else if (ordinal != 1 or nonzero(raw[256..288]) or request.consumed != null) return error.GenerationPublicationChanged;
    const previous_rows = if (previous) |head| head.rows else 0;
    const batch_rows = std.mem.readInt(u32, raw[96..100], .little);
    var head: Head = .{
        .metadata_incarnation = incarnation,
        .binding_digest = binding_digest,
        .scope_digest = raw[40..72].*,
        .ordinal = ordinal,
        .rows = std.math.add(u64, previous_rows, batch_rows) catch return error.InvalidPrivateIndexClaimInventory,
        .batch_rows = batch_rows,
        .source_sequence = sequence,
        .batch_digest = data.header.digest(),
        .logical_digest = logical_digest,
        .previous_decision = if (previous) |old| old.decision_digest else @splat(0),
        .decision_digest = undefined,
        .accepted_root = accepted_root,
        .provenance = undefined,
        .previous_rows = previous_rows,
        .previous_provenance = if (previous) |old| old.provenance else @splat(0),
        .state = std.enums.fromInt(Source.State, raw[184]) orelse return error.InvalidPrivateIndexClaimInventory,
    };
    head.decision_digest = head.decision();
    head.provenance = head.prefixDigest();
    const head_bytes = try head.encode();
    const source_bytes = try SourceRecord.encode(alloc, head, request.signed);
    errdefer alloc.free(source_bytes);
    source_owner.source_delivery = hash(source_bytes);
    // Parts are canonical and same-destination byte splits are adjacent.
    // Update each owner once, regardless of how many partitions it received.
    var target_count: usize = 0;
    for (data.parts.items, 0..) |part, i| {
        if (i == 0 or part.target.outcome.binding.ordinal != data.parts.items[i - 1].target.outcome.binding.ordinal) target_count += 1;
    }
    const targets = try alloc.alloc(TargetUpdate, target_count);
    errdefer alloc.free(targets);
    const owners = try alloc.alloc(OwnerUpdate, target_count + 1);
    errdefer alloc.free(owners);
    var first: usize = 0;
    for (targets, 0..) |*target, target_index| {
        const binding = data.parts.items[first].target.outcome.binding;
        var end = first + 1;
        while (end < data.parts.items.len and data.parts.items[end].target.outcome.binding.ordinal == binding.ordinal) : (end += 1) {}
        const target_digest = try bindingDigest(binding);
        var owner = if (binding.ordinal == data.source.ordinal) source_owner else try progress.OwnerState.decode(try txn.get(try publication.ownerKey(&buf, group, data.source.fence.namespace.table_id, binding.ordinal)));
        var inventory: Inventory = if (try optional(txn, try targetKey(&buf, group, data.source.fence.namespace.table_id, binding.ordinal))) |bytes| blk: {
            if (!equal(hash(bytes), owner.target_inventory)) return error.InvalidCatalogRecord;
            break :blk (try TargetRecord.decode(bytes)).inventory;
        } else blk: {
            if (nonzero(&owner.target_inventory)) return error.InvalidCatalogRecord;
            break :blk .{ .metadata_incarnation = incarnation, .binding_digest = target_digest, .rows = 0, .batches = 0, .inventory_xor = @splat(0), .provenance = @splat(0) };
        };
        if (!equal(inventory.metadata_incarnation, incarnation) or !equal(inventory.binding_digest, target_digest)) return error.PrivateIndexOwnerJobChanged;
        inventory.batches = std.math.add(u64, inventory.batches, 1) catch return error.InvalidPrivateIndexClaimInventory;
        for (data.parts.items[first..end]) |part| {
            inventory.rows = std.math.add(u64, inventory.rows, part.rows) catch return error.InvalidPrivateIndexClaimInventory;
            for (&inventory.inventory_xor, part.inventory_xor) |*byte, contribution| byte.* ^= contribution;
            var state = std.crypto.hash.Blake3.init(.{});
            state.update("antfly/private-unique-target-provenance/v1");
            state.update(&inventory.provenance);
            state.update(&head.decision_digest);
            state.update(&try part.target.commitment());
            state.update(&part.row_mask);
            state.update(&part.inventory_xor);
            state.final(&inventory.provenance);
        }
        target.* = .{ .ordinal = binding.ordinal, .bytes = try (TargetRecord{ .binding = binding, .inventory = inventory }).encode() };
        owner.target_inventory = hash(&target.bytes);
        if (binding.ordinal == data.source.ordinal) source_owner = owner;
        owners[target_index] = .{ .ordinal = binding.ordinal, .bytes = try owner.encode() };
        first = end;
    }
    owners[target_count] = .{ .ordinal = data.source.ordinal, .bytes = try source_owner.encode() };
    return .{ .alloc = alloc, .table_id = data.source.fence.namespace.table_id, .ordinal = data.source.ordinal, .head = head, .head_bytes = head_bytes, .source_bytes = source_bytes, .targets = targets, .owners = owners, .changed = true };
}

fn anchored(reader: anytype, key: []const u8, expected: Digest) !?[]const u8 {
    const bytes = try optional(reader, key);
    if (bytes) |value| {
        // Bound hashing before decoding either anchored record family. A
        // corrupt persisted value must not turn a permission read into work
        // proportional to an arbitrary blob's size.
        if (value.len > SourceRecord.max_bytes) return error.InvalidCatalogRecord;
        if (!equal(hash(value), expected)) return error.InvalidCatalogRecord;
    } else if (nonzero(&expected)) return error.InvalidCatalogRecord;
    return bytes;
}
fn requireRetainedBinding(alloc: std.mem.Allocator, reader: anytype, group: u64, head: progress.Head, binding: jobs.Binding, incarnation: Digest) !void {
    if (binding.ordinal >= head.owner_count or binding.phase != .reserved or !std.mem.eql(u8, &binding.id, &head.plan_id) or !equal(binding.plan_digest, head.plan_digest)) return error.InvalidCatalogRecord;
    var buf: [192]u8 = undefined;
    const owner = try progress.OwnerState.decode(try reader.get(try publication.ownerKey(&buf, group, head.table_id, binding.ordinal)));
    if (owner.owner.namespace.table_id != head.table_id) return error.InvalidCatalogRecord;
    var dispatch = try publication.readDispatch(alloc, reader, group, owner.owner);
    defer dispatch.deinit();
    try dispatch.value.requireBinding(head, owner.owner, binding, owner.owner.authority, incarnation);
}

/// O(1) final-input projection. EOF completion freezes metadata acceptance;
/// it does not prove physical claims, close target writers or publish a schema.
pub const FrozenTarget = struct { expected: jobs.private_claims.TargetExpectation, source_members: u64, source_position: positions.Position };
pub fn targetExpectation(alloc: std.mem.Allocator, reader: anytype, group: u64, head: progress.Head, owner: progress.OwnerState, incarnation: Digest) !jobs.private_claims.TargetExpectation {
    return (try frozenTarget(alloc, reader, group, head, owner, incarnation)).expected;
}
pub fn frozenTarget(alloc: std.mem.Allocator, reader: anytype, group: u64, head: progress.Head, owner: progress.OwnerState, incarnation: Digest) !FrozenTarget {
    if (head.phase != .building) return error.GenerationPublicationChanged;
    return frozenTargetForRecovery(alloc, reader, group, head, owner, incarnation);
}

/// Historical provenance only: callers verify retained signatures/enrollment.
/// This grants no current execution, root adoption or publication permission.
pub fn frozenTargetForRecovery(alloc: std.mem.Allocator, reader: anytype, group: u64, head: progress.Head, owner: progress.OwnerState, incarnation: Digest) !FrozenTarget {
    try head.validate();
    try owner.validate();
    if (head.completed_sources != head.owner_count or head.completion_revision == 0) return error.GenerationPublicationChanged;
    if (!owner.source_completed or owner.owner.namespace.table_id != head.table_id or owner.owner.ordinal >= head.owner_count or
        !std.mem.eql(u8, &owner.owner.plan_id, &head.plan_id) or !equal(owner.owner.plan_digest, head.plan_digest)) return error.InvalidCatalogRecord;
    var buf: [192]u8 = undefined;
    const source = (try anchored(reader, try sourceKey(&buf, group, head.table_id, owner.owner.ordinal), owner.source_delivery)) orelse return error.InvalidCatalogRecord;
    const prefix_ = try SourceRecord.peek(alloc, source);
    const complete = prefix_.completion orelse return error.InvalidCatalogRecord;
    // The next reader lookup can recycle the source row's backing buffer.
    const signature = if (complete.consumption_mldsa87) |encoded| try alloc.dupe(u8, encoded) else null;
    defer if (signature) |owned| alloc.free(owned);
    if (!equal(prefix_.head.metadata_incarnation, incarnation) or prefix_.binding.ordinal != owner.owner.ordinal or
        prefix_.binding.fence.owner_group_id != owner.owner.group_id or !std.mem.eql(u8, &prefix_.binding.id, &head.plan_id)) return error.InvalidCatalogRecord;
    var dispatch = try publication.readDispatch(alloc, reader, group, owner.owner);
    defer dispatch.deinit();
    try dispatch.value.requireBinding(head, owner.owner, prefix_.binding, owner.owner.authority, incarnation);
    const source_scope: Source.Scope = .{ .table_name = dispatch.value.table_name, .generation = prefix_.header.bytes[72..88].*, .schema_version = std.mem.readInt(u32, prefix_.header.bytes[88..92], .little), .tuple_fingerprint = prefix_.header.bytes[192..224].*, .nulls_not_distinct = prefix_.header.bytes[185] != 0 };
    if (!equal(try source_scope.digest(), prefix_.head.scope_digest)) return error.InvalidCatalogRecord;
    try requireEnrollment(alloc, reader, group, complete.proof, incarnation, signature);
    var result: jobs.private_claims.TargetExpectation = .{
        .metadata_incarnation = incarnation,
        .binding_digest = prefix_.head.binding_digest,
        .generation = prefix_.header.bytes[72..88].*,
        .completion_revision = head.completion_revision,
        .source_consumption_digest = try complete.digest(),
        .source_progress_digest = prefix_.header.progressDigest(),
        .table_name_digest = hash(dispatch.value.table_name),
        .rows = 0,
        .inventory_xor = @splat(0),
        .provenance = @splat(0),
    };
    if (try anchored(reader, try targetKey(&buf, group, head.table_id, owner.owner.ordinal), owner.target_inventory)) |bytes| {
        const target = try TargetRecord.decode(bytes);
        if (!std.mem.eql(u8, &try target.binding.encode(), &try prefix_.binding.encode()) or !equal(target.inventory.metadata_incarnation, incarnation)) return error.InvalidCatalogRecord;
        result.rows = target.inventory.rows;
        result.inventory_xor = target.inventory.inventory_xor;
        result.provenance = target.inventory.provenance;
    }
    try result.requireOwnerBinding(prefix_.binding);
    return .{ .expected = result, .source_members = complete.rows, .source_position = complete.position };
}
fn requireEnrollment(alloc: std.mem.Allocator, reader: anytype, group: u64, proof: publication.RootProof, incarnation: Digest, encoded: ?[]const u8) !void {
    if (!equal(proof.identity.metadata_incarnation, incarnation)) return error.InvalidCatalogRecord;
    const hybrid_proof = @import("../hybrid_proof.zig");
    const public = try hybrid_proof.ReleasedRecord.indexDeliveryVerifier(alloc, reader, group, proof.identity, encoded);
    hybrid_proof.requireVerifier(encoded, public) catch return error.InvalidCatalogRecord;
}
pub const Counts = struct { sources: usize = 0, targets: usize = 0, completed: u16 = 0, source_rows: u64 = 0, target_rows: u64 = 0 };
/// Complete forward checkpoint verification; online acceptance never scans the
/// owner cohort. Exact owner anchors also protect zero-row source decisions.
pub fn verifyOwner(alloc: std.mem.Allocator, reader: anytype, group: u64, head: progress.Head, owner: progress.OwnerState, incarnation: Digest, image: *publication.RetainedNativeImage) !Counts {
    var result: Counts = .{};
    var buf: [192]u8 = undefined;
    if (try anchored(reader, try sourceKey(&buf, group, head.table_id, owner.owner.ordinal), owner.source_delivery)) |bytes| {
        var record = try SourceRecord.decode(alloc, bytes);
        defer record.deinit();
        if (!equal(record.head.metadata_incarnation, incarnation) or record.signed.value.data.source.ordinal != owner.owner.ordinal) return error.InvalidCatalogRecord;
        if (owner.source_completed != (record.completion != null)) return error.InvalidCatalogRecord;
        if (record.completion) |complete| {
            try image.require(owner.owner, complete.proof, complete.consumption_mldsa87 != null);
            try requireEnrollment(alloc, reader, group, complete.proof, incarnation, complete.consumption_mldsa87);
            result.completed = 1;
        }
        try requireRetainedBinding(alloc, reader, group, head, record.signed.value.data.source, incarnation);
        try image.require(owner.owner, record.signed.value.proof, record.signed.value.closure_mldsa87 != null);
        try requireEnrollment(alloc, reader, group, record.signed.value.proof, incarnation, record.signed.value.closure_mldsa87);
        for (record.signed.value.data.parts.items) |part| {
            try requireRetainedBinding(alloc, reader, group, head, part.target.outcome.binding, incarnation);
            try image.require(owner.owner, part.target.proof, part.target.claim_mldsa87 != null);
            try requireEnrollment(alloc, reader, group, part.target.proof, incarnation, part.target.claim_mldsa87);
        }
        result.sources = 1;
        result.source_rows = record.head.rows;
    } else if (owner.source_completed) return error.InvalidCatalogRecord;
    if (try anchored(reader, try targetKey(&buf, group, head.table_id, owner.owner.ordinal), owner.target_inventory)) |bytes| {
        const record = try TargetRecord.decode(bytes);
        if (!equal(record.inventory.metadata_incarnation, incarnation) or record.binding.ordinal != owner.owner.ordinal) return error.InvalidCatalogRecord;
        try requireRetainedBinding(alloc, reader, group, head, record.binding, incarnation);
        result.targets = 1;
        result.target_rows = record.inventory.rows;
    }
    return result;
}
pub fn deleteOwner(txn: anytype, group: u64, table: u64, owner: progress.OwnerState) !void {
    var buf: [192]u8 = undefined;
    if (try anchored(txn, try sourceKey(&buf, group, table, owner.owner.ordinal), owner.source_delivery) != null) try txn.delete(try sourceKey(&buf, group, table, owner.owner.ordinal));
    if (try anchored(txn, try targetKey(&buf, group, table, owner.owner.ordinal), owner.target_inventory) != null) try txn.delete(try targetKey(&buf, group, table, owner.owner.ordinal));
}

test "relational index publication hybrid proof policy follows the accepted delivery through completion" {
    // Exercise the format decision separately from signature verification.
    // A later completion can advance the floor without rewriting the closure.
    const legacy = "{\"proof\":{}}";
    const hybrid = "{\"proof\":{},\"closure_mldsa87\":\"signature\"}";
    try SourceRecord.requireCompletionPolicy(legacy, null);
    try SourceRecord.requireCompletionPolicy(legacy, "new");
    try SourceRecord.requireCompletionPolicy(hybrid, "new");
    try std.testing.expectError(error.InvalidCatalogRecord, SourceRecord.requireCompletionPolicy(hybrid, null));
    try std.testing.expectError(error.InvalidCatalogRecord, SourceRecord.requireCompletionPolicy("{\"closure_\\u006dldsa87\" :\"signature\"}", null));
    try std.testing.expectError(error.InvalidCatalogRecord, SourceRecord.requireCompletionPolicy("{\"parts\":[{\"claim_mldsa87\":null}]}", null));
    try std.testing.expectError(error.InvalidCatalogRecord, SourceRecord.requireCompletionPolicy("{", null));
}

test "relational index publication snapshot decoder checks the retained completion and source independently" {
    const protocol = @import("../topology_protocol.zig");
    const header: [SourceRecord.prefix_len]u8 = @splat(0);
    const legacy = header ++ "{\"proof\":{}}".*;
    try std.testing.expectEqual(@as(u16, 0), try SourceRecord.snapshotDecoderVersion(&legacy));
    const hybrid = header ++ "{\"closure_\\u006dldsa87\":\"proof\"}".*;
    try std.testing.expectEqual(protocol.index_ack_pq_version, try SourceRecord.snapshotDecoderVersion(&hybrid));
    const pinned = "{\"proof\":{\"native_\\u0070in\":{}},\"consumption_mldsa87\":\"proof\"}";
    const native_source = header ++ "{\"parts\":[{\"target\":{\"proof\":{\"native_pin\":{}}}]}".*;
    try std.testing.expectEqual(protocol.index_command_fence_version, try SourceRecord.snapshotDecoderVersion(&native_source));
    var native_completion = header ++ pinned.* ++ "{\"closure_mldsa87\":\"proof\"}".*;
    std.mem.writeInt(u32, native_completion[SourceRecord.prefix_len - 4 ..][0..4], pinned.len, .little);
    try std.testing.expectEqual(protocol.index_command_fence_version, try SourceRecord.snapshotDecoderVersion(&native_completion));
    const completion = "{\"consumption_mldsa87\":\"proof\"}";
    var mixed = header ++ completion.* ++ "{\"proof\":{\"quepaxa_prefix\":{}}}".*;
    const boundary = mixed[SourceRecord.prefix_len - 4 ..][0..4];
    std.mem.writeInt(u32, boundary, completion.len, .little);
    try std.testing.expectEqual(protocol.index_ack_pq_version, try SourceRecord.snapshotDecoderVersion(&mixed));
    std.mem.writeInt(u32, boundary, mixed.len - SourceRecord.prefix_len, .little);
    try std.testing.expectError(error.InvalidCatalogRecord, SourceRecord.snapshotDecoderVersion(&mixed));
    try std.testing.expectError(error.InvalidCatalogRecord, SourceRecord.snapshotDecoderVersion(&header));
}

test "relational index publication source acceptance propagates every staged write failure and skips duplicate writes" {
    const Writer = struct {
        calls: usize = 0,
        fail_at: usize,
        fn put(self: *@This(), _: []const u8, _: []const u8) !void {
            self.calls += 1;
            if (self.calls == self.fail_at) return error.StorageWriteFailed;
        }
    };
    var targets = [_]TargetUpdate{
        .{ .ordinal = 17, .bytes = @splat(0) },
        .{ .ordinal = 4095, .bytes = @splat(0) },
    };
    var prepared: Prepared = .{ .alloc = std.testing.allocator, .table_id = 101, .ordinal = 3999, .head = undefined, .head_bytes = @splat(0), .targets = &targets, .changed = true };
    for (1..4) |fail_at| {
        var writer: Writer = .{ .fail_at = fail_at };
        try std.testing.expectError(error.StorageWriteFailed, prepared.stage(&writer, 13));
        try std.testing.expectEqual(fail_at, writer.calls);
    }
    var writer: Writer = .{ .fail_at = 4 };
    try prepared.stage(&writer, 13);
    try std.testing.expectEqual(@as(usize, 3), writer.calls);
    prepared.changed = false;
    writer = .{ .fail_at = 1 };
    try prepared.stage(&writer, 13);
    try std.testing.expectEqual(@as(usize, 0), writer.calls);
}

test "relational index publication target inventory codec rejects invalid counts and canonical corruption" {
    const inventory: Inventory = .{ .metadata_incarnation = @splat(1), .binding_digest = @splat(2), .rows = 2, .batches = 1, .inventory_xor = @splat(0), .provenance = @splat(3) };
    const bytes = try inventory.encode();
    try std.testing.expectEqualDeep(inventory, try Inventory.decode(&bytes));
    for (0..bytes.len) |i| {
        var corrupt = bytes;
        corrupt[i] ^= 1;
        try std.testing.expectError(error.InvalidPrivateIndexClaimInventory, Inventory.decode(&corrupt));
    }
    var invalid = inventory;
    invalid.batches = 3;
    try std.testing.expectError(error.InvalidPrivateIndexClaimInventory, invalid.encode());
    invalid = inventory;
    invalid.batches = 0;
    try std.testing.expectError(error.InvalidPrivateIndexClaimInventory, invalid.encode());
    invalid = inventory;
    invalid.binding_digest = @splat(0);
    try std.testing.expectError(error.InvalidPrivateIndexClaimInventory, invalid.encode());
    const Reader = struct {
        bytes: []const u8,
        fn get(self: *@This(), _: []const u8) ![]const u8 {
            return self.bytes;
        }
    };
    const oversized = try std.testing.allocator.alloc(u8, SourceRecord.max_bytes + 1);
    defer std.testing.allocator.free(oversized);
    @memset(oversized, 0);
    var reader: Reader = .{ .bytes = oversized };
    try std.testing.expectError(error.InvalidCatalogRecord, anchored(&reader, "oversized", @splat(0)));
}
