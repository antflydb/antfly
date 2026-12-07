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

//! Portable, authenticated data-apply snapshots. Only trusted replica
//! configuration selects the wrapping authority. Unlike the underlying
//! directory keys, this scope can be shared by replicas of the same group.
const std = @import("std");
const local = @import("antfly_local_sources");
const record = local.common_secret_record;
const codec = local.storage_encrypted_backup;
const Allocator = std.mem.Allocator;
const native_snapshot = @import("../../raft/storage/native_snapshot.zig");
const shard_state = @import("shard_state_store.zig");
const protocol = @import("../../common/data_raft_protocol.zig");
const payload_store = @import("../../raft/storage/snapshot_payload_store.zig");
const payload_limit = payload_store.max_payload_bytes;
const witness_limit = @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes;

/// The replica's durable retention record and the consumer's independent
/// expected reference/term. The application authority supplies group and cut.
pub const RetainedEvidence = struct {
    expected_reference: [32]u8,
    expected_term: u64,
    retained: payload_store.RetainedSnapshot,

    pub fn requirePayload(self: RetainedEvidence, index: u64, encoded: []const u8) !void {
        const item = self.retained;
        if (index == 0 or self.expected_term == 0 or item.identity.index != index or item.identity.term != self.expected_term or
            std.mem.allEqual(u8, &self.expected_reference, 0) or !std.mem.eql(u8, &item.reference, &self.expected_reference) or
            item.payload_len != encoded.len or encoded.len > payload_limit or item.application_manifest.len > witness_limit)
            return error.InvalidSnapshotRetention;
        var hash = payload_store.logicalHasher(index, self.expected_term, item.payload_len, item.application_manifest);
        hash.update(encoded);
        if (!std.mem.eql(u8, &hash.finalResult(), &item.digest)) return error.InvalidSnapshotRetention;
    }
};

pub const Authority = struct {
    scope: [16]u8,
    provider: record.KeyProvider,

    fn name(self: Authority, buffer: []u8, group: u64, index: u64) ![]const u8 {
        if (group == 0 or std.mem.allEqual(u8, &self.scope, 0)) return error.InvalidManagedApplyIdentity;
        return std.fmt.bufPrint(buffer, "{x}/group-{d}/index-{d}", .{ &self.scope, group, index });
    }

    pub fn start(self: Authority, a: Allocator, io: std.Io, group: u64, index: u64, out: *std.Io.Writer) !SealedWriter {
        var buffer: [96]u8 = undefined;
        const owner = try self.name(&buffer, group, index);
        var id: [16]u8 = undefined;
        try io.randomSecure(&id);
        return .{ .materialization = id, .stream = try codec.Sealer.initScoped(a, io, self.provider, payloadIdentity(owner), &id, out) };
    }

    fn witnessIdentity(self: Authority, buf: []u8, group: u64, index: u64, id: [16]u8) !record.Identity {
        var short: [96]u8 = undefined;
        const owner = try self.name(&short, group, index);
        return .{ .scope = "antfly/data-raft/apply-snapshot-witness/v1", .key = try std.fmt.bufPrint(buf, "{s}/{x}", .{ owner, &id }), .revision = 1 };
    }

    pub fn sealWitness(self: Authority, a: Allocator, io: std.Io, group: u64, index: u64, id: [16]u8, bytes: []const u8) ![]u8 {
        if (bytes.len == 0) return &.{};
        if (bytes.len > witness_limit) return error.SnapshotPayloadTooLarge;
        var buffer: [144]u8 = undefined;
        const encoded = try record.seal(a, io, self.provider, try self.witnessIdentity(&buffer, group, index, id), bytes);
        errdefer a.free(encoded);
        if (encoded.len > witness_limit) return error.SnapshotPayloadTooLarge;
        return encoded;
    }

    pub fn open(self: Authority, a: Allocator, group: u64, index: u64, wire: []const u8) !Opened {
        if (wire.len > payload_limit) return error.SnapshotPayloadTooLarge;
        var buffer: [96]u8 = undefined;
        var input: std.Io.Reader = .fixed(wire);
        var opened = try codec.Opener.initScoped(a, self.provider, &input, payloadIdentity(try self.name(&buffer, group, index)), payload_limit);
        defer opened.deinit(a);
        if (opened.manifest.bytes.len != 16) return error.InvalidGroupStateSnapshot;
        const output = try a.alloc(u8, wire.len);
        var used: usize = 0;
        errdefer {
            std.crypto.secureZero(u8, output[0..used]);
            a.free(output);
        }
        while (try opened.nextFrame()) |frame| {
            if (frame.len > output.len - used) return error.InvalidGroupStateSnapshot;
            @memcpy(output[used..][0..frame.len], frame);
            used += frame.len;
        }
        return .{ .allocation = output, .bytes = output[0..used], .materialization = opened.manifest.bytes[0..16].*, .authority = self, .group_id = group, .applied_index = index };
    }
};

fn payloadIdentity(owner: []const u8) record.Identity {
    return .{ .scope = "antfly/data-raft/apply-snapshot/v1", .key = owner, .revision = 1 };
}

pub const SealedWriter = struct {
    materialization: [16]u8,
    stream: codec.Sealer,
};

/// Bound actual ciphertext bytes before either memory growth or a spool write.
pub const BoundedWriter = struct {
    out: *std.Io.Writer,
    writer: std.Io.Writer = .{ .buffer = &.{}, .vtable = &.{ .drain = drain } },
    written: u64 = 0,

    pub fn init(out: *std.Io.Writer) BoundedWriter {
        return .{ .out = out };
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *BoundedWriter = @fieldParentPtr("writer", w);
        const n = std.Io.Writer.countSplat(data, splat);
        if (n > payload_limit - self.written) return error.WriteFailed;
        for (data[0 .. data.len - 1]) |part| try self.out.writeAll(part);
        try self.out.splatBytesAll(data[data.len - 1], splat);
        self.written += n;
        return n;
    }
};

/// The current install ABI accepts a complete byte slice. Decrypt into one
/// private allocation bounded by the received ciphertext and release it as
/// soon as the staged install ends. No plaintext file is created.
pub const Opened = struct {
    allocation: []u8,
    bytes: []u8,
    materialization: [16]u8,
    authority: Authority,
    group_id: u64,
    applied_index: u64,

    /// A legacy native witness describes offsets in the decrypted logical
    /// snapshot. Require this exact verified materialization to recover it.
    pub fn openWitness(self: Opened, a: Allocator, encoded: []const u8) !record.SecretBytes {
        if (encoded.len > witness_limit) return error.SnapshotPayloadTooLarge;
        var buffer: [144]u8 = undefined;
        const expected = try self.authority.witnessIdentity(&buffer, self.group_id, self.applied_index, self.materialization);
        return record.open(a, self.authority.provider, expected, encoded);
    }

    pub fn requireNativeIdentity(self: Opened, state: shard_state.GroupStateSnapshotStream) !void {
        const native = state.native_primary orelse return;
        if (try state.batchProtocolVersion(self.group_id) < protocol.native_managed_snapshot_protocol_version or
            !std.mem.startsWith(u8, native, native_snapshot.managed_magic)) return error.UnsupportedSnapshotFormat;
        const actual = try native_snapshot.identity(native);
        if (actual.group_id != self.group_id or actual.through_index != self.applied_index) return error.InvalidSnapshot;
    }

    /// Check a retained writer receipt against the exact authenticated bytes and
    /// the committed replica term before using its source materialization.
    pub fn verifiedNativeWitness(self: Opened, a: Allocator, encoded: []const u8, committed_term: u64) !std.json.Parsed(native_snapshot.MaterializationWitness) {
        var clear = try self.openWitness(a, encoded);
        defer clear.deinit(a);
        var parsed = try std.json.parseFromSlice(native_snapshot.MaterializationWitness, a, clear.bytes, .{ .max_value_len = witness_limit, .allocate = .alloc_always });
        errdefer parsed.deinit();
        const witness = parsed.value;
        try witness.requireFor(self.group_id, self.applied_index, committed_term, self.bytes.len);
        const state = try shard_state.GroupStateSnapshotStream.init(self.bytes);
        const native = state.native_primary orelse return error.InvalidSnapshot;
        if (!std.mem.startsWith(u8, native, native_snapshot.managed_magic) or native.len != witness.native_size or
            !std.meta.eql(try native_snapshot.identity(native), witness.stream.identity)) return error.InvalidSnapshot;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(native[0 .. native.len - digest.len], &digest, .{});
        if (!std.mem.eql(u8, &digest, &witness.stream.footer_digest) or !std.mem.eql(u8, &digest, native[native.len - digest.len ..])) return error.InvalidSnapshot;
        return parsed;
    }

    pub fn deinit(self: *Opened, a: Allocator) void {
        std.crypto.secureZero(u8, self.bytes);
        a.free(self.allocation);
        self.* = undefined;
    }
};
