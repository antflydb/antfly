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

//! Derive a Raft bootstrap image from the independently signed shard image.
const std = @import("std");
const handoff = @import("../replication/handoff.zig");
const Image = @import("../replication/return_image.zig").Image;
const state_store = @import("storage/shard_state_store.zig");
const receipts = @import("storage/raft_return_receipts.zig");
const wire = @import("antfly_local_sources").storage_db_native_raft_snapshot_contract;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const Prepared = struct {
    image: Image,
    term: u64,

    pub fn deinit(self: Prepared, alloc: std.mem.Allocator) void {
        alloc.free(self.image.bytes);
        if (self.image.manifest.len != 0) alloc.free(self.image.manifest);
    }
};

/// The Raft staging path verifies the source image and receipts first.
pub fn derive(
    alloc: std.mem.Allocator,
    plan: handoff.ReturnPlan,
    plan_digest: [32]u8,
    source: Image,
    rows: []const handoff.ReplayReceipt,
) !Prepared {
    if (plan.cut == 0) return error.InvalidHandoffPlan;
    // Native files are addressed by the shard's numeric identity.
    if (plan.source_group != plan.target_group) return error.WrongHandoffGroup;
    const snapshot = try state_store.GroupStateSnapshotStream.init(source.bytes);
    const native = snapshot.native_primary orelse return error.NativeSnapshotRequired;
    try state_store.validateGroupStateSnapshotStream(alloc, plan.target_group, snapshot);
    const original = try wire.decodeIdentity(native);
    const has_origin = original.origin != null;
    if (has_origin != (source.manifest.len != 0)) return error.InvalidSnapshot;
    if (original.group_id != plan.target_group or original.through_index != plan.cut - 1) return error.ConflictingHandoff;
    const term = @max(plan.source_epoch, original.native_term);
    if (term == std.math.maxInt(u64)) return error.InvalidSnapshot;
    const footer_offset = native.len - Sha256.digest_length;
    var original_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(native[0..footer_offset], &original_digest, .{});
    if (!std.mem.eql(u8, &original_digest, native[footer_offset..])) return error.InvalidSnapshot;

    var controls = snapshot.controls();
    while (try controls.next()) |control| {
        if (std.mem.eql(u8, control.key, receipts.manifest_key) or std.mem.startsWith(u8, control.key, receipts.receipt_prefix))
            return error.ConflictingHandoff;
    }
    var encoded = std.Io.Writer.Allocating.init(alloc);
    defer encoded.deinit();
    try encoded.writer.writeAll(source.bytes[0 .. controls.pos - 1]);
    try appendReceiptControls(alloc, &encoded.writer, plan_digest, plan.cut, .{
        .namespace = original.namespace,
        .index = original.native_index,
        .term = original.native_term,
    }, rows);
    try encoded.writer.writeByte(0);
    try encoded.writer.writeAll(source.bytes[controls.pos..]);
    const result = try encoded.toOwnedSlice();
    errdefer alloc.free(result);

    // Sealing consumes the next consensus slot without changing shard data.
    // Keep the native checkpoint and its origin at their actual applied cut.
    const native_offset = result.len - native.len;
    const returned = result[native_offset..];
    std.mem.writeInt(u64, returned[wire.through_index_offset..][0..8], plan.cut, .little);
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(returned[0..footer_offset], &digest, .{});
    @memcpy(returned[footer_offset..], &digest);
    try verifyProjection(alloc, plan.target_group, plan.cut, plan_digest, result);
    const manifest = if (has_origin) try advanceWitness(
        alloc,
        source,
        original,
        original_digest,
        plan.cut,
        term,
        native.len,
        native_offset,
        digest,
    ) else "";
    return .{ .image = .{ .bytes = result, .manifest = manifest }, .term = term };
}

/// Check the receipt controls in the projection independently of WAL state.
pub fn verifyProjection(alloc: std.mem.Allocator, group: u64, cut: u64, digest: [32]u8, bytes: []const u8) !void {
    const state = try state_store.GroupStateSnapshotStream.init(bytes);
    try state_store.validateGroupStateSnapshotStream(alloc, group, state);
    var controls = state.controls();
    while (try controls.next()) |control| {
        if (!std.mem.eql(u8, control.key, receipts.manifest_key)) continue;
        const manifest = try receipts.Manifest.decode(control.value);
        if (manifest.cut != cut or !std.mem.eql(u8, &manifest.plan, &digest)) return error.ConflictingHandoff;
        return;
    }
    return error.MissingHandoffOrigin;
}

fn advanceWitness(
    alloc: std.mem.Allocator,
    source: Image,
    original: wire.Identity,
    original_digest: [32]u8,
    cut: u64,
    term: u64,
    native_size: usize,
    native_offset: usize,
    digest: [32]u8,
) ![]const u8 {
    const parsed = try std.json.parseFromSlice(wire.MaterializationWitness, alloc, source.manifest, .{});
    defer parsed.deinit();
    var witness = parsed.value;
    try witness.requireFor(original.group_id, original.through_index, term, source.bytes.len);
    if (witness.native_size != native_size or witness.native_offset != source.bytes.len - native_size or
        !std.meta.eql(witness.stream.identity, original) or
        !std.mem.eql(u8, &witness.stream.footer_digest, &original_digest)) return error.InvalidSnapshot;
    witness.native_offset = native_offset;
    witness.stream.identity.through_index = cut;
    witness.stream.footer_digest = digest;
    try witness.requireFor(original.group_id, cut, term, native_offset + native_size);
    return std.json.Stringify.valueAlloc(alloc, witness, .{});
}

fn appendReceiptControls(
    alloc: std.mem.Allocator,
    writer: *std.Io.Writer,
    plan: [32]u8,
    cut: u64,
    native_floor: receipts.NativeFloor,
    rows: []const handoff.ReplayReceipt,
) !void {
    const ordered = try alloc.dupe(handoff.ReplayReceipt, rows);
    defer alloc.free(ordered);
    std.mem.sortUnstable(handoff.ReplayReceipt, ordered, {}, struct {
        fn lessThan(_: void, left: handoff.ReplayReceipt, right: handoff.ReplayReceipt) bool {
            return left.request < right.request;
        }
    }.lessThan);
    var stream = receipts.Stream.init();
    var controls = std.Io.Writer.Allocating.init(alloc);
    defer controls.deinit();
    for (ordered) |row| {
        if (row.outcome.len != 4) return error.UnsupportedReturnOutcome;
        const record: receipts.Record = .{
            .index = row.index,
            .value = row.value,
            .outcome = row.outcome[0..4].*,
            .request_digest = row.request_digest,
        };
        var buffer: [receipts.max_record_len]u8 = undefined;
        const encoded = record.encode(&buffer);
        const key = receipts.keyFor(row.request);
        try stream.add(cut, &key, encoded);
        try writeControl(&controls.writer, &key, encoded);
    }
    const manifest: receipts.Manifest = .{
        .plan = plan,
        .cut = cut,
        .count = stream.count,
        .digest = stream.finish(),
        .identified = stream.identified,
        .native_floor = native_floor,
    };
    var buffer: [receipts.Manifest.max_encoded_len]u8 = undefined;
    try writeControl(writer, receipts.manifest_key, manifest.encode(&buffer));
    try writer.writeAll(controls.written());
}

fn writeControl(writer: *std.Io.Writer, key: []const u8, value: []const u8) !void {
    try writer.writeByte(1);
    for ([_][]const u8{ key, value }) |bytes| {
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(bytes.len), .little);
        try writer.writeAll(&length);
        try writer.writeAll(bytes);
    }
}
