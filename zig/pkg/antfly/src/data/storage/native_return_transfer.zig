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

//! Translate an approved QuePaxa checkpoint to a Raft transfer. Both
//! envelopes belong to the storage owner. Local table keys never cross it.
const std = @import("std");
const native = @import("../../raft/storage/native_snapshot.zig");
const handoff = @import("../../replication/handoff.zig");
const Image = @import("../../replication/return_image.zig").Image;
const snapshot = @import("managed_apply_snapshot.zig");
const projection = @import("shard_state_store.zig");
const protocol = @import("../../common/data_raft_protocol.zig");
const returned = @import("../native_raft_return.zig");
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;

const Verified = struct {
    opened: snapshot.Opened,
    state: projection.GroupStateSnapshotStream,
    controls: projection.ProjectionControls,
    witness: native.MaterializationWitness,
    term: u64,

    fn open(alloc: Allocator, authority: snapshot.Authority, group: u64, index: u64, epoch: u64, image: Image) !Verified {
        if (group == 0 or index == 0 or epoch == 0 or image.manifest.len == 0) return error.InvalidSnapshot;
        var opened = try authority.open(alloc, group, index, image.bytes);
        errdefer opened.deinit(alloc);
        const state = try projection.GroupStateSnapshotStream.init(opened.bytes);
        const controls = try projection.inspectGroupStateSnapshotStream(alloc, group, state);
        try opened.requireNativeIdentity(state);
        const primary = state.native_primary orelse return error.NativeSnapshotRequired;
        const identity = try native.identity(primary);
        const term = @max(epoch, identity.native_term);
        if (term == std.math.maxInt(u64)) return error.InvalidSnapshot;
        var clear = try opened.openWitness(alloc, image.manifest);
        defer clear.deinit(alloc);
        const parsed = try std.json.parseFromSlice(native.MaterializationWitness, alloc, clear.bytes, .{});
        defer parsed.deinit();
        const witness = parsed.value;
        try witness.requireFor(group, index, term, opened.bytes.len);
        if (witness.native_size != primary.len or !std.meta.eql(witness.stream.identity, identity))
            return error.InvalidSnapshot;
        const footer = primary.len - Sha256.digest_length;
        var digest: [Sha256.digest_length]u8 = undefined;
        Sha256.hash(primary[0..footer], &digest, .{});
        if (!std.mem.eql(u8, &digest, primary[footer..]) or
            !std.mem.eql(u8, &digest, &witness.stream.footer_digest)) return error.InvalidSnapshot;
        return .{ .opened = opened, .state = state, .controls = controls, .witness = witness, .term = term };
    }

    fn deinit(self: *Verified, alloc: Allocator) void {
        self.opened.deinit(alloc);
        self.* = undefined;
    }
};

/// Only the signed protected-return contract can translate the portable
/// QuePaxa decoder into its Raft counterpart at the terminal consensus slot.
/// Every other control is preserved byte for byte.
fn writeProjection(
    alloc: Allocator,
    source: *const Verified,
    plan: handoff.ReturnPlan,
    digest: [32]u8,
    ordered: handoff.OrderedReceipts,
    size: u64,
    writer: *std.Io.Writer,
) !void {
    const protocol_key = try projection.groupRaftBatchProtocolKeyAlloc(alloc, plan.source_group);
    defer alloc.free(protocol_key);
    var iter = source.state.controls();
    var written: usize = 0;
    while (try iter.next()) |control| {
        if (std.mem.eql(u8, control.key, protocol_key)) {
            if (written != 0 or control.value.len != 2 or iter.pos < 2) return error.InvalidGroupStateSnapshot;
            try writer.writeAll(source.opened.bytes[0 .. iter.pos - 2]);
            try writer.writeInt(u16, protocol.raft_portable_native_snapshot_protocol_version, .little);
            written = iter.pos;
        }
    }
    if (written == 0 or iter.pos + 8 != source.witness.native_offset) return error.InvalidGroupStateSnapshot;
    try writer.writeAll(source.opened.bytes[written .. iter.pos - 1]);
    const identity = source.witness.stream.identity;
    try returned.appendReceiptControls(writer, digest, .{
        .namespace = identity.namespace,
        .index = identity.native_index,
        .term = identity.native_term,
    }, ordered);
    try writer.writeByte(0);
    try writer.writeInt(u64, size, .little);
}

pub fn derive(
    alloc: Allocator,
    io: std.Io,
    authority: snapshot.Authority,
    plan: handoff.ReturnPlan,
    digest: [32]u8,
    image: Image,
    rows: []const handoff.ReplayReceipt,
) !returned.Prepared {
    if (!plan.protected_native or !plan.identified_rows or plan.cut < 2 or plan.target_group != plan.source_group)
        return error.InvalidHandoffPlan;
    if (!std.mem.eql(u8, &try plan.digest(), &digest) or
        !std.mem.eql(u8, &try image.digest(), &plan.snapshot_sha256)) return error.ConflictingHandoff;
    var slots: [handoff.max_protected_receipts]u32 = undefined;
    const ordered = try handoff.OrderedReceipts.forProtectedReturn(rows, plan.cut, &slots);
    if (!std.mem.eql(u8, &ordered.digest, &plan.receipts_sha256)) return error.ConflictingHandoff;
    const group = plan.target_group;
    var source = try Verified.open(alloc, authority, group, plan.cut - 1, plan.source_epoch, image);
    defer source.deinit(alloc);
    // Projection inspection rejects orphan receipts. Check its authenticated
    // marker and origin before re-encrypting any runs for the target.
    try snapshot.requireReturnProtocol(.quepaxa, source.controls.protocol_version);
    if (source.controls.return_manifest != null) return error.ConflictingHandoff;
    const identity = source.witness.stream.identity;
    const frozen = identity.frozen_base != null;
    var donor_scope: snapshot.Authority.PortableNativeScope = undefined;
    var target_scope: snapshot.Authority.PortableNativeScope = undefined;
    const donor = try authority.transferNativeKeys(io, group, plan.cut - 1, frozen, &donor_scope, .quepaxa);
    const recipient = try authority.transferNativeKeys(io, group, plan.cut, frozen, &target_scope, .raft);

    // Recipient control lengths can change. Prepare them once so the
    // primary and any frozen runs stream directly into the final envelope.
    var transfer = try native.prepareRetargetedManaged(alloc, source.state.native_primary.?, identity, plan.cut, donor, recipient);
    defer transfer.deinit();
    var output = std.Io.Writer.Allocating.init(alloc);
    defer output.deinit();
    var bounded = snapshot.BoundedWriter.init(&output.writer);
    var sealed = try authority.start(alloc, io, group, plan.cut, &bounded.writer);
    defer sealed.stream.deinit(alloc);
    try writeProjection(alloc, &source, plan, digest, ordered, transfer.size, &sealed.stream.interface);
    var witness = source.witness;
    witness.native_offset = sealed.stream.plaintextSize();
    witness.native_size = transfer.size;
    witness.stream.identity.through_index = plan.cut;
    var limit = snapshot.BoundedWriter.init(&sealed.stream.interface);
    witness.stream.footer_digest = try transfer.write(&limit.writer);
    if (limit.written != transfer.size) return error.InvalidSnapshot;
    try sealed.stream.finish();
    try witness.requireFor(group, plan.cut, source.term, sealed.stream.plaintextSize());
    const clear = try std.json.Stringify.valueAlloc(alloc, witness, .{});
    defer alloc.free(clear);
    defer std.crypto.secureZero(u8, clear);
    const manifest = try authority.sealWitness(alloc, io, group, plan.cut, sealed.materialization, clear);
    errdefer alloc.free(manifest);
    return .{ .image = .{ .bytes = try output.toOwnedSlice(), .manifest = manifest }, .term = source.term };
}

/// A guard retry must reuse the exact staged ciphertext. Accept it only
/// under its Raft scope, authenticated witness, and retained plan digest.
pub fn verifyStaged(alloc: Allocator, authority: snapshot.Authority, group: u64, cut: u64, term: u64, digest: [32]u8, image: Image, expected_receipts: [32]u8) !void {
    var staged = try Verified.open(alloc, authority, group, cut, term, image);
    defer staged.deinit(alloc);
    if (staged.term != term) return error.InvalidSnapshot;
    snapshot.requireReturnProtocol(.raft, staged.controls.protocol_version) catch return error.InvalidSnapshot;
    const manifest = staged.controls.return_manifest orelse return error.MissingHandoffOrigin;
    const floor = manifest.native_floor orelse return error.MissingHandoffOrigin;
    const identity = staged.witness.stream.identity;
    if (manifest.cut != cut or !std.mem.eql(u8, &manifest.plan, &digest) or
        !std.mem.eql(u8, &manifest.digest, &expected_receipts) or
        !std.mem.eql(u8, &floor.namespace, &identity.namespace) or
        floor.index != identity.native_index or floor.term != identity.native_term)
        return error.ConflictingHandoff;
}
