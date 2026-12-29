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

//! Recover the actual key dependencies of an offline transfer bundle.
//! The operator pins the authorization separately. Checking the nested
//! envelopes here does not grant the right to seal or activate a return.
const std = @import("std");
const transfer = @import("storage/managed_apply_snapshot.zig");
const returned = @import("native_raft_return.zig");
const handoff = @import("../replication/handoff.zig");
const image = @import("../replication/return_image.zig");
const BundleSource = returned.BundleSource;
const Allocator = std.mem.Allocator;

pub const Input = struct {
    directory: []const u8,
    keyring: []const u8,
    group: u64,
    index: u64,
    source_epoch: u64,
    scope: [16]u8,
    image_sha256: [32]u8,
};

fn sealedPlan(metadata: returned.Bundle.Metadata, group: u64) ![32]u8 {
    if (metadata.target_group != group or metadata.seals.len == 0 or metadata.seals.len > 255)
        return error.InvalidHandoffPlan;
    const plan = metadata.seals[0].plan;
    if (std.mem.allEqual(u8, &plan, 0)) return error.InvalidHandoffPlan;
    for (metadata.seals, 0..) |seal, i| {
        if (seal.node == 0 or !std.mem.eql(u8, &plan, &seal.plan) or std.mem.allEqual(u8, &seal.authenticator, 0))
            return error.ConflictingHandoff;
        for (metadata.seals[0..i]) |prior| if (prior.node == seal.node) return error.ConflictingHandoff;
    }
    return plan;
}

pub fn verify(a: Allocator, io: std.Io, input: Input) ![]u8 {
    if (input.directory.len == 0 or input.keyring.len == 0 or input.group == 0 or input.index == 0 or
        input.index >= std.math.maxInt(u64) - 1 or input.source_epoch == 0 or input.source_epoch == std.math.maxInt(u64) or
        std.mem.allEqual(u8, &input.image_sha256, 0) or std.mem.allEqual(u8, &input.scope, 0))
        return error.InvalidArguments;
    const source = try BundleSource.open(io, input.directory, returned.TransferRequest.max_metadata);
    defer source.close(io);
    const members = try source.openMembers(io, true);
    defer members.close(io);
    const payload = members.payload;
    const json = try BundleSource.read(a, io, source.controls);
    defer a.free(json);
    const parsed = try std.json.parseFromSlice(returned.Bundle.Metadata, a, json, .{});
    defer parsed.deinit();
    const plan = try sealedPlan(parsed.value, input.group);
    const rows = try handoff.protectedReceiptHash(parsed.value.receipts, input.index + 1);
    const witness = try BundleSource.read(a, io, members.manifest orelse return error.IncompleteHandoff);
    defer a.free(witness);
    var checkpoint = try transfer.RetainedCheckpoint.begin(a, io, .quepaxa, .{ .transfer = .{ .keyring = input.keyring, .scope = input.scope } });
    defer checkpoint.deinit();
    var file_buffer: [16384]u8 = undefined;
    var file = payload.file.reader(io, &file_buffer);
    var limited = file.interface.limited(.limited64(payload.before.size), &.{});
    var hash_buffer: [8192]u8 = undefined;
    var hashed = limited.interface.hashed(try image.startHash(witness), &hash_buffer);
    try checkpoint.verifyReturnSource(input.group, input.index, input.source_epoch, &hashed.reader, witness, image.max_source_snapshot_bytes);
    if (limited.remaining != .nothing or hashed.reader.bufferedLen() != 0 or limited.interface.bufferedLen() != 0 or
        !std.mem.eql(u8, &hashed.hasher.finalResult(), &input.image_sha256)) return error.ConflictingHandoff;

    try source.requireCurrent(io, members);
    const dependencies = try checkpoint.report(false) orelse return error.InvalidSnapshot;
    return std.json.Stringify.valueAlloc(a, .{
        .format = "native_return_bundle",
        .group = input.group,
        .index = input.index,
        .source_epoch = input.source_epoch,
        .transfer_scope = std.fmt.bytesToHex(input.scope, .lower),
        .image_sha256 = std.fmt.bytesToHex(input.image_sha256, .lower),
        .plan_sha256 = std.fmt.bytesToHex(plan, .lower),
        .receipts_sha256 = std.fmt.bytesToHex(rows, .lower),
        .transfer = dependencies,
    }, .{});
}
