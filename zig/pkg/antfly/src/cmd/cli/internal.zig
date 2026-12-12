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
const antfly_client = @import("antfly-client");
const cli = @import("mod.zig");

pub fn run(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const subcommand = args.next() orelse {
        cli.argumentError("internal requires a subcommand: metadata or store-root", .{});
    };

    if (std.mem.eql(u8, subcommand, "metadata")) return metadata(allocator, io, client, args);
    if (std.mem.eql(u8, subcommand, "store-root")) return storeRoot(allocator, io, client, args);

    cli.argumentError("unknown internal subcommand: {s}", .{subcommand});
}

fn storeRoot(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const action = args.next() orelse cli.argumentError("store-root requires proof, prepare-pq-enrollment, enroll, or status", .{});
    if (std.mem.eql(u8, action, "proof")) return storeRootProof(allocator, io, args, false);
    if (std.mem.eql(u8, action, "prepare-pq-enrollment")) return storeRootProof(allocator, io, args, true);
    if (std.mem.eql(u8, action, "enroll")) return storeRootEnroll(allocator, io, client, args);
    if (std.mem.eql(u8, action, "status")) return storeRootStatus(allocator, io, client, args);
    cli.argumentError("unknown store-root action: {s}", .{action});
}

/// Run on the data node with permission to read its private signing checkpoint.
/// The checkpoint is never printed or sent; only the signed, cluster-bound
/// proof is emitted for an administrator to inspect and approve separately.
fn storeRootProof(allocator: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator, prepare_pq: bool) !void {
    var root_dir: ?[]const u8 = null;
    var metadata_incarnation: ?[]const u8 = null;
    var node_id_raw: ?[]const u8 = null;
    var store_id_raw: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--replica-root-dir")) cli.takeUniqueValue(args, &root_dir, arg) else if (std.mem.eql(u8, arg, "--metadata-incarnation")) cli.takeUniqueValue(args, &metadata_incarnation, arg) else if (std.mem.eql(u8, arg, "--node-id")) cli.takeUniqueValue(args, &node_id_raw, arg) else if (std.mem.eql(u8, arg, "--store-id")) cli.takeUniqueValue(args, &store_id_raw, arg) else cli.argumentError("unknown store-root proof option: {s}", .{arg});
    }
    const incarnation = metadata_incarnation orelse cli.argumentError("--metadata-incarnation is required; use the target metadata cluster's canonical identity", .{});
    if (incarnation.len != 32) return error.InvalidMetadataIncarnation;
    var incarnation_bytes: [32]u8 = undefined;
    @memcpy(&incarnation_bytes, incarnation);
    const node_id = try std.fmt.parseInt(u64, node_id_raw orelse cli.argumentError("--node-id is required", .{}), 10);
    const store_id = try std.fmt.parseInt(u64, store_id_raw orelse cli.argumentError("--store-id is required", .{}), 10);
    var signing = try @import("antfly_local_sources").storage_db_root_signing_identity.load(
        allocator,
        io,
        root_dir orelse cli.argumentError("--replica-root-dir is required", .{}),
    );
    defer std.crypto.secureZero(u8, &signing.seed);
    const enrollment = @import("../../metadata/store_root_enrollment.zig");
    const identity: enrollment.Identity = .{
        .metadata_incarnation = incarnation_bytes,
        .node_id = node_id,
        .store_id = store_id,
        .root_incarnation = signing.root_incarnation,
        .public_key = signing.public_key,
    };
    try identity.validate();
    const proof_http = @import("../../api/store_root_enrollment_http.zig");
    const encoded = if (prepare_pq) blk: {
        var pq = try @import("antfly_local_sources").storage_db_root_signing_identity.preparePqIdentity(allocator, io, root_dir.?);
        defer std.crypto.secureZero(u8, &pq.seed);
        break :blk try proof_http.encodePqEnrollmentAlloc(allocator, identity, signing, pq);
    } else try proof_http.encodeAlloc(allocator, try enrollment.Request.sign(identity, signing.seed));
    defer allocator.free(encoded);
    try cli.output.writeJsonArtifact(allocator, io, encoded);
}

fn storeRootEnroll(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    var path: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--file")) cli.takeUniqueValue(args, &path, arg) else cli.argumentError("unknown store-root enroll option: {s}", .{arg});
    }
    const bytes = try cli.readFileAlloc(io, allocator, path orelse cli.argumentError("--file is required", .{}), @import("../../api/store_root_enrollment_http.zig").max_body_bytes);
    defer allocator.free(bytes);
    const proof_http = @import("../../api/store_root_enrollment_http.zig");
    var parsed = try std.json.parseFromSlice(proof_http.Request, allocator, bytes, .{ .ignore_unknown_fields = false });
    defer parsed.deinit();
    _ = try parsed.value.toDomain();
    if (parsed.value.identity.node_id > std.math.maxInt(i64) or parsed.value.identity.store_id > std.math.maxInt(i64))
        return error.InvalidStoreRootEnrollment;
    var response = try client.inner.enrollStoreRoot(.{
        .identity = .{
            .metadata_incarnation = &parsed.value.identity.metadata_incarnation,
            .node_id = @intCast(parsed.value.identity.node_id),
            .store_id = @intCast(parsed.value.identity.store_id),
            .root_incarnation = parsed.value.identity.root_incarnation,
            .public_key = parsed.value.identity.public_key,
            .pq_key_id = parsed.value.identity.pq_key_id,
        },
        .signature = parsed.value.signature,
        .mldsa87 = if (parsed.value.mldsa87) |binding| .{ .public_key = binding.public_key, .signature = binding.signature } else null,
    });
    defer response.deinit();
    cli.expectHttpSuccess(&response);
    return cli.printResponse(allocator, io, &response);
}

fn storeRootStatus(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    var path: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--file")) cli.takeUniqueValue(args, &path, arg) else cli.argumentError("unknown store-root status option: {s}", .{arg});
    }
    const proof_http = @import("../../api/store_root_enrollment_http.zig");
    const bytes = try cli.readFileAlloc(io, allocator, path orelse cli.argumentError("--file is required", .{}), proof_http.max_body_bytes);
    defer allocator.free(bytes);
    var parsed = try std.json.parseFromSlice(proof_http.Request, allocator, bytes, .{ .ignore_unknown_fields = false });
    defer parsed.deinit();
    const proof = try parsed.value.toDomain();
    if (proof.identity.node_id > std.math.maxInt(i64) or proof.identity.store_id > std.math.maxInt(i64))
        return error.InvalidStoreRootEnrollment;
    var response = try client.inner.getStoreRootEnrollmentStatus(.{
        .metadata_incarnation = &proof.identity.metadata_incarnation,
        .node_id = @intCast(proof.identity.node_id),
        .store_id = @intCast(proof.identity.store_id),
        .root_incarnation = parsed.value.identity.root_incarnation,
        .public_key = parsed.value.identity.public_key,
        .pq_key_id = parsed.value.identity.pq_key_id,
    });
    defer response.deinit();
    cli.expectHttpSuccess(&response);
    return cli.printResponse(allocator, io, &response);
}

fn metadata(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const subcommand = args.next() orelse {
        return metadataStatus(allocator, io, client);
    };

    if (std.mem.eql(u8, subcommand, "status")) {
        cli.rejectRemainingArgs(args, "internal metadata status");
        return metadataStatus(allocator, io, client);
    }

    cli.argumentError("unknown internal metadata subcommand: {s}", .{subcommand});
}

pub fn metadataStatus(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient) !void {
    var resp = try client.getStatus();
    defer resp.deinit();
    if (resp.data) |data| {
        try cli.writeJson(allocator, io, data.value);
    }
}
