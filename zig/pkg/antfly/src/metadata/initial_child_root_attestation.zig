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

//! Physical-owner attestation is separate from the replicated logical receipt:
//! every replica applies the same logical command, but only its own enrolled
//! root can attest the local replica generation that produced a response.
const std = @import("std");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;

pub const Attestation = @import("owner_root_attestation.zig").Proof("antfly/initial-child-root-receipt/v1");
pub const pq_required_marker = "mldsa87";
const pq_key_prefix = "metadata:";
const pq_key_suffix = ":initial-child-mldsa87";
const group_hex_len = 16;

pub fn pqRequiredKey(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, pq_key_prefix ++ "{x:0>16}" ++ pq_key_suffix, .{group});
}

pub fn isPqRequiredKey(key: []const u8) bool {
    if (key.len != pq_key_prefix.len + group_hex_len + pq_key_suffix.len or
        !std.mem.startsWith(u8, key, pq_key_prefix) or
        !std.mem.endsWith(u8, key, pq_key_suffix)) return false;
    for (key[pq_key_prefix.len..][0..group_hex_len]) |digit| switch (digit) {
        '0'...'9', 'a'...'f' => {},
        else => return false,
    };
    return true;
}

test "initial child physical attestation binds logical receipt and replica generation" {
    const seed: [32]u8 = @splat(9);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: signing.State = .{ .seed = seed, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
    const proof = try (Attestation{
        .identity = .{ .metadata_incarnation = @splat('1'), .node_id = 2, .store_id = 3, .root_incarnation = 7, .public_key = root.public_key },
        .reporter_incarnation = 4,
        .replica_id = 5,
        .root_generation = 6,
        .signature = undefined,
    }).sign(root, @splat(8));
    try proof.verify(@splat(8));
    // Independent transcript of the shipped initial-child format: sharing the
    // signer must not change signatures already persisted by this feature.
    var original = std.crypto.hash.Blake3.init(.{});
    original.update("antfly/initial-child-root-receipt/v1");
    original.update(&try proof.identity.digest());
    original.update(&@as([32]u8, @splat(8)));
    var fields: [24]u8 = undefined;
    std.mem.writeInt(u64, fields[0..8], 4, .little);
    std.mem.writeInt(u64, fields[8..16], 5, .little);
    std.mem.writeInt(u64, fields[16..24], 6, .little);
    original.update(&fields);
    var original_digest: [32]u8 = undefined;
    original.final(&original_digest);
    try std.testing.expectEqualSlices(u8, &try root.sign(&original_digest), &proof.signature);
    try std.testing.expectError(error.InvalidGenerationPublication, proof.verify(@splat(10)));
    var replaced = proof;
    replaced.root_generation += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, replaced.verify(@splat(8)));
}

test "initial child hybrid attestation requires the enrolled verifier and exact classical receipt" {
    const alloc = std.testing.allocator;
    const seed: [32]u8 = @splat(7);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: signing.State = .{ .seed = seed, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
    const digest: [32]u8 = @splat(8);
    var proof = try (Attestation{
        .identity = .{ .metadata_incarnation = @splat('1'), .node_id = 2, .store_id = 3, .root_incarnation = 7, .public_key = root.public_key },
        .reporter_incarnation = 4,
        .replica_id = 5,
        .root_generation = 6,
        .signature = undefined,
    }).sign(root, digest);
    const legacy = try std.json.Stringify.valueAlloc(alloc, proof, .{});
    defer alloc.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "mldsa87") == null);
    const decoded_legacy = try std.json.parseFromSlice(Attestation, alloc, legacy, .{});
    defer decoded_legacy.deinit();
    try decoded_legacy.value.verify(digest);

    var pq_pair = try signing.MLDSA87.KeyPair.generateDeterministic(@splat(11));
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pq_pair.secret_key));
    const public = pq_pair.public_key.toBytes();
    var other_pair = try signing.MLDSA87.KeyPair.generateDeterministic(@splat(12));
    defer std.crypto.secureZero(u8, std.mem.asBytes(&other_pair.secret_key));
    const other_public = other_pair.public_key.toBytes();
    const pq: signing.PqIdentity = .{ .root_incarnation = root.root_incarnation, .seed = @splat(11), .key_id = signing.pqKeyId(&public) };
    try std.testing.expectError(error.InvalidGenerationPublication, proof.verifyPq(&public, digest));
    try proof.countersign(&pq, digest);
    const encoded = try std.json.Stringify.valueAlloc(alloc, proof, .{});
    defer alloc.free(encoded);
    const parsed = try std.json.parseFromSlice(Attestation, alloc, encoded, .{});
    defer parsed.deinit();
    try parsed.value.verifyPq(&public, digest);
    try std.testing.expectError(error.InvalidGenerationPublication, parsed.value.verifyPq(&other_public, digest));
    try std.testing.expectError(error.InvalidGenerationPublication, parsed.value.verifyPq(&public, @splat(9)));

    var changed = proof;
    changed.root_generation += 1;
    changed = try changed.sign(root, digest);
    changed.mldsa87 = proof.mldsa87;
    try changed.verify(digest);
    try std.testing.expectError(error.InvalidGenerationPublication, changed.verifyPq(&public, digest));
    changed = proof;
    changed.mldsa87.?[0] = '!';
    try std.testing.expectError(error.InvalidGenerationPublication, changed.verifyPq(&public, digest));
}
