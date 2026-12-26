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

//! Public, JSON-safe enrollment representation. The signed domain identity
//! uses u128 and fixed byte arrays; the API uses decimal/hex strings so JS
//! clients never silently round a root ID or reinterpret signature bytes.
const std = @import("std");
const enrollment = @import("../metadata/store_root_enrollment.zig");

pub const max_body_bytes = enrollment.max_command_bytes;

pub const Identity = struct {
    metadata_incarnation: [32]u8,
    node_id: u64,
    store_id: u64,
    root_incarnation: []const u8,
    public_key: []const u8,
    pq_key_id: ?[]const u8 = null,

    pub fn toDomain(self: @This()) !enrollment.Identity {
        if (self.node_id > std.math.maxInt(i64) or self.store_id > std.math.maxInt(i64) or
            self.public_key.len != 64 or !canonicalLowerHex(self.public_key))
            return error.InvalidStoreRootEnrollment;
        const root = try parseRoot(self.root_incarnation);
        var public_key: [32]u8 = undefined;
        _ = std.fmt.hexToBytes(&public_key, self.public_key) catch return error.InvalidStoreRootEnrollment;
        const identity: enrollment.Identity = .{
            .metadata_incarnation = self.metadata_incarnation,
            .node_id = self.node_id,
            .store_id = self.store_id,
            .root_incarnation = root,
            .public_key = public_key,
            .pq_key_id = if (self.pq_key_id) |id| try enrollment.decodeHex(32, id) else null,
        };
        try identity.validate();
        return identity;
    }
};

pub const Request = struct {
    identity: Identity,
    signature: []const u8,
    mldsa87: ?enrollment.PqBinding = null,
    replaces_root: ?[]const u8 = null,

    pub fn toDomain(self: @This()) !enrollment.Request {
        if (self.signature.len != 128 or !canonicalLowerHex(self.signature))
            return error.InvalidStoreRootEnrollment;
        var signature: [64]u8 = undefined;
        _ = std.fmt.hexToBytes(&signature, self.signature) catch return error.InvalidStoreRootEnrollment;
        const request: enrollment.Request = .{
            .identity = try self.identity.toDomain(),
            .signature = signature,
            .mldsa87 = self.mldsa87,
            .replaces_root = if (self.replaces_root) |old| try parseRoot(old) else null,
        };
        try request.validate();
        return request;
    }
};

const root_signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const MLDSA87 = root_signing.MLDSA87;

pub fn encodePqEnrollmentAlloc(alloc: std.mem.Allocator, identity: enrollment.Identity, legacy: root_signing.State, pq: root_signing.PqIdentity) ![]u8 {
    return encodePqReplacementAlloc(alloc, identity, legacy, pq, null);
}

pub fn encodePqReplacementAlloc(alloc: std.mem.Allocator, identity: enrollment.Identity, legacy: root_signing.State, pq: root_signing.PqIdentity, replaces: ?u128) ![]u8 {
    var proof: enrollment.HybridProof = undefined;
    return encodeAlloc(alloc, try proof.signWithReplacement(identity, legacy, &pq, replaces));
}

pub fn encodeAlloc(alloc: std.mem.Allocator, request: enrollment.Request) ![]u8 {
    try request.validate();
    const root = try std.fmt.allocPrint(alloc, "{d}", .{request.identity.root_incarnation});
    defer alloc.free(root);
    var old_buffer: [39]u8 = undefined;
    const old = if (request.replaces_root) |value| try std.fmt.bufPrint(&old_buffer, "{d}", .{value}) else null;
    const key = std.fmt.bytesToHex(request.identity.public_key, .lower);
    const sig = std.fmt.bytesToHex(request.signature, .lower);
    const pq_id = if (request.identity.pq_key_id) |id| std.fmt.bytesToHex(id, .lower) else null;
    return std.json.Stringify.valueAlloc(alloc, Request{
        .identity = .{
            .metadata_incarnation = request.identity.metadata_incarnation,
            .node_id = request.identity.node_id,
            .store_id = request.identity.store_id,
            .root_incarnation = root,
            .public_key = &key,
            .pq_key_id = if (pq_id) |*id| id else null,
        },
        .signature = &sig,
        .replaces_root = old,
        .mldsa87 = request.mldsa87,
    }, .{ .emit_null_optional_fields = false });
}

pub fn encodeIdentityAlloc(alloc: std.mem.Allocator, identity: enrollment.Identity) ![]u8 {
    try identity.validate();
    const root = try std.fmt.allocPrint(alloc, "{d}", .{identity.root_incarnation});
    defer alloc.free(root);
    const key = std.fmt.bytesToHex(identity.public_key, .lower);
    const pq_id = if (identity.pq_key_id) |id| std.fmt.bytesToHex(id, .lower) else null;
    return std.json.Stringify.valueAlloc(alloc, Identity{
        .metadata_incarnation = identity.metadata_incarnation,
        .node_id = identity.node_id,
        .store_id = identity.store_id,
        .root_incarnation = root,
        .public_key = &key,
        .pq_key_id = if (pq_id) |*id| id else null,
    }, .{ .emit_null_optional_fields = false });
}

fn parseRoot(raw: []const u8) !u128 {
    if (raw.len == 0 or raw.len > 39 or raw[0] < '1' or raw[0] > '9') return error.InvalidStoreRootEnrollment;
    for (raw[1..]) |char| if (!std.ascii.isDigit(char)) return error.InvalidStoreRootEnrollment;
    return std.fmt.parseInt(u128, raw, 10) catch error.InvalidStoreRootEnrollment;
}

fn canonicalLowerHex(raw: []const u8) bool {
    for (raw) |char| if (!std.ascii.isDigit(char) and !(char >= 'a' and char <= 'f')) return false;
    return true;
}

test "public enrollment encoding preserves a signed u128 root without JSON rounding" {
    const seed: [32]u8 = @splat(7);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const domain = try enrollment.Request.sign(.{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 3,
        .store_id = 5,
        .root_incarnation = std.math.maxInt(u128),
        .public_key = pair.public_key.toBytes(),
    }, seed);
    const encoded = try encodeAlloc(std.testing.allocator, domain);
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"metadata_incarnation\":\"0123456789abcdef0123456789abcdef\"") != null);
    const status_json = try encodeIdentityAlloc(std.testing.allocator, domain.identity);
    defer std.testing.allocator.free(status_json);
    var status = try std.json.parseFromSlice(Identity, std.testing.allocator, status_json, .{ .ignore_unknown_fields = false });
    defer status.deinit();
    try std.testing.expectEqual(domain.identity, try status.value.toDomain());
    var parsed = try std.json.parseFromSlice(Request, std.testing.allocator, encoded, .{ .ignore_unknown_fields = false });
    defer parsed.deinit();
    try std.testing.expectEqual(domain, try parsed.value.toDomain());
    var invalid = parsed.value;
    invalid.identity.root_incarnation = "0001";
    try std.testing.expectError(error.InvalidStoreRootEnrollment, invalid.toDomain());
    invalid.identity.root_incarnation = "+1";
    try std.testing.expectError(error.InvalidStoreRootEnrollment, invalid.toDomain());
    invalid.identity.root_incarnation = "1_0";
    try std.testing.expectError(error.InvalidStoreRootEnrollment, invalid.toDomain());
    invalid = parsed.value;
    invalid.identity.node_id = std.math.maxInt(u64);
    try std.testing.expectError(error.InvalidStoreRootEnrollment, invalid.toDomain());
}

test "PQ enrollment verifies both signers and binds the target cluster and key" {
    const alloc = std.testing.allocator;
    const old_seed: [32]u8 = @splat(7);
    const old = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(old_seed);
    const pq_seed: [32]u8 = @splat(41);
    const pq = try MLDSA87.KeyPair.generateDeterministic(pq_seed);
    const id: enrollment.Identity = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = 3, .store_id = 4, .root_incarnation = 5, .public_key = old.public_key.toBytes() };
    try std.testing.expectError(error.InvalidStoreRootEnrollment, encodePqEnrollmentAlloc(alloc, id, .{ .root_incarnation = 5, .seed = old_seed, .public_key = id.public_key }, .{ .root_incarnation = 5, .seed = pq_seed, .key_id = @splat(0x55) }));
    const bytes = try encodePqEnrollmentAlloc(alloc, id, .{ .root_incarnation = 5, .seed = old_seed, .public_key = id.public_key }, .{ .root_incarnation = 5, .seed = pq_seed, .key_id = root_signing.pqKeyId(&pq.public_key.toBytes()) });
    defer alloc.free(bytes);
    try std.testing.expect(bytes.len <= max_body_bytes);
    var parsed = try std.json.parseFromSlice(Request, alloc, bytes, .{});
    defer parsed.deinit();
    _ = try parsed.value.toDomain();
    const former = std.math.maxInt(u128);
    const replacement = try encodePqReplacementAlloc(alloc, id, .{ .root_incarnation = 5, .seed = old_seed, .public_key = id.public_key }, .{ .root_incarnation = 5, .seed = pq_seed, .key_id = root_signing.pqKeyId(&pq.public_key.toBytes()) }, former);
    defer alloc.free(replacement);
    try std.testing.expect(replacement.len <= max_body_bytes);
    const decoded = try std.json.parseFromSlice(Request, alloc, replacement, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(@as(?u128, former), (try decoded.value.toDomain()).replaces_root);
    var changed = decoded.value;
    changed.replaces_root = "42";
    try std.testing.expectError(error.InvalidStoreRootEnrollment, changed.toDomain());
    changed.replaces_root = null;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, changed.toDomain());
    changed = decoded.value;
    changed.mldsa87 = parsed.value.mldsa87;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, changed.toDomain());
    var wrong = parsed.value;
    wrong.identity.store_id += 1;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, wrong.toDomain());
    wrong = parsed.value;
    wrong.identity.pq_key_id = parsed.value.identity.public_key;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, wrong.toDomain());
    wrong = parsed.value;
    wrong.mldsa87 = null;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, wrong.toDomain());
    wrong = parsed.value;
    const altered = try alloc.dupe(u8, wrong.mldsa87.?.signature);
    defer alloc.free(altered);
    altered[0] = if (altered[0] == '0') '1' else '0';
    wrong.mldsa87.?.signature = altered;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, wrong.toDomain());
}
