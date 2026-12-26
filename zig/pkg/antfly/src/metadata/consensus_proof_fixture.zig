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

//! Deterministic paired identities for catalog and replica proof tests.
const std = @import("std");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
pub const State = signing.State;
const enroll = @import("store_root_enrollment.zig");

fn seed(root: signing.State) [32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/test/consensus-proof-fixture");
    hash.update(&root.seed);
    var result: [32]u8 = undefined;
    hash.final(&result);
    return result;
}

pub fn publicKey(root: signing.State) !signing.PqPublicKey {
    var keys = try signing.MLDSA87.KeyPair.generateDeterministic(seed(root));
    defer std.crypto.secureZero(u8, std.mem.asBytes(&keys.secret_key));
    return keys.public_key.toBytes();
}

pub fn signer(root: signing.State) !signing.PqIdentity {
    return .{ .seed = seed(root), .root_incarnation = root.root_incarnation, .key_id = signing.pqKeyId(&try publicKey(root)) };
}

/// A fresh root enrolls the physical identity before the administrative PQ upgrade.
pub fn enrollment(alloc: std.mem.Allocator, incarnation: [32]u8, node_id: u64, store_id: u64, root: signing.State, hybrid: bool) ![]u8 {
    if (hybrid) return hybridEnrollment(alloc, incarnation, node_id, store_id, root, null);
    const identity: enroll.Identity = .{ .metadata_incarnation = incarnation, .node_id = node_id, .store_id = store_id, .root_incarnation = root.root_incarnation, .public_key = root.public_key };
    return std.json.Stringify.valueAlloc(alloc, try enroll.Request.sign(identity, root.seed), .{});
}

pub fn hybridEnrollment(alloc: std.mem.Allocator, incarnation: [32]u8, node_id: u64, store_id: u64, root: signing.State, prior: ?u128) ![]u8 {
    const identity: enroll.Identity = .{ .metadata_incarnation = incarnation, .node_id = node_id, .store_id = store_id, .root_incarnation = root.root_incarnation, .public_key = root.public_key };
    const pq = try signer(root);
    var proof: enroll.HybridProof = undefined;
    const request = try proof.signWithReplacement(identity, root, &pq, prior);
    try request.validate();
    return std.json.Stringify.valueAlloc(alloc, request, .{});
}
