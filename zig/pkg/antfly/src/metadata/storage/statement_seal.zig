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

//! A statement proof binds both keys from one store root. Compact records
//! commit to the exact evidence held in a bounded catalog page. A reference
//! alone never authorizes an observation, installation or retirement.
const std = @import("std");
const roots = @import("antfly_local_sources").storage_db_root_signing_identity;
const detached = @import("../detached_proof.zig");
const ConsensusProof = detached.ConsensusProof;
const public_len = @sizeOf(roots.PqPublicKey);
pub const Witness = [public_len + @sizeOf(roots.PqSignature)]u8;
pub const witness_text_len = proof_text.Encoder.calcSize(@sizeOf(Witness));

// Direct RPCs carry canonical text. Keep binary projections and staged
// pages fixed-width, and avoid encoding a decimal array per signature.
const proof_text = std.base64.standard_no_pad;

// A version-tolerant outer record must not make a proof or verifier
// ambiguous. Preserve the caller's allocation policy and token limits.
fn proofOptions(options: std.json.ParseOptions) std.json.ParseOptions {
    var strict = options;
    strict.ignore_unknown_fields = false;
    strict.duplicate_field_behavior = .@"error";
    return strict;
}

const JsonText = struct {
    text: []const u8,

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !JsonText {
        if (try source.peekNextTokenType() != .string) return error.UnexpectedToken;
        return .{ .text = try std.json.innerParse([]const u8, a, source, options) };
    }

    fn decode(self: JsonText, comptime size: usize) ![size]u8 {
        var canonical: [proof_text.Encoder.calcSize(size)]u8 = undefined;
        if (self.text.len != canonical.len) return error.LengthMismatch;
        var raw: [size]u8 = undefined;
        proof_text.Decoder.decode(&raw, self.text) catch return error.UnexpectedToken;
        if (!std.mem.eql(u8, self.text, proof_text.Encoder.encode(&canonical, &raw))) return error.UnexpectedToken;
        return raw;
    }
};

pub const StatementPin = struct {
    classical: [32]u8,
    pq_id: [32]u8,

    pub const wire_len = 64;

    pub fn jsonStringify(self: StatementPin, writer: anytype) !void {
        var classical: [proof_text.Encoder.calcSize(32)]u8 = undefined;
        var pq_id: [proof_text.Encoder.calcSize(32)]u8 = undefined;
        try writer.write(.{
            .classical = proof_text.Encoder.encode(&classical, &self.classical),
            .pq_id = proof_text.Encoder.encode(&pq_id, &self.pq_id),
        });
    }

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !StatementPin {
        const fields = try std.json.innerParse(struct { classical: JsonText, pq_id: JsonText }, a, source, proofOptions(options));
        const pin = StatementPin{ .classical = try fields.classical.decode(32), .pq_id = try fields.pq_id.decode(32) };
        if (!pin.complete()) return error.UnexpectedToken;
        return pin;
    }

    pub fn complete(self: StatementPin) bool {
        return !std.mem.allEqual(u8, &self.classical, 0) and !std.mem.allEqual(u8, &self.pq_id, 0);
    }

    pub fn write(self: StatementPin, out: *[wire_len]u8) void {
        out[0..32].* = self.classical;
        out[32..64].* = self.pq_id;
    }

    pub fn read(bytes: *const [wire_len]u8) StatementPin {
        return .{ .classical = bytes[0..32].*, .pq_id = bytes[32..64].* };
    }
};

pub const StatementSigner = struct {
    root: roots.State,
    pq: roots.PqIdentity,

    /// Loading never creates a new root or enrolls a verifier on a read.
    pub fn load(a: std.mem.Allocator, io: std.Io, dir: []const u8) !StatementSigner {
        var root = try roots.load(a, io, dir);
        defer std.crypto.secureZero(u8, &root.seed);
        var pq = (try roots.loadPqIdentity(a, io, dir, root.root_incarnation)) orelse return error.StatementStoreRootEnrollmentRequired;
        defer std.crypto.secureZero(u8, &pq.seed);
        return .{ .root = root, .pq = pq };
    }

    pub fn deinit(self: *StatementSigner) void {
        std.crypto.secureZero(u8, &self.root.seed);
        std.crypto.secureZero(u8, &self.pq.seed);
    }

    pub fn pin(self: *const StatementSigner) StatementPin {
        return .{ .classical = self.root.public_key, .pq_id = self.pq.key_id };
    }

    pub fn fixture(root: roots.State) !StatementSigner {
        if (!@import("builtin").is_test) @compileError("only statement fixtures may derive test signing keys");
        return .{ .root = root, .pq = try @import("../consensus_proof_fixture.zig").signer(root) };
    }
};

pub const Seal = struct {
    classical: [64]u8,
    digest: [32]u8,
    witness: ?Witness = null,

    pub const compact_len = 96;

    pub fn jsonStringify(self: *const Seal, writer: anytype) !void {
        var encoded_signature: [proof_text.Encoder.calcSize(64)]u8 = undefined;
        var encoded_digest: [proof_text.Encoder.calcSize(32)]u8 = undefined;
        try writer.beginObject();
        try writer.objectField("classical");
        try writer.write(proof_text.Encoder.encode(&encoded_signature, &self.classical));
        try writer.objectField("digest");
        try writer.write(proof_text.Encoder.encode(&encoded_digest, &self.digest));
        if (self.witness) |*raw| {
            var encoded: [witness_text_len]u8 = undefined;
            try writer.objectField("witness");
            try writer.write(proof_text.Encoder.encode(&encoded, raw));
        }
        try writer.endObject();
    }

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !Seal {
        const fields = try std.json.innerParse(struct {
            classical: JsonText,
            digest: JsonText,
            witness: ?JsonText = null,
        }, a, source, proofOptions(options));
        var result: Seal = .{ .classical = try fields.classical.decode(64), .digest = try fields.digest.decode(32) };
        if (fields.witness) |evidence| {
            const witness = try evidence.decode(@sizeOf(Witness));
            result.attach(&witness) catch return error.UnexpectedToken;
        }
        return result;
    }

    fn commitment(classical: *const [64]u8, witness: *const Witness) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/statement/evidence/v1");
        hash.update(classical);
        hash.update(witness);
        return hash.finalResult();
    }

    fn checkFamily(comptime family: detached.Family) void {
        switch (family) {
            .statement_owner, .statement_copy, .statement_freeze, .statement_ack => {},
            else => @compileError("expected a statement proof family"),
        }
    }

    pub fn issue(comptime family: detached.Family, signer: *const StatementSigner, payload: [32]u8) !Seal {
        comptime checkFamily(family);
        const proof = try ConsensusProof.sign(family, signer.root, &signer.pq, payload);
        var bytes: Witness = undefined;
        try proof_text.Decoder.decode(bytes[0..public_len], &proof.public);
        bytes[public_len..].* = try detached.decodeSignature(&proof.mldsa87);
        return .{ .classical = proof.signature, .digest = commitment(&proof.signature, &bytes), .witness = bytes };
    }

    pub fn compact(self: *const Seal) Seal {
        return .{ .classical = self.classical, .digest = self.digest };
    }

    pub fn attach(self: *Seal, witness: *const Witness) !void {
        if (self.witness != null or !std.meta.eql(self.digest, commitment(&self.classical, witness)))
            return error.InvalidTimelineOwner;
        self.witness = witness.*;
    }

    pub fn requireWitness(self: *const Seal) !*const Witness {
        const witness = if (self.witness) |*present| present else return error.InvalidTimelineOwner;
        if (!std.meta.eql(self.digest, commitment(&self.classical, witness))) return error.InvalidTimelineOwner;
        return witness;
    }

    pub fn verify(self: *const Seal, comptime family: detached.Family, key: StatementPin, payload: [32]u8) !void {
        comptime checkFamily(family);
        if (!key.complete()) return error.InvalidTimelineOwner;
        const bytes = try self.requireWitness();
        var proof: ConsensusProof = .{
            .signature = self.classical,
            .public = undefined,
            .mldsa87 = detached.encodeSignature(bytes[public_len..]),
        };
        _ = proof_text.Encoder.encode(&proof.public, bytes[0..public_len]);
        if (!std.meta.eql(key.pq_id, try proof.keyId())) return error.InvalidTimelineOwner;
        try proof.verify(family, key.classical, payload);
    }

    /// Structurally complete only. Useful for encoding limits without
    /// generating thousands of real proofs. It cannot verify.
    pub fn fixture(fill: u8) Seal {
        if (!@import("builtin").is_test) @compileError("only for wire fixtures");
        const classical: [64]u8 = @splat(fill);
        const bytes: Witness = @splat('A');
        return .{ .classical = classical, .digest = commitment(&classical, &bytes), .witness = bytes };
    }
};
