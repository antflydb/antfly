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

//! Root possession is not enrollment or placement authority. Metadata callers
//! must independently verify the current enrolled root, reporter and replica.
const std = @import("std");
const enrollment = @import("store_root_enrollment.zig");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const Sha384 = std.crypto.hash.sha2.Sha384;
const base64 = std.base64.standard_no_pad;
const EncodedPqSignature = [base64.Encoder.calcSize(@sizeOf(signing.PqSignature))]u8;

/// Separate signature domains prevent one lifecycle operation from borrowing
/// another operation's physical-root receipt. The domain is never wire input.
pub fn Proof(comptime domain: []const u8) type {
    return struct {
        const pq_context = domain ++ "/mldsa87/v1";

        identity: enrollment.Identity,
        reporter_incarnation: u64,
        replica_id: u64,
        root_generation: u64,
        signature: [64]u8,
        mldsa87: ?EncodedPqSignature = null,

        pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
            return std.mem.eql(u8, field, "mldsa87") and self.mldsa87 == null;
        }

        pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
            try enrollment.writeFields(self, writer);
        }

        fn hashReceipt(self: *const @This(), hash: anytype, logical_digest: [32]u8) void {
            hash.update(&logical_digest);
            var bytes: [8]u8 = undefined;
            for ([_]u64{ self.reporter_incarnation, self.replica_id, self.root_generation }) |value| {
                std.mem.writeInt(u64, &bytes, value, .little);
                hash.update(&bytes);
            }
        }

        fn message(self: @This(), logical_digest: [32]u8) ![32]u8 {
            if (self.reporter_incarnation == 0 or self.replica_id == 0 or self.root_generation == 0)
                return error.InvalidGenerationPublication;
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update(domain);
            hash.update(&(try self.identity.digest()));
            self.hashReceipt(&hash, logical_digest);
            var result: [32]u8 = undefined;
            hash.final(&result);
            return result;
        }

        pub fn sign(self: @This(), root: signing.State, logical_digest: [32]u8) !@This() {
            if (root.root_incarnation != self.identity.root_incarnation or
                !std.mem.eql(u8, &root.public_key, &self.identity.public_key)) return error.InvalidGenerationPublication;
            var result = self;
            result.signature = try root.sign(&(try self.message(logical_digest)));
            result.mldsa87 = null;
            return result;
        }

        pub fn verify(self: @This(), logical_digest: [32]u8) !void {
            signing.verify(self.identity.public_key, &(try self.message(logical_digest)), self.signature) catch
                return error.InvalidGenerationPublication;
        }

        fn pqMessage(self: *const @This(), logical_digest: [32]u8, key_id: [32]u8) ![Sha384.digest_length]u8 {
            if (self.identity.pq_key_id != null) return error.InvalidGenerationPublication;
            var hash = Sha384.init(.{});
            hash.update(pq_context ++ "\x00");
            hash.update(&self.identity.metadata_incarnation);
            var ids: [32]u8 = undefined;
            std.mem.writeInt(u64, ids[0..8], self.identity.node_id, .little);
            std.mem.writeInt(u64, ids[8..16], self.identity.store_id, .little);
            std.mem.writeInt(u128, ids[16..32], self.identity.root_incarnation, .little);
            hash.update(&ids);
            hash.update(&self.identity.public_key);
            hash.update(&key_id);
            self.hashReceipt(&hash, logical_digest);
            hash.update(&self.signature);
            return hash.finalResult();
        }

        pub fn countersign(self: *@This(), root: *const signing.PqIdentity, logical_digest: [32]u8) !void {
            if (root.root_incarnation != self.identity.root_incarnation) return error.InvalidGenerationPublication;
            try self.verify(logical_digest);
            const signature = try root.sign(&(try self.pqMessage(logical_digest, root.key_id)), pq_context);
            var encoded: EncodedPqSignature = undefined;
            _ = base64.Encoder.encode(&encoded, &signature);
            self.mldsa87 = encoded;
        }

        /// Use the key from metadata enrollment for the exact physical root.
        pub fn verifyPq(self: *const @This(), public: *const signing.PqPublicKey, logical_digest: [32]u8) !void {
            try self.verify(logical_digest);
            const encoded = &(self.mldsa87 orelse return error.InvalidGenerationPublication);
            var signature: signing.PqSignature = undefined;
            base64.Decoder.decode(&signature, encoded) catch return error.InvalidGenerationPublication;
            var canonical: EncodedPqSignature = undefined;
            if (!std.mem.eql(u8, encoded, base64.Encoder.encode(&canonical, &signature))) return error.InvalidGenerationPublication;
            signing.verifyPq(public, &(try self.pqMessage(logical_digest, signing.pqKeyId(public))), pq_context, &signature) catch
                return error.InvalidGenerationPublication;
        }
    };
}
