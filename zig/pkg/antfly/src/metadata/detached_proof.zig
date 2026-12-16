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

//! Detached root countersignatures. Only the transcript and enrollment
//! lookup belong to the calling adapter. Domains are registered here, never supplied by the wire.
const std = @import("std");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;

const base64 = std.base64.standard_no_pad;
pub const EncodedSignature = [base64.Encoder.calcSize(@sizeOf(signing.PqSignature))]u8;

pub fn encodeSignature(signature: *const signing.PqSignature) EncodedSignature {
    var encoded: EncodedSignature = undefined;
    _ = base64.Encoder.encode(&encoded, signature);
    return encoded;
}

pub fn decodeSignature(encoded: *const EncodedSignature) !signing.PqSignature {
    var raw: signing.PqSignature = undefined;
    base64.Decoder.decode(&raw, encoded) catch return error.Forbidden;
    if (!std.mem.eql(u8, encoded, &encodeSignature(&raw))) return error.Forbidden;
    return raw;
}

pub const Family = enum {
    install,
    offer,
    read,
    cohort,
    fk_ack,
    fk_page,
    boot,
    binding,
    cdc,
    restore,
    initial_child,
    cutover,
    selection,
    cancellation,
    native_proof,
    native_mount,
    native_retirement_support,
    native_retirement_applied,
    native_restore_completion,
    native_canceled_drain,
    native_retirement_drain,

    pub fn domain(self: Family) []const u8 {
        return switch (self) {
            .native_proof => "antfly/native-primary-readiness/receipt/v1",
            .native_mount => "antfly/native-primary-readiness/mount/v1",
            .native_retirement_support => "antfly/native-primary-retirement/support/v1",
            .native_retirement_applied => "antfly/native-primary-retirement/applied/v1",
            .native_restore_completion => "antfly/native-primary-restore/completion/v1",
            .native_canceled_drain => "antfly/native-primary-canceled-restore/drained-v1",
            .native_retirement_drain => "antfly/native-primary-retirement/drain/v1",
            .install => "antfly/managed-table/accepted-install",
            .offer => "antfly/managed-table/file-reservation-offer",
            .read => "antfly/managed-table/catalog-read",
            .cohort => "antfly/managed-table/initial-cohort",
            .fk_ack => "antfly/initial-fk-retirement-ack",
            .fk_page => "antfly/initial-fk-retirement-page",
            .boot => "antfly/sql-relation-boot",
            .binding => "antfly/sql-relation-native-durable-binding",
            .cdc => "antfly/cdc-source-initialization-ready",
            .restore => "antfly/native-restore-acceptance",
            .initial_child => "antfly/initial-child-root-receipt/v1",
            .cutover => "antfly/managed-table/rotation-cutover/v2",
            .selection => "antfly/managed-table/rotation-selection/v2",
            .cancellation => "antfly/managed-table/rotation-cancellation/v2",
        };
    }

    pub fn context(self: Family) []const u8 {
        return switch (self) {
            .native_proof, .native_mount, .native_retirement_support, .native_retirement_applied, .native_restore_completion, .native_canceled_drain, .native_retirement_drain => self.domain(),
            inline else => |family| comptime family.domain() ++ "/mldsa87/v1",
        };
    }

    pub fn signRaw(self: Family, root: *const signing.PqIdentity, message: []const u8) !signing.PqSignature {
        return root.sign(message, self.context());
    }

    pub fn sign(self: Family, root: *const signing.PqIdentity, message: []const u8) !EncodedSignature {
        return encodeSignature(&try self.signRaw(root, message));
    }

    pub fn verifyRaw(self: Family, public: *const signing.PqPublicKey, message: []const u8, raw: *const signing.PqSignature) !void {
        signing.verifyPq(public, message, self.context(), raw) catch return error.Forbidden;
    }

    pub fn verify(self: Family, public: *const signing.PqPublicKey, message: []const u8, encoded: *const EncodedSignature) !void {
        try self.verifyRaw(public, message, &try decodeSignature(encoded));
    }
};

test "detached proof families preserve wire domains and reject substitution" {
    const public = (try signing.MLDSA87.KeyPair.generateDeterministic(@splat(51))).public_key.toBytes();
    const pq: signing.PqIdentity = .{ .seed = @splat(51), .root_incarnation = 5, .key_id = signing.pqKeyId(&public) };
    const families = comptime std.meta.tags(Family).*;
    inline for (families, 0..) |family, i| {
        const encoded = try family.sign(&pq, "receipt");
        try family.verify(&public, "receipt", &encoded);
        try std.testing.expectError(error.Forbidden, families[(i + 1) % families.len].verify(&public, "receipt", &encoded));
        var malformed = encoded;
        malformed[0] = '!';
        try std.testing.expectError(error.Forbidden, decodeSignature(&malformed));
    }
}
