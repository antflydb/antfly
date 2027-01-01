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

//! Public evidence owned by the file or generation that supplied it. A
//! wrapping key can change while a logical checkpoint remains identical.
//! Never include these receipts in the checkpoint or replication protocol.
const std = @import("std");
const local = @import("antfly_local_sources");
const record = local.common_secret_record;
const Dependency = record.KeyDependency;
const max_id = local.common_secret_contract.max_identity_bytes;

/// The durable seed and Raft file formats both bind a SHA-256 member as
/// lowercase hex. Copy the opaque provider ID once, before the opener frees
/// its header. Reconstruct all borrowed slices from the current owner, even
/// if it has moved. No key bytes, allocator or keyring path are retained.
pub fn Envelope(comptime role: Dependency.Role, comptime binding: fn (*const [64]u8) record.Identity) type {
    return struct {
        const Self = @This();

        member: [64]u8,
        cipher: record.Cipher,
        id: [max_id]u8 = @splat(0),
        len: usize,

        /// Only an authenticated open or the creator of the sealed bytes
        /// may register a dependency. A parsed header alone is insufficient.
        pub fn authenticated(value: Dependency) !Self {
            if (value.identity.key.len != 64 or value.key_id.len == 0 or value.key_id.len > max_id)
                return error.InvalidRetainedEnvelope;
            var result: Self = .{
                .member = value.identity.key[0..64].*,
                .cipher = value.cipher,
                .len = value.key_id.len,
            };
            const expected = binding(&result.member);
            if (expected.revision != value.identity.revision or !std.mem.eql(u8, expected.scope, value.identity.scope))
                return error.InvalidRetainedEnvelope;
            @memcpy(result.id[0..result.len], value.key_id);
            return result;
        }

        pub fn dependency(self: *const Self) Dependency {
            return .{ .identity = binding(&self.member), .key_id = self.id[0..self.len], .cipher = self.cipher };
        }

        pub fn descriptor(self: *const Self) Dependency.Descriptor {
            return self.dependency().describe(role);
        }
    };
}

pub const SnapshotEnvelope = Envelope(.raft_snapshot, local.storage_raft_snapshot_cipher.fileIdentity);

/// The selected catalog and any concurrent sends hold references to the
/// same authenticated file. Unlink or rewrap at the old pathname must not
/// change either the bytes a transfer sees or its key dependency.
pub const SnapshotFile = struct {
    a: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    envelope: ?SnapshotEnvelope,
    refs: std.atomic.Value(usize) = .init(1),

    /// Take ownership of the open handle only on success. Plaintext
    /// generations carry no envelope and share the same file lifetime.
    pub fn verified(a: std.mem.Allocator, io: std.Io, file: std.Io.File, envelope: ?SnapshotEnvelope) !*SnapshotFile {
        const result = try a.create(SnapshotFile);
        result.* = .{ .a = a, .io = io, .file = file, .envelope = envelope };
        return result;
    }

    pub fn retain(self: *SnapshotFile) *SnapshotFile {
        const prior = self.refs.fetchAdd(1, .monotonic);
        std.debug.assert(prior > 0);
        return self;
    }

    pub fn release(self: *SnapshotFile) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        self.file.close(self.io);
        self.a.destroy(self);
    }
};

/// Standby seeds can have different providers even within one generation.
/// Keep the hash of the sealed bytes and the generation-bound member
/// together. Rewrapping preserves the stream ID but changes this hash.
pub fn Seed(comptime scope: []const u8) type {
    return struct {
        const Self = @This();
        const Binding = Envelope(.backup_stream, identity);

        envelope: Binding,
        sha256: [32]u8,

        pub fn identity(member: *const [64]u8) record.Identity {
            return .{ .scope = scope, .key = member, .revision = 1 };
        }

        pub fn verified(member: *const [64]u8, digest: [32]u8, archive: local.storage_encrypted_backup.Verification) !Self {
            return .{
                .envelope = try Binding.authenticated(try archive.verifiedFor(identity(member))),
                .sha256 = digest,
            };
        }

        pub fn require(self: *const Self, generation: []const u8, digest: []const u8) !void {
            if (!std.mem.eql(u8, &self.envelope.member, &local.common_backup_files.authSeedMember(generation)))
                return error.InvalidSeedGeneration;
            if (!std.mem.eql(u8, &std.fmt.bytesToHex(self.sha256, .lower), digest))
                return error.SeedLogicalDigestMismatch;
        }
    };
}

/// The storage owner knows a transfer exists before the receiving authority
/// can authenticate its nested envelopes. Keep these identities distinct from
/// key descriptors. Even a complete download blocks retirement until verified
/// or durably removed. A sparse file has no trustworthy contiguous prefix.
pub const PendingTransfer = struct {
    source: enum { raft_native, raft_cohort, quepaxa },
    image_id: [32]u8,
    total: u64,
    confirmed: ?u64,

    pub fn contiguous(image_id: [32]u8, total: u64, offset: u64, available: u64) !PendingTransfer {
        if (offset == 0 or offset > total or offset > available) return error.InvalidApplicationSnapshot;
        return .{ .source = .quepaxa, .image_id = image_id, .total = total, .confirmed = offset };
    }

    /// The donor can pin a file and advertise its trailer, but only a
    /// receiver authenticating the package can confirm the complete image.
    pub fn offered(image_id: [32]u8, total: u64) PendingTransfer {
        return .{ .source = .quepaxa, .image_id = image_id, .total = total, .confirmed = null };
    }

    pub fn sparse(image_id: [32]u8, total: u64, cohort: bool) PendingTransfer {
        return .{ .source = if (cohort) .raft_cohort else .raft_native, .image_id = image_id, .total = total, .confirmed = null };
    }
};

test "retained public envelope keeps an opaque ID after its opener is freed" {
    const Example = Seed("antfly/test/seed/v1");
    const member = local.common_backup_files.authSeedMember("generation-17");
    const receipt = captured: {
        var id = "ring/eu:key-7".*;
        const value = try Example.Binding.authenticated(.{
            .identity = Example.identity(&member),
            .key_id = &id,
            .cipher = .aes256_gcm,
        });
        @memset(&id, 0);
        break :captured value;
    };
    const descriptor = receipt.descriptor();
    try std.testing.expectEqualStrings("ring/eu:key-7", descriptor.key_reference);
    try std.testing.expectEqualStrings(&member, descriptor.member);
    try std.testing.expectEqual(.restore_and_read, descriptor.recovery);
    try std.testing.expect(descriptor.key_version == null);
    try std.testing.expectError(error.InvalidRetainedEnvelope, Example.Binding.authenticated(.{
        .identity = .{ .scope = "other", .key = &member, .revision = 1 },
        .key_id = "k",
        .cipher = .aes256_gcm,
    }));
}

test "incomplete transfer enrollment never infers progress from a sparse allocation" {
    const tag: [32]u8 = @splat(8);
    const cohort = PendingTransfer.sparse(tag, 4096, true);
    try std.testing.expectEqual(.raft_cohort, cohort.source);
    try std.testing.expect(cohort.confirmed == null);
    try std.testing.expectError(error.InvalidApplicationSnapshot, PendingTransfer.contiguous(tag, 4096, 0, 0));
    try std.testing.expectError(error.InvalidApplicationSnapshot, PendingTransfer.contiguous(tag, 4096, 8192, 8192));
    try std.testing.expectError(error.InvalidApplicationSnapshot, PendingTransfer.contiguous(tag, 4096, 4096, 2048));
    const spool = try PendingTransfer.contiguous(tag, 4096, 1024, 2048);
    try std.testing.expectEqual(@as(u64, 1024), spool.confirmed.?);
}
