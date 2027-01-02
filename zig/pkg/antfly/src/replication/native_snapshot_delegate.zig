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

//! Control-plane delegate for native-authoritative shard snapshots. Capture
//! returns an opaque compiled-owner handle retaining its owner lease. Install
//! prepares both native state and its replicated projection from one checkpoint
//! extraction before acknowledging the shared apply boundary.
const std = @import("std");
pub const snapshot_magic = "AFDS";
pub const native_version: u8 = 4;
pub const witness_scope = "antfly/data-raft/apply-snapshot-witness/v1";

/// Routing only. The compiled installer validates the complete envelope and
/// native proof; a version tag grants no authority by itself.
pub fn isNative(encoded: []const u8) bool {
    return encoded.len >= snapshot_magic.len + 1 and
        std.mem.eql(u8, encoded[0..snapshot_magic.len], snapshot_magic) and encoded[snapshot_magic.len] == native_version;
}

/// Raft and QuePaxa dispatch the same storage image. AFDS versions before
/// the native envelope still belong to the projection decoder. Once the
/// encrypted magic is present, an incomplete or unsupported cipher header
/// must never fall through to that decoder.
pub const Image = enum {
    projection,
    native,
    protected_native,

    /// Compare the storage header against an independent witness, peer grant
    /// or bootstrap policy. Malformed protected headers match neither mode.
    /// This only dispatches the image. Its storage owner must authenticate it.
    pub fn matchesProtection(prefix: []const u8, required: bool) bool {
        const image = classify(prefix) catch return false;
        return (image == .protected_native) == required;
    }

    /// The same native transfer can travel in a QuePaxa checkpoint or a
    /// return bundle. Its authenticated owner will still have to open it.
    pub fn nativeForManifest(manifest: []const u8) Image {
        const record = @import("antfly_local_sources").common_secret_record;
        const view = record.decode(manifest) catch return .native;
        return if (std.mem.eql(u8, view.identity.scope, witness_scope)) .protected_native else .native;
    }

    pub fn requireNative(protected: bool, manifest: []const u8, prefix: []const u8) !void {
        const required: Image = if (protected) .protected_native else .native;
        if (nativeForManifest(manifest) != required) return error.InvalidApplicationSnapshot;
        if (@import("return_image.zig").Transfer.framed(prefix)) return error.InvalidApplicationSnapshot;
        const actual = classify(prefix) catch return error.InvalidApplicationSnapshot;
        if (actual != required) return error.InvalidApplicationSnapshot;
    }

    pub fn classify(prefix: []const u8) !Image {
        const encrypted = @import("antfly_local_sources").storage_encrypted_backup;
        // Even a partial transfer prefix can never enter a clear route.
        // The WAL owner verifies the complete frame before persistence.
        if (@import("return_image.zig").Transfer.framed(prefix)) return .protected_native;
        if (isNative(prefix)) return .native;
        if (!std.mem.startsWith(u8, prefix, encrypted.magic)) return .projection;
        _ = try encrypted.declaredCipher(prefix);
        return .protected_native;
    }
};

/// Enrollment belongs to the application, independently of the local
/// WAL key. A single host policy binds ordinary data groups to their
/// projection owner, while catalog groups and managed cohorts use their
/// own protocols. Returned groups require their stronger plan binding.
pub const DirectoryVerifier = struct {
    ptr: *anyopaque,
    metadata: ?u64,
    verify: *const fn (*anyopaque, u64, u64, u64, u64, []const u8, *std.Io.Reader) anyerror!void,

    pub fn init(store: anytype, metadata: ?u64) DirectoryVerifier {
        const Adapter = struct {
            fn run(ptr: *anyopaque, group: u64, index: u64, term: u64, size: u64, manifest: []const u8, input: *std.Io.Reader) !void {
                const owner: @TypeOf(store) = @ptrCast(@alignCast(ptr));
                try owner.verifyDirectoryCheckpoint(group, index, term, size, manifest, input);
            }
        };
        return .{ .ptr = store, .metadata = metadata, .verify = Adapter.run };
    }

    pub fn bind(self: DirectoryVerifier, group: u64) ?Bound {
        if (self.metadata == group) return null;
        return .{ .owner = self, .group = group };
    }

    pub const Bound = struct {
        owner: DirectoryVerifier,
        group: u64,

        pub fn verifyDirectoryCheckpoint(self: Bound, id: anytype, len: u64, manifest: []const u8, input: *std.Io.Reader) !void {
            if (self.group == 0 or id.index == 0 or id.term == 0 or len == 0 or
                Image.nativeForManifest(manifest) != .protected_native) return error.InvalidSnapshot;
            try self.owner.verify(self.owner.ptr, self.group, id.index, id.term, len, manifest, input);
        }
    };
};

pub const Delegate = struct {
    ptr: *anyopaque,
    capture: *const fn (*anyopaque, u64, u64) anyerror!*anyopaque,
    install: *const fn (*anyopaque, std.mem.Allocator, *anyopaque, u64, u64, []const u8) anyerror!void,
    install_quepaxa: ?*const fn (*anyopaque, std.mem.Allocator, *anyopaque, u64, u64, []const u8) anyerror!void = null,
};
