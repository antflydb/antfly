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

//! The snapshot payload and its application provenance form one signed image.
const std = @import("std");
const checkpoint_storage = @import("replication_checkpoint");
const Sha256 = std.crypto.hash.sha2.Sha256;
pub const max_manifest_bytes = checkpoint_storage.Artifact.max_application_manifest_bytes;
/// Live capture is bounded. The receiving voter adds ordered replay and
/// origin controls. Later compactions use the streaming checkpoint path.
pub const max_source_snapshot_bytes = 32 * 1024 * 1024;
pub const max_staged_snapshot_bytes = max_source_snapshot_bytes + 8 * 1024 * 1024;

pub const Image = struct {
    bytes: []const u8,
    manifest: []const u8 = &.{},

    pub fn len(self: Image) u64 {
        return self.bytes.len;
    }

    pub fn writeTo(self: Image, writer: *std.Io.Writer) !void {
        try writer.writeAll(self.bytes);
    }

    pub fn applicationManifest(self: Image) []const u8 {
        return self.manifest;
    }

    pub fn digest(self: Image) ![32]u8 {
        var hashing = try startHash(self.manifest);
        hashing.update(self.bytes);
        return hashing.finalResult();
    }
};

/// Raft sends one byte slice. The application payload and the sealed
/// materialization witness must both cross that boundary. The signed
/// directory transfer covers the entire frame. Disk still stores the
/// witness in the snapshot envelope, never in a second sidecar.
pub const Transfer = struct {
    pub const magic = "AFRDI1\x00\x00";
    const header_len = magic.len + @sizeOf(u32);

    pub fn size(body_len: u64, manifest: u64) !usize {
        if (manifest == 0 or manifest > max_manifest_bytes or body_len == 0)
            return error.InvalidSnapshot;
        const length = try std.math.add(u64, header_len + manifest, body_len);
        return std.math.cast(usize, length) orelse error.SnapshotPayloadTooLarge;
    }

    /// Leave the final payload region ready to decrypt directly into place.
    pub fn payload(bytes: []u8, n: usize) ![]u8 {
        if (n == 0 or n > max_manifest_bytes or bytes.len <= header_len + n)
            return error.InvalidSnapshot;
        @memcpy(bytes[0..magic.len], magic);
        std.mem.writeInt(u32, bytes[magic.len..][0..4], @intCast(n), .little);
        return bytes[header_len + n ..];
    }

    pub fn finish(bytes: []u8, manifest: []const u8) !void {
        const image = try decode(bytes);
        if (manifest.len != image.manifest.len) return error.SnapshotPayloadIdentityConflict;
        @memcpy(bytes[header_len..][0..manifest.len], manifest);
    }

    pub fn framed(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, magic);
    }

    pub fn decode(bytes: []const u8) !Image {
        if (bytes.len <= header_len or !framed(bytes)) return error.InvalidSnapshot;
        const n = std.mem.readInt(u32, bytes[magic.len..][0..4], .little);
        if (n == 0 or n > max_manifest_bytes or n >= bytes.len - header_len) return error.InvalidSnapshot;
        return .{ .manifest = bytes[header_len..][0..n], .bytes = bytes[header_len + n ..] };
    }
};

pub fn digestMaterialization(image: checkpoint_storage.Materialization) ![32]u8 {
    return switch (image) {
        .bytes => |bytes| (Image{ .bytes = bytes }).digest(),
        .artifact => |artifact| blk: {
            var writer: std.Io.Writer.Hashing(Sha256) = .init(&.{});
            writer.hasher = try startHash(artifact.applicationManifest());
            try artifact.writeTo(&writer.writer);
            try writer.writer.flush();
            break :blk writer.hasher.finalResult();
        },
    };
}

pub fn startHash(manifest: []const u8) !Sha256 {
    if (manifest.len > max_manifest_bytes) return error.HandoffSnapshotTooLarge;
    var hashing = Sha256.init(.{});
    // Preserve the authorized digest of every manifest-free return image.
    if (manifest.len != 0) {
        hashing.update("Antfly QuePaxa return snapshot with application manifest v2");
        var size: [8]u8 = undefined;
        std.mem.writeInt(u64, &size, @intCast(manifest.len), .little);
        hashing.update(&size);
        hashing.update(manifest);
    }
    return hashing;
}
