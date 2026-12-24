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

fn startHash(manifest: []const u8) !Sha256 {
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
