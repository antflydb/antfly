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

//! Heap-stable node-local key provider and owner for a physical directory.
const std = @import("std");
const envelope = @import("directory_key.zig");
const Keyring = @import("secret_keyring.zig").Keyring;

pub const Options = struct {
    owner: []const u8,
    keyring_path: []const u8,
    wrapping_key_id: ?[]const u8 = null,
    index_format: envelope.IndexFormat = .primary,
};

pub const Mount = struct {
    executor: std.Io.Threaded,
    keyring: Keyring,
    owner: []u8,
    index_format: envelope.IndexFormat,

    /// Journals and their materialized projections share the resolved
    /// wrapping policy. The caller still controls whether a missing store
    /// may be created and supplies the physical owner's own identity.
    pub fn initReplica(alloc: std.mem.Allocator, binding: anytype) !*Mount {
        return init(alloc, .{
            .owner = binding.owner,
            .keyring_path = binding.keyring_path,
            .wrapping_key_id = binding.wrapping_key_id,
        });
    }

    pub fn init(alloc: std.mem.Allocator, options: Options) !*Mount {
        try @import("secret_contract.zig").validateName(options.owner);
        if (options.keyring_path.len == 0 or std.mem.indexOfScalar(u8, options.keyring_path, 0) != null) return error.InvalidArgument;
        const self = try alloc.create(Mount);
        errdefer alloc.destroy(self);
        self.index_format = options.index_format;
        self.owner = try alloc.dupe(u8, options.owner);
        errdefer alloc.free(self.owner);
        self.executor = .init(alloc, .{});
        errdefer self.executor.deinit();
        const path = try Keyring.ownPath(alloc, self.executor.io(), options.keyring_path);
        errdefer alloc.free(path);
        const wrapping_key_id = if (options.wrapping_key_id) |id| key: {
            try @import("secret_contract.zig").validateName(id);
            break :key try alloc.dupe(u8, id);
        } else null;
        self.keyring = .{ .alloc = alloc, .io = self.executor.io(), .path = path, .wrapping_key_id = wrapping_key_id };
        return self;
    }

    pub fn deinit(self: *Mount) void {
        const alloc = self.keyring.alloc;
        self.executor.deinit();
        alloc.free(self.keyring.path);
        if (self.keyring.wrapping_key_id) |id| alloc.free(id);
        alloc.free(self.owner);
        alloc.destroy(self);
    }

    pub fn root(self: *Mount) envelope.Managed {
        return .{
            .io = self.keyring.io,
            .provider = self.keyring.provider(),
            .owner = self.owner,
            .index_format = self.index_format,
            .minimum_index_format = self.index_format,
        };
    }

    /// The catalog supplies a stable numeric ID. Renames keep that identity.
    pub fn table(self: *Mount, table_id: u64, output: *[64]u8) envelope.Managed {
        output.* = tableOwner(self.owner, table_id);
        var managed = self.root();
        managed.owner = output;
        return managed;
    }
};

/// The CLI must bind a stopped named primary to the same independent
/// catalog identity as a live mount, including after a table rename.
pub fn tableOwner(root_owner: []const u8, table_id: u64) [64]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/embedded/directory-table-owner/v1\x00");
    hash.update(root_owner);
    var id: [8]u8 = undefined;
    std.mem.writeInt(u64, &id, table_id, .little);
    hash.update(&id);
    return std.fmt.bytesToHex(hash.finalResult(), .lower);
}

test "embedded table owner remains stable for offline rewrap and envelope verification" {
    const expected = "feb880b52f0d6feb9d2ebe1415746dbb83a23e0a6e338e3edd57fff2c137bea6";
    try std.testing.expectEqualStrings(expected, &tableOwner("cutover", 2));
    try std.testing.expect(!std.mem.eql(u8, expected, &tableOwner("cutover", 3)));
    try std.testing.expect(!std.mem.eql(u8, expected, &tableOwner("different", 2)));
}
