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

//! Mounted bootstrap keyring. Reloaded per operation so atomic file replacement
//! can rotate the active wrapping key while retaining previous decrypt keys.
const std = @import("std");
const record = @import("secret_record.zig");
const contract = @import("secret_contract.zig");
const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;

const kms = @import("antfly_credentials").kms;
pub const Keyring = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    const Entry = struct {
        id: []const u8,
        key: ?[]const u8 = null,
        aws_kms: ?kms.Options = null,
    };
    const Config = struct { active: []const u8, keys: []const Entry };

    pub fn validate(self: *Keyring) !void {
        var loaded = try self.load(null);
        loaded.deinit(self.alloc);
    }

    pub fn activeIdAlloc(self: *Keyring, alloc: std.mem.Allocator) ![]u8 {
        var loaded = try self.load(null);
        defer loaded.deinit(self.alloc);
        return alloc.dupe(u8, loaded.entry.id);
    }

    pub fn provider(self: *Keyring) record.KeyProvider {
        return .{ .ptr = self, .vtable = &.{ .wrap = wrap, .unwrap = unwrap } };
    }
    const Loaded = struct {
        raw: []u8,
        parsed: std.json.Parsed(Config),
        entry: Entry = undefined,

        fn deinit(self: *Loaded, alloc: std.mem.Allocator) void {
            for (self.parsed.value.keys) |item| if (item.key) |key| std.crypto.secureZero(u8, @constCast(key));
            self.parsed.deinit();
            std.crypto.secureZero(u8, self.raw);
            alloc.free(self.raw);
        }
    };
    fn load(self: *Keyring, requested: ?[]const u8) !Loaded {
        const raw = std.Io.Dir.cwd().readFileAlloc(self.io, self.path, self.alloc, .limited(64 * 1024)) catch return error.Unavailable;
        const parsed = std.json.parseFromSlice(Config, self.alloc, raw, .{ .allocate = .alloc_if_needed }) catch {
            std.crypto.secureZero(u8, raw);
            self.alloc.free(raw);
            return error.CorruptInput;
        };
        var loaded = Loaded{ .parsed = parsed, .raw = raw };
        errdefer loaded.deinit(self.alloc);
        const id = requested orelse parsed.value.active;
        try contract.validateName(parsed.value.active);
        var found = false;
        var has_active = false;
        for (parsed.value.keys, 0..) |item, i| {
            try contract.validateName(item.id);
            for (parsed.value.keys[0..i]) |previous| if (std.mem.eql(u8, previous.id, item.id)) return error.CorruptInput;
            if (item.key) |hex| {
                if (item.aws_kms != null or hex.len != 64) return error.CorruptInput;
                for (hex) |c| if (!std.ascii.isHex(c)) return error.CorruptInput;
            } else if (item.aws_kms) |options| {
                if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedOperation;
                kms.validate(item.id, options) catch return error.CorruptInput;
            } else return error.CorruptInput;
            has_active = has_active or std.mem.eql(u8, item.id, parsed.value.active);
            if (std.mem.eql(u8, id, item.id)) {
                loaded.entry = item;
                found = true;
            }
        }
        if (!has_active) return error.CorruptInput;
        if (!found) return error.Unavailable;
        return loaded;
    }
    fn aad(alloc: std.mem.Allocator, identity: record.Identity, id: []const u8) ![]u8 {
        // JSON array framing is unambiguous, including names containing delimiters.
        return std.json.Stringify.valueAlloc(alloc, .{ "antfly-wrapping-key-v1", identity.scope, identity.key, identity.revision, id }, .{});
    }
    fn wrap(ptr: *anyopaque, alloc: std.mem.Allocator, identity: record.Identity, key: *const record.DataKey) !record.WrappedKey {
        const self: *Keyring = @ptrCast(@alignCast(ptr));
        var loaded = try self.load(null);
        defer loaded.deinit(self.alloc);
        const associated = try aad(alloc, identity, loaded.entry.id);
        defer alloc.free(associated);
        const owned_id = try alloc.dupe(u8, loaded.entry.id);
        errdefer alloc.free(owned_id);
        if (loaded.entry.aws_kms) |options| {
            if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedOperation;
            return .{ .key_id = owned_id, .bytes = try kms.wrap(alloc, self.io, options, owned_id, associated, key) };
        }
        var local: record.DataKey = undefined;
        defer std.crypto.secureZero(u8, &local);
        _ = try std.fmt.hexToBytes(&local, loaded.entry.key.?);
        const out = try alloc.alloc(u8, 72);
        errdefer alloc.free(out);
        try self.io.randomSecure(out[0..24]);
        var tag: [16]u8 = undefined;
        Aead.encrypt(out[24..56], &tag, key, associated, out[0..24].*, local);
        @memcpy(out[56..72], &tag);
        return .{ .key_id = owned_id, .bytes = out };
    }
    fn unwrap(ptr: *anyopaque, identity: record.Identity, id: []const u8, bytes: []const u8, key: *record.DataKey) !void {
        const self: *Keyring = @ptrCast(@alignCast(ptr));
        var loaded = try self.load(id);
        defer loaded.deinit(self.alloc);
        const associated = try aad(self.alloc, identity, id);
        defer self.alloc.free(associated);
        if (loaded.entry.aws_kms) |options| {
            if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedOperation;
            return kms.unwrap(self.alloc, self.io, options, loaded.entry.id, associated, bytes, key);
        }
        if (bytes.len != 72) return error.CorruptInput;
        var local: record.DataKey = undefined;
        defer std.crypto.secureZero(u8, &local);
        _ = try std.fmt.hexToBytes(&local, loaded.entry.key.?);
        Aead.decrypt(key, bytes[24..56], bytes[56..72].*, associated, bytes[0..24].*, local) catch {
            std.crypto.secureZero(u8, key);
            return error.CorruptInput;
        };
    }
};
