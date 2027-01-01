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

const std = @import("std");
const record_reader = @import("antfly-json").records;

pub const users_namespace = "usermgr_users";
pub const casbin_namespace = "usermgr_casbin";

// Capture validation and installation share the durable auth key vocabulary.
// User instance identities fence API keys across deletion and recreation.
pub fn validKey(namespace: []const u8, key: []const u8) bool {
    if (std.mem.eql(u8, namespace, users_namespace)) {
        return std.mem.eql(u8, key, "bootstrap:admin-instance") or
            std.mem.startsWith(u8, key, "userpass:") or
            std.mem.startsWith(u8, key, "usermeta:") or
            std.mem.startsWith(u8, key, "userinstance:") or
            std.mem.startsWith(u8, key, "apikey:");
    }
    if (!std.mem.eql(u8, namespace, casbin_namespace)) return false;
    return std.mem.startsWith(u8, key, "p::") or
        std.mem.startsWith(u8, key, "p2::") or
        std.mem.startsWith(u8, key, "g::");
}

// Local deletion markers start with '!'. Only transferable credentials
// may enter a standby seed, even during direct store capture.
pub fn validPassword(value: []const u8) bool {
    return value.len > 0 and value[0] != '!';
}

fn decodeBase64Alloc(alloc: std.mem.Allocator, raw: []const u8) ![]u8 {
    const size = try std.base64.standard.Decoder.calcSizeForSlice(raw);
    const out = try alloc.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, out);
        alloc.free(out);
    }
    try std.base64.standard.Decoder.decode(out, raw);
    return out;
}

/// Released p2 keys end in a JSON value. Only the first two separators
/// after the policy type delimit fields, even for IPv6 and qualified names.
pub fn rowFilterFields(alloc: std.mem.Allocator, key: []const u8) ![3][]const u8 {
    if (!std.mem.startsWith(u8, key, "p2::")) return error.InvalidCasbinKey;
    var fields = std.mem.splitSequence(u8, key["p2::".len..], "::");
    const subject = fields.next() orelse return error.InvalidCasbinKey;
    const table = fields.next() orelse return error.InvalidCasbinKey;
    const filter = fields.rest();
    if (subject.len == 0 or table.len == 0 or filter.len == 0 or !try std.json.validate(alloc, filter))
        return error.InvalidCasbinKey;
    return .{ subject, table, filter };
}

pub const PersistedPermission = struct {
    resource: []const u8,
    resource_type: []const u8,
    type: []const u8,
};

pub const PersistedRowFilterEntry = struct {
    table: []const u8,
    filter: []const u8,
};

pub const PersistedApiKey = struct {
    owner_instance: ?[16]u8 = null,
    key_id: []const u8,
    secret_hash: []const u8,
    secret_salt: []const u8,
    username: []const u8,
    name: []const u8,
    permissions: []const PersistedPermission,
    row_filter: []const PersistedRowFilterEntry,
    created_at_ns: u64,
    expires_at_ns: ?u64 = null,

    pub fn validate(self: PersistedApiKey, alloc: std.mem.Allocator, id: []const u8) !void {
        if (id.len == 0 or !std.mem.eql(u8, id, self.key_id) or self.username.len == 0)
            return error.InvalidApiKeyRecord;
        try validateEncoded(self.secret_hash, std.crypto.hash.sha2.Sha256.digest_length);
        try validateEncoded(self.secret_salt, 16);
        // Use the live manager's vocabulary before installing any seed rows.
        const manager = @import("antfly_local_sources").usermgr_user_manager;
        for (self.permissions) |permission| {
            _ = manager.ResourceType.fromSlice(permission.resource_type) catch return error.InvalidApiKeyRecord;
            _ = manager.PermissionType.fromSlice(permission.type) catch return error.InvalidApiKeyRecord;
        }
        for (self.row_filter) |entry| {
            const parsed = std.json.parseFromSlice(std.json.Value, alloc, entry.filter, .{}) catch return error.InvalidApiKeyRecord;
            parsed.deinit();
        }
    }

    fn validateEncoded(encoded: []const u8, comptime size: usize) !void {
        const decoder = std.base64.standard.Decoder;
        if ((decoder.calcSizeForSlice(encoded) catch return error.InvalidApiKeyRecord) != size) return error.InvalidApiKeyRecord;
        var bytes: [size]u8 = undefined;
        defer std.crypto.secureZero(u8, &bytes);
        decoder.decode(&bytes, encoded) catch return error.InvalidApiKeyRecord;
    }
};

const Account = struct {
    password: bool = false,
    instance: ?[16]u8 = null,
    required: ?[16]u8 = null,
};

fn instanceId(value: []const u8) ![16]u8 {
    if (value.len != 16 or std.mem.allEqual(u8, value, 0)) return error.InvalidPortableAuthSeed;
    return value[0..16].*;
}

// Encoded keys sort independently of their owner records. Keep one summary
// per account, never the API secrets, until both halves have been seen.
pub const Identities = struct {
    alloc: std.mem.Allocator,
    // Input need not be sorted. Keep the identity prefix only, never the predicate.
    filters: std.StringHashMapUnmanaged(void) = .{},
    accounts: std.StringHashMapUnmanaged(Account) = .{},
    instances: std.AutoHashMapUnmanaged([16]u8, void) = .{},

    pub fn init(alloc: std.mem.Allocator) Identities {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *Identities) void {
        var filters = self.filters.keyIterator();
        while (filters.next()) |key| self.alloc.free(key.*);
        self.filters.deinit(self.alloc);
        var names = self.accounts.keyIterator();
        while (names.next()) |name| self.alloc.free(name.*);
        self.accounts.deinit(self.alloc);
        self.instances.deinit(self.alloc);
    }

    fn account(self: *Identities, name: []const u8) !*Account {
        if (name.len == 0) return error.InvalidPortableAuthSeed;
        if (self.accounts.getPtr(name)) |found| return found;
        const owned = try self.alloc.dupe(u8, name);
        errdefer self.alloc.free(owned);
        try self.accounts.putNoClobber(self.alloc, owned, .{});
        return self.accounts.getPtr(owned).?;
    }

    pub fn observe(self: *Identities, namespace: []const u8, key: []const u8, value: []const u8) !void {
        if (!validKey(namespace, key)) return error.InvalidPortableAuthSeed;
        if (std.mem.eql(u8, namespace, casbin_namespace)) {
            if (std.mem.startsWith(u8, key, "p2::")) {
                const fields = rowFilterFields(self.alloc, key) catch return error.InvalidPortableAuthSeed;
                const prefix = key[0 .. key.len - fields[2].len];
                if (self.filters.contains(prefix)) return error.InvalidPortableAuthSeed;
                const owned = try self.alloc.dupe(u8, prefix);
                errdefer self.alloc.free(owned);
                try self.filters.putNoClobber(self.alloc, owned, {});
            }
            return;
        }
        if (std.mem.eql(u8, key, "bootstrap:admin-instance")) {
            // This guard outlives the original account.
            _ = try instanceId(value);
        } else if (std.mem.startsWith(u8, key, "userpass:")) {
            const owner = try self.account(key["userpass:".len..]);
            if (owner.password or !validPassword(value)) return error.InvalidPortableAuthSeed;
            owner.password = true;
        } else if (std.mem.startsWith(u8, key, "userinstance:")) {
            const owner = try self.account(key["userinstance:".len..]);
            const id = try instanceId(value);
            if (owner.instance != null or (try self.instances.getOrPut(self.alloc, id)).found_existing)
                return error.InvalidPortableAuthSeed;
            owner.instance = id;
        } else if (std.mem.startsWith(u8, key, "usermeta:")) {
            _ = try self.account(key["usermeta:".len..]);
            const metadata = std.json.parseFromSlice(std.json.Value, self.alloc, value, .{}) catch return error.InvalidPortableAuthSeed;
            defer metadata.deinit();
            if (metadata.value != .object) return error.InvalidPortableAuthSeed;
        } else if (std.mem.startsWith(u8, key, "apikey:")) {
            const parsed = record_reader.parseFromSlice(PersistedApiKey, self.alloc, value, .{}) catch return error.InvalidPortableAuthSeed;
            defer parsed.deinit();
            const binding = parsed.value;
            binding.validate(self.alloc, key["apikey:".len..]) catch return error.InvalidPortableAuthSeed;
            const owner = try self.account(binding.username);
            if (binding.owner_instance) |id| {
                if (owner.required) |prior| {
                    if (!std.meta.eql(prior, id)) return error.InvalidPortableAuthSeed;
                }
                owner.required = id;
            }
        }
    }

    pub fn finish(self: *const Identities) !void {
        if (self.accounts.count() == 0) return error.InvalidPortableAuthSeed;
        var accounts = self.accounts.valueIterator();
        while (accounts.next()) |owner| {
            if (!owner.password) return error.InvalidPortableAuthSeed;
            if (owner.required) |expected| {
                const actual = owner.instance orelse return error.InvalidPortableAuthSeed;
                if (!std.meta.eql(actual, expected)) return error.InvalidPortableAuthSeed;
            }
        }
    }
};

fn validateEntry(identities: *Identities, previous_namespace: []const u8, previous_key: []const u8, entry: PortableAuthSeedEntry) !void {
    const alloc = identities.alloc;
    const order = std.mem.order(u8, previous_namespace, entry.namespace);
    if (previous_namespace.len > 0 and (order == .gt or
        (order == .eq and std.mem.order(u8, previous_key, entry.key_base64) != .lt)))
        return error.NonCanonicalPortableAuthSeed;
    const key = decodeBase64Alloc(alloc, entry.key_base64) catch return error.InvalidPortableAuthSeed;
    defer {
        std.crypto.secureZero(u8, key);
        alloc.free(key);
    }
    const value = decodeBase64Alloc(alloc, entry.value_base64) catch return error.InvalidPortableAuthSeed;
    defer {
        std.crypto.secureZero(u8, value);
        alloc.free(value);
    }
    try identities.observe(entry.namespace, key, value);
}

fn validateEntries(alloc: std.mem.Allocator, entries: []const PortableAuthSeedEntry) !void {
    var identities = Identities.init(alloc);
    defer identities.deinit();
    var previous_namespace: []const u8 = "";
    var previous_key: []const u8 = "";
    for (entries) |entry| {
        try validateEntry(&identities, previous_namespace, previous_key, entry);
        previous_namespace = entry.namespace;
        previous_key = entry.key_base64;
    }
    try identities.finish();
}

/// Retirement inspects one row at a time. Retain only ordering state and
/// the account, instance and policy references needed by the installer.
pub fn validateStream(alloc: std.mem.Allocator, generation: []const u8, input: *std.Io.Reader, length: usize) !void {
    if (generation.len == 0) return error.InvalidPortableAuthSeed;
    var reader = std.json.Reader.init(alloc, input);
    defer reader.deinit();
    const options = std.json.ParseOptions{ .allocate = .alloc_always, .max_value_len = length };
    var header = std.heap.ArenaAllocator.init(alloc);
    defer header.deinit();
    var identities = Identities.init(alloc);
    defer identities.deinit();
    if (try reader.next() != .object_begin) return error.InvalidPortableAuthSeed;
    var version_seen = false;
    var generation_seen = false;
    var entries_seen = false;
    while (try reader.peekNextTokenType() != .object_end) {
        const field = try std.json.innerParse([]const u8, header.allocator(), &reader, options);
        if (std.mem.eql(u8, field, "format_version") and !version_seen) {
            if (try record_reader.innerParse(u16, header.allocator(), &reader, options) != format_version) return error.InvalidPortableAuthSeed;
            version_seen = true;
        } else if (std.mem.eql(u8, field, "generation") and !generation_seen) {
            const actual = try std.json.innerParse([]const u8, header.allocator(), &reader, options);
            if (!std.mem.eql(u8, generation, actual)) return error.AuthSeedGenerationMismatch;
            generation_seen = true;
        } else if (std.mem.eql(u8, field, "entries") and !entries_seen) {
            if (try reader.next() != .array_begin) return error.InvalidPortableAuthSeed;
            entries_seen = true;
            var previous_namespace: []const u8 = "";
            var previous_key: std.ArrayList(u8) = .empty;
            defer {
                std.crypto.secureZero(u8, previous_key.allocatedSlice());
                previous_key.deinit(alloc);
            }
            var row = std.heap.ArenaAllocator.init(alloc);
            defer row.deinit();
            while (try reader.peekNextTokenType() != .array_end) {
                defer _ = row.reset(.retain_capacity);
                const entry = try record_reader.innerParse(PortableAuthSeedEntry, row.allocator(), &reader, options);
                defer std.crypto.secureZero(u8, @constCast(entry.value_base64));
                defer std.crypto.secureZero(u8, @constCast(entry.key_base64));
                try validateEntry(&identities, previous_namespace, previous_key.items, entry);
                previous_namespace = if (std.mem.eql(u8, entry.namespace, users_namespace)) users_namespace else casbin_namespace;
                std.crypto.secureZero(u8, previous_key.items);
                previous_key.clearRetainingCapacity();
                try previous_key.appendSlice(alloc, entry.key_base64);
            }
            _ = try reader.next();
        } else return error.InvalidPortableAuthSeed;
    }
    _ = try reader.next();
    if (!version_seen or !generation_seen or !entries_seen or try reader.next() != .end_of_document) return error.InvalidPortableAuthSeed;
    try identities.finish();
}

pub const format_version: u16 = 1;
pub const PortableAuthSeedEntry = struct {
    namespace: []const u8,
    key_base64: []const u8,
    value_base64: []const u8,
};

pub const PortableAuthSeed = struct {
    format_version: u16,
    generation: []const u8,
    entries: []const PortableAuthSeedEntry,
};

// Parsed strings borrow the immutable artifact until deinit. Both import
// paths use this object so validation and installation consume the same rows.
pub const Validated = struct {
    parsed: std.json.Parsed(PortableAuthSeed),
    // Decrypted prefix of the caller's file buffer, borrowed until deinit.
    decrypted: ?[]u8 = null,

    pub fn deinit(self: Validated) void {
        self.parsed.deinit();
        if (self.decrypted) |bytes| std.crypto.secureZero(u8, bytes);
    }

    pub fn install(self: Validated, alloc: std.mem.Allocator, comptime Backend: type, target: []const u8) !void {
        return self.installWithKeyring(alloc, Backend, target, null);
    }

    pub fn installWithKeyring(self: Validated, alloc: std.mem.Allocator, comptime Backend: type, target: []const u8, fallback: ?[]const u8) !void {
        var executor = std.Io.Threaded.init(alloc, .{});
        defer executor.deinit();
        const Protection = @import("../storage/auth_directory.zig").Protection;
        // A seed recovery provider does not authorize writing credentials
        // into an unprotected destination. Check before creating any files.
        if (self.decrypted != null and Protection.keyringPath(fallback) == null)
            return error.MissingAuthDirectoryKeyring;
        var protection = try Protection.init(alloc, executor.io(), target, fallback);
        defer protection.deinit();
        var backend = try Backend.open(alloc, target, .{ .flush_threshold = 1, .directory_key = protection.key() });
        defer backend.close();
        var store = try backend.backend.runtimeNamespaceStore(alloc);
        defer store.deinit();
        // A seed is a complete auth snapshot. Overlaying it could keep
        // revoked credentials or permissions from a previous generation.
        {
            var read = try store.beginRead();
            defer read.abort();
            for ([_][]const u8{ users_namespace, casbin_namespace }) |name| {
                var cursor = try read.openCursor(.{ .name = name });
                defer cursor.close();
                if (try cursor.first() != null) return error.AuthSeedTargetNotEmpty;
            }
        }
        var batch = try store.beginBatch();
        errdefer batch.abort();
        for (self.parsed.value.entries) |entry| {
            const key = try decodeBase64Alloc(alloc, entry.key_base64);
            defer alloc.free(key);
            const value = try decodeBase64Alloc(alloc, entry.value_base64);
            defer {
                std.crypto.secureZero(u8, value);
                alloc.free(value);
            }
            try batch.put(.{ .name = entry.namespace }, key, value);
        }
        try batch.commit();
    }
};

pub fn parse(alloc: std.mem.Allocator, generation: []const u8, body: []const u8) !Validated {
    const parsed = record_reader.parseFromSlice(PortableAuthSeed, alloc, body, .{
        .allocate = .alloc_if_needed,
        .ignore_unknown_fields = false,
    }) catch return error.InvalidPortableAuthSeed;
    errdefer parsed.deinit();
    if (parsed.value.format_version != format_version or generation.len == 0) return error.InvalidPortableAuthSeed;
    if (!std.mem.eql(u8, parsed.value.generation, generation)) return error.AuthSeedGenerationMismatch;
    try validateEntries(alloc, parsed.value.entries);
    return .{ .parsed = parsed };
}
