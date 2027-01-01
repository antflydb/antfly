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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const casbin = @import("antfly_casbin");
const storage = @import("usermgr_storage");
const user_manager = @import("antfly_local_sources").usermgr_user_manager;
const portable_seed_contract = @import("portable_seed_contract.zig");

const Allocator = std.mem.Allocator;
const backend_erased = storage.backend_erased;
const backend_types = backend_erased.types;
const lsm_backend = storage.lsm_backend;

pub const users_namespace: backend_types.Namespace = .{ .name = portable_seed_contract.users_namespace };
pub const casbin_namespace: backend_types.Namespace = .{ .name = portable_seed_contract.casbin_namespace };

const PersistedPermission = portable_seed_contract.PersistedPermission;
const PersistedRowFilterEntry = portable_seed_contract.PersistedRowFilterEntry;
const PersistedApiKey = portable_seed_contract.PersistedApiKey;

pub const StorageUserStore = struct {
    alloc: Allocator,
    store: backend_erased.NamespaceStore,
    policy_store: backend_erased.NamespaceStore,
    provisioning_admin: ?[16]u8 = null,

    /// Called before listeners start. A shared ID names one cluster principal,
    /// independently of its password. Never rebind an existing local user.
    pub fn ensureClusterAdmin(self: *StorageUserStore, manager: *user_manager.UserManager, password: ?[]const u8, configured: ?[]const u8) !void {
        const hex = configured orelse return user_manager.ensureDefaultAdminUser(manager, password);
        if (hex.len != 32) return error.InvalidUserIdentity;
        var id: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&id, hex) catch return error.InvalidUserIdentity;
        if (manager.store.ptr != self.iface().ptr or manager.store.vtable != &iface_vtable) return error.InvalidUserIdentity;
        if (std.mem.allEqual(u8, &id, 0)) return error.InvalidUserIdentity;
        if (manager.currentUserInstance("admin")) |current| {
            if (!std.mem.eql(u8, &current, &id)) return error.BootstrapAdminInstanceMismatch;
            return user_manager.ensureDefaultAdminUser(manager, password);
        } else |err| if (err != error.UserNotFound) return err;
        // The server holds the exclusive auth store before starting listeners.
        // The kernel adapter supports scans only on read transactions.
        {
            var read = try self.store.beginRead();
            defer read.abort();
            var cursor = try read.openCursor(users_namespace);
            defer cursor.close();
            if (try cursor.first() != null) return error.BootstrapAdminAlreadyProvisioned;
        }
        self.provisioning_admin = id;
        defer self.provisioning_admin = null;
        return user_manager.ensureDefaultAdminUserWithInstance(manager, password, id);
    }

    const iface_vtable: user_manager.UserStore.VTable = .{
        .load_users = loadUsers,
        .save_user = saveUser,
        .delete_user = deleteUser,
        .load_api_keys = loadApiKeys,
        .save_api_key = saveApiKey,
        .withdraw_credentials = withdrawCredentials,
        .export_portable_seed = exportPortableSeed,
    };

    pub fn init(alloc: Allocator, store: backend_erased.NamespaceStore) StorageUserStore {
        return initWithPolicyStore(alloc, store, store);
    }

    /// Borrow both handles for the lifetime of the user manager. Kernel
    /// clients grant each handle access to exactly one namespace. The seed
    /// capture lease keeps users and policies consistent across both reads.
    pub fn initWithPolicyStore(alloc: Allocator, store: backend_erased.NamespaceStore, policy_store: backend_erased.NamespaceStore) StorageUserStore {
        return .{ .alloc = alloc, .store = store, .policy_store = policy_store };
    }

    pub fn iface(self: *StorageUserStore) user_manager.UserStore {
        return .{
            .ptr = self,
            .vtable = &iface_vtable,
        };
    }

    fn loadUsers(ptr: *anyopaque, alloc: Allocator) ![]user_manager.User {
        const self: *StorageUserStore = @ptrCast(@alignCast(ptr));
        var txn = try self.store.beginRead();
        defer txn.abort();

        var cur = try txn.openCursor(users_namespace);
        defer cur.close();

        var out = std.ArrayList(user_manager.User).empty;
        errdefer {
            for (out.items) |*user| user.deinit(alloc);
            out.deinit(alloc);
        }

        var entry_opt = try cur.first();
        while (entry_opt) |entry| : (entry_opt = try cur.next()) {
            if (!std.mem.startsWith(u8, entry.key, "userpass:")) continue;
            const username = entry.key["userpass:".len..];
            const metadata_key = try std.fmt.allocPrint(alloc, "usermeta:{s}", .{username});
            defer alloc.free(metadata_key);
            const metadata_json = txn.get(users_namespace, metadata_key) catch |err| switch (err) {
                error.NotFound => "{}",
                else => return err,
            };
            const instance_key = try std.fmt.allocPrint(alloc, "userinstance:{s}", .{username});
            defer alloc.free(instance_key);
            const instance_bytes = txn.get(users_namespace, instance_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            var instance_id: [16]u8 = @splat(0);
            if (instance_bytes) |bytes| {
                if (bytes.len != instance_id.len) return error.InvalidUserIdentity;
                @memcpy(&instance_id, bytes);
                if (std.mem.allEqual(u8, &instance_id, 0)) return error.InvalidUserIdentity;
            }
            const borrowed: user_manager.User = .{
                .instance_id = instance_id,
                .username = @constCast(username),
                .password_hash = @constCast(entry.value),
                .metadata_json = @constCast(metadata_json),
            };
            try out.ensureUnusedCapacity(alloc, 1);
            out.appendAssumeCapacity(try borrowed.clone(alloc));
        }
        return try out.toOwnedSlice(alloc);
    }

    fn saveUser(ptr: *anyopaque, alloc: Allocator, user: *const user_manager.User) !void {
        const self: *StorageUserStore = @ptrCast(@alignCast(ptr));
        _ = alloc;
        var txn = try self.store.beginWrite();
        errdefer txn.abort();
        const key = try std.fmt.allocPrint(self.alloc, "userpass:{s}", .{user.username});
        defer self.alloc.free(key);
        const metadata_key = try std.fmt.allocPrint(self.alloc, "usermeta:{s}", .{user.username});
        defer self.alloc.free(metadata_key);
        const instance_key = try std.fmt.allocPrint(self.alloc, "userinstance:{s}", .{user.username});
        defer self.alloc.free(instance_key);
        if (std.mem.allEqual(u8, &user.instance_id, 0)) return error.InvalidUserIdentity;
        if (self.provisioning_admin) |id| {
            if (!std.mem.eql(u8, user.username, "admin") or !std.mem.eql(u8, &id, &user.instance_id)) return error.InvalidUserIdentity;
            // Atomically consume the bootstrap identity with the user. The
            // marker survives deletion, so restart cannot revive old grants.
            for ([_][]const u8{ "bootstrap:admin-instance", key, instance_key }) |guard| {
                _ = txn.get(users_namespace, guard) catch |err| switch (err) {
                    error.NotFound => continue,
                    else => return err,
                };
                return error.BootstrapAdminAlreadyProvisioned;
            }
            try txn.put(users_namespace, "bootstrap:admin-instance", &id);
        }
        try txn.put(users_namespace, instance_key, &user.instance_id);
        try txn.put(users_namespace, key, user.password_hash);
        try txn.put(users_namespace, metadata_key, if (user.metadata_json.len > 0) user.metadata_json else "{}");
        try txn.commit();
    }

    pub fn deleteUser(ptr: *anyopaque, username: []const u8) !bool {
        const self: *StorageUserStore = @ptrCast(@alignCast(ptr));
        var txn = try self.store.beginWrite();
        errdefer txn.abort();
        const key = try std.fmt.allocPrint(self.alloc, "userpass:{s}", .{username});
        defer self.alloc.free(key);
        const existed = txn.get(users_namespace, key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (existed != null) {
            try txn.delete(users_namespace, key);
            const metadata_key = try std.fmt.allocPrint(self.alloc, "usermeta:{s}", .{username});
            defer self.alloc.free(metadata_key);
            if ((txn.get(users_namespace, metadata_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            }) != null) {
                try txn.delete(users_namespace, metadata_key);
            }
            const instance_key = try std.fmt.allocPrint(self.alloc, "userinstance:{s}", .{username});
            defer self.alloc.free(instance_key);
            if ((txn.get(users_namespace, instance_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            }) != null) try txn.delete(users_namespace, instance_key);
            try txn.commit();
            return true;
        }
        txn.abort();
        return false;
    }

    fn loadApiKeys(ptr: *anyopaque, alloc: Allocator) ![]user_manager.ApiKeyRecord {
        const self: *StorageUserStore = @ptrCast(@alignCast(ptr));
        var txn = try self.store.beginRead();
        defer txn.abort();

        var cur = try txn.openCursor(users_namespace);
        defer cur.close();

        var out = std.ArrayList(user_manager.ApiKeyRecord).empty;
        errdefer {
            for (out.items) |*record| record.deinit(alloc);
            out.deinit(alloc);
        }

        var entry_opt = try cur.first();
        while (entry_opt) |entry| : (entry_opt = try cur.next()) {
            if (!std.mem.startsWith(u8, entry.key, "apikey:")) continue;
            var parsed = try record_reader.parseFromSlice(PersistedApiKey, alloc, entry.value, .{
                .allocate = .alloc_always,
            });
            defer parsed.deinit();
            try parsed.value.validate(alloc, entry.key["apikey:".len..]);
            try out.ensureUnusedCapacity(alloc, 1);
            out.appendAssumeCapacity(try recordFromPersisted(alloc, parsed.value));
        }
        return try out.toOwnedSlice(alloc);
    }

    fn saveApiKey(ptr: *anyopaque, alloc: Allocator, record: *const user_manager.ApiKeyRecord) !void {
        const self: *StorageUserStore = @ptrCast(@alignCast(ptr));
        _ = alloc;
        var txn = try self.store.beginWrite();
        errdefer txn.abort();
        const key = try std.fmt.allocPrint(self.alloc, "apikey:{s}", .{record.key.key_id});
        defer self.alloc.free(key);
        const body = try encodePersistedApiKey(self.alloc, record.*);
        defer self.alloc.free(body);
        try txn.put(users_namespace, key, body);
        try txn.commit();
    }

    fn withdrawCredentials(ptr: *anyopaque, username: []const u8, ids: []const []const u8, deleting: ?[16]u8) !void {
        const self: *StorageUserStore = @ptrCast(@alignCast(ptr));
        var txn = try self.store.beginWrite();
        errdefer txn.abort();
        var changed = false;
        if (deleting) |expected| {
            const instance_key = try std.fmt.allocPrint(self.alloc, "userinstance:{s}", .{username});
            defer self.alloc.free(instance_key);
            const key = try std.fmt.allocPrint(self.alloc, "userpass:{s}", .{username});
            defer self.alloc.free(key);
            if (txn.get(users_namespace, instance_key)) |actual| {
                if (!std.mem.eql(u8, actual, &expected)) return error.InvalidUserIdentity;
                const hash = try txn.get(users_namespace, key);
                if (!std.mem.eql(u8, hash, user_manager.deletion_marker)) {
                    try txn.put(users_namespace, key, user_manager.deletion_marker);
                    changed = true;
                }
            } else |err| switch (err) {
                // Final deletion may have committed without a reply.
                error.NotFound => {
                    if (txn.get(users_namespace, key)) |_| return error.InvalidUserIdentity else |lookup_err| {
                        if (lookup_err != error.NotFound) return lookup_err;
                    }
                },
                else => return err,
            }
        }
        for (ids) |id| {
            const key = try std.fmt.allocPrint(self.alloc, "apikey:{s}", .{id});
            defer self.alloc.free(key);
            const body = txn.get(users_namespace, key) catch |err| switch (err) {
                error.NotFound => continue,
                else => return err,
            };
            const Identity = struct { username: []const u8, key_id: []const u8 };
            const parsed = try record_reader.parseFromSlice(Identity, self.alloc, body, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            if (!std.mem.eql(u8, parsed.value.username, username) or
                !std.mem.eql(u8, parsed.value.key_id, id)) return error.ApiKeyNotFound;
            try txn.delete(users_namespace, key);
            changed = true;
        }
        if (changed) try txn.commit() else txn.abort();
    }

    fn exportPortableSeed(ptr: *anyopaque, alloc: Allocator, generation: []const u8) ![]u8 {
        const self: *StorageUserStore = @ptrCast(@alignCast(ptr));
        return try exportPortableSeedFromStores(alloc, &self.store, &self.policy_store, generation);
    }
};

pub const portable_seed_format_version = portable_seed_contract.format_version;
pub const PortableSeedEntry = portable_seed_contract.PortableAuthSeedEntry;
pub const PortableSeed = struct {
    format_version: u16 = portable_seed_format_version,
    generation: []const u8,
    entries: []const PortableSeedEntry,
};

// Namespace names are static. Keep both base64 strings in one allocation so
// capture never owns a partially initialized row, even on allocation failure.
const OwnedPortableSeedEntry = struct {
    namespace: []const u8,
    encoded: []u8,
    key_len: usize,

    fn init(alloc: Allocator, namespace: []const u8, key: []const u8, value: []const u8) !@This() {
        const encoder = std.base64.standard.Encoder;
        const key_len = encoder.calcSize(key.len);
        const size = try std.math.add(usize, key_len, encoder.calcSize(value.len));
        const encoded = try alloc.alloc(u8, size);
        _ = encoder.encode(encoded[0..key_len], key);
        _ = encoder.encode(encoded[key_len..], value);
        return .{ .namespace = namespace, .encoded = encoded, .key_len = key_len };
    }

    fn deinit(self: *@This(), alloc: Allocator) void {
        std.crypto.secureZero(u8, self.encoded);
        alloc.free(self.encoded);
        self.* = undefined;
    }

    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try stream.write(PortableSeedEntry{
            .namespace = self.namespace,
            .key_base64 = self.encoded[0..self.key_len],
            .value_base64 = self.encoded[self.key_len..],
        });
    }
};

fn serializeSeed(alloc: Allocator, generation: []const u8, entries: []const OwnedPortableSeedEntry) ![]u8 {
    // Size only the framing. Static namespace names and standard base64 need
    // no JSON escaping. A fixed writer avoids abandoned copies of credentials
    // when a growing JSON buffer would otherwise reallocate.
    var scratch: [256]u8 = undefined;
    var counter = std.Io.Writer.Discarding.init(&scratch);
    try std.json.Stringify.value(PortableSeed{ .generation = generation, .entries = &.{} }, .{}, &counter.writer);
    var size = std.math.cast(usize, counter.fullCount()) orelse return error.Overflow;
    counter = std.Io.Writer.Discarding.init(&scratch);
    try std.json.Stringify.value(PortableSeedEntry{ .namespace = "", .key_base64 = "", .value_base64 = "" }, .{}, &counter.writer);
    const framing: usize = @intCast(counter.fullCount());
    for (entries, 0..) |entry, i| {
        size = try std.math.add(usize, size, framing + entry.namespace.len + @as(usize, @intFromBool(i != 0)));
        size = try std.math.add(usize, size, entry.encoded.len);
    }
    const result = try alloc.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, result);
        alloc.free(result);
    }
    var writer = std.Io.Writer.fixed(result);
    try std.json.Stringify.value(.{
        .format_version = portable_seed_format_version,
        .generation = generation,
        .entries = entries,
    }, .{}, &writer);
    if (writer.end != size) return error.InvalidPortableAuthSeedSize;
    return result;
}

fn exportPortableSeedFromStores(alloc: Allocator, users: *backend_erased.NamespaceStore, policies: *backend_erased.NamespaceStore, generation: []const u8) ![]u8 {
    if (generation.len == 0) return error.InvalidPortableAuthSeedGeneration;
    var entries = std.ArrayList(OwnedPortableSeedEntry).empty;
    defer {
        for (entries.items) |*entry| entry.deinit(alloc);
        entries.deinit(alloc);
    }
    var identities = portable_seed_contract.Identities.init(alloc);
    defer identities.deinit();
    const namespaces = [_]struct { store: *backend_erased.NamespaceStore, namespace: backend_types.Namespace }{
        .{ .store = users, .namespace = users_namespace },
        .{ .store = policies, .namespace = casbin_namespace },
    };
    for (namespaces) |item| {
        var txn = try item.store.beginRead();
        defer txn.abort();
        var cursor = try txn.openCursor(item.namespace);
        defer cursor.close();
        var next = try cursor.first();
        while (next) |entry| : (next = try cursor.next()) {
            if (std.mem.startsWith(u8, entry.key, "userpass:") and !portable_seed_contract.validPassword(entry.value))
                return error.UserDeletionPending;
            try identities.observe(item.namespace.name.?, entry.key, entry.value);
            try entries.ensureUnusedCapacity(alloc, 1);
            entries.appendAssumeCapacity(try OwnedPortableSeedEntry.init(alloc, item.namespace.name.?, entry.key, entry.value));
        }
    }
    try identities.finish();
    stable_sort.sort(OwnedPortableSeedEntry, entries.items, {}, struct {
        fn lessThan(_: void, left: OwnedPortableSeedEntry, right: OwnedPortableSeedEntry) bool {
            const ns = std.mem.order(u8, left.namespace, right.namespace);
            if (ns != .eq) return ns == .lt;
            return std.mem.order(u8, left.encoded[0..left.key_len], right.encoded[0..right.key_len]) == .lt;
        }
    }.lessThan);
    return serializeSeed(alloc, generation, entries.items);
}

pub fn materializePortableSeedToPath(
    alloc: Allocator,
    target_root: []const u8,
    expected_generation: []const u8,
    artifact_json: []const u8,
) !void {
    const seed = portable_seed_contract.parse(alloc, expected_generation, artifact_json) catch |err| switch (err) {
        error.AuthSeedGenerationMismatch => return error.InvalidPortableAuthSeed,
        else => return err,
    };
    defer seed.deinit();
    try seed.install(alloc, lsm_backend.BackendHandle, target_root);
}

pub const StorageCasbinAdapter = struct {
    alloc: Allocator,
    store: backend_erased.NamespaceStore,

    const iface_vtable: casbin.Adapter.VTable = .{
        .load_policies = loadPolicies,
        .add_policies = addPolicies,
        .replace_policy = replacePolicy,
        .remove_policies = removePolicies,
        .remove_filtered_policy = removeFilteredPolicy,
    };

    pub fn init(alloc: Allocator, store: backend_erased.NamespaceStore) StorageCasbinAdapter {
        return .{ .alloc = alloc, .store = store };
    }

    pub fn iface(self: *StorageCasbinAdapter) casbin.Adapter {
        return .{
            .ptr = self,
            .vtable = &iface_vtable,
        };
    }

    fn loadPolicies(ptr: *anyopaque, alloc: Allocator) ![]casbin.Rule {
        const self: *StorageCasbinAdapter = @ptrCast(@alignCast(ptr));
        var txn = try self.store.beginRead();
        defer txn.abort();

        var cur = try txn.openCursor(casbin_namespace);
        defer cur.close();

        var out = std.ArrayList(casbin.Rule).empty;
        errdefer {
            for (out.items) |*rule| rule.deinit(alloc);
            out.deinit(alloc);
        }

        var entry_opt = try cur.first();
        while (entry_opt) |entry| : (entry_opt = try cur.next()) {
            try out.ensureUnusedCapacity(alloc, 1);
            out.appendAssumeCapacity(try ruleFromKey(alloc, entry.key));
            // Ordered keys place all predicates for one subject and table together.
            if (out.items.len > 1) {
                const current = out.items[out.items.len - 1];
                if (std.mem.eql(u8, current.ptype, "p2") and
                    ruleMatchesFilter(out.items[out.items.len - 2], "p2", 0, current.fieldSlice()[0..2]))
                    return error.PolicyConflict;
            }
        }
        return try out.toOwnedSlice(alloc);
    }

    fn addPolicies(ptr: *anyopaque, alloc: Allocator, rules: []const casbin.Rule) !void {
        const self: *StorageCasbinAdapter = @ptrCast(@alignCast(ptr));
        _ = alloc;
        if (try self.writeRowFilter(rules, true)) return;
        var txn = try self.store.beginBatch();
        errdefer txn.abort();
        for (rules) |rule| {
            const key = try keyFromRule(self.alloc, rule);
            defer self.alloc.free(key);
            try txn.put(casbin_namespace, key, "1");
        }
        try txn.commit();
    }

    // Blind batches cannot distinguish retries from stale writers.
    fn writeRowFilter(self: *StorageCasbinAdapter, rules: []const casbin.Rule, insert: bool) !bool {
        for (rules) |rule| {
            if (!std.mem.eql(u8, rule.ptype, "p2")) continue;
            if (rules.len != 1) return error.InvalidPolicyKey;
            const key = try keyFromRule(self.alloc, rule);
            defer self.alloc.free(key);
            var txn = try self.store.beginWrite();
            errdefer txn.abort();
            if (try rowFilterPresent(&txn, key, rule.fields[2].len) == insert) {
                txn.abort();
                return true;
            }
            if (insert) try txn.put(casbin_namespace, key, "1") else try txn.delete(casbin_namespace, key);
            try txn.commit();
            return true;
        }
        return false;
    }

    fn rowFilterPresent(txn: *backend_erased.NamespaceWriteTxn, key: []const u8, predicate_len: usize) !bool {
        const prefix = key[0 .. key.len - predicate_len];
        var cursor = try txn.openCursor(casbin_namespace);
        defer cursor.close();
        const first = try cursor.seekAtOrAfter(prefix) orelse return false;
        if (!std.mem.startsWith(u8, first.key, prefix)) return false;
        if (!std.mem.eql(u8, first.key, key)) return error.PolicyConflict;
        if (try cursor.next()) |second| {
            if (std.mem.startsWith(u8, second.key, prefix)) return error.PolicyConflict;
        }
        return true;
    }

    fn replacePolicy(ptr: *anyopaque, previous: casbin.Rule, replacement: casbin.Rule) !void {
        const self: *StorageCasbinAdapter = @ptrCast(@alignCast(ptr));
        const old = try keyFromRule(self.alloc, previous);
        defer self.alloc.free(old);
        const new = try keyFromRule(self.alloc, replacement);
        defer self.alloc.free(new);
        var txn = try self.store.beginWrite();
        errdefer txn.abort();
        _ = txn.get(casbin_namespace, old) catch |err| switch (err) {
            error.NotFound => {
                // An earlier commit may have lost its acknowledgement.
                _ = txn.get(casbin_namespace, new) catch |lookup| switch (lookup) {
                    error.NotFound => return error.PolicyConflict,
                    else => return lookup,
                };
                txn.abort();
                return;
            },
            else => return err,
        };
        try txn.delete(casbin_namespace, old);
        try txn.put(casbin_namespace, new, "1");
        try txn.commit();
    }

    fn removePolicies(ptr: *anyopaque, rules: []const casbin.Rule) !void {
        const self: *StorageCasbinAdapter = @ptrCast(@alignCast(ptr));
        if (try self.writeRowFilter(rules, false)) return;
        var txn = try self.store.beginBatch();
        errdefer txn.abort();
        for (rules) |rule| {
            const key = try keyFromRule(self.alloc, rule);
            defer self.alloc.free(key);
            try txn.delete(casbin_namespace, key);
        }
        try txn.commit();
    }

    fn removeFilteredPolicy(
        ptr: *anyopaque,
        ptype: []const u8,
        field_index: usize,
        field_values: []const []const u8,
    ) !usize {
        const self: *StorageCasbinAdapter = @ptrCast(@alignCast(ptr));
        var read_txn = try self.store.beginRead();
        defer read_txn.abort();

        var cur = try read_txn.openCursor(casbin_namespace);
        defer cur.close();

        var keys = std.ArrayList([]u8).empty;
        defer {
            for (keys.items) |key| self.alloc.free(key);
            keys.deinit(self.alloc);
        }

        var entry_opt = try cur.first();
        while (entry_opt) |entry| : (entry_opt = try cur.next()) {
            var rule = try ruleFromKey(self.alloc, entry.key);
            defer rule.deinit(self.alloc);
            if (!ruleMatchesFilter(rule, ptype, field_index, field_values)) continue;
            try keys.append(self.alloc, try self.alloc.dupe(u8, entry.key));
        }

        if (keys.items.len == 0) return 0;

        var write_txn = try self.store.beginBatch();
        errdefer write_txn.abort();
        for (keys.items) |key| try write_txn.delete(casbin_namespace, key);
        try write_txn.commit();
        return keys.items.len;
    }
};

fn keyFromRule(alloc: Allocator, rule: casbin.Rule) ![]u8 {
    var out = std.ArrayList(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, rule.ptype);
    for (rule.fields) |field| {
        try out.appendSlice(alloc, "::");
        try out.appendSlice(alloc, field);
    }
    if (std.mem.eql(u8, rule.ptype, "p2")) {
        const parsed = try portable_seed_contract.rowFilterFields(alloc, out.items);
        if (rule.fields.len != parsed.len) return error.InvalidCasbinKey;
        for (parsed, rule.fields) |actual, expected| {
            if (!std.mem.eql(u8, actual, expected)) return error.InvalidCasbinKey;
        }
    }
    return try out.toOwnedSlice(alloc);
}

fn ruleFromKey(alloc: Allocator, key: []const u8) !casbin.Rule {
    if (std.mem.startsWith(u8, key, "p2::")) {
        const fields = try portable_seed_contract.rowFilterFields(alloc, key);
        return casbin.Rule.initOwned(alloc, "p2", &fields);
    }
    if (std.mem.eql(u8, key, "p2")) return error.InvalidCasbinKey;
    var parts = std.ArrayList([]const u8).empty;
    defer parts.deinit(alloc);
    var iter = std.mem.splitSequence(u8, key, "::");
    while (iter.next()) |part| {
        try parts.append(alloc, part);
    }
    if (parts.items.len == 0) return error.InvalidCasbinKey;
    return try casbin.Rule.initOwned(alloc, parts.items[0], parts.items[1..]);
}

fn ruleMatchesFilter(
    rule: casbin.Rule,
    ptype: []const u8,
    field_index: usize,
    field_values: []const []const u8,
) bool {
    if (!std.mem.eql(u8, rule.ptype, ptype)) return false;
    for (field_values, 0..) |value, i| {
        if (value.len == 0) continue;
        const idx = field_index + i;
        if (idx >= rule.fields.len) return false;
        if (!std.mem.eql(u8, rule.fields[idx], value)) return false;
    }
    return true;
}

fn encodePersistedApiKey(alloc: Allocator, record: user_manager.ApiKeyRecord) ![]u8 {
    const permissions = try alloc.alloc(PersistedPermission, record.key.permissions.len);
    defer alloc.free(permissions);
    for (record.key.permissions, 0..) |perm, i| {
        try perm.requireGrant();
        permissions[i] = .{
            .resource = perm.resource,
            .resource_type = perm.resource_type.slice(),
            .type = perm.type.slice(),
        };
    }

    const row_filter = try alloc.alloc(PersistedRowFilterEntry, record.key.row_filter.len);
    defer alloc.free(row_filter);
    for (record.key.row_filter, 0..) |entry, i| {
        row_filter[i] = .{
            .table = entry.table,
            .filter = entry.filter,
        };
    }

    const secret_hash = try encodeBase64(alloc, record.secret_hash);
    defer alloc.free(secret_hash);
    const secret_salt = try encodeBase64(alloc, record.secret_salt);
    defer alloc.free(secret_salt);

    return try std.fmt.allocPrint(alloc, "{f}", .{
        std.json.fmt(PersistedApiKey{
            .owner_instance = record.owner_instance,
            .key_id = record.key.key_id,
            .secret_hash = secret_hash,
            .secret_salt = secret_salt,
            .username = record.key.username,
            .name = record.key.name,
            .permissions = permissions,
            .row_filter = row_filter,
            .created_at_ns = record.key.created_at_ns,
            .expires_at_ns = record.key.expires_at_ns,
        }, .{}),
    });
}

fn recordFromPersisted(alloc: Allocator, persisted: PersistedApiKey) !user_manager.ApiKeyRecord {
    const permissions = try alloc.alloc(user_manager.Permission, persisted.permissions.len);
    errdefer alloc.free(permissions);
    var filled_perms: usize = 0;
    errdefer for (permissions[0..filled_perms]) |*perm| perm.deinit(alloc);
    for (persisted.permissions, 0..) |perm, i| {
        permissions[i] = try user_manager.Permission.initOwned(
            alloc,
            try user_manager.ResourceType.fromSlice(perm.resource_type),
            perm.resource,
            try user_manager.PermissionType.fromSlice(perm.type),
        );
        filled_perms += 1;
    }

    const row_filter = try alloc.alloc(user_manager.RowFilterEntry, persisted.row_filter.len);
    errdefer alloc.free(row_filter);
    var filled_filters: usize = 0;
    errdefer for (row_filter[0..filled_filters]) |*entry| entry.deinit(alloc);
    for (persisted.row_filter, 0..) |entry, i| {
        row_filter[i] = try user_manager.RowFilterEntry.initOwned(alloc, entry.table, entry.filter);
        filled_filters += 1;
    }

    const key_id = try alloc.dupe(u8, persisted.key_id);
    errdefer alloc.free(key_id);
    const username = try alloc.dupe(u8, persisted.username);
    errdefer alloc.free(username);
    const name = try alloc.dupe(u8, persisted.name);
    errdefer alloc.free(name);
    const hash = try decodeBase64Owned(alloc, persisted.secret_hash);
    errdefer alloc.free(hash);
    return .{
        .key = .{
            .key_id = key_id,
            .username = username,
            .name = name,
            .permissions = permissions,
            .row_filter = row_filter,
            .created_at_ns = persisted.created_at_ns,
            .expires_at_ns = persisted.expires_at_ns,
        },
        .owner_instance = persisted.owner_instance,
        .secret_hash = hash,
        .secret_salt = try decodeBase64Owned(alloc, persisted.secret_salt),
    };
}

fn encodeBase64(alloc: Allocator, raw: []const u8) ![]u8 {
    const size = std.base64.standard.Encoder.calcSize(raw.len);
    const out = try alloc.alloc(u8, size);
    _ = std.base64.standard.Encoder.encode(out, raw);
    return out;
}

fn decodeBase64Owned(alloc: Allocator, raw: []const u8) ![]u8 {
    const size = try std.base64.standard.Decoder.calcSizeForSlice(raw);
    const out = try alloc.alloc(u8, size);
    errdefer alloc.free(out);
    try std.base64.standard.Decoder.decode(out, raw);
    return out;
}

test "usermgr.cluster bootstrap shares a fresh principal and rejects rebinding or resurrection" {
    const a = std.testing.allocator;
    const password = "bootstrap-test-password";
    const instance = "123456789abcdef0123456789abcdef0";
    var expected: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&expected, instance);
    for (0..2) |_| {
        var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
        defer backend.close();
        var runtime = try backend.runtimeNamespaceStore(a);
        defer runtime.deinit();
        var users = StorageUserStore.init(a, runtime);
        var policies = StorageCasbinAdapter.init(a, runtime);
        for (0..3) |boot| {
            var manager = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
            defer manager.deinit();
            if (boot == 2) {
                try std.testing.expectError(error.BootstrapAdminAlreadyProvisioned, users.ensureClusterAdmin(&manager, password, instance));
                try std.testing.expectError(error.UserNotFound, manager.currentUserInstance("admin"));
                continue;
            }
            for ([_][]const u8{ "bad", "00000000000000000000000000000000", "z23456789abcdef0123456789abcdef0" }) |invalid| {
                try std.testing.expectError(error.InvalidUserIdentity, users.ensureClusterAdmin(&manager, password, invalid));
            }
            try users.ensureClusterAdmin(&manager, if (boot == 0) password else null, instance);
            try std.testing.expectError(error.BootstrapAdminInstanceMismatch, users.ensureClusterAdmin(&manager, password, "223456789abcdef0123456789abcdef0"));
            try std.testing.expectEqual(expected, try manager.currentUserInstance("admin"));
            if (boot == 1) {
                const seed = try users.iface().exportPortableSeed(a, "cluster");
                defer a.free(seed);
                try @import("../storage/hot_standby/seed_topology.zig").validatePortableAuthSeedBody(a, "cluster", seed);
                try manager.deleteUser("admin");
            }
        }
    }
}

test "storage-backed user store and casbin adapter persist usermgr state" {
    var backend = lsm_backend.Backend.init(std.testing.allocator, .{ .flush_threshold = 1 });
    defer backend.close();

    var runtime = try backend.runtimeNamespaceStore(std.testing.allocator);
    defer runtime.deinit();

    var user_store = StorageUserStore.init(std.testing.allocator, runtime);
    var casbin_store = StorageCasbinAdapter.init(std.testing.allocator, runtime);
    var manager = try user_manager.UserManager.init(
        std.testing.allocator,
        user_store.iface(),
        try casbin.Enforcer.init(
            std.testing.allocator,
            try casbin.Model.fromString(std.testing.allocator,
                \\[request_definition]
                \\r = sub, typ, obj, act
                \\[policy_definition]
                \\p = sub, typ, obj, act
                \\p2 = sub, obj, filter
                \\[role_definition]
                \\g = _, _
                \\[matchers]
                \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
            ),
            casbin_store.iface(),
        ),
    );
    defer manager.deinit();

    var initial = [_]user_manager.Permission{
        try user_manager.Permission.initOwned(std.testing.allocator, .table, "docs", .read),
    };
    defer initial[0].deinit(std.testing.allocator);

    var created = try manager.createUserWithMetadata("alice", "secret", &initial, "{\"tenant_id\":\"acme\"}");
    defer created.deinit(std.testing.allocator);
    try manager.setRowFilter("alice", "docs", "{\"term\":{\"team\":\"eng\"}}");
    try std.testing.expect(try manager.enforce("alice", .table, "docs", .read));

    var reloaded_user_store = StorageUserStore.init(std.testing.allocator, runtime);
    var reloaded_casbin_store = StorageCasbinAdapter.init(std.testing.allocator, runtime);
    var reloaded = try user_manager.UserManager.init(
        std.testing.allocator,
        reloaded_user_store.iface(),
        try casbin.Enforcer.init(
            std.testing.allocator,
            try casbin.Model.fromString(std.testing.allocator,
                \\[request_definition]
                \\r = sub, typ, obj, act
                \\[policy_definition]
                \\p = sub, typ, obj, act
                \\p2 = sub, obj, filter
                \\[role_definition]
                \\g = _, _
                \\[matchers]
                \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
            ),
            reloaded_casbin_store.iface(),
        ),
    );
    defer reloaded.deinit();

    var authed = try reloaded.authenticateUser("alice", "secret");
    defer authed.deinit(std.testing.allocator);
    try std.testing.expectEqual(created.instance_id, authed.instance_id);
    try std.testing.expectEqualStrings("{\"tenant_id\":\"acme\"}", authed.metadata_json);
    try std.testing.expect(try reloaded.enforce("alice", .table, "docs", .read));
    const filter = try reloaded.getRowFilter("alice", "docs");
    defer std.testing.allocator.free(filter);
    try std.testing.expect(std.mem.indexOf(u8, filter, "\"team\":\"eng\"") != null);

    var api_row_filter = [_]user_manager.RowFilterEntry{
        try user_manager.RowFilterEntry.initOwned(std.testing.allocator, "docs", "{\"term\":{\"tier\":\"gold\"}}"),
    };
    defer api_row_filter[0].deinit(std.testing.allocator);
    var api_key = try reloaded.createApiKey("alice", "ci", &initial, &api_row_filter, null);
    defer api_key.deinit(std.testing.allocator);

    var validated = try reloaded.validateApiKey(api_key.key.key_id, api_key.key_secret);
    defer validated.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("alice", validated.username);
    try std.testing.expectEqualStrings("{\"tenant_id\":\"acme\"}", validated.metadata_json);
    try std.testing.expectEqual(@as(usize, 1), validated.permissions.len);
    try std.testing.expectEqual(@as(usize, 2), validated.row_filter.len);
    const effective = (try user_manager.combinedRowFilterForTable(std.testing.allocator, validated.row_filter, "docs")).?;
    defer effective.deinit(std.testing.allocator);
    var parsed_effective = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, effective.json, .{});
    defer parsed_effective.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed_effective.value.object.get("conjuncts").?.array.items.len);
    try std.testing.expect(std.mem.indexOf(u8, effective.json, "\"team\":\"eng\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, effective.json, "\"tier\":\"gold\"") != null);
    try reloaded.updatePassword("alice", "changed");
    const persisted_users = try reloaded_user_store.iface().loadUsers(std.testing.allocator);
    defer {
        for (persisted_users) |*user| user.deinit(std.testing.allocator);
        std.testing.allocator.free(persisted_users);
    }
    try std.testing.expectEqual(created.instance_id, persisted_users[0].instance_id);
    try reloaded.deleteUser("alice");
    var replacement = try reloaded.createUser("alice", "replacement", &.{});
    defer replacement.deinit(std.testing.allocator);
    try std.testing.expect(!std.mem.eql(u8, &created.instance_id, &replacement.instance_id));
    const replaced_users = try reloaded_user_store.iface().loadUsers(std.testing.allocator);
    defer {
        for (replaced_users) |*user| user.deinit(std.testing.allocator);
        std.testing.allocator.free(replaced_users);
    }
    try std.testing.expectEqual(replacement.instance_id, replaced_users[0].instance_id);
}

test "usermgr.portable auth seed capture releases partial rows and preserves canonical JSON" {
    const Case = struct {
        fn run(alloc: Allocator) !void {
            const generation = "seed-\"\n" ++ @as([400]u8, @splat(120));
            var first = try OwnedPortableSeedEntry.init(alloc, casbin_namespace.name.?, "a", "");
            defer first.deinit(alloc);
            var second = try OwnedPortableSeedEntry.init(alloc, users_namespace.name.?, "ab", "\xfb\xff");
            defer second.deinit(alloc);
            const rows = [_]OwnedPortableSeedEntry{ first, second };
            const expected = [_]PortableSeedEntry{
                .{ .namespace = casbin_namespace.name.?, .key_base64 = "YQ==", .value_base64 = "" },
                .{ .namespace = users_namespace.name.?, .key_base64 = "YWI=", .value_base64 = "+/8=" },
            };
            for (0..rows.len + 1) |n| {
                const actual = try serializeSeed(alloc, generation, rows[0..n]);
                defer alloc.free(actual);
                const canonical = try std.json.Stringify.valueAlloc(std.testing.allocator, PortableSeed{
                    .generation = generation,
                    .entries = expected[0..n],
                }, .{});
                defer std.testing.allocator.free(canonical);
                try std.testing.expectEqualStrings(canonical, actual);
            }
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "portable auth seed preserves credentials policies roles filters and api keys" {
    try checkPortableAuthSeed(false);
}

test "portable auth seed reads policies from the separate kernel policy store" {
    try checkPortableAuthSeed(true);
}

fn checkPortableAuthSeed(split: bool) !void {
    const alloc = std.testing.allocator;
    var source_backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1 });
    defer source_backend.close();
    var source_runtime = try source_backend.runtimeNamespaceStore(alloc);
    defer source_runtime.deinit();
    var policy_backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1 });
    defer policy_backend.close();
    var policy_runtime = try policy_backend.runtimeNamespaceStore(alloc);
    defer policy_runtime.deinit();
    var source_users = if (split)
        StorageUserStore.initWithPolicyStore(alloc, source_runtime, policy_runtime)
    else
        StorageUserStore.init(alloc, source_runtime);
    var source_casbin = StorageCasbinAdapter.init(alloc, if (split) policy_runtime else source_runtime);
    var source = try user_manager.UserManager.init(
        alloc,
        source_users.iface(),
        try user_manager.initDefaultEnforcer(alloc, source_casbin.iface()),
    );
    defer source.deinit();

    var admin = try user_manager.Permission.initOwned(alloc, .@"*", "*", .admin);
    defer admin.deinit(alloc);
    var alice = try source.createUserWithMetadata("alice", "secret", &.{admin}, "{\"tenant_id\":\"acme\"}");
    defer alice.deinit(alloc);
    var reader = try user_manager.Permission.initOwned(alloc, .table, "docs", .read);
    defer reader.deinit(alloc);
    try source.addPermissionToSubject("role:tenant-reader", reader);
    try source.addRoleToUser("alice", "role:tenant-reader");
    try source.setSubjectRowFilter("role:tenant-reader", "docs", "{\"term\":{\"tenant_id\":{\"$auth\":\"metadata.tenant_id\"}}}");
    var key_filter = try user_manager.RowFilterEntry.initOwned(alloc, "docs", "{\"term\":{\"tier\":\"gold\"}}");
    defer key_filter.deinit(alloc);
    var key = try source.createApiKey("alice", "ci", &.{reader}, &.{key_filter}, null);
    defer key.deinit(alloc);

    var lease = source.acquireSeedCaptureLease();
    const artifact = try source.exportPortableSeedWithLease(alloc, "seed-auth-7", &lease);
    lease.release();
    defer alloc.free(artifact);
    var streamed = std.Io.Reader.fixed(artifact);
    try portable_seed_contract.validateStream(alloc, "seed-auth-7", &streamed, artifact.len);
    try @import("../storage/hot_standby/seed_topology.zig").validatePortableAuthSeedBody(alloc, "seed-auth-7", artifact);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const target = try std.fs.path.join(alloc, &.{ root, "auth" });
    defer alloc.free(target);
    const topology = @import("../storage/hot_standby/seed_topology.zig");
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(artifact, &hash, .{});
    const digest = std.fmt.bytesToHex(hash, .lower);
    const descriptor = topology.AuthArtifact{
        .path = "auth/auth-seed.json",
        .size_bytes = artifact.len,
        .sha256 = &digest,
    };
    try std.testing.expectError(error.AuthSeedArtifactMismatch, topology.parseAuthArtifact(alloc, "seed-auth-7", descriptor, artifact[1..]));
    const changed = try alloc.dupe(u8, artifact);
    defer alloc.free(changed);
    changed[changed.len - 1] ^= 1;
    try std.testing.expectError(error.SeedLogicalDigestMismatch, topology.parseAuthArtifact(alloc, "seed-auth-7", descriptor, changed));
    {
        const verified = try topology.parseAuthArtifact(alloc, "seed-auth-7", descriptor, artifact);
        defer verified.deinit();
        try verified.install(alloc, lsm_backend.BackendHandle, target);
    }
    try std.testing.expectError(error.AuthSeedTargetNotEmpty, materializePortableSeedToPath(alloc, target, "seed-auth-7", artifact));

    var target_backend = try lsm_backend.BackendHandle.open(alloc, target, .{ .flush_threshold = 1 });
    defer target_backend.close();
    var target_runtime = try target_backend.backend.runtimeNamespaceStore(alloc);
    defer target_runtime.deinit();
    var target_users = StorageUserStore.init(alloc, target_runtime);
    var target_casbin = StorageCasbinAdapter.init(alloc, target_runtime);
    var restored = try user_manager.UserManager.init(
        alloc,
        target_users.iface(),
        try user_manager.initDefaultEnforcer(alloc, target_casbin.iface()),
    );
    defer restored.deinit();

    var authenticated = try restored.authenticateUser("alice", "secret");
    defer authenticated.deinit(alloc);
    try std.testing.expectEqual(alice.instance_id, authenticated.instance_id);
    try std.testing.expectEqualStrings("{\"tenant_id\":\"acme\"}", authenticated.metadata_json);
    try std.testing.expect(try restored.enforce("alice", .table, "docs", .read));
    const roles = try restored.getRolesForUser("alice");
    defer {
        for (roles) |role| alloc.free(role);
        alloc.free(roles);
    }
    try std.testing.expectEqual(@as(usize, 1), roles.len);
    try std.testing.expectEqualStrings("role:tenant-reader", roles[0]);
    const filters = try restored.getRowFilters("alice");
    defer {
        for (filters) |*filter| filter.deinit(alloc);
        alloc.free(filters);
    }
    try std.testing.expectEqual(@as(usize, 1), filters.len);
    try std.testing.expectEqualStrings("docs", filters[0].table);
    var validated = try restored.validateApiKey(key.key.key_id, key.key_secret);
    defer validated.deinit(alloc);
    try std.testing.expectEqualStrings("alice", validated.username);
    try std.testing.expectEqual(@as(usize, 1), validated.permissions.len);
    try std.testing.expectEqual(@as(usize, 2), validated.row_filter.len);
    const effective = (try user_manager.combinedRowFilterForTable(alloc, validated.row_filter, "docs")).?;
    defer effective.deinit(alloc);
    var parsed_effective = try std.json.parseFromSlice(std.json.Value, alloc, effective.json, .{});
    defer parsed_effective.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed_effective.value.object.get("conjuncts").?.array.items.len);
    try std.testing.expect(std.mem.indexOf(u8, effective.json, "\"tenant_id\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, effective.json, "\"tier\":\"gold\"") != null);

    // Change just the account instance, leaving the key bound to its
    // original owner. Both admission paths must reject before creating files.
    const parsed = try record_reader.parseFromSlice(PortableSeed, alloc, artifact, .{});
    defer parsed.deinit();
    const rows = try alloc.dupe(PortableSeedEntry, parsed.value.entries);
    defer alloc.free(rows);
    const foreign_id = try encodeBase64(alloc, &@as([16]u8, @splat(9)));
    defer alloc.free(foreign_id);
    for (rows) |*row| {
        const decoded = try decodeBase64Owned(alloc, row.key_base64);
        defer alloc.free(decoded);
        if (std.mem.eql(u8, decoded, "userinstance:alice")) {
            row.value_base64 = foreign_id;
            break;
        }
    } else return error.MissingInstance;
    const inconsistent = try std.json.Stringify.valueAlloc(alloc, PortableSeed{ .generation = "seed-auth-7", .entries = rows }, .{});
    defer alloc.free(inconsistent);
    var mismatch = std.Io.Reader.fixed(inconsistent);
    try std.testing.expectError(error.InvalidPortableAuthSeed, portable_seed_contract.validateStream(alloc, "seed-auth-7", &mismatch, inconsistent.len));
    const rejected = try std.fs.path.join(alloc, &.{ root, "rejected-auth" });
    defer alloc.free(rejected);
    try std.testing.expectError(error.InvalidPortableAuthSeed, @import("../storage/hot_standby/seed_topology.zig").validatePortableAuthSeedBody(alloc, "seed-auth-7", inconsistent));
    try std.testing.expectError(error.InvalidPortableAuthSeed, materializePortableSeedToPath(alloc, rejected, "seed-auth-7", inconsistent));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, rejected, .{}));

    // Replay a post-seed withdrawal on the restored account. Neither a
    // different principal nor a reused credential ID may take its place.
    const Withdrawal = user_manager.UserManager.KeyWithdrawal;
    try std.testing.expectError(error.ApiKeyNotFound, source.prepareKeyWithdrawal("other", key.key.key_id));
    const event = try source.prepareKeyWithdrawal("alice", key.key.key_id);
    var buf: [Withdrawal.max_bytes]u8 = undefined;
    const payload = try event.encode(&buf);
    try std.testing.expect(std.mem.indexOf(u8, payload, key.key_secret) == null);
    try std.testing.expect(std.mem.indexOf(u8, payload, "alice") == null);
    const decoded = try Withdrawal.decode(alloc, payload);
    try std.testing.expectEqual(event, decoded);
    try std.testing.expectError(error.InvalidKeyWithdrawal, Withdrawal.decode(alloc, payload[0 .. payload.len - 1]));
    var conflict = decoded;
    conflict.auth_key_withdrawal_v1[0] ^= 1;
    try std.testing.expectError(error.KeyWithdrawalConflict, restored.applyKeyWithdrawal(conflict));
    conflict = decoded;
    conflict.created_at_ns ^= 1;
    try std.testing.expectError(error.KeyWithdrawalConflict, restored.applyKeyWithdrawal(conflict));
    const revision = restored.authorization_revision.load(.acquire);
    const principal = try std.fmt.allocPrint(alloc, "api-key:{s}", .{key.key.key_id});
    defer alloc.free(principal);
    const grant = try restored.registerDocumentGrant(revision, "alice", alice.instance_id, principal, hash);
    defer restored.releaseDocumentGrant(grant);
    try restored.confirmDocumentGrant(grant, hash);
    try restored.applyKeyWithdrawal(decoded);
    try std.testing.expectError(error.Forbidden, restored.confirmDocumentGrant(grant, hash));
    try std.testing.expectError(error.ApiKeyNotFound, restored.validateApiKey(key.key.key_id, key.key_secret));
    const after = restored.authorization_revision.load(.acquire);
    try restored.applyKeyWithdrawal(decoded);
    try std.testing.expectEqual(after, restored.authorization_revision.load(.acquire));
    const remaining = try target_users.iface().loadApiKeys(alloc);
    defer alloc.free(remaining);
    try std.testing.expectEqual(@as(usize, 0), remaining.len);

    const wrong_target = try std.fs.path.join(alloc, &.{ root, "wrong-auth" });
    defer alloc.free(wrong_target);
    try std.testing.expectError(
        error.InvalidPortableAuthSeed,
        materializePortableSeedToPath(alloc, wrong_target, "seed-auth-8", artifact),
    );
}

test "usermgr.uncertain API key deletion denies reads and seed capture until retry" {
    const Fault = struct {
        fn unavailable(_: *anyopaque, _: []const u8, _: []const []const u8, _: ?[16]u8) !void {
            return error.StoreUnavailable;
        }
        fn lostReply(ptr: *anyopaque, owner: []const u8, ids: []const []const u8, deleting: ?[16]u8) !void {
            try StorageUserStore.withdrawCredentials(ptr, owner, ids, deleting);
            return error.StoreUnavailable;
        }
    };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |lost_reply| {
        var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
        defer backend.close();
        var runtime = try backend.runtimeNamespaceStore(a);
        defer runtime.deinit();
        var users = StorageUserStore.init(a, runtime);
        var policies = StorageCasbinAdapter.init(a, runtime);
        var manager = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
        defer manager.deinit();
        var user = try manager.createUser("reader", "initial", &.{});
        defer user.deinit(a);
        var key = try manager.createApiKey("reader", "limited", &.{}, &.{}, null);
        defer key.deinit(a);
        const id = key.key.key_id;
        var sibling = try manager.createApiKey("reader", "second", &.{}, &.{}, null);
        defer sibling.deinit(a);
        var last = try manager.createApiKey("reader", "last", &.{}, &.{}, null);
        defer last.deinit(a);
        const principal = try std.fmt.allocPrint(a, "api-key:{s}", .{id});
        defer a.free(principal);
        const instance = try manager.currentUserInstance("reader");
        const revision = manager.authorization_revision.load(.acquire);
        const digest: [32]u8 = @splat(9);
        const grant = try manager.registerDocumentGrant(revision, "reader", instance, principal, digest);
        defer manager.releaseDocumentGrant(grant);
        try manager.confirmDocumentGrant(grant, digest);
        try std.testing.expect(try manager.sqlRetainedCredentialPermits(instance, principal, "docs", 1));
        var other = try manager.createUser("other", "initial", &.{});
        defer other.deinit(a);
        var unrelated = try manager.createApiKey("other", "third", &.{}, &.{}, null);
        defer unrelated.deinit(a);
        try std.testing.expectError(error.ApiKeyNotFound, manager.store.revokeApiKeys("reader", &.{ id, unrelated.key.key_id }));
        const rows = try manager.store.loadApiKeys(a);
        defer {
            for (rows) |*row| row.deinit(a);
            a.free(rows);
        }
        try std.testing.expectEqual(@as(usize, 4), rows.len);
        var broken = manager.store.vtable.*;
        broken.withdraw_credentials = if (lost_reply) Fault.lostReply else Fault.unavailable;
        manager.store.vtable = &broken;
        try std.testing.expectError(error.StoreUnavailable, manager.deleteApiKey("reader", id));
        try std.testing.expectError(error.ApiKeyNotFound, manager.validateApiKey(id, key.key_secret));
        try std.testing.expectError(error.Forbidden, manager.confirmDocumentGrant(grant, digest));
        const current = manager.authorization_revision.load(.acquire);
        try std.testing.expect(current != revision);
        try std.testing.expectError(error.Forbidden, manager.registerDocumentGrant(current, "reader", instance, principal, digest));
        try std.testing.expectError(error.Forbidden, manager.producerReadSnapshot(current, principal));
        try std.testing.expect(!try manager.sqlRetainedCredentialPermits(instance, principal, "docs", 1));
        try std.testing.expectError(error.ApiKeyNotFound, manager.deleteApiKey("other", id));
        try std.testing.expectError(error.StoreUnavailable, manager.deleteUser("reader"));
        try std.testing.expectError(error.UserNotFound, manager.currentUserInstance("reader"));
        try std.testing.expectError(error.UserNotFound, manager.authenticateUser("reader", "initial"));
        try std.testing.expectError(error.UserExists, manager.createUser("reader", "replacement", &.{}));
        try std.testing.expectError(error.ApiKeyNotFound, manager.validateApiKey(sibling.key.key_id, sibling.key_secret));
        try std.testing.expectError(error.ApiKeyNotFound, manager.validateApiKey(last.key.key_id, last.key_secret));
        {
            var lease = manager.acquireSeedCaptureLease();
            defer lease.release();
            try std.testing.expectError(error.ApiKeyRevocationPending, manager.exportPortableSeedWithLease(a, "generation", &lease));
        }
        if (lost_reply) {
            // Rehydrate from the store before the original manager can retry.
            var cold = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
            defer cold.deinit();
            try std.testing.expectError(error.UserNotFound, cold.currentUserInstance("reader"));
            try std.testing.expectError(error.ApiKeyNotFound, cold.validateApiKey(id, key.key_secret));
            try std.testing.expectError(error.ApiKeyNotFound, cold.validateApiKey(sibling.key.key_id, sibling.key_secret));
            try std.testing.expectError(error.ApiKeyNotFound, cold.validateApiKey(last.key.key_id, last.key_secret));
        }
        manager.store = users.iface();
        if (lost_reply) {
            try manager.deleteUser("reader");
        } else {
            try manager.deleteApiKey("reader", id);
            try manager.deleteApiKey("reader", sibling.key.key_id);
            try manager.deleteApiKey("reader", last.key.key_id);
            var lease = manager.acquireSeedCaptureLease();
            defer lease.release();
            try std.testing.expectError(error.UserDeletionPending, manager.exportPortableSeedWithLease(a, "generation", &lease));
        }
        if (!lost_reply) try manager.deleteUser("reader");
        try std.testing.expectEqual(@as(usize, 0), manager.pending_key_deletes.count());
        try std.testing.expectError(error.ApiKeyNotFound, manager.deleteApiKey("reader", id));
        var reopened = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
        defer reopened.deinit();
        try std.testing.expectError(error.ApiKeyNotFound, reopened.validateApiKey(id, key.key_secret));
        try std.testing.expectError(error.ApiKeyNotFound, reopened.validateApiKey(sibling.key.key_id, sibling.key_secret));
        try std.testing.expectError(error.ApiKeyNotFound, reopened.validateApiKey(last.key.key_id, last.key_secret));
        try std.testing.expect(reopened.api_keys.contains(unrelated.key.key_id));
        try std.testing.expectError(error.UserNotFound, reopened.currentUserInstance("reader"));
    }
}

test "usermgr.split disk stores resume interrupted account deletion before username reuse" {
    const Fault = struct {
        fn unavailable(_: *anyopaque, _: []const u8, _: usize, _: []const []const u8) !usize {
            return error.PolicyUnavailable;
        }
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const accounts = try std.fs.path.join(a, &.{ root, "accounts" });
    defer a.free(accounts);
    const rules = try std.fs.path.join(a, &.{ root, "rules" });
    defer a.free(rules);
    var original: [16]u8 = undefined;
    for (0..4) |boot| {
        var backend = try lsm_backend.BackendHandle.open(a, accounts, .{ .flush_threshold = 1 });
        defer backend.close();
        var runtime = try backend.backend.runtimeNamespaceStore(a);
        defer runtime.deinit();
        var policy_backend = try lsm_backend.BackendHandle.open(a, rules, .{ .flush_threshold = 1 });
        defer policy_backend.close();
        var policy_runtime = try policy_backend.backend.runtimeNamespaceStore(a);
        defer policy_runtime.deinit();
        var users = StorageUserStore.initWithPolicyStore(a, runtime, policy_runtime);
        var policies = StorageCasbinAdapter.init(a, policy_runtime);
        var adapter = policies.iface();
        var broken = adapter.vtable.*;
        broken.remove_filtered_policy = Fault.unavailable;
        if (boot < 2) adapter.vtable = &broken;
        const enforcer = try user_manager.initDefaultEnforcer(a, adapter);
        if (boot == 1) {
            try std.testing.expectError(error.PolicyUnavailable, user_manager.UserManager.init(a, users.iface(), enforcer));
            continue;
        }
        var manager = try user_manager.UserManager.init(a, users.iface(), enforcer);
        defer manager.deinit();
        if (boot == 0) {
            var read = try user_manager.Permission.initOwned(a, .table, "docs", .read);
            defer read.deinit(a);
            var account = try manager.createUser("reader", "old", &.{read});
            defer account.deinit(a);
            original = account.instance_id;
            try manager.addRoleToUser("reader", "role:tenant-reader");
            try manager.setRowFilter("reader", "docs", "{}");
            var key = try manager.createApiKey("reader", "ci", &.{read}, &.{}, null);
            defer key.deinit(a);
            try std.testing.expectError(error.PolicyUnavailable, manager.deleteUser("reader"));
            try std.testing.expectError(error.UserNotFound, manager.authenticateUser("reader", "old"));
            try std.testing.expectError(error.ApiKeyNotFound, manager.validateApiKey(key.key.key_id, key.key_secret));
            try std.testing.expectError(error.UserExists, manager.createUser("reader", "new", &.{}));
            try std.testing.expectError(error.UserDeletionPending, users.iface().exportPortableSeed(a, "pending"));
            continue;
        }
        if (boot == 2) {
            try std.testing.expectError(error.UserNotFound, manager.currentUserInstance("reader"));
            var replacement = try manager.createUser("reader", "new", &.{});
            defer replacement.deinit(a);
            try std.testing.expectError(error.InvalidUserIdentity, StorageUserStore.withdrawCredentials(&users, "reader", &.{}, original));
        }
        var current = try manager.authenticateUser("reader", "new");
        defer current.deinit(a);
        try std.testing.expect(!std.meta.eql(original, current.instance_id));
        try std.testing.expectEqual(@as(usize, 0), manager.api_keys.count());
        try std.testing.expect(!try manager.enforce("reader", .table, "docs", .read));
        try std.testing.expectEqual(@as(usize, 0), manager.enforcer.policies.items.len);
    }
}

test "usermgr.cold open rejects duplicate principals before writing released identity upgrades" {
    const a = std.testing.allocator;
    var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    var users = StorageUserStore.init(a, runtime);
    var policies = StorageCasbinAdapter.init(a, runtime);
    const ns = users_namespace;
    const shared: [16]u8 = @splat(7);
    {
        var txn = try runtime.beginWrite();
        errdefer txn.abort();
        try txn.put(ns, "userpass:a", "legacy");
        try txn.put(ns, "userpass:b", "first");
        try txn.put(ns, "userpass:c", "second");
        try txn.put(ns, "userinstance:b", &shared);
        try txn.put(ns, "userinstance:c", &shared);
        try txn.commit();
    }
    try std.testing.expectError(error.InvalidUserIdentity, user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface())));
    const replacement: [16]u8 = @splat(8);
    {
        var txn = try runtime.beginWrite();
        errdefer txn.abort();
        try std.testing.expectError(error.NotFound, txn.get(ns, "userinstance:a"));
        try txn.put(ns, "userinstance:c", &replacement);
        try txn.put(ns, "apikey:invalid", "{}");
        try txn.commit();
    }
    try std.testing.expectError(error.MissingField, user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface())));
    {
        var txn = try runtime.beginWrite();
        errdefer txn.abort();
        try std.testing.expectError(error.NotFound, txn.get(ns, "userinstance:a"));
        try txn.delete(ns, "apikey:invalid");
        try txn.commit();
    }
    var upgraded: [16]u8 = undefined;
    for (0..2) |boot| {
        var manager = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
        defer manager.deinit();
        const current = try manager.currentUserInstance("a");
        try std.testing.expect(!std.mem.allEqual(u8, &current, 0));
        if (boot == 0) upgraded = current;
        try std.testing.expectEqual(upgraded, current);
        try std.testing.expectEqual(shared, try manager.currentUserInstance("b"));
        try std.testing.expectEqual(replacement, try manager.currentUserInstance("c"));
    }
}

test "usermgr.bind legacy API keys once and reject orphaned or reassigned records" {
    const a = std.testing.allocator;
    var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    var users = StorageUserStore.init(a, runtime);
    var policies = StorageCasbinAdapter.init(a, runtime);
    var source = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
    defer source.deinit();
    var owner = try source.createUser("reader", "old", &.{});
    defer owner.deinit(a);
    var key = try source.createApiKey("reader", "ci", &.{}, &.{}, null);
    defer key.deinit(a);
    const id = key.key.key_id;
    const original = source.api_keys.get(id).?;
    try std.testing.expectEqual(owner.instance_id, original.owner_instance.?);
    const raw = try encodePersistedApiKey(a, original);
    defer a.free(raw);
    var legacy = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer legacy.deinit();
    try std.testing.expect(legacy.value.object.orderedRemove("owner_instance"));
    const body = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(legacy.value, .{})});
    defer a.free(body);
    const row = try std.fmt.allocPrint(a, "apikey:{s}", .{id});
    defer a.free(row);
    {
        var txn = try runtime.beginWrite();
        errdefer txn.abort();
        try txn.put(users_namespace, row, body);
        try txn.commit();
    }
    {
        const old_seed = try users.iface().exportPortableSeed(a, "legacy");
        defer a.free(old_seed);
        const parsed = try portable_seed_contract.parse(a, "legacy", old_seed);
        defer parsed.deinit();
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
        defer a.free(root);
        const target = try std.fs.path.join(a, &.{ root, "auth" });
        defer a.free(target);
        try parsed.install(a, lsm_backend.BackendHandle, target);
        var disk = try lsm_backend.BackendHandle.open(a, target, .{ .flush_threshold = 1 });
        defer disk.close();
        var restored = try disk.backend.runtimeNamespaceStore(a);
        defer restored.deinit();
        var restored_users = StorageUserStore.init(a, restored);
        var restored_policies = StorageCasbinAdapter.init(a, restored);
        var migrated = try user_manager.UserManager.init(a, restored_users.iface(), try user_manager.initDefaultEnforcer(a, restored_policies.iface()));
        defer migrated.deinit();
        var identity = try migrated.validateApiKey(id, key.key_secret);
        defer identity.deinit(a);
        try std.testing.expectEqual(owner.instance_id, migrated.api_keys.get(id).?.owner_instance.?);
    }
    {
        var upgraded = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
        defer upgraded.deinit();
        var identity = try upgraded.validateApiKey(id, key.key_secret);
        defer identity.deinit(a);
        try std.testing.expectEqualStrings("reader", identity.username);
    }
    const bound = try users.iface().loadApiKeys(a);
    defer {
        for (bound) |*record| record.deinit(a);
        a.free(bound);
    }
    try std.testing.expectEqual(owner.instance_id, bound[0].owner_instance.?);
    // Simulate a partial historical delete, then a different account using
    // the same name. Neither state may publish the prior credential.
    try std.testing.expect(try users.iface().deleteUser("reader"));
    try std.testing.expectError(error.InvalidPortableAuthSeed, users.iface().exportPortableSeed(a, "orphan"));
    try std.testing.expectError(error.InvalidApiKeyOwner, user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface())));
    owner.instance_id[0] ^= 1;
    try users.iface().saveUser(a, &owner);
    try std.testing.expectError(error.InvalidPortableAuthSeed, users.iface().exportPortableSeed(a, "reassigned"));
    try std.testing.expectError(error.InvalidApiKeyOwner, user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface())));
}

test "usermgr.seed capture rejects malformed credentials and duplicate identities" {
    const a = std.testing.allocator;
    var identities = portable_seed_contract.Identities.init(a);
    defer identities.deinit();
    const ns = portable_seed_contract.users_namespace;
    const id: [16]u8 = @splat(4);
    try identities.observe(ns, "userinstance:reader", &id);
    try std.testing.expectError(error.InvalidPortableAuthSeed, identities.observe(ns, "userinstance:other", &id));
    try std.testing.expectError(error.InvalidPortableAuthSeed, identities.observe(ns, "userinstance:short", id[0..15]));
    try std.testing.expectError(error.InvalidPortableAuthSeed, identities.observe(ns, "userinstance:zero", &@as([16]u8, @splat(0))));
    try std.testing.expectError(error.InvalidPortableAuthSeed, identities.observe(ns, "apikey:ci", "{\"key_id\":\"ci\",\"username\":\"reader\"}"));
    try std.testing.expectError(error.InvalidPortableAuthSeed, identities.observe(ns, "userpass:reader", user_manager.deletion_marker));
}

test "usermgr.HA withdrawal reaches the promoted standby through the durable WAL" {
    const ha = @import("../replication/hot_standby/mod.zig");
    const record = @import("antfly_local_sources").storage_db_replication_record;
    const withdrawal = @import("ha_withdrawal.zig");
    const Receiver = struct {
        fn apply(ctx: *anyopaque, entry: record.RecordView) !void {
            const manager: *user_manager.UserManager = @ptrCast(@alignCast(ctx));
            try withdrawal.replay(manager, entry);
        }
    };
    const Writer = struct {
        primary: *ha.primary.Primary,
        manager: *user_manager.UserManager,
        hot_standby_cfg: struct { primary_sync_policy: ha.primary.SyncPolicy },
        hot_standby_mutation_barrier: @import("antfly_runtime_abi").mutation_barrier.MutationBarrier = .{},
        hot_standby_public_gate_state: @import("../storage/hot_standby/public_gate_state.zig").State = .{},
        waited: bool = false,

        fn submit(ptr: *anyopaque, event: user_manager.UserManager.KeyWithdrawal) user_manager.UserManager.KeyWithdrawalPublisher.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return withdrawal.publish(self, self.manager, event);
        }

        fn confirm(ptr: *anyopaque) user_manager.UserManager.KeyWithdrawalPublisher.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return withdrawal.confirmAbsent(self);
        }

        pub fn acknowledgeHotStandbyExistingCatalog(self: *@This()) !void {
            try self.acknowledgeHotStandbyCatalogCreate(self.primary.lastLsn());
        }

        pub fn appendHotStandbyCatalogCreate(self: *@This(), payload: []const u8) !u64 {
            const lsn = try self.primary.append(.{ .kind = .metadata_mutation, .payload_codec = .json, .table_id = 0, .shard_id = 0, .payload = payload });
            try self.primary.log.wal.sync(true);
            return lsn;
        }

        pub fn acknowledgeHotStandbyCatalogCreate(self: *@This(), lsn: u64) !void {
            var snapshot = self.hot_standby_mutation_barrier.tryAcquireExclusive() orelse return error.BarrierStillHeld;
            defer snapshot.release();
            self.waited = true;
            if (!(try ha.commit_gate.evaluate(self.primary, lsn, self.hot_standby_cfg.primary_sync_policy)).shouldAcknowledge())
                return error.SyncPolicyUnsatisfied;
        }
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const paths = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", paths);
    const identity = ha.primary.Identity{ .cluster_id = 17, .table_id = 0, .shard_id = 0, .timeline_id = 1, .epoch = 1 };
    const log = try std.fs.path.joinZ(paths, &.{ root, "wal" });
    const slots = try std.fs.path.joinZ(paths, &.{ root, "slots" });
    var standby = try ha.standby.Standby.open(a, (try std.fs.path.joinZ(paths, &.{ root, "receive" })).ptr, (try std.fs.path.joinZ(paths, &.{ root, "progress" })).ptr, identity, .{});
    defer standby.close();
    var store = user_manager.MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var replica = try user_manager.UserManager.init(a, store.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
    defer replica.deinit();
    var account = try replica.createUser("reader", "initial", &.{});
    defer account.deinit(a);
    var key = try replica.createApiKey("reader", "withdraw", &.{}, &.{}, null);
    defer key.deinit(a);
    var local_store = user_manager.MemoryStore.init(a);
    defer local_store.deinit();
    try local_store.iface().saveUser(a, &account);
    try local_store.iface().saveApiKey(a, &store.api_keys.items[0]);
    var local = try user_manager.UserManager.init(a, local_store.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
    defer local.deinit();
    const policy = ha.primary.SyncPolicy{ .mode = .remote_apply, .standby_names = &.{"backup"}, .failure_policy = .block };
    {
        var primary = try ha.primary.Primary.open(a, log.ptr, slots.ptr, identity, .{});
        defer primary.close();
        try primary.createSlot("backup", 0);
        var writer = Writer{ .primary = &primary, .manager = &local, .hot_standby_cfg = .{ .primary_sync_policy = policy } };
        local.auth_mutations = .{ .replicated_keys = .{ .ptr = &writer, .publish = Writer.submit, .confirm_absent = Writer.confirm } };
        replica.auth_mutations = .seeded;
        try std.testing.expectError(error.HAAuthMutationNotReplicated, replica.deleteApiKey("reader", key.key.key_id));
        try std.testing.expectError(error.HAAuthMutationNotReplicated, local.createApiKey("reader", "local", &.{}, &.{}, null));
        try std.testing.expectError(error.HAAuthMutationNotReplicated, local.deleteUser("reader"));
        try std.testing.expectError(error.HAAuthMutationNotReplicated, local.updatePassword("reader", "replacement"));
        try std.testing.expectError(error.HAAuthMutationNotReplicated, replica.addRoleToSubject("reader", "role:reader"));
        try std.testing.expectError(error.HAAuthMutationNotReplicated, replica.removePermissionFromUser("reader", "docs", .table));
        try std.testing.expectError(error.HAAuthMutationNotReplicated, local.setRowFilter("reader", "docs", "{}"));
        defer local.auth_mutations = .seeded;
        writer.hot_standby_cfg.primary_sync_policy.standby_names = &.{ "backup", "second" };
        try std.testing.expectError(error.KeyWithdrawalUnavailable, local.deleteApiKey("reader", key.key.key_id));
        try std.testing.expectEqual(@as(u64, 0), primary.lastLsn());
        writer.hot_standby_cfg.primary_sync_policy = .{ .mode = .remote_apply, .required = 2, .standby_names = &.{ "backup", "backup" } };
        try std.testing.expectError(error.KeyWithdrawalUnavailable, local.deleteApiKey("reader", key.key.key_id));
        try std.testing.expectEqual(@as(u64, 0), primary.lastLsn());
        writer.hot_standby_cfg.primary_sync_policy = policy;
        try std.testing.expectError(error.KeyWithdrawalOutcomeUnknown, local.deleteApiKey("reader", key.key.key_id));
        try std.testing.expect(writer.waited);
        try std.testing.expectError(error.KeyWithdrawalOutcomeUnknown, local.deleteApiKey("reader", key.key.key_id));
        try std.testing.expectEqual(@as(u64, 1), primary.lastLsn());
        try std.testing.expectError(error.ApiKeyNotFound, local.validateApiKey(key.key.key_id, key.key_secret));
        try std.testing.expect(replica.api_keys.contains(key.key.key_id));
    }
    var primary = try ha.primary.Primary.open(a, log.ptr, slots.ptr, identity, .{});
    defer primary.close();
    var reopened = try user_manager.UserManager.init(a, local_store.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
    defer reopened.deinit();
    var writer = Writer{ .primary = &primary, .manager = &reopened, .hot_standby_cfg = .{ .primary_sync_policy = policy } };
    reopened.auth_mutations = .{ .replicated_keys = .{ .ptr = &writer, .publish = Writer.submit, .confirm_absent = Writer.confirm } };
    try std.testing.expectError(error.KeyWithdrawalOutcomeUnknown, reopened.deleteApiKey("reader", key.key.key_id));
    const result = try ha.session.replicateAvailable(a, &primary, "backup", &standby, &replica, Receiver.apply);
    try std.testing.expectEqual(@as(usize, 1), result.applied_count);
    try std.testing.expect((try ha.commit_gate.evaluate(&primary, 1, policy)).shouldAcknowledge());
    try std.testing.expectError(error.ApiKeyNotFound, reopened.deleteApiKey("reader", key.key.key_id));
    writer.hot_standby_cfg.primary_sync_policy = .{ .mode = .remote_apply, .selection = .all, .standby_names = &.{ "backup", "second" } };
    try std.testing.expectError(error.KeyWithdrawalOutcomeUnknown, reopened.deleteApiKey("reader", key.key.key_id));
    try primary.createSlot("second", 0);
    try primary.standbyStatusUpdate("second", 1, 1, 0);
    try std.testing.expectError(error.KeyWithdrawalOutcomeUnknown, reopened.deleteApiKey("reader", key.key.key_id));
    try primary.standbyStatusUpdate("second", 1, 1, 1);
    try std.testing.expectError(error.ApiKeyNotFound, reopened.deleteApiKey("reader", key.key.key_id));
    try std.testing.expectEqual(@as(u64, 1), primary.lastLsn());
    _ = try standby.promote(.{ .new_timeline_id = 2, .new_epoch = 2, .required_lsn = 1, .fencing_confirmed = true });
    try std.testing.expectError(error.ApiKeyNotFound, replica.validateApiKey(key.key.key_id, key.key_secret));
}

test "usermgr.request exclusions cannot become durable grants and unknown seed grants fail before install" {
    const a = std.testing.allocator;
    var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    var users = StorageUserStore.init(a, runtime);
    var policies = StorageCasbinAdapter.init(a, runtime);
    var manager = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var grant = try user_manager.Permission.initOwned(a, .table, "docs", .write);
    defer grant.deinit(a);
    var excluded = grant;
    excluded.deny_mutation = true;
    try std.testing.expectError(error.InvalidPermissionType, manager.createUser("writer", "test", &.{excluded}));
    var writer = try manager.createUser("writer", "test", &.{grant});
    defer writer.deinit(a);
    try std.testing.expectError(error.InvalidPermissionType, manager.addPermissionToSubject("role", excluded));
    try std.testing.expectError(error.InvalidPermissionType, manager.addPermissionToUser("writer", excluded));
    try std.testing.expectError(error.InvalidPermissionType, manager.createApiKey("writer", "invalid", &.{excluded}, &.{}, null));
    try std.testing.expectEqual(@as(usize, 0), manager.api_keys.count());
    var issued = try manager.createApiKey("writer", "scoped", &.{grant}, &.{}, null);
    defer issued.deinit(a);
    const record = manager.api_keys.get(issued.key.key_id).?;
    const raw = try encodePersistedApiKey(a, record);
    defer a.free(raw);
    const row = try std.fmt.allocPrint(a, "apikey:{s}", .{issued.key.key_id});
    defer a.free(row);
    var ids = portable_seed_contract.Identities.init(a);
    defer ids.deinit();
    try ids.observe(portable_seed_contract.users_namespace, row, raw);
    for ([_][]const u8{ "type", "resource_type" }) |field| {
        var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        const permission = &parsed.value.object.get("permissions").?.array.items[0];
        permission.object.getPtr(field).?.* = .{ .string = "unknown" };
        const malformed = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(parsed.value, .{})});
        defer a.free(malformed);
        try std.testing.expectError(error.InvalidPortableAuthSeed, ids.observe(portable_seed_contract.users_namespace, row, malformed));
    }
}

test "usermgr.row filter replacement survives failed commit lost reply and seed reopen" {
    const a = std.testing.allocator;
    const Fault = struct {
        fn lostInitial(ptr: *anyopaque, alloc: Allocator, rules: []const casbin.Rule) !void {
            try StorageCasbinAdapter.addPolicies(ptr, alloc, rules);
            return error.ReplyLost;
        }
        fn fail(_: *anyopaque, _: casbin.Rule, _: casbin.Rule) !void {
            return error.PolicyUnavailable;
        }
        fn lost(ptr: *anyopaque, prior: casbin.Rule, replacement: casbin.Rule) !void {
            try StorageCasbinAdapter.replacePolicy(ptr, prior, replacement);
            return error.ReplyLost;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const live = try std.fs.path.join(a, &.{ root, "live" });
    defer a.free(live);
    const restored = try std.fs.path.join(a, &.{ root, "restored" });
    defer a.free(restored);
    const old = "{\"term\":{\"tenant\":\"a::b\"}}";
    const next = "{\"term\":{\"tenant\":\"c::d\"}}";
    for (0..4) |boot| {
        var backend = try lsm_backend.BackendHandle.open(a, if (boot == 3) restored else live, .{ .flush_threshold = 1 });
        defer backend.close();
        var runtime = try backend.backend.runtimeNamespaceStore(a);
        defer runtime.deinit();
        var users = StorageUserStore.init(a, runtime);
        var policies = StorageCasbinAdapter.init(a, runtime);
        var adapter = policies.iface();
        var injected = adapter.vtable.*;
        adapter.vtable = &injected;
        var manager = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, adapter));
        defer manager.deinit();
        if (boot == 0) {
            var account = try manager.createUser("reader", "local", &.{});
            defer account.deinit(a);
            injected.add_policies = Fault.lostInitial;
            try manager.setRowFilter("reader", "docs", old);
            injected.add_policies = StorageCasbinAdapter.addPolicies;
            injected.replace_policy = Fault.fail;
            try std.testing.expectError(error.PolicyUnavailable, manager.setRowFilter("reader", "docs", next));
        }
        const filter = try manager.getRowFilter("reader", "docs");
        defer a.free(filter);
        try std.testing.expectEqualStrings(if (boot < 2) old else next, filter);
        if (boot == 1) {
            injected.replace_policy = Fault.lost;
            try manager.setRowFilter("reader", "docs", next);
            const confirmed = try manager.getRowFilter("reader", "docs");
            defer a.free(confirmed);
            try std.testing.expectEqualStrings(next, confirmed);
            // A stale adapter can confirm the same change but cannot overwrite it.
            var prior = try casbin.Rule.initOwned(a, "p2", &.{ "reader", "docs", old });
            defer prior.deinit(a);
            var different = try casbin.Rule.initOwned(a, "p2", &.{ "reader", "docs", "null" });
            defer different.deinit(a);
            try std.testing.expectError(error.PolicyConflict, StorageCasbinAdapter.replacePolicy(&policies, prior, different));
            try StorageCasbinAdapter.replacePolicy(&policies, prior, manager.enforcer.policies.items[0]);
        }
        if (boot == 2) {
            const seed = try users.iface().exportPortableSeed(a, "filters");
            defer a.free(seed);
            try materializePortableSeedToPath(a, restored, "filters", seed);
        }
        if (boot == 3) {
            try manager.removeRowFilter("reader", "docs");
            try std.testing.expectError(error.RowFilterNotFound, manager.getRowFilter("reader", "docs"));
        }
    }
}

test "usermgr.malformed row policy blocks local open and portable restore" {
    const a = std.testing.allocator;
    var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    var policies = StorageCasbinAdapter.init(a, runtime);
    const malformed = "p2::reader::docs::{";
    {
        var txn = try runtime.beginWrite();
        errdefer txn.abort();
        try txn.put(casbin_namespace, malformed, "1");
        try txn.commit();
    }
    try std.testing.expectError(error.InvalidCasbinKey, user_manager.initDefaultEnforcer(a, policies.iface()));
    var ids = portable_seed_contract.Identities.init(a);
    defer ids.deinit();
    try std.testing.expectError(error.InvalidPortableAuthSeed, ids.observe(portable_seed_contract.casbin_namespace, malformed, "1"));
}

test "usermgr.unconfirmed filters fence credentials mapped roles and seed capture until exact retry" {
    const Fault = struct {
        fn offline(_: *anyopaque, _: Allocator) ![]casbin.Rule {
            return error.PolicyUnavailable;
        }
        fn insert(ptr: *anyopaque, alloc: Allocator, rules: []const casbin.Rule) !void {
            try StorageCasbinAdapter.addPolicies(ptr, alloc, rules);
            return error.ReplyLost;
        }
        fn replace(ptr: *anyopaque, old: casbin.Rule, new: casbin.Rule) !void {
            try StorageCasbinAdapter.replacePolicy(ptr, old, new);
            return error.ReplyLost;
        }
        fn forbidden(_: *anyopaque, _: casbin.Rule, _: casbin.Rule) !void {
            return error.UnexpectedReplay;
        }
    };
    const a = std.testing.allocator;
    var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    var users = StorageUserStore.init(a, runtime);
    var policies = StorageCasbinAdapter.init(a, runtime);
    var adapter = policies.iface();
    var injected = adapter.vtable.*;
    adapter.vtable = &injected;
    var manager = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, adapter));
    defer manager.deinit();
    var account = try manager.createUser("reader", "test", &.{});
    defer account.deinit(a);
    var key = try manager.createApiKey("reader", "dependent", &.{}, &.{}, null);
    defer key.deinit(a);
    const old = "{\"tenant\":1}";
    const next = "{\"tenant\":2}";
    try manager.setRowFilter("reader", "docs", old);
    try manager.addRoleToSubject("role:reader", "group:restricted");
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const roots = &[_][]const u8{"role:reader"};
    const before = try manager.acquireWatchedPolicy(arena.allocator(), "oauth:reader", roots);
    defer before.graph.release();
    defer before.watch.release();
    const other = try manager.acquireWatchedPolicy(arena.allocator(), "oauth:other", &.{"role:unrelated"});
    defer other.graph.release();
    defer other.watch.release();

    injected.load_policies = Fault.offline;
    injected.replace_policy = Fault.replace;
    injected.add_policies = Fault.insert;
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.setRowFilter("reader", "docs", next));
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.setSubjectRowFilter("group:restricted", "docs", next));
    try std.testing.expect(!before.watch.current());
    try std.testing.expect(other.watch.current());
    try std.testing.expectError(error.Unauthorized, manager.acquireWatchedPolicy(arena.allocator(), "oauth:reader", roots));
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.getRowFilters("reader"));
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.validateApiKey(key.key.key_id, key.key_secret));
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.setRowFilter("reader", "docs", old));
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.setRowFilter("reader", "docs", next));
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.removeRowFilter("reader", "docs"));
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.deleteUser("reader"));
    {
        var lease = manager.acquireSeedCaptureLease();
        defer lease.release();
        try std.testing.expectError(error.PolicyOutcomeUnknown, manager.exportPortableSeedWithLease(a, "unconfirmed", &lease));
    }

    injected.load_policies = StorageCasbinAdapter.loadPolicies;
    injected.replace_policy = Fault.forbidden;
    try manager.setRowFilter("reader", "docs", next);
    var verified = try manager.validateApiKey(key.key.key_id, key.key_secret);
    defer verified.deinit(a);
    try std.testing.expectEqualStrings(next, verified.row_filter[0].filter);
    try std.testing.expectError(error.Unauthorized, manager.acquireWatchedPolicy(arena.allocator(), "oauth:reader", roots));
    try manager.setSubjectRowFilter("group:restricted", "docs", next);
    const admitted = try manager.acquireWatchedPolicy(arena.allocator(), "oauth:reader", roots);
    defer admitted.graph.release();
    defer admitted.watch.release();
    try std.testing.expectEqualStrings(next, admitted.policy.filters[0].filter);
    try std.testing.expect(!before.watch.current());
    try std.testing.expect(other.watch.current());
    // When the write never reached storage and readback failed, a later
    // confirmed refusal restores the old grant and its mapped-role snapshot.
    injected.load_policies = Fault.offline;
    try std.testing.expectError(error.PolicyOutcomeUnknown, manager.setSubjectRowFilter("group:restricted", "docs", old));
    try std.testing.expect(!admitted.watch.current());
    try std.testing.expectError(error.Unauthorized, manager.acquireWatchedPolicy(arena.allocator(), "oauth:reader", roots));
    injected.load_policies = StorageCasbinAdapter.loadPolicies;
    try std.testing.expectError(error.UnexpectedReplay, manager.setSubjectRowFilter("group:restricted", "docs", old));
    const recovered = try manager.acquireWatchedPolicy(arena.allocator(), "oauth:reader", roots);
    defer recovered.graph.release();
    defer recovered.watch.release();
    try std.testing.expectEqualStrings(next, recovered.policy.filters[0].filter);
    var lease = manager.acquireSeedCaptureLease();
    defer lease.release();
    const seed = try manager.exportPortableSeedWithLease(a, "confirmed", &lease);
    defer a.free(seed);
}

test "usermgr.exact restriction removal resolves lost replies and never masks a later restore" {
    const Fault = struct {
        fn lost(ptr: *anyopaque, rules: []const casbin.Rule) !void {
            try StorageCasbinAdapter.removePolicies(ptr, rules);
            return error.ReplyLost;
        }
        fn offline(_: *anyopaque, _: Allocator) ![]casbin.Rule {
            return error.PolicyUnavailable;
        }
        fn refused(_: *anyopaque, _: []const casbin.Rule) !void {
            return error.PolicyUnavailable;
        }
    };
    const a = std.testing.allocator;
    var backend = lsm_backend.Backend.init(a, .{ .flush_threshold = 1 });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    var users = StorageUserStore.init(a, runtime);
    var policies = StorageCasbinAdapter.init(a, runtime);
    var adapter = policies.iface();
    var injected = adapter.vtable.*;
    adapter.vtable = &injected;
    const filter = "{\"tenant\":1}";
    {
        var manager = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, adapter));
        defer manager.deinit();
        try std.testing.expectError(error.InvalidPolicyKey, manager.createUser("", "test", &.{}));
        try manager.setSubjectRowFilter("reader", "docs", filter);
        try manager.setSubjectRowFilter("reader", "docs2", filter);
        try std.testing.expectError(error.InvalidPolicyKey, manager.removeSubjectRowFilter("reader", ""));
        try std.testing.expectError(error.InvalidPolicyKey, manager.removeSubjectRowFilter("", "docs"));
        try std.testing.expectError(error.InvalidPolicyKey, manager.getSubjectRowFilter("reader", ""));
        try std.testing.expectError(error.InvalidPolicyKey, manager.listSubjectRowFilters(""));
        var stale = try casbin.Rule.initOwned(a, "p2", &.{ "reader", "docs", "null" });
        defer stale.deinit(a);
        try std.testing.expectError(error.PolicyConflict, adapter.addPolicies(a, &.{stale}));
        try std.testing.expectError(error.PolicyConflict, adapter.removePolicies(&.{stale}));
        injected.remove_policies = Fault.lost;
        try manager.removeSubjectRowFilter("reader", "docs");
        try manager.setSubjectRowFilter("reader", "docs", filter);
        for ([_]bool{ false, true }) |committed| {
            injected.load_policies = Fault.offline;
            injected.remove_policies = if (committed) Fault.lost else Fault.refused;
            try std.testing.expectError(error.PolicyOutcomeUnknown, manager.removeSubjectRowFilter("reader", "docs"));
            try std.testing.expectError(error.PolicyOutcomeUnknown, manager.getSubjectRowFilter("reader", "docs"));
            try std.testing.expectError(error.PolicyOutcomeUnknown, manager.setSubjectRowFilter("reader", "docs", filter));
            const other = try manager.getSubjectRowFilter("reader", "docs2");
            defer a.free(other);
            injected.load_policies = StorageCasbinAdapter.loadPolicies;
            injected.remove_policies = Fault.refused;
            if (committed) {
                try manager.removeSubjectRowFilter("reader", "docs");
                try manager.setSubjectRowFilter("reader", "docs", filter);
            } else {
                try std.testing.expectError(error.PolicyUnavailable, manager.removeSubjectRowFilter("reader", "docs"));
            }
        }
    }
    var reopened = try user_manager.UserManager.init(a, users.iface(), try user_manager.initDefaultEnforcer(a, adapter));
    defer reopened.deinit();
    const restored = try reopened.getSubjectRowFilter("reader", "docs");
    defer a.free(restored);
    try std.testing.expectEqualStrings(filter, restored);
    var ids = portable_seed_contract.Identities.init(a);
    defer ids.deinit();
    try ids.observe(portable_seed_contract.casbin_namespace, "p2::reader::docs::{}", "1");
    try ids.observe(portable_seed_contract.casbin_namespace, "p2::reader::docs2::{}", "1");
    try std.testing.expectError(error.InvalidPortableAuthSeed, ids.observe(portable_seed_contract.casbin_namespace, "p2::reader::docs::null", "1"));
    {
        var txn = try runtime.beginWrite();
        errdefer txn.abort();
        try txn.put(casbin_namespace, "p2::reader::docs::null", "1");
        try txn.commit();
    }
    try std.testing.expectError(error.PolicyConflict, user_manager.initDefaultEnforcer(a, adapter));
}
