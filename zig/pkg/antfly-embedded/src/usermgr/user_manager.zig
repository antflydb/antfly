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
const catalog_names = @import("../system_catalog/domain.zig");
const io_abi = @import("antfly_runtime_abi").io_abi;
const casbin = @import("antfly_casbin");

const Allocator = std.mem.Allocator;
const bcrypt = std.crypto.pwhash.bcrypt;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const default_rbac_model_text =
    \\[request_definition]
    \\r = sub, typ, obj, act
    \\[policy_definition]
    \\p = sub, typ, obj, act
    \\p2 = sub, obj, filter
    \\[role_definition]
    \\g = _, _
    \\[matchers]
    \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
;

pub const ResourceType = enum {
    database,
    namespace,
    tablespace,
    table,
    user,
    inference,
    @"*",
    graph,

    pub fn fromSlice(raw: []const u8) !ResourceType {
        if (std.mem.eql(u8, raw, "database")) return .database;
        if (std.mem.eql(u8, raw, "namespace")) return .namespace;
        if (std.mem.eql(u8, raw, "tablespace")) return .tablespace;
        if (std.mem.eql(u8, raw, "table")) return .table;
        if (std.mem.eql(u8, raw, "graph")) return .graph;
        if (std.mem.eql(u8, raw, "user")) return .user;
        if (std.mem.eql(u8, raw, "inference")) return .inference;
        if (std.mem.eql(u8, raw, "*")) return .@"*";
        return error.InvalidResourceType;
    }

    pub fn slice(self: ResourceType) []const u8 {
        return switch (self) {
            .database => "database",
            .namespace => "namespace",
            .tablespace => "tablespace",
            .table => "table",
            .graph => "graph",
            .user => "user",
            .inference => "inference",
            .@"*" => "*",
        };
    }
};

test "inference resource type round trips through persisted strings" {
    try std.testing.expectEqual(ResourceType.inference, try ResourceType.fromSlice("inference"));
    try std.testing.expectEqualStrings("inference", ResourceType.inference.slice());
}

pub const PermissionType = enum {
    read,
    write,
    curator,
    admin,
    /// Explicit export authority, independent of ordinary reads and writes.
    replicate,

    pub fn fromSlice(raw: []const u8) !PermissionType {
        if (std.mem.eql(u8, raw, "read")) return .read;
        if (std.mem.eql(u8, raw, "write")) return .write;
        if (std.mem.eql(u8, raw, "curator")) return .curator;
        if (std.mem.eql(u8, raw, "admin")) return .admin;
        if (std.mem.eql(u8, raw, "replicate")) return .replicate;
        return error.InvalidPermissionType;
    }

    /// Curators can read the table and use its admitted curation service, but
    /// cannot perform arbitrary writes or administer the table. Replication
    /// requires its own grant; its holders do not acquire SELECT authority.
    pub fn allows(self: PermissionType, required: PermissionType) bool {
        return self == .admin or self == required or (self == .curator and required == .read);
    }

    pub fn slice(self: PermissionType) []const u8 {
        return @tagName(self);
    }
};

pub const Permission = struct {
    deny_mutation: bool = false,
    resource: []u8,
    resource_type: ResourceType,
    type: PermissionType,

    pub fn initOwned(
        alloc: Allocator,
        resource_type: ResourceType,
        resource: []const u8,
        permission_type: PermissionType,
    ) !Permission {
        return .{
            .resource = try alloc.dupe(u8, resource),
            .resource_type = resource_type,
            .type = permission_type,
        };
    }

    // Request-scoped exclusions cannot be represented by a positive
    // Casbin grant tuple or a durable API key.
    pub fn requireGrant(self: Permission) !void {
        if (self.deny_mutation) return error.InvalidPermissionType;
    }

    pub fn deinit(self: *Permission, alloc: Allocator) void {
        alloc.free(self.resource);
        self.* = undefined;
    }
};

pub const User = struct {
    /// Persistent identity of this user creation, independent of credentials.
    instance_id: [16]u8 = @splat(0),
    username: []u8,
    password_hash: []u8,
    metadata_json: []u8 = &.{},

    pub fn clone(self: User, alloc: Allocator) !User {
        const username = try alloc.dupe(u8, self.username);
        errdefer alloc.free(username);
        const password_hash = try alloc.dupe(u8, self.password_hash);
        errdefer alloc.free(password_hash);
        return .{
            .instance_id = self.instance_id,
            .username = username,
            .password_hash = password_hash,
            .metadata_json = if (self.metadata_json.len > 0) try alloc.dupe(u8, self.metadata_json) else &.{},
        };
    }

    pub fn deinit(self: *User, alloc: Allocator) void {
        alloc.free(self.username);
        alloc.free(self.password_hash);
        if (self.metadata_json.len > 0) alloc.free(self.metadata_json);
        self.* = undefined;
    }
};

pub const RowFilterEntry = struct {
    table: []u8,
    filter: []u8,

    pub fn initOwned(alloc: Allocator, table: []const u8, filter: []const u8) !RowFilterEntry {
        const owned_table = try alloc.dupe(u8, table);
        errdefer alloc.free(owned_table);
        return .{
            .table = owned_table,
            .filter = try alloc.dupe(u8, filter),
        };
    }

    pub fn deinit(self: *RowFilterEntry, alloc: Allocator) void {
        alloc.free(self.table);
        alloc.free(self.filter);
        self.* = undefined;
    }
};

pub const AuthSubjectKind = enum {
    user,
    role,
    group,
    subject,

    pub fn slice(self: AuthSubjectKind) []const u8 {
        return @tagName(self);
    }
};

pub const AuthSubjectEntry = struct {
    subject: []u8,
    kind: AuthSubjectKind,

    pub fn initOwned(alloc: Allocator, subject: []const u8, kind: AuthSubjectKind) !AuthSubjectEntry {
        return .{
            .subject = try alloc.dupe(u8, subject),
            .kind = kind,
        };
    }

    pub fn deinit(self: *AuthSubjectEntry, alloc: Allocator) void {
        alloc.free(self.subject);
        self.* = undefined;
    }
};

pub const ApiKey = struct {
    key_id: []u8,
    username: []u8,
    name: []u8,
    permissions: []Permission,
    row_filter: []RowFilterEntry,
    created_at_ns: u64,
    expires_at_ns: ?u64 = null,

    pub fn clone(self: ApiKey, alloc: Allocator) !ApiKey {
        const permissions = try clonePermissions(alloc, self.permissions);
        errdefer {
            for (permissions) |*permission| permission.deinit(alloc);
            alloc.free(permissions);
        }
        const row_filter = try cloneRowFilters(alloc, self.row_filter);
        errdefer {
            for (row_filter) |*entry| entry.deinit(alloc);
            alloc.free(row_filter);
        }
        const key_id = try alloc.dupe(u8, self.key_id);
        errdefer alloc.free(key_id);
        const username = try alloc.dupe(u8, self.username);
        errdefer alloc.free(username);
        return .{
            .key_id = key_id,
            .username = username,
            .name = try alloc.dupe(u8, self.name),
            .permissions = permissions,
            .row_filter = row_filter,
            .created_at_ns = self.created_at_ns,
            .expires_at_ns = self.expires_at_ns,
        };
    }

    pub fn deinit(self: *ApiKey, alloc: Allocator) void {
        alloc.free(self.key_id);
        alloc.free(self.username);
        alloc.free(self.name);
        for (self.permissions) |*perm| perm.deinit(alloc);
        alloc.free(self.permissions);
        for (self.row_filter) |*entry| entry.deinit(alloc);
        alloc.free(self.row_filter);
        self.* = undefined;
    }
};

pub const CreatedApiKey = struct {
    key: ApiKey,
    key_secret: []u8,
    encoded: []u8,

    pub fn deinit(self: *CreatedApiKey, alloc: Allocator) void {
        self.key.deinit(alloc);
        alloc.free(self.key_secret);
        alloc.free(self.encoded);
        self.* = undefined;
    }
};

pub const ApiKeyRecord = struct {
    // Absent only on credentials written before account binding.
    owner_instance: ?[16]u8 = null,
    key: ApiKey,
    secret_hash: []u8,
    secret_salt: []u8,

    pub fn clone(self: ApiKeyRecord, alloc: Allocator) !ApiKeyRecord {
        var key = try self.key.clone(alloc);
        errdefer key.deinit(alloc);
        const secret_hash = try alloc.dupe(u8, self.secret_hash);
        errdefer alloc.free(secret_hash);
        return .{
            .key = key,
            .owner_instance = self.owner_instance,
            .secret_hash = secret_hash,
            .secret_salt = try alloc.dupe(u8, self.secret_salt),
        };
    }

    pub fn deinit(self: *ApiKeyRecord, alloc: Allocator) void {
        self.key.deinit(alloc);
        alloc.free(self.secret_hash);
        alloc.free(self.secret_salt);
        self.* = undefined;
    }

    pub fn publicClone(self: ApiKeyRecord, alloc: Allocator) !ApiKey {
        return try self.key.clone(alloc);
    }
};

pub const ValidatedApiKey = struct {
    /// Captured under the same lock as the instance and effective policy.
    authorization_revision: u64,
    username: []u8,
    user_instance_id: [16]u8,
    permissions: []Permission,
    row_filter: []RowFilterEntry,
    metadata_json: []u8 = &.{},
    roles: [][]u8 = &.{},

    pub fn deinit(self: *ValidatedApiKey, alloc: Allocator) void {
        alloc.free(self.username);
        for (self.permissions) |*perm| perm.deinit(alloc);
        alloc.free(self.permissions);
        for (self.row_filter) |*entry| entry.deinit(alloc);
        alloc.free(self.row_filter);
        if (self.metadata_json.len > 0) alloc.free(self.metadata_json);
        freeOwnedStrings(alloc, self.roles);
        self.* = undefined;
    }
};

// Outside the password hash grammar. Never admit this row as a credential.
// The matching userinstance row fences retries against username reuse.
pub const deletion_marker = "!antfly-user-delete-v1!";

pub const UserStore = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        load_users: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror![]User,
        save_user: *const fn (ptr: *anyopaque, alloc: Allocator, user: *const User) anyerror!void,
        delete_user: *const fn (ptr: *anyopaque, username: []const u8) anyerror!bool,
        load_api_keys: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror![]ApiKeyRecord,
        save_api_key: *const fn (ptr: *anyopaque, alloc: Allocator, record: *const ApiKeyRecord) anyerror!void,
        // Commit all withdrawals together. Missing IDs are safe on retry.
        withdraw_credentials: *const fn (ptr: *anyopaque, username: []const u8, ids: []const []const u8, deleting: ?[16]u8) anyerror!void,
        export_portable_seed: ?*const fn (ptr: *anyopaque, alloc: Allocator, generation: []const u8) anyerror![]u8 = null,
    };

    pub fn loadUsers(self: UserStore, alloc: Allocator) ![]User {
        return try self.vtable.load_users(self.ptr, alloc);
    }

    pub fn saveUser(self: UserStore, alloc: Allocator, user: *const User) !void {
        return try self.vtable.save_user(self.ptr, alloc, user);
    }

    pub fn deleteUser(self: UserStore, username: []const u8) !bool {
        return try self.vtable.delete_user(self.ptr, username);
    }

    pub fn loadApiKeys(self: UserStore, alloc: Allocator) ![]ApiKeyRecord {
        return try self.vtable.load_api_keys(self.ptr, alloc);
    }

    pub fn saveApiKey(self: UserStore, alloc: Allocator, record: *const ApiKeyRecord) !void {
        return try self.vtable.save_api_key(self.ptr, alloc, record);
    }

    pub fn revokeApiKeys(self: UserStore, username: []const u8, ids: []const []const u8) !void {
        if (ids.len > 0) try self.vtable.withdraw_credentials(self.ptr, username, ids, null);
    }

    pub fn exportPortableSeed(self: UserStore, alloc: Allocator, generation: []const u8) ![]u8 {
        const export_fn = self.vtable.export_portable_seed orelse return error.PortableAuthSeedUnsupported;
        return try export_fn(self.ptr, alloc, generation);
    }
};

pub const AuthLifecyclePhase = enum {
    user_persisted,
    user_published,
    password_persisted,
    password_published,
    api_key_persisted,
    api_key_published,
    api_key_revoked,
    permission_changed,
    row_filter_changed,
};

pub const AuthLifecycleEvent = struct {
    phase: AuthLifecyclePhase,
    username: []const u8,
    key_id: []const u8 = "",
};

pub const AuthLifecycleHook = struct {
    ptr: *anyopaque,
    reach_fn: *const fn (*anyopaque, AuthLifecycleEvent) anyerror!void,

    pub fn reach(self: @This(), event: AuthLifecycleEvent) !void {
        try self.reach_fn(self.ptr, event);
    }
};

pub const MemoryStore = struct {
    alloc: Allocator,
    users: std.ArrayList(User) = .empty,
    api_keys: std.ArrayList(ApiKeyRecord) = .empty,

    const iface_vtable: UserStore.VTable = .{
        .load_users = loadUsers,
        .save_user = saveUser,
        .delete_user = deleteUser,
        .load_api_keys = loadApiKeys,
        .save_api_key = saveApiKey,
        .withdraw_credentials = withdrawCredentials,
    };

    pub fn init(alloc: Allocator) MemoryStore {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *MemoryStore) void {
        for (self.users.items) |*user| user.deinit(self.alloc);
        self.users.deinit(self.alloc);
        for (self.api_keys.items) |*record| record.deinit(self.alloc);
        self.api_keys.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn iface(self: *MemoryStore) UserStore {
        return .{
            .ptr = self,
            .vtable = &iface_vtable,
        };
    }

    fn loadUsers(ptr: *anyopaque, alloc: Allocator) ![]User {
        const self: *MemoryStore = @ptrCast(@alignCast(ptr));
        const out = try alloc.alloc(User, self.users.items.len);
        errdefer alloc.free(out);
        var filled: usize = 0;
        errdefer {
            for (out[0..filled]) |*user| user.deinit(alloc);
        }
        for (self.users.items, 0..) |user, i| {
            out[i] = try user.clone(alloc);
            filled += 1;
        }
        return out;
    }

    fn saveUser(ptr: *anyopaque, alloc: Allocator, user: *const User) !void {
        const self: *MemoryStore = @ptrCast(@alignCast(ptr));
        _ = alloc;
        for (self.users.items) |*existing| {
            if (!std.mem.eql(u8, existing.username, user.username)) continue;
            const replacement = try user.clone(self.alloc);
            existing.deinit(self.alloc);
            existing.* = replacement;
            return;
        }
        try self.users.ensureUnusedCapacity(self.alloc, 1);
        self.users.appendAssumeCapacity(try user.clone(self.alloc));
    }

    pub fn deleteUser(ptr: *anyopaque, username: []const u8) !bool {
        const self: *MemoryStore = @ptrCast(@alignCast(ptr));
        var i: usize = 0;
        while (i < self.users.items.len) {
            if (!std.mem.eql(u8, self.users.items[i].username, username)) {
                i += 1;
                continue;
            }
            self.users.items[i].deinit(self.alloc);
            _ = self.users.swapRemove(i);
            return true;
        }
        return false;
    }

    fn loadApiKeys(ptr: *anyopaque, alloc: Allocator) ![]ApiKeyRecord {
        const self: *MemoryStore = @ptrCast(@alignCast(ptr));
        const out = try alloc.alloc(ApiKeyRecord, self.api_keys.items.len);
        errdefer alloc.free(out);
        var filled: usize = 0;
        errdefer {
            for (out[0..filled]) |*record| record.deinit(alloc);
        }
        for (self.api_keys.items, 0..) |record, i| {
            out[i] = try record.clone(alloc);
            filled += 1;
        }
        return out;
    }

    fn saveApiKey(ptr: *anyopaque, alloc: Allocator, record: *const ApiKeyRecord) !void {
        const self: *MemoryStore = @ptrCast(@alignCast(ptr));
        _ = alloc;
        for (self.api_keys.items) |*existing| {
            if (!std.mem.eql(u8, existing.key.key_id, record.key.key_id)) continue;
            const replacement = try record.clone(self.alloc);
            existing.deinit(self.alloc);
            existing.* = replacement;
            return;
        }
        try self.api_keys.ensureUnusedCapacity(self.alloc, 1);
        self.api_keys.appendAssumeCapacity(try record.clone(self.alloc));
    }

    fn withdrawCredentials(ptr: *anyopaque, username: []const u8, ids: []const []const u8, deleting: ?[16]u8) !void {
        const self: *MemoryStore = @ptrCast(@alignCast(ptr));
        for (self.api_keys.items) |record| {
            if (std.mem.eql(u8, record.key.username, username)) continue;
            for (ids) |id| {
                if (std.mem.eql(u8, record.key.key_id, id)) return error.ApiKeyNotFound;
            }
        }
        if (deleting) |expected| {
            for (self.users.items) |*user| {
                if (!std.mem.eql(u8, user.username, username)) continue;
                if (!std.meta.eql(user.instance_id, expected)) return error.InvalidUserIdentity;
                const marker = try self.alloc.dupe(u8, deletion_marker);
                self.alloc.free(user.password_hash);
                user.password_hash = marker;
                break;
            }
        }
        for (ids) |id| _ = try deleteApiKey(ptr, id);
    }

    pub fn deleteApiKey(ptr: *anyopaque, key_id: []const u8) !bool {
        const self: *MemoryStore = @ptrCast(@alignCast(ptr));
        var i: usize = 0;
        while (i < self.api_keys.items.len) {
            if (!std.mem.eql(u8, self.api_keys.items[i].key.key_id, key_id)) {
                i += 1;
                continue;
            }
            self.api_keys.items[i].deinit(self.alloc);
            _ = self.api_keys.swapRemove(i);
            return true;
        }
        return false;
    }
};

pub const UserManager = struct {
    alloc: Allocator,
    // The manager is shared by standalone and API runtime archives. Each
    // synchronous method receives I/O in its own error domain; receivers live
    // through mutex unlock and are never retained in this movable object.
    io_borrow: io_abi.Borrow,
    store: UserStore,
    enforcer: casbin.Enforcer,
    users: std.StringHashMapUnmanaged([]u8) = .{},
    user_metadata: std.StringHashMapUnmanaged([]u8) = .{},
    user_instances: std.StringHashMapUnmanaged([16]u8) = .{},
    /// Called before deletion while username reuse is fenced by mutation_mutex.
    /// A bool result keeps errors inside their originating runtime archive.
    personal_grant_revoker: ?struct { ptr: *anyopaque, revoke_fn: *const fn (*anyopaque, [16]u8) bool } = null,
    api_keys: std.StringHashMapUnmanaged(ApiKeyRecord) = .{},
    // An uncertain delete must stay out of every credential lookup while
    // remaining retryable by the same owner. Retain only the ID and username.
    pending_user_deletes: std.StringHashMapUnmanaged([16]u8) = .{},
    pending_key_deletes: std.StringHashMapUnmanaged(PendingKey) = .{},
    // Set once by the runtime before it starts admitting requests.
    auth_mutations: union(enum) { local, seeded, replicated_keys: KeyWithdrawalPublisher } = .local,
    mutation_mutex: std.Io.Mutex = .init,
    // Local role-graph revision for statement admission. It is deliberately
    // not a distributed revocation oracle: already admitted statements have
    // a bounded lease, while subsequent admissions pin the new graph.
    role_revision: u64 = 1,
    // Local to this manager. Publish under the same lock as every credential
    // or policy write, including a multi-step write that fails partway through.
    authorization_revision: std.atomic.Value(u64) = .init(1),
    // A process restart resets the local counter. Never accept a pre-restart
    // conditional edit, even if the user instance survives the restart.
    authorization_boot: [16]u8 = @splat(0),
    mapped_policy: ?*MappedPolicy = null,
    mapped_revision: std.atomic.Value(u64) = .init(1),
    watch_mutex: std.Io.Mutex = .init,
    watched: std.StringHashMapUnmanaged(struct { refs: usize, changed: u64 }) = .empty,
    lifecycle_hook: ?AuthLifecycleHook = null,

    /// Entries borrow the issuing request only until its synchronous RPC ends.
    /// The same mutex orders credential changes, confirmation and removal.
    document_reads: std.AutoHashMapUnmanaged([32]u8, DocumentGrant) = .empty,
    const DocumentGrant = struct {
        revision: u64,
        username: []const u8,
        instance: [16]u8,
        credential: []const u8,
        digest: [32]u8,
    };

    pub fn registerDocumentGrant(self: *UserManager, revision: u64, username: []const u8, instance: [16]u8, credential: []const u8, digest: [32]u8) ![32]u8 {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        var id: [32]u8 = undefined;
        try io.randomSecure(&id);
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        try self.confirmReadRevisionUnlocked(io, revision, username, instance, credential);
        if (self.document_reads.contains(id)) return error.Forbidden;
        try self.document_reads.put(self.alloc, id, .{ .revision = revision, .username = username, .instance = instance, .credential = credential, .digest = digest });
        return id;
    }

    pub fn confirmDocumentGrant(self: *UserManager, id: [32]u8, digest: [32]u8) !void {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        const grant = self.document_reads.get(id) orelse return error.Forbidden;
        if (!std.mem.eql(u8, &grant.digest, &digest)) return error.Forbidden;
        try self.confirmReadRevisionUnlocked(io, grant.revision, grant.username, grant.instance, grant.credential);
    }

    pub fn releaseDocumentGrant(self: *UserManager, id: [32]u8) void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        _ = self.document_reads.remove(id);
    }

    fn lockLocalAuthWrite(self: *UserManager, io: std.Io) !void {
        if (self.auth_mutations != .local) return error.HAAuthMutationNotReplicated;
        self.mutation_mutex.lockUncancelable(io);
    }

    fn finishAuthorizationWrite(self: *UserManager, io: std.Io) void {
        self.finishSubjectWrite(io, null);
    }

    // Writers hold mutation_mutex before watch_mutex. Readers never take
    // mutation_mutex while watching, even when checking a managed binding.
    fn finishSubjectWrite(self: *UserManager, io: std.Io, subject: ?[]const u8) void {
        var retired: ?*MappedPolicy = null;
        if (subject) |name| {
            if (MappedPolicy.roleName(name) or std.mem.startsWith(u8, name, "oauth:")) {
                retired = self.mapped_policy;
                self.mapped_policy = null;
                self.watch_mutex.lockUncancelable(io);
                const revision = self.mapped_revision.load(.monotonic) + 1;
                if (self.watched.getPtr(name)) |entry| entry.changed = revision;
                self.mapped_revision.store(revision, .release);
                self.watch_mutex.unlock(io);
            }
        }
        _ = self.authorization_revision.fetchAdd(1, .release);
        self.mutation_mutex.unlock(io);
        if (retired) |graph| graph.release();
    }

    // Intern only live dependencies. A write costs one lookup regardless of
    // fanout. An unchanged admission costs one atomic revision check. After a
    // write each admission checks its own closure once, including missing
    // roots, transitive parents and the reserved local username. A change
    // followed by a revert still retires the old admission.
    pub const MappedWatch = struct {
        manager: *UserManager,
        names: [][]const u8,
        revision: u64,
        checked: std.atomic.Value(u64),
        refs: std.atomic.Value(usize) = .init(1),

        pub fn current(self: *MappedWatch) bool {
            const manager = self.manager;
            if (self.checked.load(.acquire) == manager.mapped_revision.load(.acquire)) return true;
            var receiver = manager.io_borrow.receive() catch @panic("invalid UserManager executor");
            const io = receiver.io();
            manager.watch_mutex.lockUncancelable(io);
            defer manager.watch_mutex.unlock(io);
            const latest = manager.mapped_revision.load(.monotonic);
            for (self.names) |name| {
                if (manager.watched.get(name).?.changed > self.revision) return false;
            }
            self.checked.store(latest, .release);
            return true;
        }

        pub fn retain(self: *MappedWatch) void {
            _ = self.refs.fetchAdd(1, .monotonic);
        }

        pub fn release(self: *MappedWatch) void {
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            const manager = self.manager;
            var receiver = manager.io_borrow.receive() catch @panic("invalid UserManager executor");
            const io = receiver.io();
            manager.watch_mutex.lockUncancelable(io);
            manager.unwatch(self.names);
            manager.watch_mutex.unlock(io);
            manager.alloc.free(self.names);
            manager.alloc.destroy(self);
        }
    };

    fn unwatch(self: *UserManager, names: []const []const u8) void {
        for (names) |name| {
            const entry = self.watched.getPtr(name).?;
            entry.refs -= 1;
            if (entry.refs == 0) {
                std.debug.assert(self.watched.remove(name));
                self.alloc.free(name);
            }
        }
    }

    fn watchMapped(self: *UserManager, revision: u64, username: []const u8, roles: []const []const u8) !*MappedWatch {
        const watch = try self.alloc.create(MappedWatch);
        errdefer self.alloc.destroy(watch);
        const names = try self.alloc.alloc([]const u8, roles.len + 1);
        errdefer self.alloc.free(names);
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        self.watch_mutex.lockUncancelable(io);
        defer self.watch_mutex.unlock(io);
        // Close the race between resolving the graph and subscribing.
        if (self.mapped_revision.load(.monotonic) != revision) return error.MappedPolicyChanged;
        var registered: usize = 0;
        errdefer self.unwatch(names[0..registered]);
        for (names, 0..) |*slot, i| {
            const name = if (i == 0) username else roles[i - 1];
            if (self.watched.getEntry(name)) |entry| {
                entry.value_ptr.refs += 1;
                slot.* = entry.key_ptr.*;
            } else {
                const owned = try self.alloc.dupe(u8, name);
                errdefer self.alloc.free(owned);
                try self.watched.putNoClobber(self.alloc, owned, .{ .refs = 1, .changed = revision });
                slot.* = owned;
            }
            registered += 1;
        }
        watch.* = .{ .manager = self, .names = names, .revision = revision, .checked = .init(revision) };
        return watch;
    }

    pub fn setLifecycleHook(self: *UserManager, hook: ?AuthLifecycleHook) void {
        self.lifecycle_hook = hook;
    }

    fn reachLifecycle(self: *UserManager, event: AuthLifecycleEvent) !void {
        if (self.lifecycle_hook) |hook| try hook.reach(event);
    }

    /// Held by HA seed capture from before auth export until the complete
    /// data+auth generation has been durably published. All auth mutations use
    /// the same mutex, so no mutation can land in only one side of the seed.
    pub const SeedCaptureLease = struct {
        manager: *UserManager,

        pub fn release(self: *@This()) void {
            var receiver = self.manager.io_borrow.receive() catch @panic("invalid UserManager executor");
            self.manager.mutation_mutex.unlock(receiver.io());
            self.* = undefined;
        }
    };

    pub fn acquireSeedCaptureLease(self: *UserManager) SeedCaptureLease {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        return .{ .manager = self };
    }

    pub fn exportPortableSeedWithLease(
        self: *UserManager,
        alloc: Allocator,
        generation: []const u8,
        lease: *const SeedCaptureLease,
    ) ![]u8 {
        if (lease.manager != self) return error.InvalidAuthSeedCaptureLease;
        try self.enforcer.requireConfirmed("p2", 0, &.{});
        if (self.pending_key_deletes.count() != 0) return error.ApiKeyRevocationPending;
        if (self.pending_user_deletes.count() != 0) return error.UserDeletionPending;
        return try self.store.exportPortableSeed(alloc, generation);
    }

    pub fn init(alloc: Allocator, store: UserStore, enforcer: casbin.Enforcer) !UserManager {
        return initWithIo(alloc, std.Options.debug_io, store, enforcer);
    }

    pub fn initWithIo(alloc: Allocator, io: std.Io, store: UserStore, enforcer: casbin.Enforcer) !UserManager {
        var manager = UserManager{
            .alloc = alloc,
            .io_borrow = .init(&io),
            .store = store,
            .enforcer = enforcer,
        };
        errdefer manager.deinit();
        try io.randomSecure(&manager.authorization_boot);

        const loaded = try store.loadUsers(alloc);
        defer {
            for (loaded) |*user| user.deinit(alloc);
            alloc.free(loaded);
        }

        // Stage released identities in memory. Validate the entire ownership
        // graph before changing any durable user or key, as seed import does.
        {
            var instances: std.AutoHashMapUnmanaged([16]u8, void) = .{};
            defer instances.deinit(alloc);
            for (loaded) |user| {
                const instance = if (std.mem.allEqual(u8, &user.instance_id, 0))
                    try newUserInstance(io)
                else
                    user.instance_id;
                if (manager.user_instances.contains(user.username) or
                    (try instances.getOrPut(alloc, instance)).found_existing)
                    return error.InvalidUserIdentity;
                try manager.putUserInstance(user.username, instance);
                try putClonedUserField(alloc, &manager.users, user.username, user.password_hash);
                try putClonedUserField(alloc, &manager.user_metadata, user.username, if (user.metadata_json.len > 0) user.metadata_json else "{}");
            }
        }

        const loaded_api_keys = try store.loadApiKeys(alloc);
        defer {
            for (loaded_api_keys) |*record| record.deinit(alloc);
            alloc.free(loaded_api_keys);
        }
        // Validate the complete set before upgrading a released store. An
        // orphan must never become usable when its username is registered.
        for (loaded_api_keys) |record| {
            for (record.key.permissions) |permission| try permission.requireGrant();
            const instance = manager.user_instances.get(record.key.username) orelse return error.InvalidApiKeyOwner;
            if (record.owner_instance) |bound| {
                if (!std.meta.eql(bound, instance)) return error.InvalidApiKeyOwner;
            }
            const key = try alloc.dupe(u8, record.key.key_id);
            errdefer alloc.free(key);
            var copy = try record.clone(alloc);
            errdefer copy.deinit(alloc);
            if (manager.api_keys.contains(key)) return error.InvalidApiKeyRecord;
            try manager.api_keys.putNoClobber(alloc, key, copy);
        }
        // Publish owners first. On interruption the next open reuses every
        // persisted identity and binds only keys that still lack an owner.
        for (loaded) |*user| {
            if (!std.mem.allEqual(u8, &user.instance_id, 0)) continue;
            user.instance_id = manager.user_instances.get(user.username).?;
            try store.saveUser(alloc, user);
        }
        var keys = manager.api_keys.valueIterator();
        while (keys.next()) |record| {
            if (record.owner_instance != null) continue;
            record.owner_instance = manager.user_instances.get(record.key.username).?;
            try store.saveApiKey(alloc, record);
        }
        manager.enforcer.enableAutoSave(true);
        // The policy store can be separate. Finish interrupted cleanup before
        // exposing any credentials or allowing a replacement account.
        for (loaded) |user| {
            if (std.mem.eql(u8, user.password_hash, deletion_marker))
                try manager.deleteUser(user.username);
        }
        return manager;
    }

    pub fn deinit(self: *UserManager) void {
        self.document_reads.deinit(self.alloc);
        std.debug.assert(self.watched.count() == 0);
        self.watched.deinit(self.alloc);
        if (self.mapped_policy) |graph| graph.release();
        self.enforcer.deinit();
        var it = self.users.iterator();
        while (it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            self.alloc.free(entry.value_ptr.*);
        }
        self.users.deinit(self.alloc);
        var metadata_it = self.user_metadata.iterator();
        while (metadata_it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            self.alloc.free(entry.value_ptr.*);
        }
        self.user_metadata.deinit(self.alloc);
        var instances_it = self.user_instances.keyIterator();
        while (instances_it.next()) |key| self.alloc.free(key.*);
        self.user_instances.deinit(self.alloc);
        var retiring = self.pending_user_deletes.keyIterator();
        while (retiring.next()) |key| self.alloc.free(key.*);
        self.pending_user_deletes.deinit(self.alloc);
        var api_key_it = self.api_keys.iterator();
        while (api_key_it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.alloc);
        }
        self.api_keys.deinit(self.alloc);
        var pending = self.pending_key_deletes.iterator();
        while (pending.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            self.alloc.free(entry.value_ptr.username);
        }
        self.pending_key_deletes.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn createUser(
        self: *UserManager,
        username: []const u8,
        password: []const u8,
        initial_policies: []const Permission,
    ) !User {
        return try self.createUserWithMetadata(username, password, initial_policies, "{}");
    }

    pub fn createUserWithMetadata(
        self: *UserManager,
        username: []const u8,
        password: []const u8,
        initial_policies: []const Permission,
        metadata_json: []const u8,
    ) !User {
        return self.createUserWithInstance(username, password, initial_policies, metadata_json, null);
    }

    fn createUserWithInstance(
        self: *UserManager,
        username: []const u8,
        password: []const u8,
        initial_policies: []const Permission,
        metadata_json: []const u8,
        bootstrap_instance: ?[16]u8,
    ) !User {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        const present = self.users.contains(username);
        const count = self.enforcer.policies.items.len;
        defer self.finishSubjectWrite(io, if (present != self.users.contains(username) or count != self.enforcer.policies.items.len) username else null);
        if (username.len == 0) return error.InvalidPolicyKey;
        if (present or self.pending_user_deletes.contains(username)) return error.UserExists;
        for (initial_policies) |permission| try permission.requireGrant();

        var stored = blk: {
            const password_hash = try hashPassword(self.alloc, io, password);
            errdefer self.alloc.free(password_hash);
            const normalized_metadata = try normalizeMetadataJson(self.alloc, metadata_json);
            errdefer self.alloc.free(normalized_metadata);
            const owned_username = try self.alloc.dupe(u8, username);
            errdefer self.alloc.free(owned_username);
            break :blk User{
                .instance_id = bootstrap_instance orelse try newUserInstance(io),
                .username = owned_username,
                .password_hash = password_hash,
                .metadata_json = normalized_metadata,
            };
        };
        errdefer stored.deinit(self.alloc);

        var result = try stored.clone(self.alloc);
        errdefer result.deinit(self.alloc);
        try self.store.saveUser(self.alloc, &stored);
        errdefer {
            if (self.user_instances.fetchRemove(username)) |removed| self.alloc.free(removed.key);
            if (self.users.fetchRemove(username)) |removed| {
                self.alloc.free(removed.key);
                self.alloc.free(removed.value);
            }
            if (self.user_metadata.fetchRemove(username)) |removed| {
                self.alloc.free(removed.key);
                self.alloc.free(removed.value);
            }
            _ = self.store.deleteUser(username) catch {};
        }
        try self.reachLifecycle(.{ .phase = .user_persisted, .username = username });
        try self.putUserInstance(username, stored.instance_id);
        try putClonedUserField(self.alloc, &self.users, stored.username, stored.password_hash);
        try putClonedUserField(self.alloc, &self.user_metadata, stored.username, stored.metadata_json);
        try self.reachLifecycle(.{ .phase = .user_published, .username = username });

        if (initial_policies.len > 0) {
            var policy_fields = try self.alloc.alloc([]const []const u8, initial_policies.len);
            defer self.alloc.free(policy_fields);
            var policy_storage = try self.alloc.alloc([4][]const u8, initial_policies.len);
            defer self.alloc.free(policy_storage);
            for (initial_policies, 0..) |perm, i| {
                policy_storage[i] = .{
                    username,
                    perm.resource_type.slice(),
                    perm.resource,
                    perm.type.slice(),
                };
                policy_fields[i] = policy_storage[i][0..];
            }
            _ = try self.enforcer.addPolicies(policy_fields);
        }

        stored.deinit(self.alloc);
        self.role_revision +|= 1;
        return result;
    }

    fn putClonedUserField(alloc: Allocator, map: *std.StringHashMapUnmanaged([]u8), username: []const u8, field: []const u8) !void {
        const key = try alloc.dupe(u8, username);
        errdefer alloc.free(key);
        const value = try alloc.dupe(u8, field);
        errdefer alloc.free(value);
        if (try map.fetchPut(alloc, key, value)) |old| {
            alloc.free(key);
            alloc.free(old.value);
        }
    }

    fn putUserInstance(self: *UserManager, username: []const u8, instance_id: [16]u8) !void {
        const key = try self.alloc.dupe(u8, username);
        errdefer self.alloc.free(key);
        if (try self.user_instances.fetchPut(self.alloc, key, instance_id) != null) self.alloc.free(key);
    }

    // One immutable graph per published local policy. Keep the cache's
    // reference separate from in-flight readers, which can outlive a write.
    // All strings are owned by the graph, never by the mutable enforcer.
    pub const MappedPolicy = struct {
        const Name = []const u8;
        const Node = struct {
            parents: std.ArrayList(Name) = .empty,
            permissions: std.ArrayList(Permission) = .empty,
            filters: std.ArrayList(RowFilterEntry) = .empty,
            invalid: bool = false,
        };

        refs: std.atomic.Value(usize) = .init(1),
        arena: std.heap.ArenaAllocator,
        subjects: std.StringHashMapUnmanaged(Node) = .empty,
        revision: u64,

        fn roleName(name: Name) bool {
            return std.mem.startsWith(u8, name, "role:") or std.mem.startsWith(u8, name, "group:");
        }

        fn build(manager: *UserManager, revision: u64) !*MappedPolicy {
            const graph = try manager.alloc.create(MappedPolicy);
            graph.* = .{ .arena = .init(manager.alloc), .revision = revision };
            errdefer graph.release();
            const a = graph.arena.allocator();
            for (manager.enforcer.policies.items) |rule| {
                const fields = rule.fields;
                if (fields.len == 0 or !roleName(fields[0])) continue;
                const entry = try graph.subjects.getOrPut(a, fields[0]);
                if (!entry.found_existing) {
                    entry.key_ptr.* = try a.dupe(u8, fields[0]);
                    entry.value_ptr.* = .{};
                }
                const node = entry.value_ptr;
                if (std.mem.eql(u8, rule.ptype, "g") and fields.len >= 2) {
                    // An invalid edge rejects only traversals that reach it.
                    // Roots are checked against local users at acquisition.
                    if (!roleName(fields[1]) or manager.users.contains(fields[1])) {
                        node.invalid = true;
                        continue;
                    }
                    try node.parents.append(a, try a.dupe(u8, fields[1]));
                } else if (std.mem.eql(u8, rule.ptype, "p") and fields.len >= 4) {
                    const resource = ResourceType.fromSlice(fields[1]) catch {
                        node.invalid = true;
                        continue;
                    };
                    const action = PermissionType.fromSlice(fields[3]) catch {
                        node.invalid = true;
                        continue;
                    };
                    try node.permissions.append(a, try Permission.initOwned(a, resource, fields[2], action));
                } else if (std.mem.eql(u8, rule.ptype, "p2") and fields.len >= 3) {
                    try node.filters.append(a, try RowFilterEntry.initOwned(a, fields[1], fields[2]));
                }
            }
            // Include pending first-time restrictions even when no durable
            // rule was visible in the pre-write graph.
            for (manager.enforcer.unconfirmed.items) |rule| {
                if (!std.mem.eql(u8, rule.ptype, "p2") or !roleName(rule.fields[0])) continue;
                const entry = try graph.subjects.getOrPut(a, rule.fields[0]);
                if (!entry.found_existing) {
                    entry.key_ptr.* = try a.dupe(u8, rule.fields[0]);
                    entry.value_ptr.* = .{};
                }
                entry.value_ptr.invalid = true;
            }
            return graph;
        }

        pub fn release(self: *MappedPolicy) void {
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            const alloc = self.arena.child_allocator;
            self.arena.deinit();
            alloc.destroy(self);
        }

        pub const Resolution = struct {
            roles: []const Name,
            permissions: std.ArrayList(Permission),
            filters: []const RowFilterEntry,
        };

        // Scratch slices borrow graph and root strings until the caller
        // clones the admitted identity. Visit shared ancestors only once,
        // retaining the original breadth-first order for each mapped root.
        pub fn resolve(self: *const MappedPolicy, a: Allocator, roots: []const Name) !Resolution {
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            var roles: std.ArrayList(Name) = .empty;
            var permissions: std.ArrayList(Permission) = .empty;
            var filters: std.ArrayList(RowFilterEntry) = .empty;
            try seen.ensureTotalCapacity(a, @intCast(roots.len));
            try roles.ensureTotalCapacity(a, roots.len);
            for (roots) |root| {
                if ((try seen.getOrPut(a, root)).found_existing) continue;
                var next = roles.items.len;
                try roles.append(a, root);
                while (next < roles.items.len) : (next += 1) {
                    const node = self.subjects.getPtr(roles.items[next]) orelse continue;
                    if (node.invalid) return error.Unauthorized;
                    try permissions.appendSlice(a, node.permissions.items);
                    try filters.appendSlice(a, node.filters.items);
                    for (node.parents.items) |parent| {
                        if (!(try seen.getOrPut(a, parent)).found_existing) try roles.append(a, parent);
                    }
                }
            }
            return .{ .roles = roles.items, .permissions = permissions, .filters = filters.items };
        }
    };

    fn acquireMappedPolicy(self: *UserManager, username: []const u8, roots: []const []const u8) !*MappedPolicy {
        var lease = try self.acquireSnapshotLease();
        defer lease.release();
        return self.acquireMappedPolicyLocked(username, roots);
    }

    fn acquireMappedPolicyLocked(self: *UserManager, username: []const u8, roots: []const []const u8) !*MappedPolicy {
        if (self.users.contains(username)) return error.Unauthorized;
        for (roots) |root| {
            if (!MappedPolicy.roleName(root) or self.users.contains(root)) return error.Unauthorized;
        }
        const revision = self.mapped_revision.load(.acquire);
        if (self.mapped_policy == null) self.mapped_policy = try MappedPolicy.build(self, revision);
        const graph = self.mapped_policy.?;
        std.debug.assert(graph.revision == revision);
        _ = graph.refs.fetchAdd(1, .monotonic);
        return graph;
    }

    pub const WatchedPolicy = struct {
        graph: *MappedPolicy,
        policy: MappedPolicy.Resolution,
        watch: *MappedWatch,
    };

    /// Resolve against an immutable snapshot without holding up writers. The
    /// caller keeps the graph until it has cloned the borrowed policy, and
    /// transfers the watch to the admitted identity.
    pub fn acquireWatchedPolicy(self: *UserManager, scratch: Allocator, username: []const u8, roots: []const []const u8) !WatchedPolicy {
        return self.resolveAndWatchOwned(scratch, username, roots, try self.acquireMappedPolicy(username, roots));
    }

    fn resolveAndWatchOwned(self: *UserManager, scratch: Allocator, username: []const u8, roots: []const []const u8, snapshot: *MappedPolicy) !WatchedPolicy {
        var graph = snapshot;
        errdefer graph.release();
        var policy = try graph.resolve(scratch, roots);
        const watch = self.watchMapped(graph.revision, username, policy.roles) catch |err| switch (err) {
            error.MappedPolicyChanged => retry: {
                // A local write raced subscription. Resolve once under the
                // writer lock, always taking mutation_mutex before watch_mutex.
                // Even sustained churn cannot force a retry loop or token refresh.
                var lease = try self.acquireSnapshotLease();
                defer lease.release();
                const latest = try self.acquireMappedPolicyLocked(username, roots);
                graph.release();
                graph = latest;
                policy = try graph.resolve(scratch, roots);
                break :retry try self.watchMapped(graph.revision, username, policy.roles);
            },
            else => return err,
        };
        return .{ .graph = graph, .policy = policy, .watch = watch };
    }

    /// Scoped authority snapshot. Readers that need credentials and policies
    /// together acquire once, copy while held, then release before verification.
    pub const SnapshotLease = struct {
        manager: *UserManager,
        pub fn getUser(self: *const SnapshotLease, username: []const u8) !User {
            return self.manager.cloneUserUnlocked(username);
        }
        pub fn release(self: *SnapshotLease) void {
            var receiver = self.manager.io_borrow.receive() catch @panic("invalid UserManager executor");
            self.manager.mutation_mutex.unlock(receiver.io());
            self.* = undefined;
        }
    };

    pub fn acquireSnapshotLease(self: *UserManager) !SnapshotLease {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        try self.mutation_mutex.lock(receiver.io());
        return .{ .manager = self };
    }

    pub fn getUser(self: *UserManager, username: []const u8) !User {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        self.mutation_mutex.lockUncancelable(receiver.io());
        var lease: SnapshotLease = .{ .manager = self };
        defer lease.release();
        return lease.getUser(username);
    }

    /// Copy just the principal incarnation under the normal authority lock;
    /// SQL setting capture does not need to clone passwords or metadata.
    pub fn currentUserInstance(self: *UserManager, username: []const u8) ![16]u8 {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        self.mutation_mutex.lockUncancelable(receiver.io());
        defer self.mutation_mutex.unlock(receiver.io());
        return self.user_instances.get(username) orelse error.UserNotFound;
    }

    fn cloneUserUnlocked(self: *UserManager, username: []const u8) !User {
        const password_hash = self.users.get(username) orelse return error.UserNotFound;
        const metadata_json = self.user_metadata.get(username) orelse "{}";
        const owned_username = try self.alloc.dupe(u8, username);
        errdefer self.alloc.free(owned_username);
        const owned_hash = try self.alloc.dupe(u8, password_hash);
        errdefer self.alloc.free(owned_hash);
        return .{
            .instance_id = self.user_instances.get(username) orelse return error.UserNotFound,
            .username = owned_username,
            .password_hash = owned_hash,
            .metadata_json = try self.alloc.dupe(u8, metadata_json),
        };
    }

    pub fn authenticateUser(self: *UserManager, username: []const u8, password: []const u8) !User {
        // Clone credentials and identity together under the mutation lock.
        // Password verification cannot combine an old hash with a recreated ID.
        var user = try self.getUser(username);
        errdefer user.deinit(self.alloc);
        try verifyPassword(user.password_hash, password);
        return user;
    }

    /// Verify the expensive password hash outside the policy lock, then
    /// bind the result to the same account and password under that lock.
    pub fn authenticatePasswordSnapshot(self: *UserManager, username: []const u8, password: []const u8) !ValidatedApiKey {
        var verified = try self.authenticateUser(username, password);
        defer verified.deinit(self.alloc);
        return self.snapshotVerifiedPassword(verified);
    }

    fn snapshotVerifiedPassword(self: *UserManager, verified: User) !ValidatedApiKey {
        var lease = try self.acquireSnapshotLease();
        defer lease.release();
        const instance = self.user_instances.get(verified.username) orelse return error.UserNotFound;
        const current_hash = self.users.get(verified.username) orelse return error.UserNotFound;
        if (!std.mem.eql(u8, &instance, &verified.instance_id) or
            !std.mem.eql(u8, current_hash, verified.password_hash)) return error.InvalidPassword;
        return self.credentialSnapshotUnlocked(verified.username, null);
    }

    pub fn updatePassword(self: *UserManager, username: []const u8, new_password: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        defer self.finishAuthorizationWrite(io);
        const existing = self.users.getPtr(username) orelse return error.UserNotFound;
        const metadata_json = self.user_metadata.get(username) orelse "{}";
        const replacement = saved: {
            const new_hash = try hashPassword(self.alloc, io, new_password);
            errdefer self.alloc.free(new_hash);
            var stored = User{
                .instance_id = self.user_instances.get(username) orelse return error.UserNotFound,
                .username = @constCast(username),
                .password_hash = new_hash,
                .metadata_json = @constCast(metadata_json),
            };
            try self.store.saveUser(self.alloc, &stored);
            break :saved new_hash;
        };
        const persisted = self.reachLifecycle(.{ .phase = .password_persisted, .username = username });
        self.alloc.free(existing.*);
        existing.* = replacement;
        try persisted;
        try self.reachLifecycle(.{ .phase = .password_published, .username = username });
    }

    pub fn deleteUser(self: *UserManager, username: []const u8) !void {
        if (username.len == 0) return error.InvalidPolicyKey;
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        const present = self.users.contains(username);
        const count = self.enforcer.policies.items.len;
        defer self.finishSubjectWrite(io, if (present != self.users.contains(username) or count != self.enforcer.policies.items.len) username else null);
        try self.enforcer.requireConfirmed("p2", 0, &.{username});
        const instance_id = self.user_instances.get(username) orelse
            self.pending_user_deletes.get(username) orelse return error.UserNotFound;
        if (present) try self.pending_user_deletes.ensureUnusedCapacity(self.alloc, 1);
        var owned_key_ids = std.ArrayList([]const u8).empty;
        defer owned_key_ids.deinit(self.alloc);
        var pending = self.pending_key_deletes.iterator();
        while (pending.next()) |entry| {
            if (std.mem.eql(u8, entry.value_ptr.username, username))
                try owned_key_ids.append(self.alloc, entry.key_ptr.*);
        }
        const already_pending = owned_key_ids.items.len;
        var api_key_it = self.api_keys.iterator();
        while (api_key_it.next()) |entry| {
            if (std.mem.eql(u8, entry.value_ptr.key.username, username))
                try owned_key_ids.append(self.alloc, entry.key_ptr.*);
        }
        const active = owned_key_ids.items[already_pending..];
        try self.pending_key_deletes.ensureUnusedCapacity(self.alloc, @intCast(active.len));
        if (present) {
            if (self.personal_grant_revoker) |revoker| {
                if (!revoker.revoke_fn(revoker.ptr, instance_id)) return error.PersonalGrantRevocationFailed;
            }
            const instance = self.user_instances.fetchRemove(username).?;
            self.pending_user_deletes.putAssumeCapacityNoClobber(instance.key, instance_id);
            const removed = self.users.fetchRemove(username).?;
            self.alloc.free(removed.key);
            self.alloc.free(removed.value);
            if (self.user_metadata.fetchRemove(username)) |metadata| {
                self.alloc.free(metadata.key);
                self.alloc.free(metadata.value);
            }
        }
        // Deny all local authentication even if the store loses the reply.
        self.role_revision +|= 1;
        for (active) |key_id| self.stageKeyDeleteAssumeCapacity(key_id);
        try self.store.vtable.withdraw_credentials(self.store.ptr, username, owned_key_ids.items, instance_id);
        for (owned_key_ids.items) |key_id| try self.finishKeyDelete(username, key_id);
        _ = try self.enforcer.removeFilteredPolicy(0, &.{username});
        _ = try self.enforcer.removeFilteredGroupingPolicy(0, &.{username});
        _ = try self.enforcer.removeFilteredNamedPolicy("p2", 0, &.{username});
        _ = try self.store.deleteUser(username);
        self.alloc.free(self.pending_user_deletes.fetchRemove(username).?.key);
    }

    pub fn listUsers(self: *const UserManager) ![][]u8 {
        var out = try self.alloc.alloc([]u8, self.users.count());
        errdefer self.alloc.free(out);
        var i: usize = 0;
        var it = self.users.keyIterator();
        while (it.next()) |username| : (i += 1) {
            out[i] = try self.alloc.dupe(u8, username.*);
        }
        return out;
    }

    pub fn enforce(
        self: *const UserManager,
        username: []const u8,
        resource_type: ResourceType,
        resource: []const u8,
        permission_type: PermissionType,
    ) !bool {
        if (!self.users.contains(username)) return error.UserNotFound;
        return try self.enforcer.enforce(username, resource_type.slice(), resource, permission_type.slice());
    }

    pub fn addPermissionToSubject(self: *UserManager, subject: []const u8, permission: Permission) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        const count = self.enforcer.policies.items.len;
        defer self.finishSubjectWrite(io, if (count != self.enforcer.policies.items.len) subject else null);
        return try self.addPermissionToSubjectUnlocked(subject, permission);
    }

    fn addPermissionToSubjectUnlocked(self: *UserManager, subject: []const u8, permission: Permission) !void {
        try permission.requireGrant();
        _ = try self.enforcer.addPolicy(&.{
            subject,
            permission.resource_type.slice(),
            permission.resource,
            permission.type.slice(),
        });
        try self.reachLifecycle(.{ .phase = .permission_changed, .username = subject });
    }

    pub fn addPermissionToUser(self: *UserManager, username: []const u8, permission: Permission) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        defer self.finishAuthorizationWrite(io);
        if (!self.users.contains(username)) return error.UserNotFound;
        try self.addPermissionToSubjectUnlocked(username, permission);
    }

    pub fn userWithPolicyStamp(self: *UserManager, username: []const u8) !struct { user: User, stamp: [80]u8 } {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        const stamp = try self.policyStampUnlocked(username);
        return .{ .user = try self.cloneUserUnlocked(username), .stamp = stamp };
    }

    fn policyStampUnlocked(self: *UserManager, username: []const u8) ![80]u8 {
        var stamp: [40]u8 = undefined;
        stamp[0..16].* = self.user_instances.get(username) orelse return error.UserNotFound;
        stamp[16..32].* = self.authorization_boot;
        std.mem.writeInt(u64, stamp[32..40], self.authorization_revision.load(.acquire), .big);
        return std.fmt.bytesToHex(stamp, .lower);
    }

    fn lockPolicyEdit(self: *UserManager, io: std.Io, username: []const u8, expected: ?[]const u8) !void {
        try self.lockLocalAuthWrite(io);
        errdefer self.mutation_mutex.unlock(io);
        if (expected) |pin| {
            const current = try self.policyStampUnlocked(username);
            if (!std.mem.eql(u8, pin, &current)) return error.AuthorizationChanged;
        }
    }

    pub fn removePermissionFromUser(
        self: *UserManager,
        username: []const u8,
        resource_name: []const u8,
        resource_type: ResourceType,
    ) !void {
        return self.removePermissionIfCurrent(username, resource_name, resource_type, null);
    }

    pub fn removePermissionIfCurrent(self: *UserManager, username: []const u8, resource_name: []const u8, resource_type: ResourceType, expected: ?[]const u8) !void {
        if (username.len == 0 or resource_name.len == 0) return error.InvalidPolicyKey;
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockPolicyEdit(io, username, expected);
        defer self.finishAuthorizationWrite(io);
        if (!self.users.contains(username)) return error.UserNotFound;
        const removed = if (std.mem.eql(u8, resource_name, "*"))
            try self.enforcer.removeFilteredPolicy(0, &.{ username, resource_type.slice() })
        else
            try self.enforcer.removeFilteredPolicy(0, &.{ username, resource_type.slice(), resource_name });
        if (!removed) return error.RoleNotFound;
    }

    pub fn getPermissionsForUser(self: *const UserManager, username: []const u8) ![]Permission {
        if (!self.users.contains(username)) return error.UserNotFound;
        return self.getPermissionsForSubject(username);
    }

    pub fn getPermissionsForSubject(self: *const UserManager, username: []const u8) ![]Permission {
        if (username.len == 0) return error.InvalidPolicyKey;
        const rules = try self.enforcer.getPermissionsForUser(self.alloc, username);
        defer {
            for (rules) |*rule| rule.deinit(self.alloc);
            self.alloc.free(rules);
        }

        var out = std.ArrayList(Permission).empty;
        errdefer {
            for (out.items) |*perm| perm.deinit(self.alloc);
            out.deinit(self.alloc);
        }
        for (rules) |rule| {
            if (rule.fields.len < 4) continue;
            try out.ensureUnusedCapacity(self.alloc, 1);
            out.appendAssumeCapacity(try Permission.initOwned(
                self.alloc,
                try ResourceType.fromSlice(rule.fields[1]),
                rule.fields[2],
                try PermissionType.fromSlice(rule.fields[3]),
            ));
        }
        return try out.toOwnedSlice(self.alloc);
    }

    /// Re-check one permission against the current policy under the same
    /// mutation lock used by policy updates. Long-running request paths use
    /// this to intersect their admitted credential scope with live revocation:
    /// a later grant cannot broaden the request, while a later revoke takes
    /// effect before the next protected operation.
    pub const PermissionCheck = struct { resource_type: ResourceType, resource: []const u8, permission_type: PermissionType };
    /// One immutable live ACL snapshot for a complete graph operation. The
    /// caller separately intersects every check with its admitted ACL snapshot.
    pub fn permissionsCurrentlyAllowed(self: *UserManager, username: []const u8, credential: []const u8, checks: []const PermissionCheck) !bool {
        return self.permissionsCurrentlyAllowedWithUserInstance(username, credential, checks, null);
    }
    /// Intersect an admitted identity with current permissions atomically. A
    /// recreated username cannot inherit a prior identity's retained readers.
    pub fn permissionsCurrentlyAllowedWithUserInstance(self: *UserManager, username: []const u8, credential: []const u8, checks: []const PermissionCheck, expected_instance: ?[16]u8) !bool {
        return self.checkAuthority(username, credential, checks, expected_instance, null);
    }

    pub const ReadPolicy = struct {
        table: []const u8,
        filters: []const RowFilterEntry,
        metadata: []const u8,
        roles: []const []const u8,
    };

    /// Validate the table grant and inputs to the admitted row predicate
    /// together. A new restriction can leave the table grant intact.
    pub fn readPolicyCurrent(self: *UserManager, username: []const u8, credential: []const u8, instance: ?[16]u8, policy: ReadPolicy) !bool {
        return self.checkAuthority(username, credential, &.{.{ .resource_type = .table, .resource = policy.table, .permission_type = .read }}, instance, policy);
    }

    fn checkAuthority(self: *UserManager, username: []const u8, credential: []const u8, checks: []const PermissionCheck, expected_instance: ?[16]u8, read: ?ReadPolicy) !bool {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (!self.users.contains(username)) return false;
        if (expected_instance) |expected| {
            const current = self.user_instances.get(username) orelse return false;
            if (std.mem.allEqual(u8, &expected, 0) or !std.mem.eql(u8, &current, &expected)) return false;
        }
        const permissions = if (std.mem.startsWith(u8, credential, "api-key:")) blk: {
            const id = credential["api-key:".len..];
            const record = self.api_keys.get(id) orelse return false;
            if (!std.mem.eql(u8, record.key.username, username)) return false;
            break :blk self.effectiveApiKeyPermissionsUnlocked(id) catch |err| switch (err) {
                error.ApiKeyNotFound, error.ApiKeyExpired, error.UserNotFound => return false,
                else => return err,
            };
        } else try self.getPermissionsForUser(username);
        defer {
            for (permissions) |*permission| permission.deinit(self.alloc);
            self.alloc.free(permissions);
        }
        for (checks) |check| {
            const allowed = for (permissions) |permission| {
                const kind = permission.resource_type == .@"*" or permission.resource_type == check.resource_type;
                const resource = if (check.resource_type == .table) catalog_names.tableResourceMatches(permission.resource, check.resource) else std.mem.eql(u8, permission.resource, "*") or std.mem.eql(u8, permission.resource, check.resource);
                if (kind and resource and permission.type.allows(check.permission_type)) break true;
            } else false;
            if (!allowed) return false;
        }
        const policy = read orelse return true;
        const owner = try self.getRowFilters(username);
        defer {
            for (owner) |*entry| entry.deinit(self.alloc);
            self.alloc.free(owner);
        }
        const combined = if (std.mem.startsWith(u8, credential, "api-key:")) blk: {
            const key = self.api_keys.get(credential["api-key:".len..]) orelse return false;
            break :blk try combineLayeredRowFilters(self.alloc, owner, key.key.row_filter);
        } else null;
        defer if (combined) |filters| {
            for (filters) |*entry| entry.deinit(self.alloc);
            self.alloc.free(filters);
        };
        var admitted = matchingRowFilters(policy.filters, policy.table);
        var current_filters = matchingRowFilters(combined orelse owner, policy.table);
        var filtered = false;
        while (admitted.next()) |filter| {
            if (!std.mem.eql(u8, filter, current_filters.next() orelse return false)) return false;
            filtered = true;
        }
        if (current_filters.next() != null) return false;
        if (!filtered) return true;
        const metadata = if (policy.metadata.len == 0) "{}" else policy.metadata;
        if (!std.mem.eql(u8, metadata, self.user_metadata.get(username) orelse "{}")) return false;
        const roles = try self.getRolesForUser(username);
        defer freeOwnedStrings(self.alloc, roles);
        if (roles.len != policy.roles.len) return false;
        for (roles, policy.roles) |role, expected| if (!std.mem.eql(u8, role, expected)) return false;
        return true;
    }
    pub fn permissionCurrentlyAllowed(
        self: *UserManager,
        username: []const u8,
        resource_type: ResourceType,
        resource: []const u8,
        permission_type: PermissionType,
    ) !bool {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (!self.users.contains(username)) return false;
        const permissions = try self.getPermissionsForUser(username);
        defer {
            for (permissions) |*permission| permission.deinit(self.alloc);
            self.alloc.free(permissions);
        }
        for (permissions) |permission| {
            const resource_type_matches = permission.resource_type == .@"*" or
                permission.resource_type == resource_type;
            const resource_matches = if (resource_type == .table)
                catalog_names.tableResourceMatches(permission.resource, resource)
            else
                std.mem.eql(u8, permission.resource, "*") or std.mem.eql(u8, permission.resource, resource);
            const permission_matches = permission.type.allows(permission_type);
            if (resource_type_matches and resource_matches and permission_matches) return true;
        }
        return false;
    }

    pub fn addRoleToSubject(self: *UserManager, subject: []const u8, role: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        const count = self.enforcer.policies.items.len;
        defer self.finishSubjectWrite(io, if (count != self.enforcer.policies.items.len) subject else null);
        return try self.addRoleToSubjectUnlocked(subject, role);
    }

    fn addRoleToSubjectUnlocked(self: *UserManager, subject: []const u8, role: []const u8) !void {
        if (subject.len == 0 or role.len == 0) return error.InvalidRole;
        _ = try self.enforcer.addNamedPolicy("g", &.{ subject, role });
        self.role_revision +|= 1;
    }

    pub fn addRoleToUser(self: *UserManager, username: []const u8, role: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        defer self.finishAuthorizationWrite(io);
        if (!self.users.contains(username)) return error.UserNotFound;
        try self.addRoleToSubjectUnlocked(username, role);
    }

    pub fn removeRoleFromSubject(self: *UserManager, subject: []const u8, role: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        const count = self.enforcer.policies.items.len;
        defer self.finishSubjectWrite(io, if (count != self.enforcer.policies.items.len) subject else null);
        return try self.removeRoleFromSubjectUnlocked(subject, role);
    }

    fn removeRoleFromSubjectUnlocked(self: *UserManager, subject: []const u8, role: []const u8) !void {
        if (subject.len == 0 or role.len == 0) return error.InvalidRole;
        const removed = try self.enforcer.removeFilteredNamedPolicy("g", 0, &.{ subject, role });
        if (!removed) return error.RoleNotFound;
        self.role_revision +|= 1;
    }

    pub fn removeRoleFromUser(self: *UserManager, username: []const u8, role: []const u8) !void {
        return self.removeRoleIfCurrent(username, role, null);
    }

    pub fn removeRoleIfCurrent(self: *UserManager, username: []const u8, role: []const u8, expected: ?[]const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockPolicyEdit(io, username, expected);
        defer self.finishAuthorizationWrite(io);
        if (!self.users.contains(username)) return error.UserNotFound;
        try self.removeRoleFromSubjectUnlocked(username, role);
    }

    pub fn getRolesForUser(self: *const UserManager, username: []const u8) ![][]u8 {
        if (!self.users.contains(username)) return error.UserNotFound;
        return self.getRolesForSubject(username);
    }

    pub fn getRolesForSubject(self: *const UserManager, username: []const u8) ![][]u8 {
        if (username.len == 0) return error.InvalidRole;
        var queue = std.ArrayList([]const u8).empty;
        defer queue.deinit(self.alloc);
        var visited = std.StringHashMapUnmanaged(void){};
        defer {
            var it = visited.iterator();
            while (it.next()) |entry| self.alloc.free(entry.key_ptr.*);
            visited.deinit(self.alloc);
        }
        var out = std.ArrayList([]u8).empty;
        errdefer {
            for (out.items) |role| self.alloc.free(role);
            out.deinit(self.alloc);
        }

        const owned_username = try self.alloc.dupe(u8, username);
        visited.put(self.alloc, owned_username, {}) catch |err| {
            self.alloc.free(owned_username);
            return err;
        };
        try queue.append(self.alloc, owned_username);

        var index: usize = 0;
        while (index < queue.items.len) : (index += 1) {
            const current = queue.items[index];
            const rules = try self.enforcer.getFilteredNamedPolicy(self.alloc, "g", 0, &.{current});
            defer {
                for (rules) |*rule| rule.deinit(self.alloc);
                self.alloc.free(rules);
            }

            for (rules) |rule| {
                if (rule.fields.len < 2) continue;
                const role = rule.fields[1];
                if (role.len == 0) return error.InvalidRole;
                if (visited.contains(role)) continue;
                const owned_role = try self.alloc.dupe(u8, role);
                visited.put(self.alloc, owned_role, {}) catch |err| {
                    self.alloc.free(owned_role);
                    return err;
                };
                try queue.append(self.alloc, owned_role);
                const out_role = try self.alloc.dupe(u8, role);
                out.append(self.alloc, out_role) catch |err| {
                    self.alloc.free(out_role);
                    return err;
                };
            }
        }

        return try out.toOwnedSlice(self.alloc);
    }

    fn roleLess(_: void, left: []const u8, right: []const u8) bool {
        return std.mem.lessThan(u8, left, right);
    }

    fn sortedRoleDigest(roles: []const []const u8) [32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        for (roles) |role| {
            var size: [8]u8 = undefined;
            std.mem.writeInt(u64, &size, role.len, .little);
            hash.update(&size);
            hash.update(role);
        }
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest;
    }

    pub fn roleDigest(alloc: Allocator, roles: []const []const u8) ![32]u8 {
        if (std.sort.isSorted([]const u8, roles, {}, roleLess)) return sortedRoleDigest(roles);
        const sorted = try alloc.dupe([]const u8, roles);
        defer alloc.free(sorted);
        std.mem.sort([]const u8, sorted, {}, roleLess);
        return sortedRoleDigest(sorted);
    }

    pub fn validateRoleRevision(self: *UserManager, username: []const u8, admitted_roles: []const []const u8, previous: ?u64) !u64 {
        var lease = try self.acquireSnapshotLease();
        defer lease.release();
        if (self.role_revision != previous) {
            const roles = try self.getRolesForUser(username);
            defer freeOwnedStrings(self.alloc, roles);
            if (!std.meta.eql(try roleDigest(self.alloc, roles), try roleDigest(self.alloc, admitted_roles))) return error.Forbidden;
        }
        return self.role_revision;
    }

    /// Recheck the previously admitted credential and table permission under
    /// the same mutex as role mutations. The front end must additionally
    /// intersect with its request-start permission snapshot: new grants must
    /// not broaden a request that was already admitted with narrower scope.
    pub fn signRowPolicyRolesAuthorized(
        self: *UserManager,
        alloc: Allocator,
        authenticated_username: []const u8,
        credential_principal: []const u8,
        logical_table: []const u8,
        permission_type: PermissionType,
        secret: []const u8,
        issuer: []const u8,
        scope: @import("row_policy_authority.zig").Scope,
        now_seconds: i64,
    ) ![]u8 {
        return self.signRowPolicyRolesImpl(alloc, authenticated_username, credential_principal, logical_table, permission_type, secret, issuer, scope, now_seconds, null, null, null);
    }

    /// Supplied only after the SQL owner has admitted an immutable view
    /// binding. Both user incarnations and live grants are rechecked while
    /// capturing roles; a deleted/recreated owner cannot inherit a view.
    pub const ViewDelegation = struct {
        pub const Intermediate = struct { principal: []const u8, instance: [16]u8, logical_view: []const u8 };
        logical_view: []const u8,
        owner: []const u8,
        owner_instance: [16]u8,
        caller_instance: [16]u8,
        intermediate: []const Intermediate = &.{},
        /// Invoker views must retain the caller's credential restrictions on
        /// the base relation, even when its user has broader grants.
        invoker: bool = false,
    };

    pub fn signRowPolicyViewRolesAuthorized(self: *UserManager, alloc: Allocator, caller: []const u8, credential: []const u8, logical_table: []const u8, delegation: ViewDelegation, secret: []const u8, issuer: []const u8, scope: @import("row_policy_authority.zig").Scope, now_seconds: i64) ![]u8 {
        if (scope.access != .read) return error.Forbidden;
        return self.signRowPolicyRolesImpl(alloc, caller, credential, logical_table, .read, secret, issuer, scope, now_seconds, delegation, null, null);
    }

    pub fn signBoundRowPolicyRoles(self: *UserManager, alloc: Allocator, authenticated_username: []const u8, credential_principal: []const u8, logical_table: []const u8, permission_type: PermissionType, secret: []const u8, issuer: []const u8, scope: @import("row_policy_authority.zig").Scope, now_seconds: i64, expected_roles: ?[32]u8) ![]u8 {
        return self.signRowPolicyRolesImpl(alloc, authenticated_username, credential_principal, logical_table, permission_type, secret, issuer, scope, now_seconds, null, expected_roles, null);
    }

    fn containsManagedRole(roles: []const []const u8, required: []const u8) bool {
        return for (roles) |role| {
            if (std.mem.eql(u8, role, required)) break true;
        } else false;
    }

    pub const ManagedGrant = struct {
        document_projection: []const []const u8 = &.{},
        document_filter_json: ?[]const u8 = null,
        revision: u64,
        user_instance: [16]u8,
        required_role: []const u8,
        decrypt_role: ?[]const u8 = null,
        decrypt_roles: []const []const u8 = &.{},
    };

    pub fn signManagedDocumentGrant(
        self: *UserManager,
        alloc: Allocator,
        username: []const u8,
        credential: []const u8,
        logical_table: []const u8,
        secret: []const u8,
        issuer: []const u8,
        scope: @import("row_policy_authority.zig").Scope,
        now_seconds: i64,
        expected_roles: ?[32]u8,
        managed: ManagedGrant,
    ) ![]u8 {
        if (scope.managed_table == null or scope.partition != null or scope.purpose != .ordinary or
            managed.revision == 0 or
            ((managed.document_projection.len != 0 or managed.document_filter_json != null) and scope.access != .read) or
            (managed.decrypt_roles.len != 0 and managed.decrypt_role != null) or
            ((managed.decrypt_role != null or managed.decrypt_roles.len != 0) and scope.access != .read))
            return error.Forbidden;
        const permission: PermissionType = if (scope.access == .write) .write else .read;
        return self.signRowPolicyRolesImpl(alloc, username, credential, logical_table, permission, secret, issuer, scope, now_seconds, null, expected_roles, managed);
    }

    fn requireManagedLogicalTable(scope: @import("row_policy_authority.zig").Scope, logical_table: []const u8) !void {
        const managed = scope.managed_table orelse return;
        const target = catalog_names.Target.parse(logical_table) catch return error.Forbidden;
        if (!std.mem.eql(u8, scope.database, target.database) or !std.mem.eql(u8, managed.namespace, target.namespace) or
            !std.mem.eql(u8, scope.table, target.table)) return error.Forbidden;
    }

    fn checkAdmittedIdentity(self: *UserManager, username: []const u8, scope: @import("row_policy_authority.zig").Scope) !void {
        // Under mutation_mutex, compare the original credential with the
        // current account before issuing any principal or delegated proof.
        if (scope.admitted_instance) |instance| {
            if (!std.meta.eql(instance, self.user_instances.get(username) orelse return error.Forbidden)) return error.Forbidden;
        }
        if (scope.admitted_metadata) |metadata| {
            // Authenticated identities without metadata use an empty slice.
            // Compare this as an empty object, never as an absent fence.
            const admitted = if (metadata.len == 0) "{}" else metadata;
            if (!std.mem.eql(u8, admitted, self.user_metadata.get(username) orelse "{}")) return error.Forbidden;
        }
    }

    fn signRowPolicyRolesImpl(
        self: *UserManager,
        alloc: Allocator,
        authenticated_username: []const u8,
        credential_principal: []const u8,
        logical_table: []const u8,
        permission_type: PermissionType,
        secret: []const u8,
        issuer: []const u8,
        scope: @import("row_policy_authority.zig").Scope,
        now_seconds: i64,
        delegation: ?ViewDelegation,
        expected_roles: ?[32]u8,
        managed: ?ManagedGrant,
    ) ![]u8 {
        try requireManagedLogicalTable(scope, logical_table);
        const authority = @import("row_policy_authority.zig");
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (!self.users.contains(authenticated_username)) return error.Forbidden;
        try self.checkAdmittedIdentity(authenticated_username, scope);
        if (managed) |grant| {
            const instance = self.user_instances.get(authenticated_username) orelse return error.Forbidden;
            if (std.mem.allEqual(u8, &grant.user_instance, 0) or !std.mem.eql(u8, &instance, &grant.user_instance))
                return error.Forbidden;
            const filters = try self.getRowFilters(authenticated_username);
            defer {
                for (filters) |*entry| entry.deinit(self.alloc);
                self.alloc.free(filters);
            }
            if (filters.len != 0) return error.Forbidden;
        }
        if (delegation) |value| {
            if (value.intermediate.len > 63 or scope.access != .read or permission_type != .read or
                !std.mem.eql(u8, &(self.user_instances.get(authenticated_username) orelse return error.Forbidden), &value.caller_instance) or
                !std.mem.eql(u8, &(self.user_instances.get(value.owner) orelse return error.Forbidden), &value.owner_instance))
                return error.Forbidden;
            if (value.invoker and !std.mem.eql(u8, value.owner, authenticated_username)) return error.Forbidden;
        }
        const current_permissions = if (std.mem.startsWith(u8, credential_principal, "basic:")) blk: {
            if (!std.mem.eql(u8, credential_principal["basic:".len..], authenticated_username)) return error.Forbidden;
            break :blk try self.getPermissionsForUser(authenticated_username);
        } else if (std.mem.startsWith(u8, credential_principal, "api-key:")) blk: {
            const key_id = credential_principal["api-key:".len..];
            const record = self.api_keys.get(key_id) orelse return error.Forbidden;
            if (!std.mem.eql(u8, record.key.username, authenticated_username)) return error.Forbidden;
            if (managed != null and record.key.row_filter.len != 0) return error.Forbidden;
            break :blk try self.effectiveApiKeyPermissionsUnlocked(key_id);
        } else return error.Forbidden;
        defer {
            for (current_permissions) |*permission| permission.deinit(self.alloc);
            self.alloc.free(current_permissions);
        }
        var allowed = false;
        for (current_permissions) |permission| {
            if ((permission.resource_type == .@"*" or permission.resource_type == .table) and
                catalog_names.tableResourceMatches(permission.resource, if (delegation) |value| value.logical_view else logical_table) and
                permission.type.allows(permission_type))
            {
                allowed = true;
                break;
            }
        }
        if (!allowed) return error.Forbidden;
        if (scope.purpose.requiresWritePermission() and permission_type != .write) return error.Forbidden;
        if (scope.purpose.requiresSelectPermission()) {
            var read_allowed = false;
            for (current_permissions) |permission| {
                if ((permission.resource_type == .@"*" or permission.resource_type == .table) and
                    catalog_names.tableResourceMatches(permission.resource, logical_table) and
                    (permission.type == .read or permission.type == .admin))
                {
                    read_allowed = true;
                    break;
                }
            }
            if (!read_allowed) return error.Forbidden;
        }
        if (delegation) |value| {
            if (value.invoker) {
                var base_allowed = false;
                for (current_permissions) |permission| {
                    if ((permission.resource_type == .@"*" or permission.resource_type == .table) and
                        catalog_names.tableResourceMatches(permission.resource, logical_table) and
                        (permission.type == .read or permission.type == .admin))
                    {
                        base_allowed = true;
                        break;
                    }
                }
                if (!base_allowed) return error.Forbidden;
            }
            for (value.intermediate) |grant| {
                if (!std.mem.eql(u8, &(self.user_instances.get(grant.principal) orelse return error.Forbidden), &grant.instance)) return error.Forbidden;
                const permissions = try self.getPermissionsForUser(grant.principal);
                defer {
                    for (permissions) |*permission| permission.deinit(self.alloc);
                    self.alloc.free(permissions);
                }
                var granted = false;
                for (permissions) |permission| {
                    if ((permission.resource_type == .@"*" or permission.resource_type == .table) and
                        catalog_names.tableResourceMatches(permission.resource, grant.logical_view) and
                        (permission.type == .read or permission.type == .admin))
                    {
                        granted = true;
                        break;
                    }
                }
                if (!granted) return error.Forbidden;
            }
            const owner_permissions = try self.getPermissionsForUser(value.owner);
            defer {
                for (owner_permissions) |*permission| permission.deinit(self.alloc);
                self.alloc.free(owner_permissions);
            }
            allowed = false;
            for (owner_permissions) |permission| {
                if ((permission.resource_type == .@"*" or permission.resource_type == .table) and
                    catalog_names.tableResourceMatches(permission.resource, logical_table) and
                    (permission.type == .admin or permission.type == .read))
                {
                    allowed = true;
                    break;
                }
            }
            if (!allowed) return error.Forbidden;
        }
        const roles = try self.getRolesForUser(if (delegation) |value| value.owner else authenticated_username);
        defer freeOwnedStrings(self.alloc, roles);
        const role_views = try alloc.alloc([]const u8, roles.len);
        defer alloc.free(role_views);
        var role_count: usize = 0;
        for (roles) |role| {
            if (@import("../system_catalog/privileges.zig").reservedRoleAlias(role)) continue;
            role_views[role_count] = role;
            role_count += 1;
        }
        std.mem.sort([]const u8, role_views[0..role_count], {}, struct {
            fn less(_: void, left: []const u8, right: []const u8) bool {
                return std.mem.order(u8, left, right) == .lt;
            }
        }.less);
        const admitted_roles = role_views[0..role_count];
        if (expected_roles) |digest| if (!std.meta.eql(digest, sortedRoleDigest(admitted_roles))) return error.Forbidden;
        // Compare the complete admission digest above, then narrow the signed
        // document grant in place. Preserve canonical role order and include
        // a shared field role only once even if several leaves require it.
        if (managed) |grant| {
            const legacy = [1][]const u8{grant.decrypt_role orelse ""};
            const requested = if (grant.decrypt_role != null) &legacy else grant.decrypt_roles;
            if (requested.len > @import("../storage/lite/protected_table_definition.zig").max_protected_fields or
                containsManagedRole(requested, grant.required_role)) return error.Forbidden;
            var has_required = false;
            var has_decrypt = false;
            role_count = 0;
            for (admitted_roles) |role| {
                if (std.mem.eql(u8, role, grant.required_role)) {
                    has_required = true;
                } else if (containsManagedRole(requested, role)) {
                    has_decrypt = true;
                } else continue;
                role_views[role_count] = role;
                role_count += 1;
            }
            if (!has_required or (requested.len != 0 and !has_decrypt)) return error.Forbidden;
        }
        const tenant = try authority.tenantFromMetadata(alloc, self.user_metadata.get(authenticated_username) orelse "");
        defer if (tenant) |value| alloc.free(value);
        return authority.sign(alloc, secret, issuer, .{
            .tenant_id = tenant,
            .principal = authenticated_username,
            .policy_principal = if (delegation) |value| (if (value.invoker) null else value.owner) else null,
            .setting_principal = if (delegation != null and std.mem.startsWith(u8, credential_principal, "api-key:")) credential_principal else null,
            .roles = role_views[0..role_count],
            .document_projection = if (managed) |grant| grant.document_projection else &.{},
            .document_filter_json = if (managed) |grant| grant.document_filter_json else null,
            .auth_revision = if (managed) |grant| grant.revision else self.role_revision,
        }, scope, now_seconds);
    }

    pub fn listAuthSubjects(self: *const UserManager) ![]AuthSubjectEntry {
        var subjects = std.StringArrayHashMapUnmanaged(AuthSubjectKind){};
        defer {
            var it = subjects.iterator();
            while (it.next()) |entry| self.alloc.free(entry.key_ptr.*);
            subjects.deinit(self.alloc);
        }

        var user_it = self.users.keyIterator();
        while (user_it.next()) |username| {
            try putAuthSubject(self.alloc, &subjects, username.*, .user);
        }

        try self.collectAuthSubjectsFromPolicy(&subjects, "p");
        try self.collectAuthSubjectsFromPolicy(&subjects, "p2");
        try self.collectAuthSubjectsFromPolicy(&subjects, "g");

        var out = std.ArrayList(AuthSubjectEntry).empty;
        errdefer {
            for (out.items) |*entry| entry.deinit(self.alloc);
            out.deinit(self.alloc);
        }
        var it = subjects.iterator();
        while (it.next()) |entry| {
            try out.ensureUnusedCapacity(self.alloc, 1);
            out.appendAssumeCapacity(try AuthSubjectEntry.initOwned(self.alloc, entry.key_ptr.*, entry.value_ptr.*));
        }
        return try out.toOwnedSlice(self.alloc);
    }

    fn collectAuthSubjectsFromPolicy(
        self: *const UserManager,
        subjects: *std.StringArrayHashMapUnmanaged(AuthSubjectKind),
        ptype: []const u8,
    ) !void {
        const rules = try self.enforcer.getFilteredNamedPolicy(self.alloc, ptype, 0, &.{});
        defer {
            for (rules) |*rule| rule.deinit(self.alloc);
            self.alloc.free(rules);
        }
        for (rules) |rule| {
            if (rule.fields.len == 0) continue;
            try putAuthSubject(self.alloc, subjects, rule.fields[0], inferAuthSubjectKind(rule.fields[0]));
            if (std.mem.eql(u8, ptype, "g") and rule.fields.len >= 2) {
                try putAuthSubject(self.alloc, subjects, rule.fields[1], inferAuthSubjectKind(rule.fields[1]));
            }
        }
    }

    pub fn setSubjectRowFilter(self: *UserManager, subject: []const u8, table: []const u8, filter_json: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        var changed = false;
        defer self.finishSubjectWrite(io, if (changed) subject else null);
        return try self.setSubjectRowFilterUnlocked(subject, table, filter_json, &changed);
    }

    fn setSubjectRowFilterUnlocked(self: *UserManager, subject: []const u8, table: []const u8, filter_json: []const u8, changed: ?*bool) !void {
        var parsed = try std.json.parseFromSlice(std.json.Value, self.alloc, filter_json, .{});
        parsed.deinit();
        if (subject.len == 0 or table.len == 0) return error.InvalidPolicyKey;
        const unresolved = self.enforcer.unconfirmed.items.len;
        const updated = self.enforcer.setNamedPolicy("p2", &.{ subject, table, filter_json }, 2) catch |err| {
            if (changed) |dirty| dirty.* = unresolved != self.enforcer.unconfirmed.items.len;
            return err;
        };
        if (!updated) return;
        if (changed) |dirty| dirty.* = true;
        try self.reachLifecycle(.{ .phase = .row_filter_changed, .username = subject });
    }

    pub fn setRowFilter(self: *UserManager, username: []const u8, table: []const u8, filter_json: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        defer self.finishAuthorizationWrite(io);
        if (!self.users.contains(username)) return error.UserNotFound;
        try self.setSubjectRowFilterUnlocked(username, table, filter_json, null);
    }

    pub fn removeSubjectRowFilter(self: *UserManager, subject: []const u8, table: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        const count = self.enforcer.policies.items.len;
        const unresolved = self.enforcer.unconfirmed.items.len;
        defer self.finishSubjectWrite(io, if (count != self.enforcer.policies.items.len or unresolved != self.enforcer.unconfirmed.items.len) subject else null);
        return try self.removeSubjectRowFilterUnlocked(subject, table);
    }

    fn removeSubjectRowFilterUnlocked(self: *UserManager, subject: []const u8, table: []const u8) !void {
        if (subject.len == 0 or table.len == 0) return error.InvalidPolicyKey;
        const removed = try self.enforcer.removeNamedSingleton("p2", &.{ subject, table });
        if (!removed) return error.RowFilterNotFound;
        try self.reachLifecycle(.{ .phase = .row_filter_changed, .username = subject });
    }

    pub fn removeRowFilter(self: *UserManager, username: []const u8, table: []const u8) !void {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        defer self.finishAuthorizationWrite(io);
        if (!self.users.contains(username)) return error.UserNotFound;
        try self.removeSubjectRowFilterUnlocked(username, table);
    }

    pub fn getSubjectRowFilter(self: *const UserManager, subject: []const u8, table: []const u8) ![]u8 {
        if (subject.len == 0 or table.len == 0) return error.InvalidPolicyKey;
        const rules = try self.enforcer.getFilteredNamedPolicy(self.alloc, "p2", 0, &.{ subject, table });
        defer {
            for (rules) |*rule| rule.deinit(self.alloc);
            self.alloc.free(rules);
        }
        if (rules.len == 0 or rules[0].fields.len < 3) return error.RowFilterNotFound;
        return try self.alloc.dupe(u8, rules[0].fields[2]);
    }

    pub fn getRowFilter(self: *const UserManager, username: []const u8, table: []const u8) ![]u8 {
        if (!self.users.contains(username)) return error.UserNotFound;
        return try self.getSubjectRowFilter(username, table);
    }

    pub fn listSubjectRowFilters(self: *const UserManager, subject: []const u8) ![]RowFilterEntry {
        if (subject.len == 0) return error.InvalidPolicyKey;
        const rules = try self.enforcer.getFilteredNamedPolicy(self.alloc, "p2", 0, &.{subject});
        defer {
            for (rules) |*rule| rule.deinit(self.alloc);
            self.alloc.free(rules);
        }
        var out = std.ArrayList(RowFilterEntry).empty;
        errdefer {
            for (out.items) |*entry| entry.deinit(self.alloc);
            out.deinit(self.alloc);
        }
        for (rules) |rule| {
            if (rule.fields.len < 3) continue;
            try out.ensureUnusedCapacity(self.alloc, 1);
            out.appendAssumeCapacity(try RowFilterEntry.initOwned(self.alloc, rule.fields[1], rule.fields[2]));
        }
        return try out.toOwnedSlice(self.alloc);
    }

    pub fn listRowFilters(self: *const UserManager, username: []const u8) ![]RowFilterEntry {
        if (!self.users.contains(username)) return error.UserNotFound;
        return try self.listSubjectRowFilters(username);
    }

    pub fn getRowFilters(self: *const UserManager, username: []const u8) ![]RowFilterEntry {
        if (!self.users.contains(username)) return error.UserNotFound;
        const listed = try self.listSubjectRowFilters(username);
        defer {
            for (listed) |*entry| entry.deinit(self.alloc);
            self.alloc.free(listed);
        }
        const roles = try self.getRolesForUser(username);
        defer freeOwnedStrings(self.alloc, roles);

        // Preserve each admitted policy as a component, even when several
        // principals restrict the same scope. Repeated JSON wrapping both
        // loses per-policy budget boundaries and copies a growing prefix.
        var out = std.ArrayList(RowFilterEntry).empty;
        errdefer {
            for (out.items) |*entry| entry.deinit(self.alloc);
            out.deinit(self.alloc);
        }
        try appendRowFilterComponents(self.alloc, &out, listed);
        for (roles) |role| {
            const role_filters = try self.listSubjectRowFilters(role);
            defer {
                for (role_filters) |*entry| entry.deinit(self.alloc);
                self.alloc.free(role_filters);
            }
            try appendRowFilterComponents(self.alloc, &out, role_filters);
        }
        return try out.toOwnedSlice(self.alloc);
    }

    pub fn createApiKey(
        self: *UserManager,
        username: []const u8,
        name: []const u8,
        permissions: []const Permission,
        row_filter: []const RowFilterEntry,
        expires_at_ns: ?u64,
    ) !CreatedApiKey {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        defer self.finishAuthorizationWrite(io);
        if (!self.users.contains(username)) return error.UserNotFound;

        for (permissions) |perm| {
            try perm.requireGrant();
            const allowed = try self.enforce(username, perm.resource_type, perm.resource, perm.type);
            if (!allowed) return error.PrivilegeEscalation;
        }

        for (row_filter) |entry| {
            var parsed = try std.json.parseFromSlice(std.json.Value, self.alloc, entry.filter, .{});
            parsed.deinit();
        }

        const key_id = try generateRandomAlphanumeric(self.alloc, io, 20);
        defer self.alloc.free(key_id);
        const secret_raw = try randomBytes(self.alloc, io, 16);
        defer self.alloc.free(secret_raw);
        const key_secret = try encodeBase64UrlNoPad(self.alloc, secret_raw);
        errdefer self.alloc.free(key_secret);
        const template: ApiKey = .{
            .key_id = key_id,
            .username = @constCast(username),
            .name = @constCast(name),
            .permissions = @constCast(permissions),
            .row_filter = @constCast(row_filter),
            .created_at_ns = nowNs(io),
            .expires_at_ns = expires_at_ns,
        };
        var result_key = try template.clone(self.alloc);
        errdefer result_key.deinit(self.alloc);
        const encoded = try encodeBasicCredential(self.alloc, key_id, key_secret);
        errdefer self.alloc.free(encoded);

        // Prepare the response and the cache entry before persisting. Once the
        // store accepts the key, publishing it under the mutation lock is infallible.
        const saved = prepared: {
            const salt = try randomBytes(self.alloc, io, 16);
            errdefer self.alloc.free(salt);
            const secret_hash = try hashApiKeySecret(self.alloc, salt, secret_raw);
            errdefer self.alloc.free(secret_hash);
            var cached_key = try template.clone(self.alloc);
            errdefer cached_key.deinit(self.alloc);
            const map_key = try self.alloc.dupe(u8, key_id);
            errdefer self.alloc.free(map_key);
            if (self.api_keys.contains(key_id) or self.pending_key_deletes.contains(key_id)) return error.ApiKeyExists;
            try self.api_keys.ensureUnusedCapacity(self.alloc, 1);
            const record: ApiKeyRecord = .{
                .key = cached_key,
                .owner_instance = self.user_instances.get(username) orelse return error.UserNotFound,
                .secret_hash = secret_hash,
                .secret_salt = salt,
            };
            try self.store.saveApiKey(self.alloc, &record);
            break :prepared .{ .map_key = map_key, .record = record };
        };
        const persisted = self.reachLifecycle(.{ .phase = .api_key_persisted, .username = username, .key_id = key_id });
        self.api_keys.putAssumeCapacityNoClobber(saved.map_key, saved.record);
        try persisted;
        try self.reachLifecycle(.{ .phase = .api_key_published, .username = username, .key_id = key_id });
        return .{ .key = result_key, .key_secret = key_secret, .encoded = encoded };
    }

    pub fn validateApiKey(self: *const UserManager, key_id: []const u8, key_secret: []const u8) !ValidatedApiKey {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        const mutable: *UserManager = @constCast(self);
        mutable.mutation_mutex.lockUncancelable(io);
        defer mutable.mutation_mutex.unlock(io);
        const record = self.api_keys.get(key_id) orelse return error.ApiKeyNotFound;
        const secret_size = std.base64.url_safe_no_pad.Decoder.calcSizeForSlice(key_secret) catch {
            return error.ApiKeyInvalid;
        };
        const secret_raw = try self.alloc.alloc(u8, secret_size);
        defer self.alloc.free(secret_raw);
        std.base64.url_safe_no_pad.Decoder.decode(secret_raw, key_secret) catch {
            return error.ApiKeyInvalid;
        };
        const computed_hash = try hashApiKeySecret(self.alloc, record.secret_salt, secret_raw);
        defer self.alloc.free(computed_hash);
        if (!std.mem.eql(u8, computed_hash, record.secret_hash)) return error.ApiKeyInvalid;
        if (record.key.expires_at_ns) |expires_at_ns| {
            if (nowNs(io) > expires_at_ns) return error.ApiKeyExpired;
        }
        return self.credentialSnapshotUnlocked(record.key.username, key_id);
    }

    /// Resolve an operator-enrolled job principal. This only locates the
    /// incarnation. Admission still requires delegatedCredentialSnapshot.
    pub fn jobOwner(self: *UserManager, a: std.mem.Allocator, principal: []const u8) !struct { username: []const u8, instance: [16]u8 } {
        var receiver = try self.io_borrow.receive();
        self.mutation_mutex.lockUncancelable(receiver.io());
        defer self.mutation_mutex.unlock(receiver.io());
        const name = if (std.mem.startsWith(u8, principal, "basic:")) principal[6..] else if (std.mem.startsWith(u8, principal, "api-key:")) (self.api_keys.get(principal[8..]) orelse return error.ApiKeyNotFound).key.username else return error.Forbidden;
        const instance = self.user_instances.get(name) orelse return error.UserNotFound;
        return .{ .username = try a.dupe(u8, name), .instance = instance };
    }

    /// Rebuild the authority of an admitted credential at a single policy revision.
    pub fn delegatedCredentialSnapshot(self: *UserManager, username: []const u8, instance: [16]u8, principal: []const u8) !ValidatedApiKey {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (!self.sqlCredentialPermitsUnlocked(io, username, instance, principal, "", 0)) return error.StoredDestinationAuthorizationRevoked;
        const key = if (std.mem.startsWith(u8, principal, "api-key:")) principal["api-key:".len..] else null;
        return self.credentialSnapshotUnlocked(username, key);
    }

    /// Resolve the owner and all restrictions of an authenticated stored
    /// statement grant. Capture revision before checking the grant signature
    /// and pass the same revision to confirmReadRevision before delivery.
    pub fn producerReadSnapshot(self: *UserManager, revision: u64, principal: []const u8) !ValidatedApiKey {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (self.authorization_revision.load(.acquire) != revision) return error.Forbidden;
        if (std.mem.startsWith(u8, principal, "basic:"))
            return self.credentialSnapshotUnlocked(principal["basic:".len..], null);
        if (!std.mem.startsWith(u8, principal, "api-key:")) return error.Forbidden;
        const key_id = principal["api-key:".len..];
        const record = self.api_keys.get(key_id) orelse return error.Forbidden;
        return self.credentialSnapshotUnlocked(record.key.username, key_id);
    }

    /// Linearize a completed read against local policy writes. Do not hold
    /// the mutation mutex across catalog I/O. Time alone may expire a key
    /// even if there has been no change to the authorization revision.
    pub fn confirmReadRevision(self: *UserManager, revision: u64, username: []const u8, instance: ?[16]u8, principal: []const u8) !void {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        try self.confirmReadRevisionUnlocked(io, revision, username, instance, principal);
    }

    fn confirmReadRevisionUnlocked(self: *UserManager, io: std.Io, revision: u64, username: []const u8, instance: ?[16]u8, principal: []const u8) !void {
        if (self.authorization_revision.load(.acquire) != revision) return error.Forbidden;
        if (instance) |id| {
            if (!self.sqlCredentialPermitsUnlocked(io, username, id, principal, "", 0)) return error.Forbidden;
        } else if (std.mem.startsWith(u8, principal, "api-key:")) {
            const key = self.api_keys.get(principal["api-key:".len..]) orelse return error.Forbidden;
            if (!std.mem.eql(u8, key.key.username, username)) return error.Forbidden;
            if (key.key.expires_at_ns) |expires| if (nowNs(io) > expires) return error.Forbidden;
        }
    }

    fn credentialSnapshotUnlocked(self: *const UserManager, username: []const u8, key_id: ?[]const u8) !ValidatedApiKey {
        const instance = self.user_instances.get(username) orelse return error.UserNotFound;
        var result = ValidatedApiKey{
            .authorization_revision = self.authorization_revision.load(.acquire),
            .username = try self.alloc.dupe(u8, username),
            .user_instance_id = instance,
            .permissions = &.{},
            .row_filter = &.{},
        };
        errdefer result.deinit(self.alloc);
        result.row_filter = try self.getRowFilters(username);
        if (key_id) |id| {
            result.permissions = try self.effectiveApiKeyPermissionsUnlocked(id);
            const key = self.api_keys.get(id) orelse return error.ApiKeyNotFound;
            const combined = try combineLayeredRowFilters(self.alloc, result.row_filter, key.key.row_filter);
            for (result.row_filter) |*entry| entry.deinit(self.alloc);
            self.alloc.free(result.row_filter);
            result.row_filter = combined;
        } else result.permissions = try self.getPermissionsForUser(username);
        result.metadata_json = try self.alloc.dupe(u8, self.user_metadata.get(username) orelse "{}");
        result.roles = try self.getRolesForUser(username);
        return result;
    }

    /// Resolve the current authority of an existing API-key identity without
    /// requiring its bearer secret. Durable background grants use this only
    /// after admission has authenticated the secret and bound the key id into
    /// catalog metadata. Deletion, expiry, and owner revocation all fail
    /// closed on the next worker authorization check.
    pub fn effectiveApiKeyPermissions(self: *const UserManager, key_id: []const u8) ![]Permission {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        const mutable: *UserManager = @constCast(self);
        mutable.mutation_mutex.lockUncancelable(io);
        defer mutable.mutation_mutex.unlock(io);
        return try self.effectiveApiKeyPermissionsUnlocked(key_id);
    }

    /// Credential upper bound only, never SQL authority. The caller must
    /// independently intersect these caps with its immutable catalog ACL cut.
    /// Native REST permissions continue to use effectiveApiKeyPermissions.
    pub fn sqlCredentialPermits(self: *UserManager, username: []const u8, instance: [16]u8, credential: []const u8, table: []const u8, required: u16) !bool {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        return self.sqlCredentialPermitsUnlocked(io, username, instance, credential, table, required);
    }

    /// Resolve a retained SQL credential by identity, including API keys
    /// whose owner differs from the current SQL role.
    pub fn sqlRetainedCredentialPermits(self: *UserManager, instance: [16]u8, credential: []const u8, table: []const u8, required: u16) !bool {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        const username = if (std.mem.startsWith(u8, credential, "basic:"))
            credential["basic:".len..]
        else if (std.mem.startsWith(u8, credential, "api-key:"))
            (self.api_keys.get(credential["api-key:".len..]) orelse return false).key.username
        else
            return false;
        return self.sqlCredentialPermitsUnlocked(io, username, instance, credential, table, required);
    }

    /// Administrative SQL mutations obey the key's explicit resource caps,
    /// independently of grant options supplied by the SQL catalog.
    pub fn sqlCredentialCatalogPermits(self: *UserManager, username: []const u8, instance: [16]u8, credential: []const u8, resource_type: ResourceType, resource: []const u8) !bool {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (!self.sqlCredentialPermitsUnlocked(io, username, instance, credential, "", 0)) return false;
        if (std.mem.startsWith(u8, credential, "basic:")) return true;
        const record = self.api_keys.get(credential["api-key:".len..]) orelse return false;
        if (record.key.permissions.len == 0) return true;
        for (record.key.permissions) |permission| {
            if (permission.resource_type != .@"*" and permission.resource_type != resource_type) continue;
            const matches = std.mem.eql(u8, permission.resource, "*") or std.mem.eql(u8, permission.resource, resource) or (resource_type == .table and catalog_names.tableResourceMatches(permission.resource, resource));
            if (matches and permission.type == .admin) return true;
        }
        return false;
    }

    fn sqlCredentialPermitsUnlocked(self: *const UserManager, io: std.Io, username: []const u8, instance: [16]u8, credential: []const u8, table: []const u8, required: u16) bool {
        const sql = @import("../system_catalog/privileges.zig");
        if (required & ~@as(u16, 255) != 0 or !self.users.contains(username)) return false;
        const current = self.user_instances.get(username) orelse return false;
        if (!std.mem.eql(u8, &current, &instance)) return false;
        if (std.mem.startsWith(u8, credential, "basic:")) return std.mem.eql(u8, credential["basic:".len..], username);
        if (!std.mem.startsWith(u8, credential, "api-key:")) return false;
        const record = self.api_keys.get(credential["api-key:".len..]) orelse return false;
        if (!std.mem.eql(u8, record.key.username, username)) return false;
        if (record.key.expires_at_ns) |expires| if (nowNs(io) > expires) return false;
        // An empty restriction inherits current user authority; SQL grants
        // are an additional live authority, not a synthesized native grant.
        if (record.key.permissions.len == 0) return true;
        inline for (@typeInfo(sql.Privilege).@"enum".field_values[0..8]) |raw| {
            const privilege: sql.Privilege = @fromBackingInt(raw);
            if (required & sql.Access.bit(privilege) != 0) {
                const needed: PermissionType = switch (privilege) {
                    .select => .read,
                    .insert, .update, .delete => .write,
                    .truncate, .references, .trigger, .maintain => .admin,
                    .membership => unreachable,
                };
                const permits = for (record.key.permissions) |permission| {
                    if ((permission.resource_type == .table or permission.resource_type == .@"*") and catalog_names.tableResourceMatches(permission.resource, table) and permission.type.allows(needed)) break true;
                } else false;
                if (!permits) return false;
            }
        }
        return true;
    }

    pub const SqlDelegation = struct {
        principal_instance: [16]u8,
        required: u16,
        roles: []const @import("../system_catalog/privileges.zig").Role,
    };

    pub const ManagedSqlGrant = struct {
        include_principal_instance: bool = false,
        revision: u64,
        required_role: []const u8,
        decrypt_role: ?[]const u8 = null,
        decrypt_roles: []const []const u8 = &.{},
        sql_projection: ?u16 = null,
    };

    /// Managed relational grants carry immutable SQL role instances and the
    /// durable revision installed at the enrolled owner.
    pub fn signManagedSqlGrant(self: *UserManager, alloc: Allocator, username: []const u8, credential: []const u8, logical_table: []const u8, delegation: SqlDelegation, secret: []const u8, issuer: []const u8, scope: @import("row_policy_authority.zig").Scope, now_seconds: i64, managed: ManagedSqlGrant) ![]u8 {
        const sql = @import("../system_catalog/privileges.zig");
        const authority = @import("row_policy_authority.zig");
        const max_fields = @import("../storage/lite/protected_table_definition.zig").max_protected_fields;
        if (scope.managed_table == null or scope.partition != null or scope.purpose != .ordinary or managed.revision == 0 or
            managed.decrypt_roles.len > max_fields or (managed.decrypt_roles.len != 0 and managed.decrypt_role != null))
            return error.Forbidden;
        const select = sql.Access.bit(.select);
        const mutations = sql.Access.bit(.insert) | sql.Access.bit(.update) | sql.Access.bit(.delete);
        switch (scope.access) {
            .read => if (delegation.required != select) return error.Forbidden,
            .write => if (managed.decrypt_role != null or managed.decrypt_roles.len != 0 or delegation.required & mutations == 0 or delegation.required & ~(mutations | select) != 0) return error.Forbidden,
        }
        try requireManagedLogicalTable(scope, logical_table);
        const legacy = [1][]const u8{managed.decrypt_role orelse ""};
        const decrypt_roles = if (managed.decrypt_role != null) &legacy else managed.decrypt_roles;
        if (managed.sql_projection) |mask| {
            if (mask == 0 or decrypt_roles.len == 0 or
                (managed.decrypt_role == null and @popCount(mask) != decrypt_roles.len)) return error.Forbidden;
        }
        if (containsManagedRole(decrypt_roles, managed.required_role)) return error.Forbidden;
        var storage: [max_fields + 1][sql.role_alias_prefix.len + 32]u8 = undefined;
        var count: usize = 0;
        var has_required = false;
        var has_decrypt = false;
        for (delegation.roles) |role| {
            const hex = std.fmt.bytesToHex(role.instance, .lower);
            const required = std.mem.eql(u8, managed.required_role, &hex);
            if (!required and !containsManagedRole(decrypt_roles, &hex)) continue;
            const alias = sql.role_alias_prefix.* ++ hex;
            for (storage[0..count]) |existing| {
                if (std.mem.eql(u8, &alias, &existing)) return error.Forbidden;
            }
            if (count == storage.len) return error.Forbidden;
            try role.validate();
            storage[count] = alias;
            count += 1;
            has_required = has_required or required;
            has_decrypt = has_decrypt or !required;
        }
        if (!has_required or (decrypt_roles.len != 0 and !has_decrypt)) return error.Forbidden;
        if (managed.sql_projection != null) for (decrypt_roles) |expected| {
            for (storage[0..count]) |signed| {
                if (std.mem.eql(u8, signed[sql.role_alias_prefix.len..], expected)) break;
            } else return error.Forbidden;
        };
        const Alias = @TypeOf(storage[0]);
        std.mem.sort(Alias, storage[0..count], {}, struct {
            fn less(_: void, left: Alias, right: Alias) bool {
                return std.mem.order(u8, &left, &right) == .lt;
            }
        }.less);
        var role_ids: [storage.len][]const u8 = undefined;
        var aliases: [storage.len][]const u8 = undefined;
        for (storage[0..count], 0..) |*alias, i| {
            aliases[i] = alias;
            role_ids[i] = alias[sql.role_alias_prefix.len..];
        }
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (!self.sqlCredentialPermitsUnlocked(io, username, delegation.principal_instance, credential, logical_table, delegation.required)) return error.Forbidden;
        const filters = try self.getRowFilters(username);
        defer {
            for (filters) |*entry| entry.deinit(self.alloc);
            self.alloc.free(filters);
        }
        if (hasRowFilters(filters)) return error.Forbidden;
        if (std.mem.startsWith(u8, credential, "api-key:")) {
            const record = self.api_keys.get(credential["api-key:".len..]) orelse return error.Forbidden;
            if (hasRowFilters(record.key.row_filter)) return error.Forbidden;
        }
        try self.checkAdmittedIdentity(username, scope);
        const tenant = try authority.tenantFromMetadata(alloc, self.user_metadata.get(username) orelse "");
        defer if (tenant) |value| alloc.free(value);
        return authority.sign(alloc, secret, issuer, .{
            .principal = username,
            .tenant_id = tenant,
            .roles = aliases[0..count],
            .sql_roles = role_ids[0..count],
            .sql_projection = managed.sql_projection,
            .managed_principal_instance = if (managed.include_principal_instance) delegation.principal_instance else null,
            .auth_revision = managed.revision,
        }, scope, now_seconds);
    }

    /// Internal admission from the SQL owner after validating a catalog ACL
    /// cut. Rechecks credential incarnation and caps under the native lock;
    /// only metadata-verified SQL UUIDs can mint reserved policy role aliases.
    pub fn signRowPolicySqlRolesAuthorized(self: *UserManager, alloc: Allocator, username: []const u8, credential: []const u8, logical_table: []const u8, delegation: SqlDelegation, secret: []const u8, issuer: []const u8, scope: @import("row_policy_authority.zig").Scope, now_seconds: i64) ![]u8 {
        if (scope.managed_table != null) return error.Forbidden;
        const sql = @import("../system_catalog/privileges.zig");
        const authority = @import("row_policy_authority.zig");
        const mutation_mask = sql.Access.bit(.insert) | sql.Access.bit(.update) | sql.Access.bit(.delete);
        if (delegation.required == 0 or delegation.roles.len > authority.maximum_roles) return error.RowPolicyAuthenticationRequired;
        if ((scope.purpose.requiresWritePermission() or scope.access == .write) and delegation.required & mutation_mask == 0) return error.Forbidden;
        if ((scope.purpose == .ordinary and scope.access == .read or scope.purpose.requiresSelectPermission()) and delegation.required & sql.Access.bit(.select) == 0) return error.Forbidden;
        var region = std.heap.ArenaAllocator.init(alloc);
        defer region.deinit();
        const a = region.allocator();
        const snapshot = blk: {
            var receiver = try self.io_borrow.receive();
            const io = receiver.io();
            self.mutation_mutex.lockUncancelable(io);
            defer self.mutation_mutex.unlock(io);
            if (!self.sqlCredentialPermitsUnlocked(io, username, delegation.principal_instance, credential, logical_table, delegation.required)) return error.Forbidden;
            try self.checkAdmittedIdentity(username, scope);
            const tenant = try authority.tenantFromMetadata(a, self.user_metadata.get(username) orelse "");
            break :blk .{ .roles = try self.getRolesForUser(username), .revision = self.role_revision, .tenant = tenant };
        };
        defer freeOwnedStrings(self.alloc, snapshot.roles);
        var roles: std.ArrayList([]const u8) = .empty;
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        for (snapshot.roles) |role| {
            if (sql.reservedRoleAlias(role)) continue;
            if (!(try seen.getOrPut(a, role)).found_existing) try roles.append(a, role);
        }
        var sql_roles: std.ArrayList([]const u8) = .empty;
        for (delegation.roles) |role| {
            const alias = try sql.roleAlias(a, role);
            if (!(try seen.getOrPut(a, alias)).found_existing) {
                try roles.append(a, alias);
                try sql_roles.append(a, alias[sql.role_alias_prefix.len..]);
            }
        }
        if (roles.items.len > authority.maximum_roles) return error.RowPolicyAuthenticationRequired;
        std.mem.sort([]const u8, roles.items, {}, struct {
            fn less(_: void, left: []const u8, right: []const u8) bool {
                return std.mem.order(u8, left, right) == .lt;
            }
        }.less);
        std.mem.sort([]const u8, sql_roles.items, {}, struct {
            fn less(_: void, left: []const u8, right: []const u8) bool {
                return std.mem.order(u8, left, right) == .lt;
            }
        }.less);
        return authority.sign(alloc, secret, issuer, .{ .principal = username, .tenant_id = snapshot.tenant, .roles = roles.items, .sql_roles = sql_roles.items, .auth_revision = snapshot.revision }, scope, now_seconds);
    }

    /// Recheck the restrictions attached to an already authenticated durable
    /// credential. No bearer secret is retained by background generation jobs.
    pub fn durableCredentialRowFilters(self: *const UserManager, principal: []const u8) ![]RowFilterEntry {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        const mutable: *UserManager = @constCast(self);
        mutable.mutation_mutex.lockUncancelable(io);
        defer mutable.mutation_mutex.unlock(io);
        if (std.mem.startsWith(u8, principal, "basic:")) return self.getRowFilters(principal["basic:".len..]);
        if (!std.mem.startsWith(u8, principal, "api-key:")) return error.ApiKeyInvalid;
        const key = principal["api-key:".len..];
        const permissions = try self.effectiveApiKeyPermissionsUnlocked(key);
        defer {
            for (permissions) |*permission| permission.deinit(self.alloc);
            self.alloc.free(permissions);
        }
        const record = self.api_keys.get(key) orelse return error.ApiKeyNotFound;
        const owner = try self.getRowFilters(record.key.username);
        defer {
            for (owner) |*entry| entry.deinit(self.alloc);
            self.alloc.free(owner);
        }
        return combineLayeredRowFilters(self.alloc, owner, record.key.row_filter);
    }

    fn effectiveApiKeyPermissionsUnlocked(self: *const UserManager, key_id: []const u8) ![]Permission {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        const record = self.api_keys.get(key_id) orelse return error.ApiKeyNotFound;
        if (record.key.expires_at_ns) |expires_at_ns| {
            if (nowNs(io) > expires_at_ns) return error.ApiKeyExpired;
        }
        const owner_permissions = try self.getPermissionsForUser(record.key.username);
        defer {
            for (owner_permissions) |*permission| permission.deinit(self.alloc);
            self.alloc.free(owner_permissions);
        }
        return if (record.key.permissions.len > 0)
            try intersectPermissions(self.alloc, record.key.permissions, owner_permissions)
        else
            try clonePermissions(self.alloc, owner_permissions);
    }

    /// Produce a server-only authenticator for durable authorization records.
    /// The key material is the persisted verifier for the credential, never
    /// the bearer secret itself. Password rotation, API-key deletion, and key
    /// rotation therefore invalidate old records without introducing another
    /// operator-managed cluster secret.
    pub fn destinationGrantMac(
        self: *const UserManager,
        principal: []const u8,
        payload: []const u8,
    ) ![std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 {
        return self.destinationGrantMacWithInstance(principal, payload, null);
    }

    /// Check the persisted user incarnation and credential under one lock.
    /// Username reuse must not revive a long-lived capture/feed credential,
    /// even if an operator reinstalls exactly the same password verifier.
    pub fn destinationGrantMacForUserInstance(
        self: *const UserManager,
        principal: []const u8,
        payload: []const u8,
        expected_instance: [16]u8,
    ) ![std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 {
        if (std.mem.allEqual(u8, &expected_instance, 0)) return error.UserNotFound;
        return self.destinationGrantMacWithInstance(principal, payload, expected_instance);
    }

    fn requireUserInstanceUnlocked(self: *const UserManager, username: []const u8, expected: ?[16]u8) !void {
        if (expected) |instance| {
            const current = self.user_instances.get(username) orelse return error.UserNotFound;
            if (!std.mem.eql(u8, &current, &instance)) return error.UserNotFound;
        }
    }

    fn destinationGrantMacWithInstance(
        self: *const UserManager,
        principal: []const u8,
        payload: []const u8,
        expected_instance: ?[16]u8,
    ) ![std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 {
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        const mutable: *UserManager = @constCast(self);
        mutable.mutation_mutex.lockUncancelable(io);
        defer mutable.mutation_mutex.unlock(io);
        const key = if (std.mem.startsWith(u8, principal, "basic:")) blk: {
            const username = principal["basic:".len..];
            if (username.len == 0) return error.InvalidDestinationGrantPrincipal;
            try self.requireUserInstanceUnlocked(username, expected_instance);
            break :blk self.users.get(username) orelse return error.UserNotFound;
        } else if (std.mem.startsWith(u8, principal, "api-key:")) blk: {
            const key_id = principal["api-key:".len..];
            if (key_id.len == 0) return error.InvalidDestinationGrantPrincipal;
            const record = self.api_keys.get(key_id) orelse return error.ApiKeyNotFound;
            try self.requireUserInstanceUnlocked(record.key.username, expected_instance);
            if (record.key.expires_at_ns) |expires_at_ns| {
                if (nowNs(io) > expires_at_ns) return error.ApiKeyExpired;
            }
            break :blk record.secret_hash;
        } else return error.InvalidDestinationGrantPrincipal;

        var mac: [std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 = undefined;
        std.crypto.auth.hmac.sha2.HmacSha256.create(&mac, payload, key);
        return mac;
    }

    pub fn listApiKeys(self: *const UserManager, username: []const u8) ![]ApiKey {
        if (!self.users.contains(username)) return error.UserNotFound;
        var out = std.ArrayList(ApiKey).empty;
        errdefer {
            for (out.items) |*item| item.deinit(self.alloc);
            out.deinit(self.alloc);
        }
        var it = self.api_keys.iterator();
        while (it.next()) |entry| {
            if (!std.mem.eql(u8, entry.value_ptr.key.username, username)) continue;
            try out.append(self.alloc, try entry.value_ptr.publicClone(self.alloc));
        }
        return try out.toOwnedSlice(self.alloc);
    }

    // The HA record contains only public identity fields. Replay must never
    // withdraw a different incarnation, even if a key ID is reused.
    const PendingKey = struct { username: []u8, created_at_ns: u64 };
    pub const KeyWithdrawal = struct {
        auth_key_withdrawal_v1: [16]u8,
        key_id: [20]u8,
        created_at_ns: u64,

        pub const prefix = "{\"auth_key_withdrawal_v1\":";
        pub const max_bytes = 256;

        pub fn encode(self: KeyWithdrawal, buf: *[max_bytes]u8) ![]const u8 {
            if (std.mem.allEqual(u8, &self.auth_key_withdrawal_v1, 0)) return error.InvalidKeyWithdrawal;
            for (self.key_id) |ch| if (!std.ascii.isAlphanumeric(ch)) return error.InvalidKeyWithdrawal;
            return std.fmt.bufPrint(buf, "{f}", .{std.json.fmt(self, .{})});
        }

        pub fn decode(a: Allocator, payload: []const u8) !KeyWithdrawal {
            if (payload.len > max_bytes or !std.mem.startsWith(u8, payload, prefix)) return error.InvalidKeyWithdrawal;
            const parsed = std.json.parseFromSlice(KeyWithdrawal, a, payload, .{}) catch return error.InvalidKeyWithdrawal;
            defer parsed.deinit();
            var buf: [max_bytes]u8 = undefined;
            if (!std.mem.eql(u8, payload, try parsed.value.encode(&buf))) return error.InvalidKeyWithdrawal;
            return parsed.value;
        }
    };

    // A stable result avoids passing Zig error numbers across runtime archives.
    pub const KeyWithdrawalPublisher = struct {
        pub const Result = enum(u8) { applied, unavailable, uncertain };
        ptr: *anyopaque,
        publish: *const fn (*anyopaque, KeyWithdrawal) Result,
        confirm_absent: *const fn (*anyopaque) Result,
    };

    pub fn prepareKeyWithdrawal(self: *UserManager, username: []const u8, id: []const u8) !KeyWithdrawal {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        defer self.mutation_mutex.unlock(io);
        if (id.len != 20) return error.ApiKeyNotFound;
        if (self.pending_key_deletes.contains(id)) return error.KeyWithdrawalOutcomeUnknown;
        const record = self.api_keys.get(id) orelse return error.ApiKeyNotFound;
        if (!std.mem.eql(u8, record.key.username, username)) return error.ApiKeyNotFound;
        return .{
            .auth_key_withdrawal_v1 = record.owner_instance orelse return error.InvalidApiKeyOwner,
            .key_id = id[0..20].*,
            .created_at_ns = record.key.created_at_ns,
        };
    }

    pub fn applyKeyWithdrawal(self: *UserManager, withdrawal: KeyWithdrawal) !void {
        var receiver = try self.io_borrow.receive();
        const io = receiver.io();
        self.mutation_mutex.lockUncancelable(io);
        var changed = false;
        defer if (changed) self.finishAuthorizationWrite(io) else self.mutation_mutex.unlock(io);
        const id = &withdrawal.key_id;
        const owner = if (self.api_keys.get(id)) |record|
            PendingKey{ .username = record.key.username, .created_at_ns = record.key.created_at_ns }
        else
            self.pending_key_deletes.get(id) orelse return;
        const instance = self.user_instances.get(owner.username) orelse return error.InvalidApiKeyOwner;
        if (!std.meta.eql(instance, withdrawal.auth_key_withdrawal_v1) or owner.created_at_ns != withdrawal.created_at_ns)
            return error.KeyWithdrawalConflict;
        changed = true;
        try self.deleteApiKeyUnlocked(owner.username, id);
    }

    pub fn deleteApiKey(self: *UserManager, username: []const u8, key_id: []const u8) !void {
        if (self.auth_mutations == .replicated_keys) {
            const publisher = self.auth_mutations.replicated_keys;
            // Never wait for the replication barrier under mutation_mutex.
            const withdrawal = self.prepareKeyWithdrawal(username, key_id) catch |err| switch (err) {
                error.ApiKeyNotFound => return switch (publisher.confirm_absent(publisher.ptr)) {
                    .applied => error.ApiKeyNotFound,
                    .unavailable => error.KeyWithdrawalUnavailable,
                    .uncertain => error.KeyWithdrawalOutcomeUnknown,
                },
                else => return err,
            };
            return switch (publisher.publish(publisher.ptr, withdrawal)) {
                .applied => {},
                .unavailable => error.KeyWithdrawalUnavailable,
                .uncertain => error.KeyWithdrawalOutcomeUnknown,
            };
        }
        var receiver = self.io_borrow.receive() catch @panic("invalid UserManager executor");
        const io = receiver.io();
        try self.lockLocalAuthWrite(io);
        defer self.finishAuthorizationWrite(io);
        return try self.deleteApiKeyUnlocked(username, key_id);
    }

    fn stageKeyDeleteAssumeCapacity(self: *UserManager, key_id: []const u8) void {
        const removed = self.api_keys.fetchRemove(key_id).?;
        var owned = removed.value;
        self.pending_key_deletes.putAssumeCapacityNoClobber(removed.key, .{ .username = owned.key.username, .created_at_ns = owned.key.created_at_ns });
        owned.key.username = &.{};
        owned.deinit(self.alloc);
    }

    fn deleteApiKeyUnlocked(self: *UserManager, username: []const u8, key_id: []const u8) !void {
        if (self.pending_key_deletes.get(key_id)) |owner| {
            if (!std.mem.eql(u8, owner.username, username)) return error.ApiKeyNotFound;
        } else {
            const record = self.api_keys.get(key_id) orelse return error.ApiKeyNotFound;
            if (!std.mem.eql(u8, record.key.username, username)) return error.ApiKeyNotFound;
            try self.pending_key_deletes.ensureUnusedCapacity(self.alloc, 1);
            self.stageKeyDeleteAssumeCapacity(key_id);
        }
        // A lost acknowledgement may leave the key absent on retry.
        try self.store.revokeApiKeys(username, &.{key_id});
        try self.finishKeyDelete(username, key_id);
    }

    fn finishKeyDelete(self: *UserManager, username: []const u8, key_id: []const u8) !void {
        const confirmed = self.pending_key_deletes.fetchRemove(key_id).?;
        defer self.alloc.free(confirmed.key);
        defer self.alloc.free(confirmed.value.username);
        try self.reachLifecycle(.{ .phase = .api_key_revoked, .username = username, .key_id = key_id });
    }
};

/// Bootstrap only from an operator-supplied credential. Existing credentials
/// are preserved, except the legacy public admin:admin credential is retired.
pub fn ensureDefaultAdminUser(manager: *UserManager, bootstrap_password: ?[]const u8) !void {
    return ensureDefaultAdminUserWithInstance(manager, bootstrap_password, null);
}

/// A provisioned instance is only for a fresh distributed auth store.
/// The storage adapter must enforce one-time enrollment durably.
pub fn ensureDefaultAdminUserWithInstance(manager: *UserManager, bootstrap_password: ?[]const u8, instance: ?[16]u8) !void {
    if (instance) |id| if (std.mem.allEqual(u8, &id, 0)) return error.InvalidUserIdentity;
    var existing = manager.getUser("admin") catch |err| switch (err) {
        error.UserNotFound => {
            var admin_permission = [_]Permission{
                try Permission.initOwned(manager.alloc, .@"*", "*", .admin),
            };
            defer admin_permission[0].deinit(manager.alloc);
            const password = try validatedBootstrapPassword(bootstrap_password);
            var user = try manager.createUserWithInstance("admin", password, &admin_permission, "{}", instance);
            user.deinit(manager.alloc);
            return;
        },
        else => return err,
    };
    defer existing.deinit(manager.alloc);
    if (instance) |id| if (!std.mem.eql(u8, &id, &existing.instance_id)) return error.BootstrapAdminInstanceMismatch;
    verifyPassword(existing.password_hash, "admin") catch return;
    try manager.updatePassword("admin", try validatedBootstrapPassword(bootstrap_password));
}

fn validatedBootstrapPassword(password: ?[]const u8) ![]const u8 {
    const value = password orelse return error.BootstrapAdminPasswordRequired;
    // bcrypt rejects passwords over 72 bytes; never silently truncate them.
    if (value.len < 12 or value.len > 72) return error.InvalidBootstrapAdminPassword;
    return value;
}

pub fn initDefaultEnforcer(alloc: Allocator, adapter: casbin.Adapter) !casbin.Enforcer {
    var model = try casbin.Model.fromString(alloc, default_rbac_model_text);
    errdefer model.deinit();
    return try casbin.Enforcer.init(alloc, model, adapter);
}

fn normalizeMetadataJson(alloc: Allocator, metadata_json: []const u8) ![]u8 {
    const raw = if (metadata_json.len == 0) "{}" else metadata_json;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidMetadata;
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(parsed.value, .{})});
}

fn hashPassword(alloc: Allocator, io: std.Io, password: []const u8) ![]u8 {
    var salt: [bcrypt.salt_length]u8 = undefined;
    try io.randomSecure(&salt);
    var buf: [256]u8 = undefined;
    const hashed = try bcrypt.strHashWithSalt(
        password,
        .{ .params = bcrypt.Params.owasp, .encoding = .phc },
        &buf,
        salt,
    );
    return try alloc.dupe(u8, hashed);
}

/// Verify an owned credential snapshot outside the user-manager mutation lock.
/// Callers retaining authenticated sessions must revalidate the live verifier
/// before publishing authority; password verification alone is not a lease.
pub fn verifyPassword(password_hash: []const u8, password: []const u8) !void {
    bcrypt.strVerify(password_hash, password, .{ .silently_truncate_password = false }) catch {
        return error.InvalidPassword;
    };
}

fn clonePermissions(alloc: Allocator, permissions: []const Permission) ![]Permission {
    const out = try alloc.alloc(Permission, permissions.len);
    errdefer alloc.free(out);
    var filled: usize = 0;
    errdefer for (out[0..filled]) |*perm| perm.deinit(alloc);
    for (permissions, 0..) |perm, i| {
        out[i] = try Permission.initOwned(alloc, perm.resource_type, perm.resource, perm.type);
        out[i].deny_mutation = perm.deny_mutation;
        filled += 1;
    }
    return out;
}

fn permissionIntersection(left: Permission, right: Permission) ?struct {
    resource_type: ResourceType,
    resource: []const u8,
    permission_type: PermissionType,
} {
    const resource_type: ResourceType = if (left.resource_type == .@"*")
        right.resource_type
    else if (right.resource_type == .@"*")
        left.resource_type
    else if (left.resource_type == right.resource_type)
        left.resource_type
    else
        return null;
    const resource = if (std.mem.eql(u8, left.resource, "*"))
        right.resource
    else if (std.mem.eql(u8, right.resource, "*"))
        left.resource
    else if (std.mem.eql(u8, left.resource, right.resource))
        left.resource
    else if (resource_type == .table and catalog_names.tableScopeContains(left.resource, right.resource))
        right.resource
    else if (resource_type == .table and catalog_names.tableScopeContains(right.resource, left.resource))
        left.resource
    else
        return null;
    const permission_type: PermissionType = if (left.type == .admin)
        right.type
    else if (right.type == .admin)
        left.type
    else if (left.type.allows(right.type))
        right.type
    else if (right.type.allows(left.type))
        left.type
    else
        return null;
    return .{
        .resource_type = resource_type,
        .resource = resource,
        .permission_type = permission_type,
    };
}

/// API-key grants are an immutable upper bound, while the owner's effective
/// grants are the live upper bound. Materialize their intersection at every
/// authentication so role and direct-policy revocation take effect without
/// rotating the key. Pairwise intersection also correctly narrows wildcard
/// grants rather than treating them as all-or-nothing records.
fn intersectPermissions(
    alloc: Allocator,
    key_permissions: []const Permission,
    owner_permissions: []const Permission,
) ![]Permission {
    var out = std.ArrayList(Permission).empty;
    errdefer {
        for (out.items) |*permission| permission.deinit(alloc);
        out.deinit(alloc);
    }
    for (key_permissions) |key_permission| {
        for (owner_permissions) |owner_permission| {
            const intersection = permissionIntersection(key_permission, owner_permission) orelse continue;
            var duplicate = false;
            for (out.items) |existing| {
                if (existing.resource_type == intersection.resource_type and
                    existing.type == intersection.permission_type and
                    std.mem.eql(u8, existing.resource, intersection.resource))
                {
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate) {
                try out.ensureUnusedCapacity(alloc, 1);
                out.appendAssumeCapacity(try Permission.initOwned(alloc, intersection.resource_type, intersection.resource, intersection.permission_type));
            }
        }
    }
    return try out.toOwnedSlice(alloc);
}

fn cloneRowFilters(alloc: Allocator, row_filter: []const RowFilterEntry) ![]RowFilterEntry {
    const out = try alloc.alloc(RowFilterEntry, row_filter.len);
    errdefer alloc.free(out);
    var filled: usize = 0;
    errdefer for (out[0..filled]) |*entry| entry.deinit(alloc);
    for (row_filter, 0..) |entry, i| {
        out[i] = try RowFilterEntry.initOwned(alloc, entry.table, entry.filter);
        filled += 1;
    }
    return out;
}

fn freeOwnedStrings(alloc: Allocator, values: []const []u8) void {
    for (values) |value| alloc.free(value);
    if (values.len > 0) alloc.free(@constCast(values));
}

fn appendRowFilterComponents(
    alloc: Allocator,
    out: *std.ArrayList(RowFilterEntry),
    entries: []const RowFilterEntry,
) !void {
    try out.ensureUnusedCapacity(alloc, entries.len);
    for (entries) |entry| {
        if (isNullRowFilter(entry.filter)) continue;
        out.appendAssumeCapacity(try RowFilterEntry.initOwned(alloc, entry.table, entry.filter));
    }
}

fn inferAuthSubjectKind(subject: []const u8) AuthSubjectKind {
    if (std.mem.startsWith(u8, subject, "role:")) return .role;
    if (std.mem.startsWith(u8, subject, "group:")) return .group;
    return .subject;
}

fn authSubjectKindRank(kind: AuthSubjectKind) u8 {
    return switch (kind) {
        .subject => 0,
        .role, .group => 1,
        .user => 2,
    };
}

fn putAuthSubject(
    alloc: Allocator,
    subjects: *std.StringArrayHashMapUnmanaged(AuthSubjectKind),
    subject: []const u8,
    kind: AuthSubjectKind,
) !void {
    if (subject.len == 0) return;
    const owned_subject = try alloc.dupe(u8, subject);
    errdefer alloc.free(owned_subject);
    const gop = try subjects.getOrPut(alloc, owned_subject);
    if (gop.found_existing) {
        alloc.free(owned_subject);
        if (authSubjectKindRank(kind) > authSubjectKindRank(gop.value_ptr.*)) {
            gop.value_ptr.* = kind;
        }
        return;
    }
    gop.key_ptr.* = owned_subject;
    gop.value_ptr.* = kind;
}

fn combineLayeredRowFilters(
    alloc: Allocator,
    base: []const RowFilterEntry,
    overlay: []const RowFilterEntry,
) ![]RowFilterEntry {
    // Preserve scopes rather than expanding wildcard predicates into every table.
    // Query-time composition applies each matching restriction exactly once.
    var count: usize = 0;
    for ([_][]const RowFilterEntry{ base, overlay }) |layer| {
        for (layer) |entry| if (!isNullRowFilter(entry.filter)) {
            count += 1;
        };
    }
    const out = try alloc.alloc(RowFilterEntry, count);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*entry| entry.deinit(alloc);
        alloc.free(out);
    }
    for ([_][]const RowFilterEntry{ base, overlay }) |layer| {
        for (layer) |entry| {
            if (isNullRowFilter(entry.filter)) continue;
            out[filled] = try RowFilterEntry.initOwned(alloc, entry.table, entry.filter);
            filled += 1;
        }
    }
    return out;
}

pub fn isNullRowFilter(filter: []const u8) bool {
    return std.mem.eql(u8, std.mem.trim(u8, filter, " \t\r\n"), "null");
}

/// Whether a credential carries any restriction, including on other tables.
pub fn hasRowFilters(row_filters: []const RowFilterEntry) bool {
    for (row_filters) |entry| if (!isNullRowFilter(entry.filter)) return true;
    return false;
}

/// Allocation-free presence check for mutation guards and discovery paths.
pub fn hasRowFilterForTable(row_filters: []const RowFilterEntry, table: []const u8) bool {
    var matching = matchingRowFilters(row_filters, table);
    return matching.next() != null;
}

/// Borrows its entries, table name, and returned JSON. Request-serving callers
/// can stop at a budget boundary without copying or parsing the remaining tail.
pub const RowFilterIterator = struct {
    entries: []const RowFilterEntry,
    table: []const u8,
    index: usize = 0,

    pub fn next(self: *RowFilterIterator) ?[]const u8 {
        while (self.index < self.entries.len) {
            const entry = self.entries[self.index];
            self.index += 1;
            if (rowFilterApplies(entry, self.table)) return entry.filter;
        }
        return null;
    }
};

pub fn matchingRowFilters(row_filters: []const RowFilterEntry, table: []const u8) RowFilterIterator {
    return .{ .entries = row_filters, .table = table };
}

fn rowFilterApplies(entry: RowFilterEntry, table: []const u8) bool {
    return !isNullRowFilter(entry.filter) and
        catalog_names.tableResourceMatches(entry.table, table);
}

/// The single-filter result borrows its input; keep the row-filter entries
/// alive until deinit. Multiple-filter results own their flat JSON buffer.
pub const RowFilterJson = struct {
    json: []const u8,
    allocation: ?[]u8 = null,
    /// True only for the outer conjunction manufactured by scope matching.
    composed: bool = false,

    pub fn deinit(self: RowFilterJson, alloc: Allocator) void {
        if (self.allocation) |bytes| alloc.free(bytes);
    }
};

/// Compose all applicable scopes in linear time. Borrow a single filter;
/// allocate one flat output only when multiple restrictions match.
/// A null policy adds no restriction and cannot erase another policy.
pub fn combinedRowFilterForTable(alloc: Allocator, row_filters: []const RowFilterEntry, table: []const u8) !?RowFilterJson {
    var count: usize = 0;
    var size: usize = 0;
    var single: []const u8 = undefined;
    var matching = matchingRowFilters(row_filters, table);
    while (matching.next()) |filter| {
        count += 1;
        size += filter.len;
        single = filter;
    }
    if (count == 0) return null;
    if (count == 1) return .{ .json = single };
    const prefix = "{\"conjuncts\":[";
    const out = try alloc.alloc(u8, prefix.len + size + count - 1 + 2);
    @memcpy(out[0..prefix.len], prefix);
    var pos: usize = prefix.len;
    matching = matchingRowFilters(row_filters, table);
    while (matching.next()) |filter| {
        if (pos > prefix.len) {
            out[pos] = ',';
            pos += 1;
        }
        @memcpy(out[pos..][0..filter.len], filter);
        pos += filter.len;
    }
    @memcpy(out[pos..], "]}");
    return .{ .json = out, .allocation = out, .composed = true };
}

fn randomBytes(alloc: Allocator, io: std.Io, len: usize) ![]u8 {
    const out = try alloc.alloc(u8, len);
    errdefer alloc.free(out);
    try io.randomSecure(out);
    return out;
}

fn generateRandomAlphanumeric(alloc: Allocator, io: std.Io, len: usize) ![]u8 {
    const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    const random = try randomBytes(alloc, io, len);
    defer alloc.free(random);
    const out = try alloc.alloc(u8, len);
    for (random, 0..) |byte, i| {
        out[i] = alphabet[byte % alphabet.len];
    }
    return out;
}

fn hashApiKeySecret(alloc: Allocator, salt: []const u8, secret_raw: []const u8) ![]u8 {
    var hasher = Sha256.init(.{});
    hasher.update(salt);
    hasher.update(secret_raw);
    var out: [Sha256.digest_length]u8 = undefined;
    hasher.final(&out);
    return try alloc.dupe(u8, &out);
}

fn encodeBase64UrlNoPad(alloc: Allocator, raw: []const u8) ![]u8 {
    const size = std.base64.url_safe_no_pad.Encoder.calcSize(raw.len);
    const out = try alloc.alloc(u8, size);
    _ = std.base64.url_safe_no_pad.Encoder.encode(out, raw);
    return out;
}

fn encodeBasicCredential(alloc: Allocator, key_id: []const u8, key_secret: []const u8) ![]u8 {
    const joined = try std.fmt.allocPrint(alloc, "{s}:{s}", .{ key_id, key_secret });
    defer alloc.free(joined);
    const size = std.base64.standard.Encoder.calcSize(joined.len);
    const out = try alloc.alloc(u8, size);
    _ = std.base64.standard.Encoder.encode(out, joined);
    return out;
}

fn nowNs(io: std.Io) u64 {
    return @intCast(@max(std.Io.Timestamp.now(io, .real).toNanoseconds(), 0));
}

pub fn checkPasswordSnapshotRevalidation() !void {
    const alloc = std.testing.allocator;
    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var adapter = casbin.MemoryAdapter.init(alloc);
    defer adapter.deinit();
    var users = try UserManager.init(alloc, store.iface(), try initDefaultEnforcer(alloc, adapter.iface()));
    defer users.deinit();
    var first = try users.createUser("reader", "original", &.{});
    defer first.deinit(alloc);

    var verified = try users.authenticateUser("reader", "original");
    defer verified.deinit(alloc);
    var snapshot = try users.snapshotVerifiedPassword(verified);
    defer snapshot.deinit(alloc);
    try users.confirmReadRevision(snapshot.authorization_revision, "reader", first.instance_id, "basic:reader");
    try users.updatePassword("reader", "replacement");
    try std.testing.expectError(error.InvalidPassword, users.snapshotVerifiedPassword(verified));
    try std.testing.expectError(error.Forbidden, users.confirmReadRevision(snapshot.authorization_revision, "reader", first.instance_id, "basic:reader"));

    try users.deleteUser("reader");
    var recreated = try users.createUser("reader", "original", &.{});
    defer recreated.deinit(alloc);
    var same_hash = recreated;
    same_hash.instance_id = first.instance_id;
    try std.testing.expectError(error.InvalidPassword, users.snapshotVerifiedPassword(same_hash));
}

test "usermgr create authenticate and persist users through store" {
    const alloc = std.testing.allocator;

    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();

    var manager = try UserManager.init(
        alloc,
        store.iface(),
        try initDefaultEnforcer(alloc, policy_store.iface()),
    );
    defer manager.deinit();

    var created = try manager.createUserWithMetadata("alice", "secret", &.{}, "{\"tenant_id\":\"acme\"}");
    defer created.deinit(alloc);
    try std.testing.expectEqualStrings("alice", created.username);
    try std.testing.expectEqualStrings("{\"tenant_id\":\"acme\"}", created.metadata_json);
    try std.testing.expect(!std.mem.eql(u8, created.password_hash, "secret"));

    var authed = try manager.authenticateUser("alice", "secret");
    defer authed.deinit(alloc);
    try std.testing.expectEqual(created.instance_id, authed.instance_id);
    try std.testing.expect(!std.mem.allEqual(u8, &created.instance_id, 0));
    try std.testing.expectEqualStrings("alice", authed.username);
    try std.testing.expectEqualStrings("{\"tenant_id\":\"acme\"}", authed.metadata_json);
    try std.testing.expectError(error.InvalidPassword, manager.authenticateUser("alice", "wrong"));

    var reloaded = try UserManager.init(
        alloc,
        store.iface(),
        try initDefaultEnforcer(alloc, policy_store.iface()),
    );
    defer reloaded.deinit();
    var loaded = try reloaded.getUser("alice");
    defer loaded.deinit(alloc);
    try std.testing.expectEqual(created.instance_id, loaded.instance_id);
    try std.testing.expectEqualStrings("alice", loaded.username);
    try std.testing.expectEqualStrings("{\"tenant_id\":\"acme\"}", loaded.metadata_json);
}

test "usermgr current permission check observes revocation" {
    const alloc = std.testing.allocator;
    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();
    var manager = try UserManager.init(
        alloc,
        store.iface(),
        try initDefaultEnforcer(alloc, policy_store.iface()),
    );
    defer manager.deinit();

    var table_read = try Permission.initOwned(alloc, .table, "tenant_docs", .read);
    defer table_read.deinit(alloc);
    var created = try manager.createUser("alice", "secret", &.{table_read});
    defer created.deinit(alloc);

    try std.testing.expect(try manager.permissionCurrentlyAllowed("alice", .table, "tenant_docs", .read));
    try std.testing.expect(!try manager.permissionCurrentlyAllowed("alice", .table, "other_docs", .read));
    const checks = [_]UserManager.PermissionCheck{.{ .resource_type = .table, .resource = "tenant_docs", .permission_type = .read }};
    try std.testing.expect(try manager.permissionsCurrentlyAllowed("alice", "basic:alice", &checks));
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("alice", "basic:alice", &.{ checks[0], .{ .resource_type = .table, .resource = "other_docs", .permission_type = .read } }));
    try manager.removePermissionFromUser("alice", "tenant_docs", .table);
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("alice", "basic:alice", &checks));
    try std.testing.expect(!try manager.permissionCurrentlyAllowed("alice", .table, "tenant_docs", .read));
}

test "usermgr HA seed lease excludes auth mutations until capture completes" {
    const alloc = std.testing.allocator;
    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();
    var manager = try UserManager.init(alloc, store.iface(), try initDefaultEnforcer(alloc, policy_store.iface()));
    defer manager.deinit();
    var alice = try manager.createUser("alice", "before", &.{});
    defer alice.deinit(alloc);

    var started = std.atomic.Value(bool).init(false);
    var finished = std.atomic.Value(bool).init(false);
    const Context = struct {
        manager: *UserManager,
        started: *std.atomic.Value(bool),
        finished: *std.atomic.Value(bool),

        fn run(ctx: *@This()) void {
            ctx.started.store(true, .release);
            ctx.manager.updatePassword("alice", "after") catch @panic("auth mutation failed");
            ctx.finished.store(true, .release);
        }
    };
    var ctx = Context{ .manager = &manager, .started = &started, .finished = &finished };
    var lease = manager.acquireSeedCaptureLease();
    var lease_active = true;
    defer if (lease_active) lease.release();
    var thread = try std.testing.io.concurrent(Context.run, .{&ctx});
    defer {
        if (lease_active) {
            lease.release();
            lease_active = false;
        }
        thread.await(std.testing.io);
    }
    while (!started.load(.acquire)) std.atomic.spinLoopHint();
    var attempts: usize = 0;
    while (attempts < 1024) : (attempts += 1) std.testing.io.sleep(.fromNanoseconds(1), .awake) catch {};
    try std.testing.expect(!finished.load(.acquire));
    lease.release();
    lease_active = false;
    thread.await(std.testing.io);
    try std.testing.expect(finished.load(.acquire));
    var authenticated = try manager.authenticateUser("alice", "after");
    defer authenticated.deinit(alloc);
}

test "usermgr default admin seed is idempotent and grants admin" {
    const alloc = std.testing.allocator;

    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();

    var manager = try UserManager.init(
        alloc,
        store.iface(),
        try initDefaultEnforcer(alloc, policy_store.iface()),
    );
    defer manager.deinit();

    try std.testing.expectError(error.BootstrapAdminPasswordRequired, ensureDefaultAdminUser(&manager, null));
    try std.testing.expectError(error.InvalidBootstrapAdminPassword, ensureDefaultAdminUser(&manager, "admin"));
    try ensureDefaultAdminUser(&manager, "test-bootstrap-password");
    try ensureDefaultAdminUser(&manager, null);
    try ensureDefaultAdminUser(&manager, "different-bootstrap-password");

    try std.testing.expectError(error.InvalidPassword, manager.authenticateUser("admin", "admin"));
    var authed = try manager.authenticateUser("admin", "test-bootstrap-password");
    defer authed.deinit(alloc);
    try std.testing.expect(try manager.enforce("admin", .@"*", "*", .admin));
}

test "usermgr bootstrap retires legacy default credentials without silently reopening access" {
    const alloc = std.testing.allocator;
    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();
    var manager = try UserManager.init(alloc, store.iface(), try initDefaultEnforcer(alloc, policy_store.iface()));
    defer manager.deinit();
    const permissions = [_]Permission{.{ .resource_type = .@"*", .resource = @constCast("*"), .type = .admin }};
    var legacy = try manager.createUser("admin", "admin", &permissions);
    legacy.deinit(alloc);
    try std.testing.expectError(error.BootstrapAdminPasswordRequired, ensureDefaultAdminUser(&manager, null));
    try std.testing.expectError(error.InvalidBootstrapAdminPassword, ensureDefaultAdminUser(&manager, "admin"));
    try ensureDefaultAdminUser(&manager, "replacement-admin-password");
    try std.testing.expectError(error.InvalidPassword, manager.authenticateUser("admin", "admin"));
    var authed = try manager.authenticateUser("admin", "replacement-admin-password");
    defer authed.deinit(alloc);
    try std.testing.expect(try manager.enforce("admin", .@"*", "*", .admin));
}

test "usermgr view delegation checks both live grants and user incarnations under one role capture" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(a);
    defer policy_store.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policy_store.iface()));
    defer manager.deinit();
    var view_permission = [_]Permission{try Permission.initOwned(a, .table, "published", .read)};
    defer view_permission[0].deinit(a);
    var source_permission = [_]Permission{try Permission.initOwned(a, .table, "rows", .read)};
    defer source_permission[0].deinit(a);
    var caller = try manager.createUser("caller", "secret", &view_permission);
    defer caller.deinit(a);
    var owner = try manager.createUser("owner", "secret", &source_permission);
    defer owner.deinit(a);
    try manager.addRoleToSubject("owner", "role:reader");
    const authority = @import("row_policy_authority.zig");
    const scope: authority.Scope = .{ .table_id = 7, .table = "rows", .database = "main", .policy_generation = 2, .catalog_epoch = 3 };
    const key = "1234567890abcdef1234567890abcdef";
    const delegation: UserManager.ViewDelegation = .{
        .logical_view = "published",
        .owner = "owner",
        .owner_instance = owner.instance_id,
        .caller_instance = caller.instance_id,
    };
    const token = try manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", delegation, key, "cluster", scope, 100);
    defer a.free(token);
    var verified = try authority.verify(a, key, "cluster", scope, 100, token);
    defer verified.deinit();
    try std.testing.expectEqualStrings("caller", verified.value.principal);
    try std.testing.expectEqualStrings("owner", verified.value.policy_principal.?);
    try std.testing.expectEqualStrings("role:reader", verified.value.roles[0]);
    // An owner view may delegate a view-only credential, including when the
    // view owner and caller happen to be the same user. Invoker views may not.
    try manager.addPermissionToUser("caller", source_permission[0]);
    var limited = try manager.createApiKey("caller", "views-only", &view_permission, &.{}, null);
    defer limited.deinit(a);
    const credential = try std.fmt.allocPrint(a, "api-key:{s}", .{limited.key.key_id});
    defer a.free(credential);
    const delegated = try manager.signRowPolicyViewRolesAuthorized(a, "caller", credential, "rows", delegation, key, "cluster", scope, 100);
    defer a.free(delegated);
    var decoded = try authority.verify(a, key, "cluster", scope, 100, delegated);
    defer decoded.deinit();
    try std.testing.expectEqualStrings(credential, decoded.value.setting_principal.?);
    var invoker = delegation;
    invoker.owner = "caller";
    invoker.owner_instance = caller.instance_id;
    invoker.invoker = true;
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyViewRolesAuthorized(a, "caller", credential, "rows", invoker, key, "cluster", scope, 100));
    const invoked = try manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", invoker, key, "cluster", scope, 100);
    defer a.free(invoked);
    var invocation = try authority.verify(a, key, "cluster", scope, 100, invoked);
    defer invocation.deinit();
    try std.testing.expect(invocation.value.policy_principal == null);
    var nested = delegation;
    nested.intermediate = &.{.{ .principal = "owner", .instance = owner.instance_id, .logical_view = "inner_view" }};
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", nested, key, "cluster", scope, 100));
    var nested_permission = try Permission.initOwned(a, .table, "inner_view", .read);
    defer nested_permission.deinit(a);
    try manager.addPermissionToUser("owner", nested_permission);
    const nested_token = try manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", nested, key, "cluster", scope, 100);
    defer a.free(nested_token);
    try manager.removePermissionFromUser("owner", "inner_view", .table);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", nested, key, "cluster", scope, 100));
    var recreated = delegation;
    recreated.owner_instance = @splat(0x7f);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", recreated, key, "cluster", scope, 100));
    recreated = delegation;
    recreated.caller_instance = @splat(0x7f);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", recreated, key, "cluster", scope, 100));
    try manager.removePermissionFromUser("owner", "rows", .table);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", delegation, key, "cluster", scope, 100));
    try manager.addPermissionToUser("owner", source_permission[0]);
    try manager.removePermissionFromUser("caller", "published", .table);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyViewRolesAuthorized(a, "caller", "basic:caller", "rows", delegation, key, "cluster", scope, 100));
}

test "usermgr permissions and row filters mirror go semantics" {
    const alloc = std.testing.allocator;

    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();

    var manager = try UserManager.init(
        alloc,
        store.iface(),
        try initDefaultEnforcer(alloc, policy_store.iface()),
    );
    defer manager.deinit();

    var initial = [_]Permission{
        try Permission.initOwned(alloc, .table, "docs", .read),
    };
    defer initial[0].deinit(alloc);

    var user = try manager.createUser("bob", "secret", &initial);
    defer user.deinit(alloc);

    try std.testing.expect(try manager.enforce("bob", .table, "docs", .read));
    try std.testing.expect(!(try manager.enforce("bob", .table, "docs", .write)));

    var extra = try Permission.initOwned(alloc, .table, "docs", .write);
    defer extra.deinit(alloc);
    try manager.addPermissionToUser("bob", extra);
    try std.testing.expect(try manager.enforce("bob", .table, "docs", .write));

    try std.testing.expectError(error.InvalidPolicyKey, manager.removePermissionFromUser("bob", "", .table));
    try std.testing.expectError(error.InvalidPolicyKey, manager.getPermissionsForSubject(""));
    try std.testing.expectError(error.InvalidRole, manager.getRolesForSubject(""));
    try manager.addRoleToSubject("bob", "role:staff");
    try std.testing.expectError(error.InvalidRole, manager.removeRoleFromSubject("", "role:staff"));
    try std.testing.expectError(error.InvalidRole, manager.removeRoleFromSubject("bob", ""));
    try manager.removeRoleFromSubject("bob", "role:staff");
    const perms = try manager.getPermissionsForUser("bob");
    defer {
        for (perms) |*perm| perm.deinit(alloc);
        alloc.free(perms);
    }
    try std.testing.expectEqual(@as(usize, 2), perms.len);

    try manager.setRowFilter("bob", "docs", "{\"term\":{\"department\":\"eng\"}}");
    try manager.setRowFilter("bob", "docs", "{\"term\":{\"region\":\"us\"}}");
    const filters = try manager.getRowFilters("bob");
    defer {
        for (filters) |*entry| entry.deinit(alloc);
        alloc.free(filters);
    }
    try std.testing.expectEqual(@as(usize, 1), filters.len);
    try std.testing.expect(std.mem.indexOf(u8, filters[0].filter, "\"region\":\"us\"") != null);

    try manager.removePermissionFromUser("bob", "docs", .table);
    try std.testing.expect(!(try manager.enforce("bob", .table, "docs", .read)));
}

test "usermgr mapped policy snapshots traverse shared roles once and survive concurrent writes" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var adapter = casbin.MemoryAdapter.init(a);
    defer adapter.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, adapter.iface()));
    defer manager.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();

    try manager.addRoleToSubject("role:a", "group:shared");
    try manager.addRoleToSubject("role:b", "group:shared");
    try manager.addRoleToSubject("group:shared", "role:a");
    try manager.addRoleToSubject("role:other", "local-user");
    try manager.addPermissionToSubject("group:shared", try Permission.initOwned(scratch, .table, "docs", .read));
    try manager.setSubjectRowFilter("group:shared", "docs", "{\"tenant\":1}");
    try manager.setSubjectRowFilter("role:b", "docs", "{\"region\":2}");
    const roots = &[_][]const u8{ "role:a", "role:b", "role:a" };
    const old = try manager.acquireMappedPolicy("oauth:subject", roots);
    defer old.release();
    const same = try manager.acquireMappedPolicy("oauth:subject", roots);
    defer same.release();
    try std.testing.expect(old == same);
    try std.testing.expectError(error.Unauthorized, old.resolve(scratch, &.{"role:other"}));
    try std.testing.expectError(error.Unauthorized, manager.acquireMappedPolicy("oauth:subject", &.{"local-user"}));
    const watch = try manager.watchMapped(old.revision, "oauth:subject", (try old.resolve(scratch, roots)).roles);
    defer watch.release();
    var unrelated = try manager.createUser("unrelated", "password123", &.{});
    defer unrelated.deinit(a);
    const cached = try manager.acquireMappedPolicy("oauth:subject", roots);
    try std.testing.expect(cached == old);
    try manager.setSubjectRowFilter("group:shared", "docs", "{\"tenant\":1}");
    try manager.addRoleToSubject("role:other", "group:elsewhere");
    try std.testing.expect(watch.current());
    const retried = try manager.resolveAndWatchOwned(scratch, "oauth:subject", roots, cached);
    defer retried.graph.release();
    defer retried.watch.release();
    try std.testing.expect(retried.watch.current());
    try std.testing.expectEqual(manager.mapped_revision.load(.acquire), retried.graph.revision);
    try std.testing.expectEqual(1, retried.policy.permissions.items.len);
    const before_removal = try manager.acquireMappedPolicy("oauth:subject", roots);
    try manager.addRoleToSubject("group:shared", "role:extra");
    try manager.removeRoleFromSubject("group:shared", "role:extra");
    try std.testing.expect(!watch.current());
    try std.testing.expect(!retried.watch.current());
    // The reader owns a reference, not the mutation mutex or live policy
    // strings. Removing the edges and filter must not change this snapshot.
    try manager.removeRoleFromSubject("role:a", "group:shared");
    try manager.removeRoleFromSubject("role:b", "group:shared");
    try manager.setSubjectRowFilter("group:shared", "docs", "{\"tenant\":3}");
    const removed = try manager.resolveAndWatchOwned(scratch, "oauth:subject", roots, before_removal);
    defer removed.graph.release();
    defer removed.watch.release();
    try std.testing.expectEqual(0, removed.policy.permissions.items.len);
    try std.testing.expect(removed.watch.current());
    const current = try manager.acquireMappedPolicy("oauth:subject", roots);
    defer current.release();
    try std.testing.expect(old.revision != current.revision);
    try std.testing.expectEqual(manager.mapped_revision.load(.acquire), current.revision);
    const original = try old.resolve(scratch, roots);
    try std.testing.expectEqual(3, original.roles.len);
    try std.testing.expectEqualStrings("group:shared", original.roles[1]);
    try std.testing.expectEqual(1, original.permissions.items.len);
    try std.testing.expectEqualStrings("docs", original.permissions.items[0].resource);
    try std.testing.expectEqual(2, original.filters.len);
    try std.testing.expectEqualStrings("{\"tenant\":1}", original.filters[0].filter);
    const next = try current.resolve(scratch, roots);
    try std.testing.expectEqual(2, next.roles.len);
    try std.testing.expectEqual(0, next.permissions.items.len);
    try std.testing.expectEqual(1, next.filters.len);
    try std.testing.expectEqualStrings("{\"region\":2}", next.filters[0].filter);
}

test "usermgr roles inherit permissions and row filters" {
    const alloc = std.testing.allocator;

    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();

    var manager = try UserManager.init(
        alloc,
        store.iface(),
        try initDefaultEnforcer(alloc, policy_store.iface()),
    );
    defer manager.deinit();

    var user = try manager.createUserWithMetadata("alice", "secret", &.{}, "{\"tenant_id\":\"acme\"}");
    defer user.deinit(alloc);

    var read_docs = try Permission.initOwned(alloc, .table, "docs", .read);
    defer read_docs.deinit(alloc);
    try manager.addPermissionToSubject("role:tenant_reader", read_docs);
    try manager.addRoleToUser("alice", "role:tenant_reader");
    try manager.addRoleToSubject("role:tenant_reader", "group:eng");

    try std.testing.expect(try manager.enforce("alice", .table, "docs", .read));

    const roles = try manager.getRolesForUser("alice");
    defer freeOwnedStrings(alloc, roles);
    try std.testing.expectEqual(@as(usize, 2), roles.len);
    try std.testing.expect(std.mem.indexOf(u8, roles[0], "role:tenant_reader") != null or std.mem.indexOf(u8, roles[1], "role:tenant_reader") != null);
    try std.testing.expect(std.mem.indexOf(u8, roles[0], "group:eng") != null or std.mem.indexOf(u8, roles[1], "group:eng") != null);

    const row_authority = @import("row_policy_authority.zig");
    const role_key = "1234567890abcdef1234567890abcdef";
    const scope: row_authority.Scope = .{ .table_id = 7, .table = "docs", .database = "main", .policy_generation = 2, .catalog_epoch = 9 };
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyRolesAuthorized(alloc, "alice", "basic:bob", "docs", .read, role_key, "cluster-a", scope, 100));
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyRolesAuthorized(alloc, "alice", "basic:alice", "other", .read, role_key, "cluster-a", scope, 100));
    var admitted = scope;
    admitted.admitted_instance = user.instance_id;
    admitted.admitted_metadata = "{\"tenant_id\":\"previous\"}";
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyRolesAuthorized(alloc, "alice", "basic:alice", "docs", .read, role_key, "cluster-a", admitted, 100));
    admitted.admitted_metadata = user.metadata_json;
    admitted.admitted_instance.?[0] ^= 1;
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyRolesAuthorized(alloc, "alice", "basic:alice", "docs", .read, role_key, "cluster-a", admitted, 100));
    admitted.admitted_instance = user.instance_id;
    const before_revocation = try manager.signRowPolicyRolesAuthorized(alloc, "alice", "basic:alice", "docs", .read, role_key, "cluster-a", admitted, 100);
    defer alloc.free(before_revocation);
    var pinned = try row_authority.verify(alloc, role_key, "cluster-a", scope, 100, before_revocation);
    const first_revision = pinned.value.auth_revision;
    try std.testing.expectEqual(@as(usize, 2), pinned.value.roles.len);
    pinned.deinit();
    const revision_before = try manager.validateRoleRevision("alice", roles, null);
    try manager.addRoleToSubject("unrelated", "group:auditors");
    const revision_after = try manager.validateRoleRevision("alice", roles, revision_before);
    try std.testing.expect(revision_after > revision_before);
    try manager.removeRoleFromSubject("role:tenant_reader", "group:eng");
    try std.testing.expectError(error.Forbidden, manager.validateRoleRevision("alice", roles, revision_after));
    const admitted_digest = try UserManager.roleDigest(alloc, roles);
    try std.testing.expectError(error.Forbidden, manager.validateRoleRevision("alice", roles, null));
    try std.testing.expectError(error.Forbidden, manager.signBoundRowPolicyRoles(alloc, "alice", "basic:alice", "docs", .read, role_key, "cluster-a", scope, 101, admitted_digest));
    const after_revocation = try manager.signRowPolicyRolesAuthorized(alloc, "alice", "basic:alice", "docs", .read, role_key, "cluster-a", scope, 101);
    defer alloc.free(after_revocation);
    var updated = try row_authority.verify(alloc, role_key, "cluster-a", scope, 101, after_revocation);
    defer updated.deinit();
    try std.testing.expect(updated.value.auth_revision > first_revision);
    try std.testing.expectEqual(@as(usize, 1), updated.value.roles.len);
    try std.testing.expectEqualStrings("role:tenant_reader", updated.value.roles[0]);
    // An admitted statement may complete under its bounded old lease. A
    // newly admitted statement always gets the post-revocation role graph.
    try manager.addRoleToSubject("role:tenant_reader", "group:eng");

    const subjects = try manager.listAuthSubjects();
    defer {
        for (subjects) |*entry| entry.deinit(alloc);
        alloc.free(subjects);
    }
    var found_alice = false;
    var found_role = false;
    var found_group = false;
    for (subjects) |entry| {
        if (std.mem.eql(u8, entry.subject, "alice") and entry.kind == .user) found_alice = true;
        if (std.mem.eql(u8, entry.subject, "role:tenant_reader") and entry.kind == .role) found_role = true;
        if (std.mem.eql(u8, entry.subject, "group:eng") and entry.kind == .group) found_group = true;
    }
    try std.testing.expect(found_alice);
    try std.testing.expect(found_role);
    try std.testing.expect(found_group);

    try manager.setSubjectRowFilter("role:tenant_reader", "docs", "{\"term\":{\"tenant_id\":{\"$auth\":\"metadata.tenant_id\"}}}");
    try manager.setSubjectRowFilter("group:eng", "docs", "{\"term\":{\"acl.groups\":\"eng\"}}");
    try manager.setRowFilter("alice", "docs", "{\"term\":{\"owner\":{\"$auth\":\"username\"}}}");

    const filters = try manager.getRowFilters("alice");
    defer {
        for (filters) |*entry| entry.deinit(alloc);
        alloc.free(filters);
    }
    try std.testing.expectEqual(@as(usize, 3), filters.len);
    const inherited = (try combinedRowFilterForTable(alloc, filters, "docs")).?;
    defer inherited.deinit(alloc);
    try std.testing.expect(inherited.composed);
    try std.testing.expect(std.mem.indexOf(u8, inherited.json, "\"owner\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, inherited.json, "\"tenant_id\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, inherited.json, "\"acl.groups\"") != null);

    // A second role's exact scope must not replace the tenant role's global policy.
    try manager.setSubjectRowFilter("role:tenant_reader", "*", "{\"term\":{\"tenant_id\":\"acme\"}}");
    const scoped = try manager.getRowFilters("alice");
    defer {
        for (scoped) |*entry| entry.deinit(alloc);
        alloc.free(scoped);
    }
    const effective = (try combinedRowFilterForTable(alloc, scoped, "docs")).?;
    defer effective.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, effective.json, "\"tenant_id\":\"acme\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, effective.json, "\"acl.groups\"") != null);

    const direct = try manager.listRowFilters("alice");
    defer {
        for (direct) |*entry| entry.deinit(alloc);
        alloc.free(direct);
    }
    try std.testing.expectEqual(@as(usize, 1), direct.len);
    try std.testing.expect(std.mem.indexOf(u8, direct[0].filter, "\"owner\"") != null);
}

test "usermgr api keys validate and persist creator-scoped permissions" {
    const alloc = std.testing.allocator;

    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();

    var manager = try UserManager.init(
        alloc,
        store.iface(),
        try initDefaultEnforcer(alloc, policy_store.iface()),
    );
    defer manager.deinit();

    var initial = [_]Permission{
        try Permission.initOwned(alloc, .table, "docs", .read),
    };
    defer initial[0].deinit(alloc);
    var user = try manager.createUser("alice", "secret", &initial);
    defer user.deinit(alloc);
    try manager.setRowFilter("alice", "docs", "{\"term\":{\"tenant_id\":\"acme\"}}");

    try manager.setRowFilter("alice", "\x00catalog:7:default6:public*", "{\"term\":{\"region\":\"us\"}}");

    var row_filter = [_]RowFilterEntry{
        try RowFilterEntry.initOwned(alloc, "docs", "{\"term\":{\"team\":\"eng\"}}"),
    };
    defer row_filter[0].deinit(alloc);
    var created = try manager.createApiKey("alice", "ci", &initial, &row_filter, null);
    defer created.deinit(alloc);

    const listed = try manager.listApiKeys("alice");
    defer {
        for (listed) |*entry| entry.deinit(alloc);
        alloc.free(listed);
    }
    try std.testing.expectEqual(@as(usize, 1), listed.len);
    try std.testing.expectEqualStrings("ci", listed[0].name);

    var validated = try manager.validateApiKey(created.key.key_id, created.key_secret);
    defer validated.deinit(alloc);
    try std.testing.expectEqualStrings("alice", validated.username);
    try std.testing.expectEqualDeep(user.instance_id, validated.user_instance_id);
    try std.testing.expectEqualStrings("{}", validated.metadata_json);
    try std.testing.expectEqual(@as(usize, 1), validated.permissions.len);
    try std.testing.expectEqual(@as(usize, 3), validated.row_filter.len);
    try std.testing.expect(std.mem.indexOf(u8, validated.row_filter[0].filter, "\"tenant_id\":\"acme\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, validated.row_filter[2].filter, "\"team\":\"eng\"") != null);
    const effective_filter = (try combinedRowFilterForTable(alloc, validated.row_filter, "docs")).?;
    defer effective_filter.deinit(alloc);
    try std.testing.expectEqualStrings("{\"conjuncts\":[{\"term\":{\"tenant_id\":\"acme\"}},{\"term\":{\"region\":\"us\"}},{\"term\":{\"team\":\"eng\"}}]}", effective_filter.json);
    try std.testing.expectError(error.ApiKeyInvalid, manager.validateApiKey(created.key.key_id, "bad"));

    const credential = try std.fmt.allocPrint(alloc, "api-key:{s}", .{created.key.key_id});
    defer alloc.free(credential);
    const batch = [_]UserManager.PermissionCheck{.{ .resource_type = .table, .resource = "docs", .permission_type = .read }};
    try std.testing.expect(try manager.permissionsCurrentlyAllowed("alice", credential, &batch));
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("alice", credential, &.{.{ .resource_type = .table, .resource = "docs", .permission_type = .write }}));
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("bob", credential, &batch));
    var expired = try manager.createApiKey("alice", "expired", &initial, &.{}, 1);
    defer expired.deinit(alloc);
    const expired_credential = try std.fmt.allocPrint(alloc, "api-key:{s}", .{expired.key.key_id});
    defer alloc.free(expired_credential);
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("alice", expired_credential, &batch));
    const scope: @import("row_policy_authority.zig").Scope = .{ .table_id = 7, .table = "docs", .database = "main", .policy_generation = 2, .catalog_epoch = 9 };
    const proof = try manager.signRowPolicyRolesAuthorized(alloc, "alice", credential, "docs", .read, "1234567890abcdef1234567890abcdef", "cluster-a", scope, 100);
    defer alloc.free(proof);

    try manager.removePermissionFromUser("alice", "docs", .table);
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("alice", credential, &batch));
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyRolesAuthorized(alloc, "alice", credential, "docs", .read, "1234567890abcdef1234567890abcdef", "cluster-a", scope, 101));
    var revoked = try manager.validateApiKey(created.key.key_id, created.key_secret);
    defer revoked.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), revoked.permissions.len);

    var escalated = [_]Permission{
        try Permission.initOwned(alloc, .table, "docs", .admin),
    };
    defer escalated[0].deinit(alloc);
    try std.testing.expectError(error.PrivilegeEscalation, manager.createApiKey("alice", "admin", &escalated, &.{}, null));
}

test "usermgr api key permission intersection narrows owner and key wildcards" {
    const alloc = std.testing.allocator;
    var key_permissions = [_]Permission{
        try Permission.initOwned(alloc, .table, "*", .admin),
    };
    defer key_permissions[0].deinit(alloc);
    var owner_permissions = [_]Permission{
        try Permission.initOwned(alloc, .table, "docs", .read),
        try Permission.initOwned(alloc, .table, "private", .write),
    };
    defer for (&owner_permissions) |*permission| permission.deinit(alloc);

    const effective = try intersectPermissions(alloc, &key_permissions, &owner_permissions);
    defer {
        for (effective) |*permission| permission.deinit(alloc);
        alloc.free(effective);
    }
    try std.testing.expectEqual(@as(usize, 2), effective.len);
    try std.testing.expectEqualStrings("docs", effective[0].resource);
    try std.testing.expectEqual(PermissionType.read, effective[0].type);
    try std.testing.expectEqualStrings("private", effective[1].resource);
    try std.testing.expectEqual(PermissionType.write, effective[1].type);
}

test "system catalog key intersection narrows namespace grants and rejects dotted lookalikes" {
    const alloc = std.testing.allocator;
    const scope = try (catalog_names.TableScope{ .database = "tenant" }).keyAlloc(alloc);
    defer alloc.free(scope);
    const exact = try (catalog_names.Target{ .database = "tenant", .table = "events" }).resourceNameAlloc(alloc);
    defer alloc.free(exact);
    const left = Permission{ .resource_type = .table, .resource = @constCast(scope), .type = .admin };
    const right = Permission{ .resource_type = .table, .resource = @constCast(exact), .type = .read };
    try std.testing.expectEqualStrings(exact, permissionIntersection(left, right).?.resource);
    try std.testing.expectEqual(PermissionType.read, permissionIntersection(right, left).?.permission_type);
    try std.testing.expect(permissionIntersection(left, .{ .resource_type = .table, .resource = @constCast("tenant.public.events"), .type = .read }) == null);
}

fn newUserInstance(io: std.Io) ![16]u8 {
    var id: [16]u8 = undefined;
    while (true) {
        try io.randomSecure(&id);
        if (!std.mem.allEqual(u8, &id, 0)) return id;
    }
}

test "usermgr instance identity survives password changes and fences failed deletion" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var users = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer users.deinit();
    var user = try users.createUser("alice", "first", &.{});
    defer user.deinit(a);
    try users.updatePassword("alice", "second");
    var changed = try users.authenticateUser("alice", "second");
    defer changed.deinit(a);
    try std.testing.expectEqual(user.instance_id, changed.instance_id);
    const Reject = struct {
        fn revoke(_: *anyopaque, _: [16]u8) bool {
            return false;
        }
    };
    var marker: u8 = 0;
    users.personal_grant_revoker = .{ .ptr = &marker, .revoke_fn = Reject.revoke };
    try std.testing.expectError(error.PersonalGrantRevocationFailed, users.deleteUser("alice"));
    try std.testing.expectError(error.UserExists, users.createUser("alice", "replacement", &.{}));
    var still_authenticated = try users.authenticateUser("alice", "second");
    defer still_authenticated.deinit(a);
    try std.testing.expectEqual(user.instance_id, still_authenticated.instance_id);
    users.personal_grant_revoker = null;
    try users.deleteUser("alice");
    var replacement = try users.createUser("alice", "replacement", &.{});
    defer replacement.deinit(a);
    try std.testing.expect(!std.mem.eql(u8, &user.instance_id, &replacement.instance_id));
}

test "usermgr upgrades legacy user identities durably before serving" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    const hash = try hashPassword(a, std.testing.io, "secret");
    defer a.free(hash);
    const legacy: User = .{ .username = @constCast("alice"), .password_hash = hash };
    try store.iface().saveUser(a, &legacy);
    var users = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer users.deinit();
    var migrated = try users.getUser("alice");
    defer migrated.deinit(a);
    try std.testing.expect(!std.mem.allEqual(u8, &migrated.instance_id, 0));
    var reopened = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer reopened.deinit();
    var persisted = try reopened.authenticateUser("alice", "secret");
    defer persisted.deinit(a);
    try std.testing.expectEqual(migrated.instance_id, persisted.instance_id);
}

test "native memory curator permission is read-capable without arbitrary write or admin" {
    try std.testing.expectEqual(PermissionType.curator, try PermissionType.fromSlice("curator"));
    try std.testing.expect(PermissionType.curator.allows(.read));
    try std.testing.expect(PermissionType.curator.allows(.curator));
    try std.testing.expect(!PermissionType.curator.allows(.write));
    try std.testing.expect(!PermissionType.curator.allows(.admin));
    try std.testing.expect(!PermissionType.write.allows(.curator));
    try std.testing.expect(PermissionType.admin.allows(.curator));
    const curator: Permission = .{ .resource_type = .table, .resource = @constCast("default.public.memory_team"), .type = .curator };
    const read: Permission = .{ .resource_type = .table, .resource = @constCast("default.public.memory_team"), .type = .read };
    const write: Permission = .{ .resource_type = .table, .resource = @constCast("default.public.memory_team"), .type = .write };
    try std.testing.expectEqual(PermissionType.read, permissionIntersection(curator, read).?.permission_type);
    try std.testing.expectEqual(PermissionType.read, permissionIntersection(read, curator).?.permission_type);
    try std.testing.expect(permissionIntersection(curator, write) == null);
}

test "SQL privileges credential caps and policy aliases preserve native permissions revocation and incarnations" {
    const a = std.testing.allocator;
    const sql = @import("../system_catalog/privileges.zig");
    const authority = @import("row_policy_authority.zig");
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var permissions = [_]Permission{
        try Permission.initOwned(a, .table, "docs", .read),
        try Permission.initOwned(a, .table, "docs", .write),
    };
    defer for (&permissions) |*permission| permission.deinit(a);
    var user = try manager.createUser("alice", "secret", &permissions);
    defer user.deinit(a);
    var read_key = try manager.createApiKey("alice", "reader", permissions[0..1], &.{}, null);
    defer read_key.deinit(a);
    var inherited_key = try manager.createApiKey("alice", "inherited", &.{}, &.{}, null);
    defer inherited_key.deinit(a);
    var expired_key = try manager.createApiKey("alice", "expired", permissions[0..1], &.{}, 0);
    defer expired_key.deinit(a);
    const read_credential = try std.fmt.allocPrint(a, "api-key:{s}", .{read_key.key.key_id});
    defer a.free(read_credential);
    const inherited_credential = try std.fmt.allocPrint(a, "api-key:{s}", .{inherited_key.key.key_id});
    defer a.free(inherited_credential);
    const expired_credential = try std.fmt.allocPrint(a, "api-key:{s}", .{expired_key.key.key_id});
    defer a.free(expired_credential);
    try manager.removePermissionFromUser("alice", "docs", .table);
    try std.testing.expect(!try manager.permissionCurrentlyAllowed("alice", .table, "docs", .read));
    try std.testing.expect(try manager.sqlCredentialPermits("alice", user.instance_id, read_credential, "docs", sql.Access.bit(.select)));
    try std.testing.expect(!try manager.sqlCredentialPermits("alice", user.instance_id, read_credential, "private", sql.Access.bit(.select)));
    try std.testing.expect(!try manager.sqlCredentialPermits("alice", user.instance_id, read_credential, "docs", sql.Access.bit(.insert)));
    try std.testing.expect(try manager.sqlCredentialPermits("alice", user.instance_id, inherited_credential, "docs", sql.Access.bit(.insert)));
    try std.testing.expect(!try manager.sqlCredentialCatalogPermits("alice", user.instance_id, read_credential, .table, "docs"));
    try std.testing.expect(!try manager.sqlCredentialCatalogPermits("alice", user.instance_id, read_credential, .user, "reader"));
    try std.testing.expect(try manager.sqlCredentialCatalogPermits("alice", user.instance_id, inherited_credential, .user, "reader"));
    try std.testing.expect(try manager.sqlCredentialCatalogPermits("alice", user.instance_id, "basic:alice", .namespace, "public"));
    try std.testing.expect(!try manager.sqlCredentialPermits("alice", user.instance_id, expired_credential, "docs", sql.Access.bit(.select)));
    const scope: authority.Scope = .{ .table_id = 901, .table = "table:901", .database = "main", .policy_generation = 7, .catalog_epoch = 9 };
    const role: sql.Role = .{ .id = 3, .name = "reader", .instance = @splat(3), .creator = .bootstrap };
    const fake: sql.Role = .{ .id = 4, .name = "fake", .instance = @splat(4), .creator = .bootstrap };
    const role_alias = try sql.roleAlias(a, role);
    defer a.free(role_alias);
    const fake_alias = try sql.roleAlias(a, fake);
    defer a.free(fake_alias);
    try manager.addRoleToUser("alice", "tenant");
    try manager.addRoleToUser("alice", fake_alias);
    const delegation: UserManager.SqlDelegation = .{ .principal_instance = user.instance_id, .required = sql.Access.bit(.select), .roles = &.{role} };
    const secret = "1234567890abcdef1234567890abcdef";
    const signed = try manager.signRowPolicySqlRolesAuthorized(a, "alice", read_credential, "docs", delegation, secret, "cluster", scope, 100);
    defer a.free(signed);
    var verified = try authority.verify(a, secret, "cluster", scope, 100, signed);
    defer verified.deinit();
    try std.testing.expectEqual(@as(usize, 2), verified.value.roles.len);
    for (verified.value.roles) |name| try std.testing.expect(!std.mem.eql(u8, name, fake_alias));
    try std.testing.expect(std.mem.eql(u8, verified.value.roles[0], role_alias));
    var managed = scope;
    managed.table = "docs";
    managed.database = "default";
    managed.managed_table = .{ .namespace = "public", .physical_name = scope.table, .policy_id = @splat(17) };
    const managed_grant: UserManager.ManagedSqlGrant = .{ .revision = 99, .required_role = role_alias[sql.role_alias_prefix.len..] };
    const managed_token = try manager.signManagedSqlGrant(a, "alice", read_credential, "docs", delegation, secret, "cluster", managed, 100, managed_grant);
    defer a.free(managed_token);
    var managed_claims = try authority.verify(a, secret, "cluster", managed, 100, managed_token);
    defer managed_claims.deinit();
    try std.testing.expectEqual(@as(usize, 1), managed_claims.value.sql_roles.len);
    try std.testing.expectEqualStrings(managed_grant.required_role, managed_claims.value.sql_roles[0]);
    try std.testing.expectEqual(managed_grant.revision, managed_claims.value.auth_revision);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicySqlRolesAuthorized(a, "alice", read_credential, "docs", delegation, secret, "cluster", managed, 100));
    try std.testing.expectError(error.Forbidden, manager.signManagedSqlGrant(a, "alice", read_credential, "another", delegation, secret, "cluster", managed, 100, managed_grant));
    var decrypt_grant = managed_grant;
    decrypt_grant.decrypt_role = fake_alias[sql.role_alias_prefix.len..];
    try std.testing.expectError(error.Forbidden, manager.signManagedSqlGrant(a, "alice", read_credential, "docs", delegation, secret, "cluster", managed, 100, decrypt_grant));
    const missing_role = fake_alias[sql.role_alias_prefix.len..];
    const present_role: sql.Role = .{ .id = 2, .name = "doctor", .instance = @splat(2), .creator = .bootstrap };
    const present_hex = std.fmt.bytesToHex(present_role.instance, .lower);
    decrypt_grant.decrypt_role = null;
    decrypt_grant.decrypt_roles = &.{ missing_role, &present_hex };
    try std.testing.expectError(error.Forbidden, manager.signManagedSqlGrant(a, "alice", read_credential, "docs", delegation, secret, "cluster", managed, 100, decrypt_grant));
    var partial = delegation;
    partial.roles = &.{ role, present_role };
    const partial_token = try manager.signManagedSqlGrant(a, "alice", read_credential, "docs", partial, secret, "cluster", managed, 100, decrypt_grant);
    defer a.free(partial_token);
    var partial_claims = try authority.verify(a, secret, "cluster", managed, 100, partial_token);
    defer partial_claims.deinit();
    try std.testing.expectEqual(@as(usize, 2), partial_claims.value.sql_roles.len);
    try std.testing.expectEqualStrings(&present_hex, partial_claims.value.sql_roles[0]);
    try std.testing.expectEqualStrings(decrypt_grant.required_role, partial_claims.value.sql_roles[1]);
    decrypt_grant.sql_projection = 3;
    try std.testing.expectError(error.Forbidden, manager.signManagedSqlGrant(a, "alice", read_credential, "docs", partial, secret, "cluster", managed, 100, decrypt_grant));
    decrypt_grant.decrypt_roles = &.{&present_hex};
    try std.testing.expectError(error.Forbidden, manager.signManagedSqlGrant(a, "alice", read_credential, "docs", partial, secret, "cluster", managed, 100, decrypt_grant));
    decrypt_grant.sql_projection = 2;
    var complete = partial;
    complete.roles = &.{ role, present_role, fake };
    const projected_token = try manager.signManagedSqlGrant(a, "alice", read_credential, "docs", complete, secret, "cluster", managed, 100, decrypt_grant);
    defer a.free(projected_token);
    var projected_claims = try authority.verify(a, secret, "cluster", managed, 100, projected_token);
    defer projected_claims.deinit();
    try std.testing.expectEqual(@as(?u16, 2), projected_claims.value.sql_projection);
    try std.testing.expectEqual(@as(usize, 2), projected_claims.value.sql_roles.len);
    try std.testing.expectEqualStrings(&present_hex, projected_claims.value.sql_roles[0]);
    try std.testing.expectEqualStrings(decrypt_grant.required_role, projected_claims.value.sql_roles[1]);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicyRolesAuthorized(a, "alice", read_credential, "another", .read, secret, "cluster", managed, 100));
    var mutation = delegation;
    mutation.required = sql.Access.bit(.insert);
    var normalization = scope;
    normalization.purpose = .normalize;
    try std.testing.expectError(error.Forbidden, manager.signRowPolicySqlRolesAuthorized(a, "alice", read_credential, "docs", mutation, secret, "cluster", normalization, 100));
    // Ordinary native proof minting also strips the reserved SQL namespace.
    try manager.addPermissionToUser("alice", permissions[0]);
    const native = try manager.signRowPolicyRolesAuthorized(a, "alice", "basic:alice", "docs", .read, secret, "cluster", scope, 100);
    defer a.free(native);
    var native_claims = try authority.verify(a, secret, "cluster", scope, 100, native);
    defer native_claims.deinit();
    try std.testing.expectEqual(@as(usize, 1), native_claims.value.roles.len);
    try std.testing.expectEqualStrings("tenant", native_claims.value.roles[0]);
    try std.testing.expect(try manager.sqlRetainedCredentialPermits(user.instance_id, read_credential, "docs", sql.Access.bit(.select)));
    try std.testing.expect(!try manager.sqlRetainedCredentialPermits(user.instance_id, read_credential, "docs", sql.Access.bit(.insert)));
    try std.testing.expect(!try manager.sqlRetainedCredentialPermits(user.instance_id, expired_credential, "", 0));
    try manager.deleteApiKey("alice", read_key.key.key_id);
    try std.testing.expect(!try manager.sqlRetainedCredentialPermits(user.instance_id, read_credential, "", 0));
    try std.testing.expect(!try manager.sqlCredentialPermits("alice", user.instance_id, read_credential, "docs", sql.Access.bit(.select)));
    try manager.deleteUser("alice");
    var replacement = try manager.createUser("alice", "new-secret", &.{});
    defer replacement.deinit(a);
    try std.testing.expect(!try manager.sqlCredentialPermits("alice", user.instance_id, "basic:alice", "docs", sql.Access.bit(.select)));
    try std.testing.expect(!try manager.sqlRetainedCredentialPermits(user.instance_id, "basic:alice", "", 0));
}

test "SQL privileges API key snapshots retain authenticated instances through allocation failures" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var permission = try Permission.initOwned(a, .table, "docs", .read);
    defer permission.deinit(a);
    var user = try manager.createUser("reader", "secret", &.{permission});
    defer user.deinit(a);
    try manager.addRoleToUser("reader", "staff");
    try manager.setRowFilter("reader", "docs", "{\"term\":{\"tenant\":\"one\"}}");
    var key = try manager.createApiKey("reader", "client", &.{permission}, &.{}, null);
    defer key.deinit(a);
    const Case = struct {
        fn run(failing: Allocator, original: *UserManager, key_id: []const u8, secret: []const u8, instance: [16]u8) !void {
            var borrowed = original.*;
            borrowed.alloc = failing;
            var validated = try borrowed.validateApiKey(key_id, secret);
            defer validated.deinit(failing);
            try std.testing.expectEqualDeep(instance, validated.user_instance_id);
            try std.testing.expectEqualStrings("reader", validated.username);
            try std.testing.expectEqual(@as(usize, 1), validated.roles.len);
            try std.testing.expectEqual(@as(usize, 1), validated.row_filter.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Case.run, .{ &manager, key.key.key_id, key.key_secret, user.instance_id });
}

test "row filter scopes are conjunctive through api key layering" {
    const alloc = std.testing.allocator;
    const target = "\x00catalog:6:tenant5:calls6:events";
    const tenant = "{\"term\":{\"tenant_id\":\"a\"}}";
    const namespace = "{\"term\":{\"region\":\"us\"}}";
    const table = "{\"term\":{\"status\":\"open\"}}";
    const base = [_]RowFilterEntry{
        .{ .table = @constCast("*"), .filter = @constCast(tenant) },
        .{ .table = @constCast("\x00catalog:6:tenant5:calls*"), .filter = @constCast(namespace) },
    };
    const overlay = [_]RowFilterEntry{
        .{ .table = @constCast(target), .filter = @constCast(table) },
        .{ .table = @constCast(target), .filter = @constCast(" null ") },
    };
    const layered = try combineLayeredRowFilters(alloc, &base, &overlay);
    defer {
        for (layered) |*entry| entry.deinit(alloc);
        alloc.free(layered);
    }
    try std.testing.expectEqual(@as(usize, 3), layered.len);
    const combined = (try combinedRowFilterForTable(alloc, layered, target)).?;
    defer combined.deinit(alloc);
    try std.testing.expectEqualStrings("{\"conjuncts\":[" ++ tenant ++ "," ++ namespace ++ "," ++ table ++ "]}", combined.json);
    const other = (try combinedRowFilterForTable(alloc, layered, "docs")).?;
    defer other.deinit(alloc);
    try std.testing.expectEqualStrings(tenant, other.json);
    try std.testing.expect(!hasRowFilterForTable(&overlay, "docs"));
    try std.testing.expect(try combinedRowFilterForTable(alloc, overlay[1..], target) == null);
}

test "row filter null api keys carry no durable restriction and single filters borrow" {
    const alloc = std.testing.allocator;
    var store = MemoryStore.init(alloc);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(alloc);
    defer policies.deinit();
    var manager = try UserManager.init(alloc, store.iface(), try initDefaultEnforcer(alloc, policies.iface()));
    defer manager.deinit();
    var permission = try Permission.initOwned(alloc, .table, "docs", .admin);
    defer permission.deinit(alloc);
    var user = try manager.createUser("alice", "secret", &.{permission});
    defer user.deinit(alloc);
    var unrestricted = try RowFilterEntry.initOwned(alloc, "*", " \nnull\t ");
    defer unrestricted.deinit(alloc);
    var key = try manager.createApiKey("alice", "legacy-null", &.{permission}, &.{unrestricted}, null);
    defer key.deinit(alloc);
    var validated = try manager.validateApiKey(key.key.key_id, key.key_secret);
    defer validated.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), validated.row_filter.len);
    try std.testing.expect(!hasRowFilters(&.{unrestricted}));
    const principal = try std.fmt.allocPrint(alloc, "api-key:{s}", .{key.key.key_id});
    defer alloc.free(principal);
    const durable = try manager.durableCredentialRowFilters(principal);
    defer {
        for (durable) |*entry| entry.deinit(alloc);
        alloc.free(durable);
    }
    try std.testing.expectEqual(@as(usize, 0), durable.len);
    try manager.setRowFilter("alice", "*", "{\"term\":{\"tenant\":\"a\"}}");
    const restricted = try manager.durableCredentialRowFilters(principal);
    defer {
        for (restricted) |*entry| entry.deinit(alloc);
        alloc.free(restricted);
    }
    // Neither selecting nor releasing a single filter may allocate.
    const filter = (try combinedRowFilterForTable(std.testing.failing_allocator, restricted, "docs")).?;
    defer filter.deinit(std.testing.failing_allocator);
    try std.testing.expect(filter.allocation == null);
    try std.testing.expectEqualStrings("{\"term\":{\"tenant\":\"a\"}}", filter.json);
    try std.testing.expect(filter.json.ptr == restricted[0].filter.ptr);
}

test "usermgr conditional role and permission revocation reject stale regrants" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var permission = try Permission.initOwned(a, .table, "docs", .read);
    defer permission.deinit(a);
    var user = try manager.createUser("alice", "secret", &.{permission});
    defer user.deinit(a);
    const role = "role:reader";
    try manager.addRoleToUser("alice", role);
    var first = try manager.userWithPolicyStamp("alice");
    defer first.user.deinit(a);
    try std.testing.expectEqual(user.instance_id, first.user.instance_id);
    try manager.removeRoleIfCurrent("alice", role, &first.stamp);
    try manager.addRoleToUser("alice", role);
    try std.testing.expectError(error.AuthorizationChanged, manager.removeRoleIfCurrent("alice", role, &first.stamp));
    try std.testing.expectError(error.AuthorizationChanged, manager.removePermissionIfCurrent("alice", "docs", .table, &first.stamp));
    const roles = try manager.getRolesForUser("alice");
    defer freeOwnedStrings(a, roles);
    try std.testing.expectEqual(@as(usize, 1), roles.len);
    try std.testing.expectEqualStrings(role, roles[0]);
    try std.testing.expect(try manager.enforce("alice", .table, "docs", .read));
    var current = try manager.userWithPolicyStamp("alice");
    defer current.user.deinit(a);
    try manager.removePermissionIfCurrent("alice", "docs", .table, &current.stamp);
    try std.testing.expect(!try manager.enforce("alice", .table, "docs", .read));
}

test "usermgr.producer read snapshot fences policy changes between grant, execution and delivery" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var permission = try Permission.initOwned(a, .table, "docs", .read);
    defer permission.deinit(a);
    var user = try manager.createUser("alice", "secret", &.{permission});
    defer user.deinit(a);
    var filter = try RowFilterEntry.initOwned(a, "docs", "{\"term\":{\"tenant\":\"a\"}}");
    defer filter.deinit(a);
    var key = try manager.createApiKey("alice", "producer", &.{permission}, &.{filter}, null);
    defer key.deinit(a);
    const principal = try std.fmt.allocPrint(a, "api-key:{s}", .{key.key.key_id});
    defer a.free(principal);
    const revision = manager.authorization_revision.load(.acquire);
    try std.testing.expectError(error.Forbidden, manager.producerReadSnapshot(revision, "service:catalog"));
    for ([_][]const u8{ "basic:alice", principal }, 0..) |credential, n| {
        var snapshot = try manager.producerReadSnapshot(revision, credential);
        defer snapshot.deinit(a);
        try std.testing.expectEqualStrings("alice", snapshot.username);
        try std.testing.expectEqual(user.instance_id, snapshot.user_instance_id);
        try std.testing.expectEqual(n, snapshot.row_filter.len);
        try manager.confirmReadRevision(revision, snapshot.username, snapshot.user_instance_id, credential);
    }
    try manager.setRowFilter("alice", "*", filter.filter);
    try std.testing.expectError(error.Forbidden, manager.producerReadSnapshot(revision, principal));
    try std.testing.expectError(error.Forbidden, manager.confirmReadRevision(revision, "alice", user.instance_id, principal));
    const updated = manager.authorization_revision.load(.acquire);
    var fresh = try manager.producerReadSnapshot(updated, principal);
    defer fresh.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), fresh.row_filter.len);
    try manager.deleteApiKey("alice", key.key.key_id);
    try std.testing.expectError(error.Forbidden, manager.confirmReadRevision(updated, fresh.username, fresh.user_instance_id, principal));
    try std.testing.expectError(error.Forbidden, manager.producerReadSnapshot(manager.authorization_revision.load(.acquire), principal));
}

test "inherited row filters preserve large same-scope policy boundaries" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var user = try manager.createUser("reader", "secret", &.{});
    defer user.deinit(a);
    var policy = std.ArrayListUnmanaged(u8).empty;
    defer policy.deinit(a);
    try policy.appendSlice(a, "{\"terms\":{\"tenant\":[");
    for (0..9000) |i| try policy.appendSlice(a, if (i == 0) "\"a\"" else ",\"a\"");
    try policy.appendSlice(a, "]}}");
    for ([_][]const u8{ "role:first", "group:second" }) |subject| {
        try manager.setSubjectRowFilter(subject, "docs", policy.items);
        try manager.addRoleToUser("reader", subject);
    }
    try manager.setRowFilter("reader", "docs", "null");
    const filters = try manager.getRowFilters("reader");
    defer {
        for (filters) |*entry| entry.deinit(a);
        a.free(filters);
    }
    try std.testing.expectEqual(@as(usize, 2), filters.len);
    for (filters) |entry| try std.testing.expectEqualStrings(policy.items, entry.filter);
    const combined = (try combinedRowFilterForTable(a, filters, "docs")).?;
    defer combined.deinit(a);
    try std.testing.expect(combined.composed);
}

test "usermgr replication privilege is independent of ordinary access and narrows API key grants" {
    try std.testing.expectEqual(PermissionType.replicate, try PermissionType.fromSlice("replicate"));
    for ([_]PermissionType{ .read, .write, .curator }) |permission| {
        try std.testing.expect(!permission.allows(.replicate));
        try std.testing.expect(!PermissionType.replicate.allows(permission));
        const left: Permission = .{ .resource_type = .table, .resource = @constCast("docs"), .type = permission };
        const right: Permission = .{ .resource_type = .table, .resource = @constCast("docs"), .type = .replicate };
        try std.testing.expect(permissionIntersection(left, right) == null);
        try std.testing.expect(permissionIntersection(right, left) == null);
    }
    try std.testing.expect(PermissionType.admin.allows(.replicate));
    try std.testing.expect(!PermissionType.replicate.allows(.admin));
    const admin: Permission = .{ .resource_type = .table, .resource = @constCast("*"), .type = .admin };
    const replica: Permission = .{ .resource_type = .table, .resource = @constCast("docs"), .type = .replicate };
    try std.testing.expectEqual(PermissionType.replicate, permissionIntersection(admin, replica).?.permission_type);
    try std.testing.expectEqualStrings("docs", permissionIntersection(admin, replica).?.resource);
}
test "usermgr replication keys obey live role revocation persistence and layered row policy" {
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var read = [_]Permission{try Permission.initOwned(a, .table, "docs", .read)};
    defer read[0].deinit(a);
    var user = try manager.createUser("replicator", "secret", &read);
    defer user.deinit(a);
    var replication = [_]Permission{try Permission.initOwned(a, .table, "docs", .replicate)};
    defer replication[0].deinit(a);
    try std.testing.expectError(error.PrivilegeEscalation, manager.createApiKey("replicator", "cannot_export", &replication, &.{}, null));
    try manager.addPermissionToSubject("role:replication", replication[0]);
    try manager.addRoleToUser("replicator", "role:replication");
    try manager.setSubjectRowFilter("role:replication", "docs", "{\"term\":{\"tenant\":\"a\"}}");
    var filters = [_]RowFilterEntry{try RowFilterEntry.initOwned(a, "docs", "{\"term\":{\"team\":\"b\"}}")};
    defer filters[0].deinit(a);
    var key = try manager.createApiKey("replicator", "export", &replication, &filters, null);
    defer key.deinit(a);
    const credential = try std.fmt.allocPrint(a, "api-key:{s}", .{key.key.key_id});
    defer a.free(credential);
    const checks = [_]UserManager.PermissionCheck{.{ .resource_type = .table, .resource = "docs", .permission_type = .replicate }};
    try std.testing.expect(try manager.permissionsCurrentlyAllowed("replicator", credential, &checks));
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("replicator", credential, &.{.{ .resource_type = .table, .resource = "docs", .permission_type = .read }}));
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("replicator", credential, &.{.{ .resource_type = .table, .resource = "other", .permission_type = .replicate }}));
    manager.deinit();
    manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    var validated = try manager.validateApiKey(key.key.key_id, key.key_secret);
    defer validated.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), validated.permissions.len);
    try std.testing.expectEqual(PermissionType.replicate, validated.permissions[0].type);
    const filter = (try combinedRowFilterForTable(a, validated.row_filter, "docs")).?;
    defer filter.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, filter.json, "tenant") != null);
    try std.testing.expect(std.mem.indexOf(u8, filter.json, "team") != null);
    try manager.removeRoleFromUser("replicator", "role:replication");
    try std.testing.expect(!try manager.permissionsCurrentlyAllowed("replicator", credential, &checks));
    var revoked = try manager.validateApiKey(key.key.key_id, key.key_secret);
    defer revoked.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), revoked.permissions.len);
}

test "memory auth updates preserve both old records when replacement allocation fails" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var store = MemoryStore.init(a);
            defer store.deinit();
            var user = User{ .username = @constCast("first"), .password_hash = @constCast("old"), .metadata_json = @constCast("old metadata") };
            try MemoryStore.saveUser(&store, a, &user);
            user.password_hash = @constCast("new");
            user.metadata_json = @constCast("new metadata");
            MemoryStore.saveUser(&store, a, &user) catch |err| {
                try std.testing.expectEqualStrings("old", store.users.items[0].password_hash);
                try std.testing.expectEqualStrings("old metadata", store.users.items[0].metadata_json);
                return err;
            };
            var grant = try Permission.initOwned(a, .table, "docs", .write);
            defer grant.deinit(a);
            grant.deny_mutation = true;
            var key = ApiKeyRecord{ .key = .{ .key_id = @constCast("id"), .username = user.username, .name = @constCast("old"), .permissions = (&grant)[0..1], .row_filter = &.{}, .created_at_ns = 0, .expires_at_ns = null }, .secret_hash = @constCast("old hash"), .secret_salt = @constCast("salt") };
            try MemoryStore.saveApiKey(&store, a, &key);
            key.key.name = @constCast("new");
            key.secret_hash = @constCast("new hash");
            MemoryStore.saveApiKey(&store, a, &key) catch |err| {
                try std.testing.expectEqualStrings("old", store.api_keys.items[0].key.name);
                try std.testing.expectEqualStrings("old hash", store.api_keys.items[0].secret_hash);
                return err;
            };
            try std.testing.expect(store.api_keys.items[0].key.permissions[0].deny_mutation);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "memory auth key creation and reload keep one owner across allocation failures" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var store = MemoryStore.init(a);
            defer store.deinit();
            var policies = casbin.MemoryAdapter.init(std.testing.allocator);
            defer policies.deinit();
            const user: User = .{ .instance_id = @splat(1), .username = @constCast("reader"), .password_hash = @constCast("verifier") };
            try store.iface().saveUser(a, &user);
            {
                var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(std.testing.allocator, policies.iface()));
                defer manager.deinit();
                var key = manager.createApiKey("reader", "limited", &.{}, &.{}, null) catch |err| {
                    try std.testing.expectEqual(@as(usize, 0), store.api_keys.items.len);
                    try std.testing.expectEqual(@as(u32, 0), manager.api_keys.count());
                    return err;
                };
                defer key.deinit(a);
                try std.testing.expect(manager.api_keys.contains(key.key.key_id));
            }
            var reopened = try UserManager.init(a, store.iface(), try initDefaultEnforcer(std.testing.allocator, policies.iface()));
            defer reopened.deinit();
            try std.testing.expect(reopened.api_keys.contains(store.api_keys.items[0].key.key_id));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "memory auth live credentials match persistence after interrupted publication" {
    const Hook = struct {
        fn stop(ptr: *anyopaque, event: AuthLifecycleEvent) !void {
            const phase: *const AuthLifecyclePhase = @ptrCast(@alignCast(ptr));
            if (phase.* == event.phase) return error.Interrupted;
        }
    };
    const a = std.testing.allocator;
    var store = MemoryStore.init(a);
    defer store.deinit();
    var policies = casbin.MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try UserManager.init(a, store.iface(), try initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var user = try manager.createUser("reader", "initial", &.{});
    defer user.deinit(a);
    var phase: AuthLifecyclePhase = .password_persisted;
    manager.setLifecycleHook(.{ .ptr = &phase, .reach_fn = Hook.stop });
    for ([_]AuthLifecyclePhase{ .password_persisted, .password_published }) |cut| {
        phase = cut;
        try std.testing.expectError(error.Interrupted, manager.updatePassword("reader", "replacement"));
        try std.testing.expectEqualStrings(store.users.items[0].password_hash, manager.users.get("reader").?);
    }
    for ([_]AuthLifecyclePhase{ .api_key_persisted, .api_key_published }) |cut| {
        phase = cut;
        try std.testing.expectError(error.Interrupted, manager.createApiKey("reader", "limited", &.{}, &.{}, null));
        const stored = store.api_keys.items[store.api_keys.items.len - 1];
        try std.testing.expectEqualSlices(u8, stored.secret_hash, manager.api_keys.get(stored.key.key_id).?.secret_hash);
    }
}
