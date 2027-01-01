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

//! Scope-bound encrypted secrets in the native file's private metadata catalog.
//! Host authorization selects the scope; the file/index is a trusted boundary.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const docstore = @import("docstore.zig");
const native = @import("native.zig");
const contract = @import("../../common/secret_contract.zig");
const record = @import("../../common/secret_record.zig");
const Allocator = std.mem.Allocator;
const namespace = native.secret_catalog_prefix;

pub const Store = struct {
    allocator: Allocator,
    docs: *docstore.Store,
    scope: []u8,
    provider: record.KeyProvider,
    prefix: [namespace.len + 64 + 1]u8,
    /// §9.7c (ReadView): every catalog read below goes straight through
    /// `self.docs.file.*CatalogRecordAlloc`, never through a `Txn`, so
    /// none of the protection `Txn.openReadWithPrefix`'s own
    /// `store.read_only` short-circuit gives a `ReadView` ever covers this
    /// adapter. For a read-only `docs` (a frozen snapshot handle, not the
    /// live writer -- `nativeStore()` already refuses writes on exactly
    /// this condition) that matters: without a pin, a concurrent
    /// same-process writer's own background-maintenance fold
    /// (`checkpointRedoLog`) is free to reclaim an overlay-only version
    /// this adapter's own open-time snapshot still needs, between `init`
    /// and whenever a caller actually reads -- a fully committed secret
    /// revision silently reading back as revision 0 instead of the value
    /// this handle observed when it opened (confirmed live: "lite secrets
    /// preserve index commits made during wrapping and reject stale
    /// read-only snapshots" racing the redo-log fold). Pinned once in
    /// `init`, for this adapter's whole lifetime, released once in
    /// `deinit`; `docs` is the caller's own, already-stably-addressed
    /// pointer (see this struct's own doc comment below), never this
    /// struct itself, so the pin's internal `*NativeFile` stays valid
    /// regardless of where this `Store` -- itself returned by value --
    /// ends up.
    read_view: ?native.ReadView = null,

    /// Both docs and provider must outlive this adapter and its borrowed interfaces.
    /// Keep the adapter at a stable address after obtaining source/nativeStore.
    pub fn init(allocator: Allocator, docs: *docstore.Store, scope: []const u8, provider: record.KeyProvider) !Store {
        try contract.validateName(scope);
        var result: Store = .{
            .allocator = allocator,
            .docs = docs,
            .scope = try allocator.dupe(u8, scope),
            .provider = provider,
            .prefix = namespace.* ++ digest(scope) ++ "/".*,
        };
        if (docs.read_only and !docs.file.externally_locked) {
            errdefer allocator.free(result.scope);
            result.read_view = try native.ReadView.open(&docs.file, docs.file.runtime());
        }
        return result;
    }

    pub fn deinit(self: *Store) void {
        if (self.read_view) |*view| view.release(self.docs.file.runtime());
        self.allocator.free(self.scope);
        self.* = undefined;
    }

    pub fn source(self: *Store) contract.Source {
        return .{ .ptr = self, .vtable = &.{ .resolve = resolve, .list_metadata = listMetadata, .refresh = refresh } };
    }

    /// Unsynced handles cannot promise durable mutation success.
    pub fn nativeStore(self: *Store) ?contract.NativeStore {
        if (self.docs.read_only or self.docs.file.syncsSkipped()) return null;
        return .{ .source = self.source(), .writer = .{ .ptr = self, .vtable = &.{ .put = put, .remove_override = removeOverride } } };
    }

    fn authorize(self: *Store, scope: []const u8) !void {
        if (!std.mem.eql(u8, self.scope, scope)) return error.Unauthorized;
    }

    // All catalog access and the uncertainty fence are protected by docs.mutex.
    fn head(self: *Store) !u64 {
        if (self.docs.file.checkpoint_publication_uncertain) self.docs.secret_store_uncertain = true;
        if (self.docs.secret_store_uncertain) return error.OutcomeUnknown;
        const bytes = try self.docs.file.getCatalogRecordAlloc(self.allocator, &(self.prefix ++ "head".*)) orelse return 0;
        defer self.allocator.free(bytes);
        if (bytes.len != 8) return error.CorruptInput;
        const revision = std.mem.readInt(u64, bytes[0..8], .little);
        if (revision == 0) return error.CorruptInput;
        return revision;
    }

    fn entryKey(self: *Store, key: []const u8) [namespace.len + 64 + 1 + 8 + 64]u8 {
        return self.prefix ++ "entries/".* ++ digest(key);
    }

    fn resolve(ptr: *anyopaque, alloc: Allocator, scope: []const u8, key: []const u8, options: contract.ReadOptions) !contract.Lookup {
        const self: *Store = @ptrCast(@alignCast(ptr));
        try self.authorize(scope);
        const snapshot = blk: {
            const io = self.docs.file.runtime();
            self.docs.generation_lock.lockSharedUncancelable(io);
            defer self.docs.generation_lock.unlockShared(io);
            self.docs.mutex.lock();
            defer self.docs.mutex.unlock();
            const revision = try self.head();
            if (revision < options.min_revision) return error.Unavailable;
            break :blk .{ .revision = revision, .bytes = try self.docs.file.getCatalogRecordAlloc(alloc, &self.entryKey(key)) };
        };
        const bytes = snapshot.bytes orelse return .{ .revision = snapshot.revision };
        defer alloc.free(bytes);
        const entry = try decodeEntry(bytes, snapshot.revision);
        if (!std.mem.eql(u8, key, entry.key)) return error.CorruptInput;
        const plaintext = try record.open(alloc, self.provider, .{ .scope = scope, .key = key, .revision = entry.revision }, entry.envelope);
        return .{ .revision = snapshot.revision, .value = .{ .revision = entry.revision, .secret = plaintext } };
    }

    fn listMetadata(ptr: *anyopaque, alloc: Allocator, scope: []const u8, options: contract.ReadOptions) !contract.Listing {
        const self: *Store = @ptrCast(@alignCast(ptr));
        try self.authorize(scope);
        const io = self.docs.file.runtime();
        self.docs.generation_lock.lockSharedUncancelable(io);
        defer self.docs.generation_lock.unlockShared(io);
        self.docs.mutex.lock();
        defer self.docs.mutex.unlock();
        const revision = try self.head();
        if (revision < options.min_revision) return error.Unavailable;
        const entry_prefix = self.prefix ++ "entries/".*;
        var rows = try self.docs.file.metadataCatalogCursor(self.docs.file.activeCheckpoint(), &entry_prefix);
        defer rows.deinit();
        var entries: std.ArrayList(contract.Metadata) = .empty;
        errdefer {
            for (entries.items) |entry| alloc.free(entry.key);
            entries.deinit(alloc);
        }
        while (try rows.nextRecordAlloc(alloc)) |row| {
            defer alloc.free(row.key);
            defer alloc.free(row.value);
            const entry = try decodeEntry(row.value, revision);
            if (!std.mem.eql(u8, row.key, &self.entryKey(entry.key))) return error.CorruptInput;
            const view = try record.decode(entry.envelope);
            if (!(contract.Identity{ .scope = scope, .key = entry.key, .revision = entry.revision }).eql(view.identity)) return error.CorruptInput;
            const key = try alloc.dupe(u8, entry.key);
            errdefer alloc.free(key);
            try entries.append(alloc, .{ .key = key, .revision = entry.revision });
        }
        stable_sort.sort(contract.Metadata, entries.items, {}, struct {
            fn less(_: void, a: contract.Metadata, b: contract.Metadata) bool {
                return std.mem.lessThan(u8, a.key, b.key);
            }
        }.less);
        return .{ .revision = revision, .entries = try entries.toOwnedSlice(alloc) };
    }

    fn refresh(ptr: *anyopaque, scope: []const u8) !contract.Health {
        const self: *Store = @ptrCast(@alignCast(ptr));
        try self.authorize(scope);
        const io = self.docs.file.runtime();
        self.docs.generation_lock.lockSharedUncancelable(io);
        defer self.docs.generation_lock.unlockShared(io);
        self.docs.mutex.lock();
        defer self.docs.mutex.unlock();
        return .{ .revision = try self.head() };
    }

    fn put(ptr: *anyopaque, scope: []const u8, key: []const u8, value: []const u8, expected: contract.ExpectedRevision) !contract.Mutation {
        const self: *Store = @ptrCast(@alignCast(ptr));
        return self.mutate(scope, key, value, expected);
    }

    fn removeOverride(ptr: *anyopaque, scope: []const u8, key: []const u8, expected: contract.ExpectedRevision) !contract.Mutation {
        const self: *Store = @ptrCast(@alignCast(ptr));
        return self.mutate(scope, key, null, expected);
    }

    fn mutate(self: *Store, scope: []const u8, key: []const u8, value: ?[]const u8, expected: contract.ExpectedRevision) !contract.Mutation {
        try self.authorize(scope);
        if (self.docs.read_only or self.docs.file.syncsSkipped()) return error.UnsupportedOperation;
        try self.docs.reserveWriterSlotYielding();
        defer self.docs.releaseWriterSlot();
        const entry_key = self.entryKey(key);
        const previous = blk: {
            self.docs.mutex.lock();
            defer self.docs.mutex.unlock();
            const revision = try self.head();
            const bytes = try self.docs.file.getCatalogRecordAlloc(self.allocator, &entry_key);
            defer if (bytes) |b| self.allocator.free(b);
            const entry = if (bytes) |b| try decodeEntry(b, revision) else null;
            if (entry) |e| if (!std.mem.eql(u8, e.key, key)) return error.CorruptInput;
            try expected.check(if (entry) |e| e.revision else null);
            if (value == null and entry == null) return .{ .revision = revision, .changed = false };
            break :blk revision;
        };
        const revision = std.math.add(u64, previous, 1) catch return error.Unavailable;
        // Retain the writer reservation, but do not block readers during key-provider I/O.
        const encoded = if (value) |plaintext| try record.seal(self.allocator, self.docs.file.runtime(), self.provider, .{ .scope = scope, .key = key, .revision = revision }, plaintext) else null;
        defer if (encoded) |bytes| self.allocator.free(bytes);
        const indexed = if (encoded) |bytes| try encodeEntry(self.allocator, key, revision, bytes) else null;
        defer if (indexed) |bytes| self.allocator.free(bytes);
        var head_bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &head_bytes, revision, .little);
        const Request = struct {
            store: *Store,
            previous: u64,
            mutations: []const native.CatalogMutation,
            fn apply(context: *anyopaque, file: *native.NativeFile) !void {
                const request: *@This() = @ptrCast(@alignCast(context));
                // Index writers can publish during wrapping. Recheck under
                // the owner fence and publish the entry/head atomically.
                if (try request.store.head() != request.previous) return error.Conflict;
                try file.putCatalogBatch(request.mutations);
            }
        };
        var request = Request{ .store = self, .previous = previous, .mutations = &.{
            .{ .key = &entry_key, .value = indexed orelse "", .is_delete = value == null },
            .{ .key = &(self.prefix ++ "head".*), .value = &head_bytes },
        } };
        self.docs.submitMutation(&request, Request.apply) catch |err| {
            self.docs.mutex.lock();
            defer self.docs.mutex.unlock();
            if (self.docs.file.checkpoint_publication_uncertain or err == error.OutcomeUnknown) {
                self.docs.secret_store_uncertain = true;
                return error.OutcomeUnknown;
            }
            return err;
        };
        return .{ .revision = revision };
    }
};

fn digest(bytes: []const u8) [64]u8 {
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    return std.fmt.bytesToHex(hash, .lower);
}

const Entry = struct { revision: u64, key: []const u8, envelope: []const u8 };

fn decodeEntry(bytes: []const u8, head: u64) !Entry {
    if (bytes.len < 10 or bytes.len > 10 + contract.max_identity_bytes + record.max_record_bytes) return error.CorruptInput;
    const revision = std.mem.readInt(u64, bytes[0..8], .little);
    const key_len = std.mem.readInt(u16, bytes[8..10], .little);
    if (revision == 0 or revision > head or key_len > bytes.len - 10) return error.CorruptInput;
    const key = bytes[10..][0..key_len];
    contract.validateName(key) catch return error.CorruptInput;
    return .{ .revision = revision, .key = key, .envelope = bytes[10 + key_len ..] };
}

fn encodeEntry(alloc: Allocator, key: []const u8, revision: u64, envelope: []const u8) ![]u8 {
    const bytes = try alloc.alloc(u8, 10 + key.len + envelope.len);
    std.mem.writeInt(u64, bytes[0..8], revision, .little);
    std.mem.writeInt(u16, bytes[8..10], @intCast(key.len), .little);
    @memcpy(bytes[10..][0..key.len], key);
    @memcpy(bytes[10 + key.len ..], envelope);
    return bytes;
}

const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const DataKey = record.DataKey;
const Identity = record.Identity;
const KeyProvider = record.KeyProvider;
const WrappedKey = record.WrappedKey;
const TestProvider = struct {
    key: DataKey = @as([32]u8, @splat(7)),
    unavailable: bool = false,
    unwrap_calls: usize = 0,
    index_docs: ?*docstore.Store = null,
    fn provider(self: *@This()) KeyProvider {
        return .{ .ptr = self, .vtable = &.{ .wrap = wrap, .unwrap = unwrap } };
    }
    fn wrap(ptr: *anyopaque, alloc: std.mem.Allocator, identity: Identity, key: *const DataKey) !WrappedKey {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.unavailable) return error.Unavailable;
        if (self.index_docs) |docs| {
            docs.mutex.lock();
            defer docs.mutex.unlock();
            try docs.file.putIndexCatalogRecord("index/progress", "wrapped");
        }
        const id = try alloc.dupe(u8, "test-key-1");
        errdefer alloc.free(id);
        const bytes = try alloc.alloc(u8, 24 + 32 + 16);
        errdefer alloc.free(bytes);
        try std.Options.debug_io.randomSecure(bytes[0..24]);
        var tag: [16]u8 = undefined;
        Aead.encrypt(bytes[24..56], &tag, key, identity.scope, bytes[0..24].*, self.key);
        @memcpy(bytes[56..72], &tag);
        return .{ .key_id = id, .bytes = bytes };
    }
    fn unwrap(ptr: *anyopaque, identity: Identity, key_id: []const u8, bytes: []const u8, key: *DataKey) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.unwrap_calls += 1;
        if (self.unavailable) return error.Unavailable;
        if (!std.mem.eql(u8, key_id, "test-key-1") or bytes.len != 72) return error.CorruptInput;
        Aead.decrypt(key, bytes[24..56], bytes[56..72].*, identity.scope, bytes[0..24].*, self.key) catch return error.CorruptInput;
    }
};

fn testPath(alloc: Allocator, tmp: std.testing.TmpDir) ![]u8 {
    return std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/secrets.aflite", .{tmp.sub_path});
}

fn expectValue(store: *Store, key: []const u8, expected: []const u8, revision: u64) !void {
    var value = try store.source().resolve(std.testing.allocator, store.scope, key, .{});
    defer value.deinit(std.testing.allocator);
    try std.testing.expectEqual(revision, value.value.?.revision);
    try std.testing.expectEqualSlices(u8, expected, value.value.?.secret.bytes);
}

test "lite secrets admission failure rolls back without fencing readers" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp);
    defer a.free(path);
    // §9.7a: redo-log is on by default now, and `createWithOptions`
    // reserves its log capacity (floored at 64 KiB for a budget this
    // tight) out of the same `max_storage_bytes` admission check that
    // guards store creation itself -- the bare `minimumOwnerStorageBytes`
    // this test wants for its *write* budget leaves no room for that
    // reservation and makes creation itself fail with
    // `LiteStorageBudgetExceeded`, before ever reaching the admission
    // failure this test exists to exercise. Create unbounded (so the
    // default-sized log reserves freely) and apply the tight budget
    // afterward, exactly like this test already does at the end to lift
    // it again -- `refreshAdmissionAssumeLocked` reads
    // `maintenance_policy.options.max_storage_bytes` on every commit, not
    // just at creation.
    var docs = try docstore.Store.createWithOptions(a, path, .{ .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    docs.maintenance_policy.options.max_storage_bytes = native.NativeFile.minimumOwnerStorageBytes(true);
    var provider = TestProvider{};
    var secrets = try Store.init(a, &docs, "scope", provider.provider());
    defer secrets.deinit();
    const value: [8192]u8 = @splat('s');
    const before = docs.file.activeCheckpoint();
    const before_size = (try docs.file.file.stat(std.testing.io)).size;
    try std.testing.expectError(error.LiteStorageBudgetExceeded, secrets.nativeStore().?.writer.put("scope", "key", &value, .absent));
    try std.testing.expectEqualDeep(before, docs.file.activeCheckpoint());
    try std.testing.expectEqual(before_size, (try docs.file.file.stat(std.testing.io)).size);
    try std.testing.expect(!docs.secret_store_uncertain);
    try std.testing.expectEqual(@as(u64, 0), (try secrets.source().refresh("scope")).revision);
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
    docs.maintenance_policy.options.max_storage_bytes = 0;
    _ = try secrets.nativeStore().?.writer.put("scope", "key", &value, .absent);
    try expectValue(&secrets, "key", &value, 1);
}

test "lite secrets embedding host retains live resolver through rotation snapshot and reopen" {
    const alloc = std.testing.allocator;
    const Handle = @import("backend.zig").Handle;
    const resolver = @import("../../common/secrets.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    const snapshot_path = try std.fmt.allocPrint(alloc, "{s}.backup.aflite", .{path});
    defer alloc.free(snapshot_path);
    var keys = TestProvider{};
    var reference = (try resolver.SecretValue.initConfig(alloc, "${secret:provider.api_key}")).?;
    defer reference.deinit(alloc);
    {
        var handle = try Handle.create(alloc, path, true);
        defer handle.deinit();
        var native_store = try handle.secretStore(alloc, "host-scope", keys.provider());
        defer native_store.deinit();
        var facade = try resolver.FileStore.initConfiguredWithIo(alloc, std.testing.io, .{
            // Embedding hosts supply the native capability directly.
            .native = .{ .backend = .distributed, .scope = "host-scope", .keyring_path = "host-provider" },
            .environment = false,
        });
        defer facade.deinit();
        const native_handle = native_store.nativeStore().?;
        facade.attachNative(native_handle.source, native_handle.writer);
        for ([_][]const u8{ "initial-host-credential", "rotated-host-credential" }) |expected| {
            var metadata = try facade.put(alloc, "provider.api_key", expected);
            defer metadata.deinit(alloc);
            const actual = (try reference.resolveOwned(alloc, &facade)).?;
            defer alloc.free(actual);
            try std.testing.expectEqualStrings(expected, actual);
        }
        keys.unavailable = true;
        try std.testing.expectError(error.Unavailable, reference.resolveOwned(alloc, &facade));
        keys.unavailable = false;
        _ = try handle.copyStableSnapshot(snapshot_path, false);
    }
    for ([_][]const u8{ path, snapshot_path }) |reopen_path| {
        var reopened = try Handle.open(alloc, reopen_path, .{ .read_only = true });
        defer reopened.deinit();
        var native_store = try reopened.secretStore(alloc, "host-scope", keys.provider());
        defer native_store.deinit();
        try std.testing.expect(native_store.nativeStore() == null);
        var facade = try resolver.FileStore.initConfiguredWithIo(alloc, std.testing.io, .{
            .native = .{ .backend = .distributed, .scope = "host-scope", .keyring_path = "host-provider" },
            .environment = false,
        });
        defer facade.deinit();
        facade.attachNative(native_store.source(), null);
        const actual = (try reference.resolveOwned(alloc, &facade)).?;
        defer alloc.free(actual);
        try std.testing.expectEqualStrings("rotated-host-credential", actual);
        try std.testing.expectError(error.WriteUnavailable, facade.put(alloc, "provider.api_key", "denied"));
        const raw = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, reopen_path, alloc, .limited(16 * 1024 * 1024));
        defer alloc.free(raw);
        try std.testing.expect(std.mem.indexOf(u8, raw, "rotated-host-credential") == null);
    }
}

test "lite secrets persist encrypted scoped values alongside documents through vacuum and reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    const snapshot_path = try std.fmt.allocPrint(alloc, "{s}.snapshot.aflite", .{path});
    defer alloc.free(snapshot_path);
    var provider = TestProvider{};
    const large = try alloc.alloc(u8, 16384);
    defer alloc.free(large);
    @memset(large, 0xad);
    {
        var handle = try @import("backend.zig").Handle.create(alloc, path, true);
        defer handle.deinit();
        var store = try handle.secretStore(alloc, "tenant/a", provider.provider());
        defer store.deinit();
        var other = try handle.secretStore(alloc, "tenant/b", provider.provider());
        defer other.deinit();
        const writer = store.nativeStore().?.writer;
        _ = try writer.put(store.scope, "token", "unique-secret-plaintext-that-must-not-persist", .absent);
        _ = try writer.put(store.scope, "empty", "", .absent);
        _ = try writer.put(store.scope, "large", large, .absent);
        _ = try other.nativeStore().?.writer.put(other.scope, "token", "other-tenant", .absent);
        try std.testing.expectError(error.Unauthorized, store.source().resolve(alloc, other.scope, "token", .{}));
        try std.testing.expectError(error.Unauthorized, writer.put(other.scope, "token", "bad", .any));
        var runtime = try handle.native_docstore.?.runtimeStore(alloc);
        defer runtime.deinit();
        var batch = try runtime.beginBatch();
        try batch.put("token", "ordinary document");
        try batch.commit();
        _ = try handle.native_docstore.?.vacuum();
        _ = try handle.copyStableSnapshot(snapshot_path, false);
        try expectValue(&other, "token", "other-tenant", 1);
        const raw = try std.Io.Dir.cwd().readFileAlloc(std.Options.debug_io, path, alloc, .limited(16 * 1024 * 1024));
        defer alloc.free(raw);
        try std.testing.expect(std.mem.indexOf(u8, raw, "unique-secret-plaintext-that-must-not-persist") == null);
        try std.testing.expect(std.mem.indexOf(u8, raw, large) == null);
    }
    {
        var snapshot = try docstore.Store.open(alloc, snapshot_path, true);
        defer snapshot.close();
        var secrets = try Store.init(alloc, &snapshot, "tenant/a", provider.provider());
        defer secrets.deinit();
        try expectValue(&secrets, "large", large, 3);
    }
    var docs = try docstore.Store.open(alloc, path, true);
    defer docs.close();
    var fresh_provider = TestProvider{};
    var store = try Store.init(alloc, &docs, "tenant/a", fresh_provider.provider());
    defer store.deinit();
    try std.testing.expect(store.nativeStore() == null);
    try expectValue(&store, "token", "unique-secret-plaintext-that-must-not-persist", 1);
    try expectValue(&store, "empty", "", 2);
    try expectValue(&store, "large", large, 3);
    var listing = try store.source().listMetadata(alloc, store.scope, .{ .min_revision = 3 });
    defer listing.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), listing.entries.len);
    try std.testing.expectEqualStrings("empty", listing.entries[0].key);
    var runtime = try docs.runtimeStore(alloc);
    defer runtime.deinit();
    var read = try runtime.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings("ordinary document", try read.get("token"));
    try std.testing.expectError(error.NotFound, read.get("large"));
}

test "lite secrets CAS deletion recreation freshness and provider failure" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    var provider = TestProvider{};
    {
        var docs = try docstore.Store.create(alloc, path, true);
        defer docs.close();
        var store = try Store.init(alloc, &docs, "scope", provider.provider());
        defer store.deinit();
        const writer = store.nativeStore().?.writer;
        try std.testing.expect(!(try writer.removeOverride("scope", "key", .any)).changed);
        try std.testing.expectEqual(@as(u64, 1), (try writer.put("scope", "key", "one", .absent)).revision);
        try std.testing.expectError(error.Conflict, writer.put("scope", "key", "bad", .absent));
        try std.testing.expectError(error.Conflict, writer.removeOverride("scope", "key", .{ .exact = 2 }));
        provider.unavailable = true;
        try std.testing.expectError(error.Unavailable, writer.put("scope", "key", "bad", .{ .exact = 1 }));
        try std.testing.expectError(error.Unavailable, store.source().resolve(alloc, "scope", "key", .{}));
        // Metadata does not require unwrapping a key or returning any value.
        var listing = try store.source().listMetadata(alloc, "scope", .{});
        defer listing.deinit(alloc);
        try std.testing.expectEqual(@as(u64, 1), listing.revision);
        provider.unavailable = false;
        try std.testing.expectEqual(@as(u64, 2), (try writer.removeOverride("scope", "key", .{ .exact = 1 })).revision);
        try std.testing.expectError(error.Unavailable, store.source().resolve(alloc, "scope", "missing", .{ .min_revision = 3 }));
        try std.testing.expectError(error.Unavailable, store.source().listMetadata(alloc, "scope", .{ .min_revision = 3 }));
    }
    var docs = try docstore.Store.open(alloc, path, false);
    defer docs.close();
    var store = try Store.init(alloc, &docs, "scope", provider.provider());
    defer store.deinit();
    var missing = try store.source().resolve(alloc, "scope", "key", .{ .min_revision = 2 });
    defer missing.deinit(alloc);
    try std.testing.expect(missing.value == null);
    try std.testing.expectEqual(@as(u64, 2), missing.revision);
    try std.testing.expectEqual(@as(u64, 3), (try store.nativeStore().?.writer.put("scope", "key", "new\x00\xff", .absent)).revision);
    try std.testing.expectError(error.Conflict, store.nativeStore().?.writer.put("scope", "key", "stale", .{ .exact = 1 }));
    try expectValue(&store, "key", "new\x00\xff", 3);
    provider.key[0] ^= 1;
    try std.testing.expectError(error.CorruptInput, store.source().resolve(alloc, "scope", "key", .{}));
}

test "lite secrets unsynced and read-only handles reject writes even with forged writer" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    var provider = TestProvider{};
    {
        var docs = try docstore.Store.createWithOptions(alloc, path, .{ .exclusive = true, .no_sync = true });
        defer docs.close();
        var store = try Store.init(alloc, &docs, "scope", provider.provider());
        defer store.deinit();
        try std.testing.expect(store.nativeStore() == null);
        try std.testing.expectError(error.UnsupportedOperation, Store.put(&store, "scope", "key", "value", .any));
    }
    var docs = try docstore.Store.open(alloc, path, true);
    defer docs.close();
    var store = try Store.init(alloc, &docs, "scope", provider.provider());
    defer store.deinit();
    try std.testing.expect(store.nativeStore() == null);
    try std.testing.expectError(error.UnsupportedOperation, Store.removeOverride(&store, "scope", "key", .any));
}

test "lite secrets competing adapters serialize conditional writers" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    var docs = try docstore.Store.create(alloc, path, true);
    defer docs.close();
    var provider = TestProvider{};
    var first = try Store.init(alloc, &docs, "scope", provider.provider());
    defer first.deinit();
    var second = try Store.init(alloc, &docs, "scope", provider.provider());
    defer second.deinit();
    _ = try first.nativeStore().?.writer.put("scope", "key", "initial", .absent);
    const Worker = struct {
        store: *Store,
        result: anyerror!contract.Mutation = error.Unavailable,
        fn run(self: *@This()) void {
            self.result = self.store.nativeStore().?.writer.put("scope", "key", "winner", .{ .exact = 1 });
        }
    };
    var a = Worker{ .store = &first };
    var b = Worker{ .store = &second };
    const thread_a = try std.Thread.spawn(.{}, Worker.run, .{&a});
    const thread_b = std.Thread.spawn(.{}, Worker.run, .{&b}) catch |err| {
        thread_a.join();
        return err;
    };
    thread_a.join();
    thread_b.join();
    var successes: usize = 0;
    for ([_]anyerror!contract.Mutation{ a.result, b.result }) |result| {
        if (result) |mutation| {
            successes += 1;
            try std.testing.expectEqual(@as(u64, 2), mutation.revision);
        } else |err| try std.testing.expectEqual(error.Conflict, err);
    }
    try std.testing.expectEqual(@as(usize, 1), successes);
    try expectValue(&first, "key", "winner", 2);
}

test "lite secrets reject tampering mismatched indexes and revision exhaustion" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    var docs = try docstore.Store.create(alloc, path, true);
    defer docs.close();
    var provider = TestProvider{};
    var store = try Store.init(alloc, &docs, "scope", provider.provider());
    defer store.deinit();
    _ = try store.nativeStore().?.writer.put("scope", "key", "value", .absent);
    // §9.3a: the put above lands only in the redo-log overlay (committed,
    // not yet checkpointed); every read already prefers the overlay over
    // the physical tree. The tampering below goes in through
    // `putCatalogRecord`'s bare-commit path, which writes the real tree
    // directly and never diverts (`publishBareCommit`'s own doc comment:
    // "a bare commit never diverts... so it always logs its own
    // ride-along record... regardless"), so without folding first the
    // tamper lands somewhere no read path this test exercises would ever
    // see -- the clean overlay entry keeps winning and the corruption is
    // silently invisible. Fold once so the key's only copy is the
    // physical tree record the bare-commit tampering below actually
    // reaches, matching what on-disk tampering means for a real file.
    try docs.file.checkpointRedoLog();
    const key = store.entryKey("key");
    const bytes = (try docs.file.getCatalogRecordAlloc(alloc, &key)).?;
    defer alloc.free(bytes);
    bytes[bytes.len - 1] ^= 1;
    try docs.file.putCatalogRecord(&key, bytes);
    try std.testing.expectError(error.CorruptInput, store.source().resolve(alloc, "scope", "key", .{}));
    std.mem.writeInt(u64, bytes[0..8], 2, .little);
    try docs.file.putCatalogRecord(&key, bytes);
    try std.testing.expectError(error.CorruptInput, store.source().listMetadata(alloc, "scope", .{}));
    var max: [8]u8 = undefined;
    std.mem.writeInt(u64, &max, std.math.maxInt(u64), .little);
    try docs.file.putCatalogRecord(&(store.prefix ++ "head".*), &max);
    try std.testing.expectError(error.Unavailable, store.nativeStore().?.writer.put("scope", "new", "bad", .absent));
}

const SyncFault = struct {
    var remaining: usize = 0;
    fn fileSync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
        if (remaining != 0) {
            remaining -= 1;
            if (remaining == 0) return error.InputOutput;
        }
        return std.Options.debug_io.vtable.fileSync(userdata, file);
    }
};

test "lite secrets publication errors distinguish rollback from uncertain outcomes" {
    const alloc = std.testing.allocator;
    var vtable = std.Options.debug_io.vtable.*;
    vtable.fileSync = SyncFault.fileSync;
    const io = std.Io{ .userdata = std.Options.debug_io.userdata, .vtable = &vtable };
    // A small durable commit now costs exactly one `syncData` (WS1's
    // single-fsync commit): the manifest page and the slot are written
    // together, so there is only one sync point left to fail, and it
    // always leaves durability unknown -- `checkpoint_publication_uncertain`
    // is set before that write, so failing it is never a plain, cleanly
    // rolled-back I/O error.
    for (1..3) |scenario| {
        const removing = scenario > 1;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try testPath(alloc, tmp);
        defer alloc.free(path);
        var provider = TestProvider{};
        {
            var docs = try docstore.Store.createWithOptions(alloc, path, .{ .exclusive = true, .io = io });
            defer docs.close();
            docs.maintenance_start_suppressed = true;
            var store = try Store.init(alloc, &docs, "scope", provider.provider());
            defer store.deinit();
            var other = try Store.init(alloc, &docs, "scope", provider.provider());
            defer other.deinit();
            _ = try store.nativeStore().?.writer.put("scope", "key", "before", .absent);
            SyncFault.remaining = 1;
            defer SyncFault.remaining = 0;
            const writer = store.nativeStore().?.writer;
            const mutation = if (removing) writer.removeOverride("scope", "key", .{ .exact = 1 }) else writer.put("scope", "key", "after", .{ .exact = 1 });
            try std.testing.expectError(error.OutcomeUnknown, mutation);
            try std.testing.expectEqual(@as(usize, 0), SyncFault.remaining);
            try std.testing.expectError(error.OutcomeUnknown, other.source().resolve(alloc, "scope", "key", .{}));
            try std.testing.expectError(error.OutcomeUnknown, other.source().listMetadata(alloc, "scope", .{}));
            try std.testing.expectError(error.OutcomeUnknown, other.source().refresh("scope"));
            try std.testing.expectError(error.OutcomeUnknown, other.nativeStore().?.writer.removeOverride("scope", "key", .any));
        }
        var docs = try docstore.Store.open(alloc, path, false);
        defer docs.close();
        var store = try Store.init(alloc, &docs, "scope", provider.provider());
        defer store.deinit();
        var result = try store.source().resolve(alloc, "scope", "key", .{});
        defer result.deinit(alloc);
        try std.testing.expect(result.revision == 1 or result.revision == 2);
        if (removing and result.revision == 2) {
            try std.testing.expect(result.value == null);
        } else {
            try std.testing.expectEqual(result.revision, result.value.?.revision);
            try std.testing.expectEqualStrings(if (result.revision == 1) "before" else "after", result.value.?.secret.bytes);
        }
    }
}

test "lite secrets preserve index commits made during wrapping and reject stale read-only snapshots" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    var docs = try docstore.Store.create(alloc, path, true);
    defer docs.close();
    var provider = TestProvider{ .index_docs = &docs };
    var store = try Store.init(alloc, &docs, "scope", provider.provider());
    defer store.deinit();
    _ = try store.nativeStore().?.writer.put("scope", "key", "one", .absent);
    var readonly = try docstore.Store.open(alloc, path, true);
    defer readonly.close();
    var reader = try Store.init(alloc, &readonly, "scope", provider.provider());
    defer reader.deinit();
    _ = try store.nativeStore().?.writer.put("scope", "key", "two", .{ .exact = 1 });
    try expectValue(&store, "key", "two", 2);
    try std.testing.expectEqual(@as(u64, 1), (try reader.source().refresh("scope")).revision);
    try std.testing.expectError(error.Unavailable, reader.source().resolve(alloc, "scope", "key", .{ .min_revision = 2 }));
    const index = (try docs.file.getIndexCatalogRecordAlloc(alloc, "index/progress")).?;
    defer alloc.free(index);
    try std.testing.expectEqualStrings("wrapped", index);
}

test "lite secrets portable import rejects live secrets and retained scope revisions" {
    const alloc = std.testing.allocator;
    const LiteDb = @import("connection.zig").Connection;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    const target_path = try std.fmt.allocPrint(alloc, "{s}.target.aflite", .{path});
    defer alloc.free(target_path);
    var source = try LiteDb.create(alloc, path, true);
    defer source.close();
    try source.db.batch(.{ .writes = &.{.{ .key = "document", .value = "{}" }} });
    var portable: std.ArrayList(u8) = .empty;
    defer portable.deinit(alloc);
    try @import("../portable_backup.zig").exportPortable(alloc, source.db.core.store, &portable);
    var target = try LiteDb.create(alloc, target_path, true);
    defer target.close();
    var provider = TestProvider{};
    var store = try target.backend.secretStore(alloc, "scope", provider.provider());
    defer store.deinit();
    _ = try store.nativeStore().?.writer.put("scope", "key", "credential", .absent);
    try std.testing.expect(try target.db.isPortableImportTargetEmpty(alloc));
    try std.testing.expectError(error.LiteImportTargetNotEmpty, @import("antfly_server_test_sources").local_test_sources.storage_lite_restore_staging.importPortableIntoLiteDb(alloc, &target.db, &target.backend, portable.items));
    var value = try store.source().resolve(alloc, "scope", "key", .{});
    defer value.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 1), value.revision);
    try std.testing.expect(value.value != null);
    _ = try store.nativeStore().?.writer.removeOverride("scope", "key", .{ .exact = 1 });
    // A head with no live entries is still durable state and must not reset.
    try std.testing.expectError(error.LiteImportTargetNotEmpty, @import("antfly_server_test_sources").local_test_sources.storage_lite_restore_staging.importPortableIntoLiteDb(alloc, &target.db, &target.backend, portable.items));
    try std.testing.expectEqual(@as(u64, 2), (try store.source().refresh("scope")).revision);
    try std.testing.expectEqual(@as(u64, 3), (try store.nativeStore().?.writer.put("scope", "key", "recreated", .absent)).revision);
    try expectValue(&store, "key", "recreated", 3);
}

test "lite secret metadata listing seeks its scope without loading unrelated catalogs" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp);
    defer alloc.free(path);
    var docs = try docstore.Store.create(alloc, path, true);
    defer docs.close();
    // This file-wide counter includes background retirement reads. Keep the
    // foreground seek bound independent of maintenance scheduling.
    docs.maintenance_start_suppressed = true;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const mutations = try arena.allocator().alloc(native.CatalogMutation, 2048);
    for (mutations, 0..) |*mutation, i| mutation.* = .{
        .key = try std.fmt.allocPrint(arena.allocator(), "unrelated-{d:0>6}", .{i}),
        .value = "unrelated-metadata-value",
    };
    try docs.file.putCatalogBatch(mutations);
    var provider = TestProvider{};
    var store = try Store.init(alloc, &docs, "scope", provider.provider());
    defer store.deinit();
    _ = try store.nativeStore().?.writer.put("scope", "token", "secret", .absent);
    const before = docs.file.test_page_reads.load(.monotonic);
    try std.testing.expect(try docs.file.hasSecretState());
    var listing = try store.source().listMetadata(alloc, "scope", .{});
    defer listing.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), listing.entries.len);
    try std.testing.expectEqualStrings("token", listing.entries[0].key);
    const foreground_reads = docs.file.test_page_reads.load(.monotonic) - before;
    std.debug.print("LITE_SECRET_SCOPE_READS unrelated=2048 foreground_reads={d}\n", .{foreground_reads});
    try std.testing.expect(foreground_reads <= 24);
}
