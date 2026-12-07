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

//! A single Lite document table with one managed string field. The file-key
//! purpose fences every ordinary SQL, document, index, and backup opener. The
//! private value is a ciphertext in the same DB.batch as the public document.
const std = @import("std");
const db = @import("connection.zig");
const record = @import("../../common/secret_record.zig");
const contract = @import("../../common/secret_contract.zig");
pub const principal_authority = @import("../../usermgr/row_policy_authority.zig");
pub const Keyring = @import("../../common/secret_keyring.zig").Keyring;
const roles = principal_authority;
const fs = @import("antfly_runtime_fs").fs_paths;
const A = std.mem.Allocator;
const Cipher = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const Sha = std.crypto.hash.sha2.Sha256;
const nonce_len = Cipher.nonce_length;
const field_overhead = nonce_len + Cipher.tag_length;
const max_document = 256 * 1024;
const max_string = 64 * 1024;
const envelope_prefix = "AFPV1.";
const key_record = "\x00antfly/protected-document/field-key/v1";

/// Immutable enrollment; changing its meaning requires an explicit migration.
pub const Policy = struct {
    id: [16]u8,
    database: []const u8,
    table: []const u8,
    table_id: u64,
    field: []const u8,
    generation: u64,
    catalog_epoch: u64,
    read_role: []const u8,
    write_role: []const u8,
    decrypt_role: []const u8,

    fn validate(p: Policy) !void {
        if (std.mem.allEqual(u8, &p.id, 0) or p.table_id == 0 or p.generation == 0 or p.catalog_epoch == 0) return error.InvalidProtectedFieldPolicy;
        inline for (.{ p.database, p.table, p.field, p.read_role, p.write_role, p.decrypt_role }) |name| {
            if (name.len == 0 or name.len > roles.maximum_name_bytes) return error.InvalidProtectedFieldPolicy;
            try contract.validateName(name);
        }
        if (std.ascii.eqlIgnoreCase(p.read_role, p.decrypt_role) or std.ascii.eqlIgnoreCase(p.decrypt_role, "PUBLIC") or !validField(p.field)) return error.InvalidProtectedFieldPolicy;
    }

    /// Use this scope when the authenticated user manager signs a statement.
    pub fn principalScope(p: Policy, access: roles.Access) roles.Scope {
        return .{ .database = p.database, .table = p.table, .table_id = p.table_id, .policy_generation = p.generation, .catalog_epoch = p.catalog_epoch, .access = access };
    }
};

/// The host owns the providers and live principal revision for the handle's
/// lifetime. The signing secret and immutable policy are copied at open.
pub const Config = struct {
    policy: Policy,
    issuer: []const u8,
    signing_secret: []const u8,
    auth_revision: *const std.atomic.Value(u64),
    file_keys: record.KeyProvider,
    field_keys: ?record.KeyProvider,
};

const FileKeys = struct {
    provider: record.KeyProvider,
    alloc: A,
    io: std.Io,
    binding: [32]u8,

    fn expected(self: *FileKeys, id: record.Identity, buffer: []u8) !record.Identity {
        if (!std.mem.eql(u8, id.scope, "antfly/lite-file-key/v1") or id.revision != 1 or id.key.len != 32) return error.InvalidProtectedFieldPolicy;
        return .{ .scope = "antfly/lite/protected-document-file/v1", .key = try std.fmt.bufPrint(buffer, "{x}/{s}", .{ &self.binding, id.key }), .revision = 1 };
    }

    fn wrap(ptr: *anyopaque, a: A, id: record.Identity, key: *const record.DataKey) !record.WrappedKey {
        const self: *FileKeys = @ptrCast(@alignCast(ptr));
        var buf: [97]u8 = undefined;
        const encoded = try record.seal(a, self.io, self.provider, try self.expected(id, &buf), key);
        errdefer a.free(encoded);
        return .{ .key_id = try std.fmt.allocPrint(a, "protected-document/{x}", .{&self.binding}), .bytes = encoded };
    }

    fn unwrap(ptr: *anyopaque, id: record.Identity, key_id: []const u8, wrapped: []const u8, key: *record.DataKey) !void {
        const self: *FileKeys = @ptrCast(@alignCast(ptr));
        var buf: [97]u8 = undefined;
        var id_buf: [96]u8 = undefined;
        const expected_id = try std.fmt.bufPrint(&id_buf, "protected-document/{x}", .{&self.binding});
        if (!std.mem.eql(u8, key_id, expected_id)) return error.InvalidProtectedFieldPolicy;
        var opened = try record.open(self.alloc, self.provider, try self.expected(id, &buf), wrapped);
        defer opened.deinit(self.alloc);
        if (opened.bytes.len != key.len) return error.CorruptInput;
        key.* = opened.bytes[0..32].*;
    }

    fn scoped(self: *FileKeys) record.KeyProvider {
        return .{ .ptr = self, .vtable = &.{ .wrap = wrap, .unwrap = unwrap } };
    }
};

const State = struct {
    alloc: A,
    io: std.Io,
    arena: std.heap.ArenaAllocator,
    config: Config,
    file_keys: FileKeys,
    connection: db.Connection = undefined,
    field_id: [64]u8 = undefined,
    wrapped: []u8 = undefined,
    mutex: std.Io.Mutex = .init,
    field_key: ?record.DataKey = null,

    fn allocate(a: A, io: std.Io, cfg: Config) !*State {
        try cfg.policy.validate();
        if (cfg.signing_secret.len < 32 or cfg.issuer.len == 0 or cfg.auth_revision.load(.acquire) == 0) return error.InvalidProtectedFieldPolicy;
        const state = try a.create(State);
        errdefer a.destroy(state);
        state.* = .{ .alloc = a, .io = io, .arena = .init(a), .config = cfg, .file_keys = .{ .provider = cfg.file_keys, .alloc = a, .io = io, .binding = undefined } };
        errdefer state.arena.deinit();
        const scratch = state.arena.allocator();
        const description = try std.json.Stringify.valueAlloc(scratch, cfg.policy, .{});
        state.config.policy = try std.json.parseFromSliceLeaky(Policy, scratch, description, .{ .allocate = .alloc_always });
        state.config.issuer = try scratch.dupe(u8, cfg.issuer);
        var hash = Sha.init(.{});
        hash.update("antfly/protected-document-policy/v1\x00");
        hash.update(description);
        hash.update(state.config.issuer);
        state.file_keys.binding = hash.finalResult();
        state.config.signing_secret = try scratch.dupe(u8, cfg.signing_secret);
        return state;
    }

    fn destroy(self: *State) void {
        if (self.field_key) |*key| std.crypto.secureZero(u8, key);
        std.crypto.secureZero(u8, @constCast(self.config.signing_secret));
        self.arena.deinit();
        self.alloc.destroy(self);
    }

    fn setFileIdentity(self: *State) !void {
        const cipher = self.connection.backend.native_docstore.?.file.page_cipher orelse return error.InvalidProtectedFieldPolicy;
        var hash = Sha.init(.{});
        hash.update("antfly/protected-document/field-key/v1\x00");
        hash.update(&self.file_keys.binding);
        hash.update(&cipher.file_id);
        self.field_id = std.fmt.bytesToHex(hash.finalResult(), .lower);
    }

    fn keyIdentity(self: *State) record.Identity {
        return .{ .scope = "antfly/protected-document/field-key/v1", .key = &self.field_id, .revision = 1 };
    }

    fn authorized(self: *State, token: []const u8, access: roles.Access, decrypt: bool) !void {
        const p = self.config.policy;
        const now = @divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s);
        var proof = try roles.verify(self.alloc, self.config.signing_secret, self.config.issuer, p.principalScope(access), @intCast(now), token);
        defer proof.deinit();
        const user = proof.value;
        if (user.purpose != .ordinary or user.policy_principal != null or user.setting_principal != null or user.auth_revision != self.config.auth_revision.load(.acquire))
            return error.Forbidden;
        if (!hasRole(user.roles, if (access == .write) p.write_role else p.read_role) or (decrypt and !hasRole(user.roles, p.decrypt_role))) return error.Forbidden;
    }

    fn secret(self: *State) !*const record.DataKey {
        const provider = self.config.field_keys orelse return error.ProtectedFieldKeyRequired;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.field_key == null) {
            var value = try record.open(self.alloc, provider, self.keyIdentity(), self.wrapped);
            defer value.deinit(self.alloc);
            if (value.bytes.len != 32) return error.CorruptInput;
            self.field_key = value.bytes[0..32].*;
        }
        return &self.field_key.?;
    }

    fn associated(self: *State, row: []const u8) [32]u8 {
        var hash = Sha.init(.{});
        hash.update("antfly/protected-document/string/v1\x00");
        hash.update(&self.field_id);
        hash.update(row);
        return hash.finalResult();
    }

    fn seal(self: *State, a: A, row: []const u8, string: []const u8) ![]u8 {
        if (string.len > max_string) return error.ProtectedFieldTooLarge;
        const sealed = try a.alloc(u8, field_overhead + string.len);
        defer a.free(sealed);
        const nonce = sealed[0..nonce_len];
        try self.io.randomSecure(nonce);
        Cipher.encrypt(sealed[field_overhead..], sealed[nonce_len..field_overhead], string, &self.associated(row), nonce.*, (try self.secret()).*);
        const result = try a.alloc(u8, envelope_prefix.len + std.base64.standard.Encoder.calcSize(sealed.len));
        @memcpy(result[0..envelope_prefix.len], envelope_prefix);
        _ = std.base64.standard.Encoder.encode(result[envelope_prefix.len..], sealed);
        return result;
    }

    fn unseal(self: *State, a: A, row: []const u8, encoded: []const u8) !record.SecretBytes {
        if (!std.mem.startsWith(u8, encoded, envelope_prefix)) return error.CorruptInput;
        const input = encoded[envelope_prefix.len..];
        const n = try std.base64.standard.Decoder.calcSizeForSlice(input);
        if (n < field_overhead or n - field_overhead > max_string) return error.CorruptInput;
        const sealed = try a.alloc(u8, n);
        defer a.free(sealed);
        try std.base64.standard.Decoder.decode(sealed, input);
        const plain = try a.alloc(u8, n - field_overhead);
        errdefer {
            std.crypto.secureZero(u8, plain);
            a.free(plain);
        }
        try Cipher.decrypt(plain, sealed[field_overhead..], sealed[nonce_len..field_overhead].*, &self.associated(row), sealed[0..nonce_len].*, (try self.secret()).*);
        return .{ .bytes = plain };
    }
};

fn hasRole(grants: []const []const u8, role: []const u8) bool {
    for (grants) |grant| if (std.mem.eql(u8, grant, role)) return true;
    return false;
}

fn validField(name: []const u8) bool {
    if (name.len == 0 or name.len > roles.maximum_name_bytes or !std.ascii.isAlphabetic(name[0])) return false;
    for (name[1..]) |c| if (!std.ascii.isAlphanumeric(c) and c != '_') return false;
    return true;
}

fn checkRow(row: []const u8) !void {
    if (row.len == 0 or row.len > 1024 or row[0] == 0) return error.InvalidProtectedDocumentKey;
}

fn parseDocument(a: A, json: []const u8, limit: usize) !std.json.Parsed(std.json.Value) {
    if (json.len > limit) return error.ProtectedFieldTooLarge;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{ .allocate = .alloc_always, .max_value_len = limit, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    if (parsed.value != .object or parsed.value.object.count() > 256) return error.UnsupportedProtectedDocument;
    for (parsed.value.object.keys()) |name| if (!validField(name)) return error.UnsupportedProtectedDocument;
    for (parsed.value.object.values()) |value| switch (value) {
        .object, .array => return error.UnsupportedProtectedDocument,
        else => {},
    };
    return parsed;
}

/// No generic DB handle or index builder is exposed for this file. Only these
/// authenticated operations can submit values to the actual document owner.
pub const Table = opaque {
    fn state(self: *Table) *State {
        return @ptrCast(@alignCast(self));
    }

    pub fn create(a: A, io: std.Io, path: []const u8, config: Config) !*Table {
        const field_provider = config.field_keys orelse return error.ProtectedFieldKeyRequired;
        const s = try State.allocate(a, io, config);
        errdefer s.destroy();
        const parent = std.fs.path.dirname(path) orelse ".";
        var random: [16]u8 = undefined;
        try io.randomSecure(&random);
        const temporary = try std.fmt.allocPrint(a, "{s}/.antfly-field-{x}", .{ parent, &random });
        defer a.free(temporary);
        try std.Io.Dir.cwd().createDir(io, temporary, .default_dir);
        defer std.Io.Dir.cwd().deleteTree(io, temporary) catch {};
        const candidate = try std.fs.path.join(a, &.{ temporary, "table.aflite" });
        defer a.free(candidate);
        {
            s.connection = try db.Connection.createWithOptions(a, candidate, true, .{ .file_key_provider = s.file_keys.scoped(), .create_default_full_text_index = false });
            defer s.connection.close();
            try s.setFileIdentity();
            var key: record.DataKey = undefined;
            defer std.crypto.secureZero(u8, &key);
            try io.randomSecure(&key);
            const encoded = try record.seal(a, io, field_provider, s.keyIdentity(), &key);
            defer a.free(encoded);
            try s.connection.backend.native_docstore.?.putCatalogRecord(key_record, encoded);
            try s.connection.db.sync(true);
        }
        try std.Io.Dir.cwd().renamePreserve(candidate, .cwd(), path, io);
        try fs.syncDirPortable(io, parent);
        return try mount(s, path, false);
    }

    pub fn open(a: A, io: std.Io, path: []const u8, config: Config, read_only: bool) !*Table {
        const s = try State.allocate(a, io, config);
        errdefer s.destroy();
        return try mount(s, path, read_only);
    }

    fn mount(s: *State, path: []const u8, read_only: bool) !*Table {
        s.connection = try db.Connection.openWithOptions(s.alloc, path, if (read_only) .query_readonly else .writer, .{ .file_key_provider = s.file_keys.scoped() });
        errdefer s.connection.close();
        try s.setFileIdentity();
        s.wrapped = try s.connection.backend.native_docstore.?.getCatalogRecordAlloc(s.arena.allocator(), key_record) orelse return error.ProtectedFieldKeyRequired;
        const encoded = try record.decode(s.wrapped);
        if (!encoded.identity.eql(s.keyIdentity())) return error.CorruptInput;
        return @ptrCast(s);
    }

    pub fn close(self: *Table) void {
        const s = self.state();
        s.connection.close();
        s.destroy();
    }

    pub fn put(self: *Table, token: []const u8, row: []const u8, json: []const u8) !void {
        const s = self.state();
        try s.authorized(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        try checkRow(row);
        var parsed = try parseDocument(s.alloc, json, max_document);
        defer parsed.deinit();
        const value = parsed.value.object.getPtr(s.config.policy.field) orelse return error.ProtectedFieldRequired;
        if (value.* != .string) return error.UnsupportedProtectedDocument;
        const input = value.string;
        defer std.crypto.secureZero(u8, @constCast(input));
        const encoded = try s.seal(s.alloc, row, input);
        defer s.alloc.free(encoded);
        value.* = .{ .string = encoded };
        const stored = try std.json.Stringify.valueAlloc(s.alloc, parsed.value, .{});
        defer s.alloc.free(stored);
        // Wrapping on first use can contact an external provider. Recheck the
        // role revision and token lifetime before submitting the mutation.
        try s.authorized(token, .write, false);
        try s.connection.db.batch(.{ .writes = &.{.{ .key = row, .value = stored }}, .sync_level = .write });
    }

    pub fn get(self: *Table, a: A, token: []const u8, row: []const u8, decrypt: bool) !?record.SecretBytes {
        const s = self.state();
        try s.authorized(token, .read, decrypt);
        try checkRow(row);
        const stored = (try s.connection.db.get(a, row)) orelse return null;
        defer a.free(stored);
        var parsed = try parseDocument(a, stored, 2 * max_document);
        defer parsed.deinit();
        const value = parsed.value.object.getPtr(s.config.policy.field) orelse return error.CorruptInput;
        if (value.* != .string or !std.mem.startsWith(u8, value.string, envelope_prefix)) return error.CorruptInput;
        var revealed: ?record.SecretBytes = null;
        defer if (revealed) |*secret| secret.deinit(a);
        if (decrypt) {
            revealed = try s.unseal(a, row, value.string);
            value.* = .{ .string = revealed.?.bytes };
        } else _ = parsed.value.object.orderedRemove(s.config.policy.field);
        var output: record.SecretBytes = .{ .bytes = try std.json.Stringify.valueAlloc(a, parsed.value, .{}) };
        errdefer output.deinit(a);
        try s.authorized(token, .read, decrypt);
        return output;
    }

    pub fn delete(self: *Table, token: []const u8, row: []const u8) !void {
        const s = self.state();
        try s.authorized(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        try checkRow(row);
        try s.connection.db.batch(.{ .deletes = &.{row}, .sync_level = .write });
    }
};

test "protected Lite documents encrypt the actual document field and enforce scoped role proofs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "file.json", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "value.json", .data =
        \\{"active":"field","keys":[{"id":"field","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var disk: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "file.json", scratch) };
    var field: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "value.json", scratch) };
    const path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "patients.aflite" });
    const policy: Policy = .{ .id = @splat(11), .database = "test", .table = "patients", .table_id = 7, .field = "notes", .generation = 1, .catalog_epoch = 4, .read_role = "reader", .write_role = "writer", .decrypt_role = "clinician" };
    var revision: std.atomic.Value(u64) = .init(8);
    const signing = "11111111111111111111111111111111";
    const cfg: Config = .{ .policy = policy, .issuer = "hospital", .signing_secret = signing, .auth_revision = &revision, .file_keys = disk.provider(), .field_keys = field.provider() };
    const marker = "managed-field-plaintext-41dcd3";
    const patient = "{\"name\":\"Public\",\"notes\":\"" ++ marker ++ "\"}";
    {
        const table = try Table.create(a, io, path, cfg);
        defer table.close();
        try std.testing.expect(table.state().connection.db.indexGeneration(@import("../../common/full_text_index_defaults.zig").default_full_text_index_name) == null);
        const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
        const issue = struct {
            fn token(alloc: A, p: Policy, access: roles.Access, grants: []const []const u8, t: i64) ![]u8 {
                return roles.sign(alloc, signing, "hospital", .{ .principal = "Alice", .roles = grants, .auth_revision = 8 }, p.principalScope(access), t);
            }
        }.token;
        const put = try issue(scratch, policy, .write, &.{"writer"}, now);
        const read = try issue(scratch, policy, .read, &.{"reader"}, now);
        const decrypt = try issue(scratch, policy, .read, &.{ "reader", "clinician" }, now);
        try table.put(put, "one", patient);
        const raw = (try table.state().connection.db.get(scratch, "one")).?;
        try std.testing.expect(std.mem.indexOf(u8, raw, marker) == null);
        try table.put(put, "one", patient);
        const again = (try table.state().connection.db.get(scratch, "one")).?;
        try std.testing.expect(!std.mem.eql(u8, raw, again));
        var public = (try table.get(a, read, "one", false)).?;
        defer public.deinit(a);
        try std.testing.expectEqualStrings("{\"name\":\"Public\"}", public.bytes);
        try std.testing.expectError(error.Forbidden, table.get(a, read, "one", true));
        try std.testing.expectError(error.Forbidden, table.put(read, "two", patient));
        var clear = (try table.get(a, decrypt, "one", true)).?;
        defer clear.deinit(a);
        try std.testing.expectEqualStrings(patient, clear.bytes);
        try std.testing.expectError(error.UnsupportedProtectedDocument, table.put(put, "two", "{\"items\":[],\"notes\":\"x\"}"));
        try std.testing.expectError(error.ProtectedFieldRequired, table.put(put, "two", "{\"name\":\"Missing\"}"));
        var other = policy;
        other.table_id += 1;
        const other_token = try issue(scratch, other, .read, &.{ "reader", "clinician" }, now);
        try std.testing.expectError(error.Forbidden, table.get(a, other_token, "one", true));
        // The test can inspect the real row beneath the role API. Even a
        // transplanted ciphertext in a genuine stored document cannot open.
        try table.state().connection.db.batch(.{ .writes = &.{.{ .key = "two", .value = raw }}, .sync_level = .write });
        try std.testing.expectError(error.AuthenticationFailed, table.get(a, decrypt, "two", true));
        try table.delete(put, "two");
        try std.testing.expect((try table.get(a, decrypt, "two", true)) == null);
        revision.store(9, .release);
        try std.testing.expectError(error.Forbidden, table.get(a, decrypt, "one", true));
        revision.store(8, .release);
    }
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(64 << 20));
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
    try tmp.dir.writeFile(io, .{ .sub_path = "restored.aflite", .data = bytes });
    const copy = try tmp.dir.realPathFileAlloc(io, "restored.aflite", scratch);
    try std.testing.expectError(error.LiteFileKeyRequired, db.Connection.open(a, copy, .query_readonly));
    try std.testing.expectError(error.Unavailable, db.Connection.openWithOptions(a, copy, .query_readonly, .{ .file_key_provider = disk.provider() }));
    const stage = @import("restore_staging.zig");
    try std.testing.expectError(error.Unavailable, stage.stageAfliteRestoreBackupWithOptions(a, copy, "patients", "retained", "file:///unused", .{ .file_key_provider = disk.provider(), .staging_dir = std.fs.path.dirname(copy) }));
    var wrong = cfg;
    wrong.policy.decrypt_role = "reader2";
    try std.testing.expectError(error.InvalidProtectedFieldPolicy, Table.open(a, io, copy, wrong, true));
    var public_cfg = cfg;
    public_cfg.field_keys = null;
    const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
    const token = try roles.sign(scratch, signing, "hospital", .{ .principal = "Alice", .roles = &.{ "reader", "clinician" }, .auth_revision = 8 }, policy.principalScope(.read), now);
    const author = try roles.sign(scratch, signing, "hospital", .{ .principal = "Alice", .roles = &.{"writer"}, .auth_revision = 8 }, policy.principalScope(.write), now);
    {
        const restored = try Table.open(a, io, copy, public_cfg, true);
        defer restored.close();
        var visible = (try restored.get(a, token, "one", false)).?;
        defer visible.deinit(a);
        try std.testing.expectEqualStrings("{\"name\":\"Public\"}", visible.bytes);
        try std.testing.expectError(error.ProtectedFieldKeyRequired, restored.get(a, token, "one", true));
        try std.testing.expectError(error.ReadOnly, restored.delete(author, "one"));
    }
    const resumed = try Table.open(a, io, copy, cfg, false);
    defer resumed.close();
    var cold = (try resumed.get(a, token, "one", true)).?;
    defer cold.deinit(a);
    try std.testing.expectEqualStrings(patient, cold.bytes);
    try resumed.delete(author, "one");
    try std.testing.expect((try resumed.get(a, token, "one", true)) == null);
    const next = "{\"name\":\"New patient\",\"notes\":\"unrelated\"}";
    try resumed.put(author, "one", next);
    var reinserted = (try resumed.get(a, token, "one", true)).?;
    defer reinserted.deinit(a);
    try std.testing.expectEqualStrings(next, reinserted.bytes);
}
