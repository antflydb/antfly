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

//! Trusted embedded operator mount. Logical enrollment persists only public
//! policy metadata. Both key providers and the signing secret belong to this
//! process and are released with its root database handle.
const h = @import("handles.zig");
const std = h.std;
const A = std.mem.Allocator;
const values = @import("../storage/lite/protected_documents.zig");
const catalog = @import("../storage/lite/embedded_catalog.zig");

pub const Options = struct {
    database: []const u8,
    issuer: []const u8,
    file_keyring: []const u8,
    field_keyring: ?[]const u8 = null,
    auth_revision: u64,
    catalog_epoch: u64,
};
pub const Mount = struct {
    arena: std.heap.ArenaAllocator,
    io: std.Io.Threaded,
    options: Options,
    secret: []u8,
    disk: values.Keyring,
    field: ?values.Keyring,
    revision: std.atomic.Value(u64),
    epoch: std.atomic.Value(u64),

    pub fn init(a: A, json: []const u8, secret: []const u8) !*Mount {
        if (json.len > 64 * 1024 or secret.len < 32 or secret.len > 4096) return error.InvalidArgument;
        const self = try a.create(Mount);
        errdefer a.destroy(self);
        self.arena = .init(a);
        errdefer self.arena.deinit();
        const owned = self.arena.allocator();
        const opts = try std.json.parseFromSliceLeaky(Options, owned, json, .{ .allocate = .alloc_always });
        if (opts.auth_revision == 0 or opts.catalog_epoch == 0 or opts.issuer.len == 0 or opts.issuer.len > 256 or
            opts.file_keyring.len == 0 or (opts.field_keyring != null and opts.field_keyring.?.len == 0)) return error.InvalidArgument;
        try @import("../common/secret_contract.zig").validateName(opts.database);
        self.options = opts;
        self.secret = try owned.dupe(u8, secret);
        self.io = .init(a, .{});
        self.disk = .{ .alloc = a, .io = self.io.io(), .path = opts.file_keyring };
        self.field = if (opts.field_keyring) |path| .{ .alloc = a, .io = self.io.io(), .path = path } else null;
        self.revision = .init(opts.auth_revision);
        self.epoch = .init(opts.catalog_epoch);
        return self;
    }

    pub fn deinit(self: *Mount) void {
        const a = self.disk.alloc;
        std.crypto.secureZero(u8, self.secret);
        self.io.deinit();
        self.arena.deinit();
        a.destroy(self);
    }

    pub fn verifyCatalogEnrollment(self: *Mount, desc: catalog.Protection) !void {
        if (!std.mem.eql(u8, desc.issuer, self.options.issuer) or !std.mem.eql(u8, desc.policy.database, self.options.database)) return error.Forbidden;
        if (desc.policy.proof_binding) |binding| {
            var name: [64]u8 = undefined;
            const physical = try std.fmt.bufPrint(&name, catalog.namespace_format, .{desc.policy.table_id});
            if (!std.mem.eql(u8, binding.namespace, "public") or !std.mem.eql(u8, binding.physical_name, physical)) return error.Forbidden;
        }
        if (desc.field_rekey) |job| {
            const expected = try job.authenticate(self.disk.alloc, desc.policy.id, self.secret);
            if (!std.crypto.timing_safe.eql([32]u8, expected, job.tag)) return error.Forbidden;
        }
        if (desc.enrollment_tag) |tag| {
            const receipt: values.EnrollmentReceipt = .{ .tag = tag, .file_id = desc.enrolled_file_id orelse return error.InvalidEmbeddedTableCatalog };
            try receipt.verify(self.disk.alloc, desc.policy, desc.issuer, desc.relational_schema, self.secret);
        }
    }

    pub fn config(self: *Mount, desc: catalog.Protection) !values.Config {
        try self.verifyCatalogEnrollment(desc);
        return .{ .policy = desc.policy, .issuer = desc.issuer, .signing_secret = self.secret, .auth_revision = &self.revision, .sql_catalog_epoch = &self.epoch, .file_keys = self.disk.provider(), .enrolled_file_id = desc.enrolled_file_id, .enrollment = if (desc.enrollment_tag) |tag| .{ .confirmed = tag } else .legacy, .file_wrapping_key_id = if (desc.file_rotation) |v| v.wrapping_key_id else null, .field_keys = if (self.field) |*k| k.provider() else null };
    }
};

pub const Owner = union(enum) {
    document: *values.Table,
    relational: *values.ColumnTable,

    pub fn close(self: Owner) void {
        switch (self) {
            inline else => |t| t.close(),
        }
    }
};

pub fn pathAlloc(a: A, base: []const u8, record: catalog.Record) ![]u8 {
    if (record.protection.?.file_rotation) |v| return std.fmt.allocPrint(a, "{s}/embedded/tables/{d}-{x}.aflite", .{ base, record.id, &v.version });
    return std.fmt.allocPrint(a, "{s}/embedded/tables/{d}.aflite", .{ base, record.id });
}

pub fn reserve(handle: *h.Handle, protection: catalog.Protection) !catalog.Reservation {
    const authority = handle.protected_authority orelse return error.Forbidden;
    const cfg = try authority.config(protection);
    const io = authority.io.io();
    try values.validateEnrollment(handle.alloc, io, cfg, protection.relational_schema);
    return .{ .protection = protection, .reservation = try values.EnrollmentReservation.create(handle.alloc, io, cfg.policy, cfg.issuer, protection.relational_schema, cfg.signing_secret) };
}

pub fn mountNamed(handle: *h.Handle, record: catalog.Record, mode: union(enum) { provision: values.EnrollmentReservation, open }) !Owner {
    if (handle.owned_lite_backend != null) return error.UnsupportedSqlExecution;
    const authority = handle.protected_authority orelse return error.Forbidden;
    const protection = record.protection orelse return error.InvalidEmbeddedTableCatalog;
    var cfg = try authority.config(protection);
    const io = authority.io.io();
    const path = try pathAlloc(handle.alloc, handle.embedded_path orelse return error.InvalidArgument, record);
    defer handle.alloc.free(path);
    if (mode == .provision) {
        cfg.enrollment = .{ .reserved = mode.provision };
        if (protection.field_rekey) |job| cfg.provision_field_wrapping_key_id = job.field_key_id;
        const dir = std.fs.path.dirname(path).?;
        const embedded = std.fs.path.dirname(dir).?;
        const fs = @import("antfly_runtime_fs").fs_paths;
        try std.Io.Dir.cwd().createDirPath(io, dir);
        try fs.syncDirPortable(io, embedded);
        try fs.syncDirPortable(io, handle.embedded_path.?);
        if (protection.relational_schema) |schema| return .{ .relational = try values.ColumnTable.provision(handle.alloc, io, path, cfg, schema) };
        return .{ .document = try values.Table.provision(handle.alloc, io, path, cfg) };
    }
    const readonly = !h.liteOpenModeCanWrite(handle.open_mode);
    if (protection.relational_schema) |schema| return .{ .relational = try values.ColumnTable.open(handle.alloc, io, path, cfg, schema, readonly) };
    return .{ .document = try values.Table.open(handle.alloc, io, path, cfg, readonly) };
}

const Grants = struct { field: []const u8, read_role: []const u8, write_role: []const u8, decrypt_role: []const u8 };

/// Explicit storage-mode discriminants make older schema validators reject
/// this request before they can create an ordinary unprotected table.
pub fn declaration(a: A, handle: *h.Handle, name: []const u8, id: u64, bytes: []const u8) !?catalog.Protection {
    var value = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    if (value != .object) return error.InvalidArgument;
    const mode = value.object.get("storage_mode");
    const relational = if (mode) |m| m == .string and std.mem.eql(u8, m.string, "protected_relational") else false;
    const document = if (mode) |m| m == .string and std.mem.eql(u8, m.string, "protected_document") else false;
    if (!relational and !document) {
        if (value.object.contains("managed_encryption")) return error.InvalidProtectedFieldPolicy;
        return null;
    }
    if (handle.owned_lite_backend != null) return error.UnsupportedSqlExecution;
    const authority = handle.protected_authority orelse return error.Forbidden;
    const raw = value.object.fetchOrderedRemove("managed_encryption") orelse return error.InvalidProtectedFieldPolicy;
    if (document and value.object.count() != 1) return error.InvalidProtectedFieldPolicy;
    const grants = try std.json.parseFromValueLeaky(Grants, a, raw.value, .{ .allocate = .alloc_always });
    var policy_id: [16]u8 = undefined;
    try authority.io.io().randomSecure(&policy_id);
    const generation = authority.epoch.load(.acquire);
    const policy: values.Policy = .{ .id = policy_id, .proof_binding = .{ .namespace = "public", .physical_name = try catalog.namespaceAlloc(a, id) }, .table = name, .table_id = id, .database = authority.options.database, .field = grants.field, .generation = 1, .catalog_epoch = generation, .read_role = grants.read_role, .write_role = grants.write_role, .decrypt_role = grants.decrypt_role };
    value.object.getPtr("storage_mode").?.* = .{ .string = if (relational) "relational" else "document" };
    return .{ .issuer = authority.options.issuer, .policy = policy, .relational_schema = if (relational) try std.json.Stringify.valueAlloc(a, value, .{}) else null };
}
