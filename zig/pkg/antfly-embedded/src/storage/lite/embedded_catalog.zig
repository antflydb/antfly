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

//! Durable embedded table directory, shared by API ownership and inspection.
const std = @import("std");
pub const key = "\x00antfly/embedded/tables/v1";
const A = std.mem.Allocator;
const protected_prefix = "AFTCAT2\x00";

/// Provider secrets and credentials are supplied by the mounted owner. These
/// are the immutable inputs needed to verify the child file after a restart.
pub const FileRotation = struct { version: [16]u8, wrapping_key_id: []const u8 };

pub const FieldRekey = struct {
    operation_id: [16]u8,
    source_file_id: [16]u8,
    source_fenced: bool = false,
    successor: @import("protected_documents.zig").EnrollmentReservation,
    file_key_id: []const u8,
    field_key_id: []const u8,
    rows_copied: ?u64 = null,
    tag: [32]u8 = @splat(0),

    pub fn authenticate(self: FieldRekey, a: A, policy_id: [16]u8, secret: []const u8) ![32]u8 {
        var unsigned = self;
        unsigned.tag = @splat(0);
        const body = try std.json.Stringify.valueAlloc(a, unsigned, .{});
        defer a.free(body);
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
        mac.update("antfly/embedded/field-rekey/v1");
        mac.update(&policy_id);
        mac.update(body);
        var tag: [32]u8 = undefined;
        mac.final(&tag);
        return tag;
    }
};

pub const Protection = struct {
    issuer: []const u8,
    policy: @import("protected_documents.zig").Policy,
    relational_schema: ?[]const u8 = null,
    file_cipher: ?@import("file_cipher.zig").Suite = null,
    file_rotation: ?FileRotation = null,
    field_rekey: ?FieldRekey = null,

    /// The authenticated Lite file created for this catalog entry. Existing
    /// catalogs and archives predate the physical enrollment receipt.
    enrolled_file_id: ?[16]u8 = null,
    enrollment_tag: ?[32]u8 = null,

    pub fn requireStable(self: Protection) !void {
        if (self.field_rekey) |job| if (job.rows_copied == null) return error.FileBusy;
    }

    pub fn jsonStringify(self: Protection, writer: anytype) !void {
        try writer.beginObject();
        inline for (.{ "issuer", "policy", "relational_schema" }) |field| {
            try writer.objectField(field);
            try writer.write(@field(self, field));
        }
        inline for (.{ "file_cipher", "file_rotation", "enrolled_file_id", "enrollment_tag", "field_rekey" }) |field| {
            if (@field(self, field)) |value| {
                try writer.objectField(field);
                try writer.write(value);
            }
        }
        try writer.endObject();
    }

    pub fn clone(self: Protection, a: A) !std.json.Parsed(Protection) {
        const encoded = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(encoded);
        return std.json.parseFromSlice(Protection, a, encoded, .{ .allocate = .alloc_always });
    }
};

pub const Record = struct {
    name: []const u8,
    id: u64,
    protection: ?Protection = null,

    pub fn jsonStringify(self: Record, writer: anytype) !void {
        if (self.protection) |protection| return writer.write(.{ .name = self.name, .id = self.id, .protection = protection });
        return writer.write(.{ .name = self.name, .id = self.id });
    }
};
pub const Reservation = struct {
    protection: Protection,
    reservation: @import("protected_documents.zig").EnrollmentReservation,

    pub fn clone(self: Reservation, a: A) !std.json.Parsed(Reservation) {
        const bytes = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(bytes);
        return std.json.parseFromSlice(Reservation, a, bytes, .{ .allocate = .alloc_always });
    }

    pub fn matches(self: Reservation, desired: Protection) bool {
        const previous = self.protection;
        if (previous.file_cipher != desired.file_cipher) return false;
        inline for (.{ "issuer", "relational_schema" }) |field_name| {
            const left: ?[]const u8 = @field(previous, field_name);
            const right: ?[]const u8 = @field(desired, field_name);
            if ((left == null) != (right == null) or (left != null and !std.mem.eql(u8, left.?, right.?))) return false;
        }
        inline for (.{ "database", "table", "field", "read_role", "write_role", "decrypt_role" }) |field_name| {
            if (!std.mem.eql(u8, @field(previous.policy, field_name), @field(desired.policy, field_name))) return false;
        }
        return previous.policy.catalog_epoch <= desired.policy.catalog_epoch;
    }
};

pub const Catalog = struct {
    next_id: u64 = 2,
    tables: []const Record = &.{},
    reservations: []const Reservation = &.{},

    pub fn jsonStringify(self: Catalog, writer: anytype) !void {
        if (self.reservations.len == 0) return writer.write(.{ .next_id = self.next_id, .tables = self.tables });
        return writer.write(.{ .next_id = self.next_id, .tables = self.tables, .reservations = self.reservations });
    }
};

pub fn isProtectedCatalog(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, protected_prefix);
}

fn hasProtection(c: Catalog) bool {
    if (c.reservations.len != 0) return true;
    for (c.tables) |r| if (r.protection != null) return true;
    return false;
}

/// Legacy readers ignore unknown JSON fields. The binary prefix is mandatory
/// for protected records so those readers fail before admitting a namespace.
pub fn decode(a: A, bytes: []const u8) !std.json.Parsed(Catalog) {
    const managed = isProtectedCatalog(bytes);
    const parsed = try std.json.parseFromSlice(Catalog, a, if (managed) bytes[protected_prefix.len..] else bytes, .{ .ignore_unknown_fields = !managed, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    try validate(a, parsed.value);
    if (managed != hasProtection(parsed.value)) return error.InvalidEmbeddedTableCatalog;
    return parsed;
}

pub fn encode(a: A, c: Catalog) ![]u8 {
    try validate(a, c);
    const body = try std.json.Stringify.valueAlloc(a, c, .{});
    if (!hasProtection(c)) return body;
    defer a.free(body);
    return std.mem.concat(a, u8, &.{ protected_prefix, body });
}

pub const namespace_format = "embedded/tables/{d}";
pub fn namespaceAlloc(alloc: std.mem.Allocator, id: u64) ![]u8 {
    return std.fmt.allocPrint(alloc, namespace_format, .{id});
}

pub fn validate(a: A, catalog: Catalog) !void {
    if (catalog.next_id < 2) return error.InvalidEmbeddedTableCatalog;
    var ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer ids.deinit(a);
    var names: std.StringHashMapUnmanaged(void) = .empty;
    defer names.deinit(a);
    for (0..catalog.tables.len + catalog.reservations.len) |i| {
        const record: Record = if (i < catalog.tables.len) catalog.tables[i] else pending: {
            const reserved = catalog.reservations[i - catalog.tables.len];
            const protection = reserved.protection;
            if (protection.enrolled_file_id != null or protection.enrollment_tag != null or protection.file_rotation != null or protection.field_rekey != null) return error.InvalidEmbeddedTableCatalog;
            break :pending .{ .name = protection.policy.table, .id = protection.policy.table_id, .protection = protection };
        };
        if (record.id < 2 or record.id >= catalog.next_id or record.name.len == 0 or std.mem.eql(u8, record.name, "default")) return error.InvalidEmbeddedTableCatalog;
        if (record.protection) |protection| {
            if (protection.enrollment_tag != null and protection.enrolled_file_id == null) return error.InvalidEmbeddedTableCatalog;
            if (protection.field_rekey) |job| {
                const expected = if (job.rows_copied == null) job.source_file_id else job.successor.file_id;
                const active = protection.enrolled_file_id orelse return error.InvalidEmbeddedTableCatalog;
                if (!std.mem.eql(u8, &expected, &active) or std.mem.allEqual(u8, &job.operation_id, 0) or
                    std.mem.eql(u8, &job.source_file_id, &job.successor.file_id)) return error.InvalidEmbeddedTableCatalog;
                inline for (.{ job.field_key_id, job.file_key_id }) |key_id| @import("../../common/secret_contract.zig").validateName(key_id) catch return error.InvalidEmbeddedTableCatalog;
            }
            if (protection.file_rotation) |rotation| {
                if (std.mem.allEqual(u8, &rotation.version, 0)) return error.InvalidEmbeddedTableCatalog;
                @import("../../common/secret_contract.zig").validateName(rotation.wrapping_key_id) catch return error.InvalidEmbeddedTableCatalog;
            }
            if (protection.issuer.len == 0 or protection.policy.table_id != record.id or
                !std.mem.eql(u8, protection.policy.table, record.name) or
                (protection.relational_schema != null and protection.relational_schema.?.len > 64 * 1024)) return error.InvalidEmbeddedTableCatalog;
        }
        if ((try ids.getOrPut(a, record.id)).found_existing or (try names.getOrPut(a, record.name)).found_existing) return error.InvalidEmbeddedTableCatalog;
    }
}

/// Every single-store export sees only this snapshot. Protected child files
/// require their own authenticated capture and must never be silently omitted.
pub fn requireExportCoverage(alloc: A, txn: *@import("../docstore.zig").DocStore.Txn, require_single: bool) !void {
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return,
        else => return err,
    };
    if (isProtectedCatalog(raw)) return error.Forbidden;
    const parsed = try decode(alloc, raw);
    defer parsed.deinit();
    if (require_single and parsed.value.tables.len != 0) return error.UnsupportedEmbeddedLiteTables;
}

/// A whole-file operation must examine the catalog in the root snapshot
/// it will export or replace, even when the root itself has no rows.
pub fn hasNamedTables(alloc: std.mem.Allocator, txn: *@import("../docstore.zig").DocStore.Txn) !bool {
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    const parsed = try decode(alloc, raw);
    defer parsed.deinit();
    return parsed.value.tables.len != 0 or parsed.value.reservations.len != 0;
}

test "managed embedded catalog fences legacy readers and retains ordinary encoding" {
    const a = std.testing.allocator;
    const ordinary: Record = .{ .name = "ordinary", .id = 2 };
    const ordinary_bytes = try encode(a, .{ .next_id = 3, .tables = &.{ordinary} });
    defer a.free(ordinary_bytes);
    try std.testing.expectEqualStrings("{\"next_id\":3,\"tables\":[{\"name\":\"ordinary\",\"id\":2}]}", ordinary_bytes);
    const managed: Record = .{ .name = "reports", .id = 3, .protection = .{
        .issuer = "hospital",
        .policy = .{ .id = @splat(1), .database = "main", .table = "reports", .table_id = 3, .field = "notes", .generation = 1, .catalog_epoch = 2, .read_role = "read", .write_role = "write", .decrypt_role = "decrypt" },
    } };
    const bytes = try encode(a, .{ .next_id = 4, .tables = &.{ ordinary, managed } });
    defer a.free(bytes);
    try std.testing.expect(isProtectedCatalog(bytes));
    const result = try decode(a, bytes);
    defer result.deinit();
    try std.testing.expectEqualStrings("notes", result.value.tables[1].protection.?.policy.field);
    try std.testing.expectError(error.SyntaxError, std.json.parseFromSlice(Catalog, a, bytes, .{ .ignore_unknown_fields = true }));
    try std.testing.expectError(error.InvalidEmbeddedTableCatalog, decode(a, bytes[protected_prefix.len..]));
    try std.testing.expectError(error.InvalidEmbeddedTableCatalog, validate(a, .{ .next_id = 4, .tables = &.{ ordinary, ordinary } }));
}
