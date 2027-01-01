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
const record_reader = @import("antfly-json").records;
pub const key = "\x00antfly/embedded/tables/v1";
const A = std.mem.Allocator;
const protected_prefix = "AFTCAT2\x00";

/// Provider secrets and credentials are supplied by the mounted owner. These
/// are the immutable inputs needed to verify the child file after a restart.
pub const FileRotation = struct { version: [16]u8, wrapping_key_id: []const u8 };

pub const FileRewrap = struct {
    /// A controller stage remains private until a separate turn presents
    /// the same operation, successor version and verified envelope.
    operation_id: ?[16]u8 = null,
    verified_envelope_sha256: ?[32]u8 = null,
    source_version: ?[16]u8,
    file_id: [16]u8,
    successor: FileRotation,
    source_fenced: bool = false,
    published: bool = false,
    tag: [32]u8 = @splat(0),

    pub fn authenticate(self: FileRewrap, a: A, policy_id: [16]u8, secret: []const u8) ![32]u8 {
        var unsigned = self;
        unsigned.tag = @splat(0);
        const body = try std.json.Stringify.valueAlloc(a, unsigned, .{});
        defer a.free(body);
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
        mac.update("antfly/embedded/file-rewrap/v1\x00");
        mac.update(&policy_id);
        mac.update(body);
        var tag: [32]u8 = undefined;
        mac.final(&tag);
        return tag;
    }
};

pub const RetiredGeneration = struct {
    /// A null suffix names the first file allocated to the table.
    version: ?[16]u8,
    keys: @import("protected_documents.zig").GenerationKeyDependencies,
    cancelled_rekey: ?struct { operation_id: [16]u8, source_file_id: [16]u8 } = null,
    cancelled_rewrap: bool = false,
    rewrap_operation_id: ?[16]u8 = null,

    pub fn jsonStringify(self: RetiredGeneration, writer: anytype) !void {
        if (self.rewrap_operation_id) |operation_id| {
            if (self.cancelled_rewrap) return writer.write(.{ .version = self.version, .keys = self.keys, .cancelled_rewrap = true, .rewrap_operation_id = operation_id });
            return writer.write(.{ .version = self.version, .keys = self.keys, .rewrap_operation_id = operation_id });
        }
        if (self.cancelled_rekey) |cancelled| return writer.write(.{ .version = self.version, .keys = self.keys, .cancelled_rekey = cancelled });
        if (self.cancelled_rewrap) return writer.write(.{ .version = self.version, .keys = self.keys, .cancelled_rewrap = true });
        return writer.write(.{ .version = self.version, .keys = self.keys });
    }
};

pub const RetiredGenerations = struct {
    files: []const RetiredGeneration,
    tag: [32]u8 = @splat(0),

    pub fn authenticate(self: RetiredGenerations, a: A, policy: @import("protected_documents.zig").Policy, active_version: ?[16]u8, secret: []const u8) ![32]u8 {
        const body = try std.json.Stringify.valueAlloc(a, self.files, .{});
        defer a.free(body);
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
        mac.update("antfly/embedded/retired-generations/v1\x00");
        mac.update(&policy.id);
        var table: [8]u8 = undefined;
        std.mem.writeInt(u64, &table, policy.table_id, .little);
        mac.update(&table);
        mac.update(&(active_version orelse @as([16]u8, @splat(0))));
        mac.update(body);
        var tag: [32]u8 = undefined;
        mac.final(&tag);
        return tag;
    }
};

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
    file_rewrap: ?FileRewrap = null,
    field_rekey: ?FieldRekey = null,
    retired_generations: ?RetiredGenerations = null,

    /// The authenticated Lite file created for this catalog entry. Existing
    /// catalogs and archives predate the physical enrollment receipt.
    enrolled_file_id: ?[16]u8 = null,
    enrollment_tag: ?[32]u8 = null,

    pub fn requireStable(self: Protection) !void {
        if (self.file_rewrap != null) return error.FileBusy;
        if (self.field_rekey) |job| if (job.rows_copied == null) return error.FileBusy;
    }

    pub fn activeFileVersion(self: Protection) ?[16]u8 {
        return if (self.file_rotation) |rotation| rotation.version else null;
    }

    pub fn appendRetiredFile(self: *Protection, a: A, previous: ?RetiredGenerations, file: RetiredGeneration, secret: []const u8) !void {
        const old_files = if (previous) |history| history.files else &.{};
        const files = try a.alloc(RetiredGeneration, old_files.len + 1);
        @memcpy(files[0..old_files.len], old_files);
        files[old_files.len] = file;
        var history: RetiredGenerations = .{ .files = files };
        history.tag = try history.authenticate(a, self.policy, self.activeFileVersion(), secret);
        self.retired_generations = history;
    }

    pub fn jsonStringify(self: Protection, writer: anytype) !void {
        try writer.beginObject();
        inline for (.{ "issuer", "policy", "relational_schema" }) |field| {
            try writer.objectField(field);
            try writer.write(@field(self, field));
        }
        inline for (.{ "file_cipher", "file_rotation", "enrolled_file_id", "enrollment_tag", "field_rekey", "retired_generations", "file_rewrap" }) |field| {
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
        return record_reader.parseFromSlice(Protection, a, encoded, .{ .allocate = .alloc_always });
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
pub const Migration = struct {
    stage: [16]u8,
    /// Bounded imports name the controller intent separately from the
    /// random physical stage. Both are authenticated by migrationTag.
    operation_id: ?[16]u8 = null,
    source_sha256: [32]u8,
    /// Null while the encrypted candidate still needs a source comparison.
    file_sha256: ?[32]u8,
    rows: u64,
    resumed_rows: u64 = 0,
    cancelling: bool = false,
};

pub const Reservation = struct {
    protection: Protection,
    reservation: @import("protected_documents.zig").EnrollmentReservation,

    migration: ?Migration = null,

    pub fn jsonStringify(self: Reservation, writer: anytype) !void {
        if (self.migration) |job| return writer.write(.{ .protection = self.protection, .reservation = self.reservation, .migration = job });
        return writer.write(.{ .protection = self.protection, .reservation = self.reservation });
    }

    /// Replace the ordinary provision tag, so stripping the migration record
    /// can never turn a verified copy into an empty create authorization.
    pub fn migrationTag(self: Reservation, a: A, secret: []const u8) ![32]u8 {
        if (self.migration == null) return error.InvalidEmbeddedTableCatalog;
        var unsigned = self;
        unsigned.reservation.tag = @splat(0);
        const body = try std.json.Stringify.valueAlloc(a, unsigned, .{});
        defer a.free(body);
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
        mac.update("antfly/embedded/verified-migration/v1\x00");
        mac.update(body);
        var result: [32]u8 = undefined;
        mac.final(&result);
        return result;
    }

    pub fn clone(self: Reservation, a: A) !std.json.Parsed(Reservation) {
        const bytes = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(bytes);
        return record_reader.parseFromSlice(Reservation, a, bytes, .{ .allocate = .alloc_always });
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
        inline for (.{ "fields", "decrypt_roles" }) |field_name| {
            const left = @field(previous.policy, field_name);
            const right = @field(desired.policy, field_name);
            if (left.len != right.len) return false;
            for (left, right) |x, y| if (!std.mem.eql(u8, x, y)) return false;
        }
        if (previous.policy.index_read_roles.len != desired.policy.index_read_roles.len) return false;
        for (previous.policy.index_read_roles, desired.policy.index_read_roles) |x, y| {
            if (!std.mem.eql(u8, x.index, y.index) or !std.mem.eql(u8, x.role, y.role)) return false;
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
    const parsed = try record_reader.parseFromSlice(Catalog, a, if (managed) bytes[protected_prefix.len..] else bytes, .{ .ignore_unknown_fields = !managed, .duplicate_field_behavior = .@"error" });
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
            if (protection.enrolled_file_id != null or protection.enrollment_tag != null or protection.file_rotation != null or protection.field_rekey != null or protection.retired_generations != null or protection.file_rewrap != null) return error.InvalidEmbeddedTableCatalog;
            break :pending .{ .name = protection.policy.table, .id = protection.policy.table_id, .protection = protection };
        };
        if (record.id < 2 or record.id >= catalog.next_id or record.name.len == 0 or std.mem.eql(u8, record.name, "default")) return error.InvalidEmbeddedTableCatalog;
        if (record.protection) |protection| {
            if (i < catalog.tables.len and (protection.enrollment_tag == null or protection.enrolled_file_id == null)) return error.InvalidEmbeddedTableCatalog;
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
            if (protection.file_rewrap) |job| {
                if (protection.field_rekey) |other| if (other.rows_copied == null) return error.InvalidEmbeddedTableCatalog;
                const current = protection.activeFileVersion();
                if (job.operation_id) |operation_id| {
                    if (std.mem.allEqual(u8, &operation_id, 0) or (job.published and job.verified_envelope_sha256 == null))
                        return error.InvalidEmbeddedTableCatalog;
                }
                if (job.verified_envelope_sha256 != null and (!job.source_fenced or job.operation_id == null))
                    return error.InvalidEmbeddedTableCatalog;
                if (!std.meta.eql(protection.enrolled_file_id, @as(?[16]u8, job.file_id)) or
                    std.mem.allEqual(u8, &job.file_id, 0) or std.mem.allEqual(u8, &job.successor.version, 0) or
                    std.meta.eql(job.source_version, @as(?[16]u8, job.successor.version)) or
                    (job.published and (!job.source_fenced or protection.file_rotation == null or
                        !std.mem.eql(u8, protection.file_rotation.?.wrapping_key_id, job.successor.wrapping_key_id))) or
                    !std.meta.eql(current, if (job.published) @as(?[16]u8, job.successor.version) else job.source_version))
                    return error.InvalidEmbeddedTableCatalog;
                @import("../../common/secret_contract.zig").validateName(job.successor.wrapping_key_id) catch return error.InvalidEmbeddedTableCatalog;
            }
            if (protection.retired_generations) |history| try validateRetiredGenerations(a, protection, history);
            if (protection.issuer.len == 0 or protection.policy.table_id != record.id or
                !std.mem.eql(u8, protection.policy.table, record.name) or
                (protection.relational_schema != null and protection.relational_schema.?.len > 64 * 1024)) return error.InvalidEmbeddedTableCatalog;
        }
        if ((try ids.getOrPut(a, record.id)).found_existing or (try names.getOrPut(a, record.name)).found_existing) return error.InvalidEmbeddedTableCatalog;
    }
}

fn validateRetiredGenerations(a: A, protection: Protection, history: RetiredGenerations) !void {
    if (history.files.len == 0) return error.InvalidEmbeddedTableCatalog;
    var versions: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
    defer versions.deinit(a);
    try versions.put(a, protection.activeFileVersion() orelse @splat(0), {});
    if (protection.field_rekey) |job| if (job.rows_copied == null)
        try versions.put(a, job.successor.file_id, {});
    if (protection.file_rewrap) |job| if (!job.published)
        try versions.put(a, job.successor.version, {});
    var operations: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
    defer operations.deinit(a);
    if (protection.file_rewrap) |job| if (!job.published) {
        if (job.operation_id) |op| try operations.put(a, op, {});
    };
    for (history.files) |retired| {
        if (retired.version) |version| if (std.mem.allEqual(u8, &version, 0)) return error.InvalidEmbeddedTableCatalog;
        if (std.mem.allEqual(u8, &retired.keys.file_id, 0)) return error.InvalidEmbeddedTableCatalog;
        if ((try versions.getOrPut(a, retired.version orelse @splat(0))).found_existing) return error.InvalidEmbeddedTableCatalog;
        if (retired.cancelled_rewrap and (retired.version == null or retired.keys.file_envelope_sha256 != null or retired.cancelled_rekey != null))
            return error.InvalidEmbeddedTableCatalog;
        if (retired.rewrap_operation_id) |op| {
            if (std.mem.allEqual(u8, &op, 0) or retired.cancelled_rekey != null or
                (try operations.getOrPut(a, op)).found_existing)
                return error.InvalidEmbeddedTableCatalog;
        }
        if (retired.cancelled_rekey) |cancelled| {
            if (!std.meta.eql(retired.version, @as(?[16]u8, retired.keys.file_id)) or
                std.mem.allEqual(u8, &cancelled.operation_id, 0) or std.mem.allEqual(u8, &cancelled.source_file_id, 0) or
                std.mem.eql(u8, &cancelled.source_file_id, &retired.keys.file_id) or
                (try operations.getOrPut(a, cancelled.operation_id)).found_existing) return error.InvalidEmbeddedTableCatalog;
        }
        inline for (.{ retired.keys.file_wrapping_key_id, retired.keys.field_wrapping_key_id }) |key_id|
            @import("../../common/secret_contract.zig").validateName(key_id) catch return error.InvalidEmbeddedTableCatalog;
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
        .enrolled_file_id = @splat(5),
        .enrollment_tag = @splat(6),
        .policy = .{ .id = @splat(1), .database = "main", .table = "reports", .table_id = 3, .field = "notes", .generation = 1, .catalog_epoch = 2, .read_role = "read", .write_role = "write", .decrypt_role = "decrypt" },
    } };
    inline for (.{ "enrollment_tag", "enrolled_file_id" }) |field| {
        var incomplete = managed;
        @field(incomplete.protection.?, field) = null;
        try std.testing.expectError(error.InvalidEmbeddedTableCatalog, validate(a, .{ .next_id = 4, .tables = &.{ ordinary, incomplete } }));
    }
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

test "managed embedded catalog binds retired files to the active suffix" {
    const a = std.testing.allocator;
    const secret = "test operator secret";
    var protection: Protection = .{
        .issuer = "hospital",
        .enrolled_file_id = @splat(5),
        .enrollment_tag = @splat(6),
        .policy = .{ .id = @splat(1), .database = "main", .table = "reports", .table_id = 3, .field = "notes", .generation = 1, .catalog_epoch = 2, .read_role = "read", .write_role = "write", .decrypt_role = "decrypt" },
        .file_rotation = .{ .version = @splat(3), .wrapping_key_id = "current" },
    };
    var files = [_]RetiredGeneration{.{
        .version = null,
        .keys = .{
            .file_id = @splat(4),
            .file_cipher = .aes256_gcm,
            .file_wrapping_key_id = "previous-file",
            .field_wrapping_key_id = "previous-field",
        },
    }};
    var history: RetiredGenerations = .{ .files = &files };
    const active = protection.file_rotation.?.version;
    history.tag = try history.authenticate(a, protection.policy, active, secret);
    protection.retired_generations = history;
    const bytes = try encode(a, .{ .next_id = 4, .tables = &.{.{ .id = 3, .name = "reports", .protection = protection }} });
    defer a.free(bytes);
    const parsed = try decode(a, bytes);
    defer parsed.deinit();
    const restored = parsed.value.tables[0].protection.?.retired_generations.?;
    try std.testing.expectEqual(history.tag, try restored.authenticate(a, protection.policy, active, secret));
    try std.testing.expect(!std.meta.eql(history.tag, try restored.authenticate(a, protection.policy, @as([16]u8, @splat(9)), secret)));
    files[0].keys.field_wrapping_key_id = "different";
    try std.testing.expect(!std.meta.eql(history.tag, try history.authenticate(a, protection.policy, active, secret)));
    files[0].version = active;
    try std.testing.expectError(error.InvalidEmbeddedTableCatalog, validateRetiredGenerations(a, protection, history));
}
