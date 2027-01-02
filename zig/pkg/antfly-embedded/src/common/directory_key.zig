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

//! The authenticated payload holds the 16-byte store ID, 32-byte directory
//! data key, index coverage byte and two-byte mandatory WAL suite.
//! The authenticated owner survives path moves.
//! A wrapping-key change only requires replacing this small file.
const std = @import("std");
const record = @import("secret_record.zig");
const wal = @import("../storage/lsm_backend/wal_cipher.zig");

pub const basename = "directory.key";
const scope = "antfly/directory-primary-key/v1";
const payload_bytes = 16 + @sizeOf(record.DataKey);
const pinned_payload_bytes = payload_bytes + 1 + @sizeOf(u16);
pub const max_envelope_bytes = Envelope.maxEncodedBytes(.{ .scope = scope.len });

/// Standalone primary storage and fully indexed storage are separate roles.
/// Unassigned tags must fail decoding even on a primary-only mount.
pub const IndexFormat = enum(u8) {
    primary = 0,
    graph = 12,

    /// Required for new policy-bound tables and selected by SDK mounts.
    pub const current: IndexFormat = .graph;

    pub fn includes(self: IndexFormat, minimum: IndexFormat) bool {
        return minimum == .primary or self == current;
    }
};

pub const WalCipher = enum(u16) {
    aes256_gcm = 3,

    pub fn name(self: WalCipher) []const u8 {
        return switch (self) {
            .aes256_gcm => "aes256-gcm",
        };
    }
};

pub const Managed = struct {
    io: std.Io,
    provider: record.KeyProvider,
    /// Stable, unique owner supplied by the caller. Visible in the envelope
    /// and KMS context, so use an opaque catalog identifier for sensitive names.
    owner: []const u8,
    /// Creation policy. Existing roots take the authenticated on-disk version.
    index_format: IndexFormat = .primary,
    /// Required authenticated coverage on creation and reopen.
    minimum_index_format: IndexFormat = .primary,
    /// Policy for new records. Existing records identify their own suite.
    wal_cipher: ?WalCipher = null,
    /// Exact suite required on writable mounts and stored in fresh envelopes.
    required_wal_cipher: ?WalCipher = null,

    fn identity(self: Managed) record.Identity {
        return .{ .scope = scope, .key = self.owner, .revision = 1 };
    }
};

const Envelope = record.KeyEnvelope(pinned_payload_bytes, error.CorruptInput);

fn keyEnvelope(managed: Managed) Envelope {
    return .{ .provider = managed.provider, .identity = managed.identity() };
}

pub const Wrapped = record.SealedEnvelope;

pub const Material = struct {
    // open owns the registration. The zero-copy unlock API returns a
    // borrowed descriptor to callers retaining the authenticated bytes.
    registration: ?record.KeyDependency.Registration = null,
    key: record.DataKey,
    store_id: [16]u8,
    index_format: IndexFormat = .primary,
    required_wal_cipher: ?WalCipher = .aes256_gcm,

    pub fn create(io: std.Io) !Material {
        var material: Material = .{ .key = undefined, .store_id = undefined };
        errdefer material.deinit();
        try io.randomSecure(&material.store_id);
        try io.randomSecure(&material.key);
        return material;
    }

    pub fn deinit(self: *Material) void {
        std.crypto.secureZero(u8, &self.key);
        if (self.registration) |*entry| entry.deinit();
        self.registration = null;
    }

    pub fn takeRegistration(self: *Material) !record.KeyDependency.Registration {
        const entry = self.registration orelse return error.MissingDirectoryKeyDependency;
        self.registration = null;
        return entry;
    }

    pub fn wrap(self: *const Material, alloc: std.mem.Allocator, io: std.Io, managed: Managed) ![]u8 {
        if (!@import("builtin").is_test) @compileError("use wrapTracked and retain the directory key dependency");
        return (try self.wrapTracked(alloc, io, managed)).encoded;
    }

    pub fn wrapTracked(self: *const Material, alloc: std.mem.Allocator, io: std.Io, managed: Managed) !Wrapped {
        if (!self.index_format.includes(managed.minimum_index_format)) return error.LsmDirectoryIndexProtectionRequired;
        var payload: [pinned_payload_bytes]u8 = undefined;
        defer std.crypto.secureZero(u8, &payload);
        @memcpy(payload[0..16], &self.store_id);
        @memcpy(payload[16..payload_bytes], &self.key);
        payload[payload_bytes] = @backingInt(self.index_format);
        std.mem.writeInt(u16, payload[payload_bytes + 1 ..][0..2], @backingInt(WalCipher.aes256_gcm), .little);
        return keyEnvelope(managed).wrapTracked(alloc, io, &payload);
    }
};

pub fn open(alloc: std.mem.Allocator, managed: Managed, encoded: []const u8) !Material {
    var dependency: record.KeyDependency = undefined;
    var opened = try unlock(managed, encoded, &dependency);
    errdefer opened.deinit();
    opened.registration = try dependency.register(alloc);
    return opened;
}

/// The dependency borrows the authenticated input. Mounted directories
/// retain both under the backend lock until rewrap or close.
pub fn unlock(managed: Managed, encoded: []const u8, dependency: *record.KeyDependency) !Material {
    if (encoded.len > max_envelope_bytes) return error.CorruptInput;
    var payload: [pinned_payload_bytes]u8 = undefined;
    defer std.crypto.secureZero(u8, &payload);
    const opened = try keyEnvelope(managed).unlock(encoded, &payload);
    const format = std.enums.fromInt(IndexFormat, payload[payload_bytes]) orelse return error.CorruptInput;
    if (!format.includes(managed.minimum_index_format)) return error.LsmDirectoryIndexProtectionRequired;
    const required = std.enums.fromInt(WalCipher, std.mem.readInt(u16, payload[payload_bytes + 1 ..][0..2], .little)) orelse return error.CorruptInput;
    dependency.* = opened;
    return .{ .index_format = format, .required_wal_cipher = required, .store_id = payload[0..16].*, .key = payload[16..][0..32].* };
}

/// An owned public receipt for one authenticated envelope. Its identity
/// survives closure and rewrap of the writer. It carries no key material.
pub const Inventory = struct {
    /// One entry per immutable envelope. Multiple exports of one generation
    /// retain the same bytes and contribute independent pins.
    pub const Retained = struct {
        registration: record.KeyDependency.Registration,
        digest: [32]u8,
        size_bytes: usize,
        pins: usize,

        pub fn lessThan(_: void, a: Retained, b: Retained) bool {
            return std.mem.lessThan(u8, &a.digest, &b.digest);
        }

        pub fn jsonStringify(self: Retained, stream: anytype) @TypeOf(stream.*).Error!void {
            try self.registration.value.writeReport(stream, .directory, .{
                .sha256 = std.fmt.bytesToHex(self.digest, .lower)[0..],
                .size_bytes = self.size_bytes,
                .pins = self.pins,
            }, .{});
        }
    };

    pinned_checkpoints: []Retained = &.{},
    dependency: record.KeyDependency,
    size_bytes: usize,
    digest: [32]u8,
    marker_digest: [32]u8,
    store_id: [16]u8,
    index_format: IndexFormat,
    required_wal_cipher: ?WalCipher,

    pub fn capture(a: std.mem.Allocator, dependency: record.KeyDependency, encoded: []const u8, parent: *const wal.Protection) !Inventory {
        if (!parent.managed or parent.runs == null) return error.LsmDirectoryKeyRequired;
        // This is an expected value, not evidence of a child's presence.
        // Recovery must compare the marker in the same physical tree.
        var journal = try wal.IndexLsmScope.change_journal.deriveEnrolled(parent, wal.IndexLsmScope.journal_name);
        defer journal.deinit();
        var result = Inventory{
            .size_bytes = encoded.len,
            .digest = undefined,
            .marker_digest = undefined,
            .store_id = parent.scope_id,
            .index_format = parent.index_format,
            .required_wal_cipher = parent.required_write_suite,
            .dependency = try dependency.dupe(a),
        };
        std.crypto.hash.sha2.Sha256.hash(encoded, &result.digest, .{});
        std.crypto.hash.sha2.Sha256.hash(&journal.runMarker(), &result.marker_digest, .{});
        return result;
    }

    pub fn deinit(self: *Inventory, a: std.mem.Allocator) void {
        for (self.pinned_checkpoints) |*item| item.registration.deinit();
        a.free(self.pinned_checkpoints);
        self.dependency.free(a);
        self.* = undefined;
    }

    pub fn jsonStringify(self: Inventory, stream: anytype) @TypeOf(stream.*).Error!void {
        return self.dependency.writeReport(stream, .directory, .{
            .expected_inherited_journal_marker_sha256 = std.fmt.bytesToHex(self.marker_digest, .lower)[0..],
            .format = "directory_key",
            .size_bytes = self.size_bytes,
            .sha256 = std.fmt.bytesToHex(self.digest, .lower)[0..],
            .store_id = std.fmt.bytesToHex(self.store_id, .lower)[0..],
            .index_format = @tagName(self.index_format),
            .required_wal_cipher = if (self.required_wal_cipher) |suite| std.json.Value{ .string = suite.name() } else std.json.Value.null,
            .pinned_checkpoints = if (self.pinned_checkpoints.len != 0) self.pinned_checkpoints else null,
        }, .{ .emit_null_optional_fields = false });
    }
};

/// Describe the exact retained envelope after authenticating its material
/// against the owner from the independent retention catalog.
pub fn verifyRetainedEnvelopeJson(alloc: std.mem.Allocator, managed: Managed, encoded: []const u8) ![]u8 {
    var view: record.KeyDependency = undefined;
    var material = try unlock(managed, encoded, &view);
    defer material.deinit();
    var parent = wal.Protection.initForManaged(managed.io, &material);
    defer parent.deinit();
    var inventory = try Inventory.capture(alloc, view, encoded, &parent);
    defer inventory.deinit(alloc);
    return std.json.Stringify.valueAlloc(alloc, inventory, .{});
}

test "managed directory key binds the owner and preserves store identity across key retirement" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Keyring = @import("secret_keyring.zig").Keyring;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "a.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.json", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"}]}
    });
    const path_a = try tmp.dir.realPathFileAlloc(io, "a.json", alloc);
    defer alloc.free(path_a);
    const path_b = try tmp.dir.realPathFileAlloc(io, "b.json", alloc);
    defer alloc.free(path_b);
    var ring_a = Keyring{ .alloc = alloc, .io = io, .path = path_a };
    var ring_b = Keyring{ .alloc = alloc, .io = io, .path = path_b };
    const old = Managed{ .io = io, .provider = ring_a.provider(), .owner = "owner-1" };
    const new = Managed{ .io = io, .provider = ring_b.provider(), .owner = old.owner };
    var material = try Material.create(io);
    defer material.deinit();
    var second = try Material.create(io);
    defer second.deinit();
    try std.testing.expect(!std.mem.eql(u8, &material.store_id, &second.store_id));
    try std.testing.expect(!std.mem.eql(u8, &material.key, &second.key));
    const envelope = try material.wrap(alloc, io, old);
    defer alloc.free(envelope);
    try std.testing.expect(std.mem.indexOf(u8, envelope, &material.key) == null);
    try std.testing.expectError(error.Unavailable, open(alloc, new, envelope));
    // Substitution is rejected before contacting even an unavailable provider.
    try std.testing.expectError(error.CorruptInput, open(alloc, .{ .io = io, .provider = ring_b.provider(), .owner = "owner-2" }, envelope));
    try tmp.dir.writeFile(io, .{ .sub_path = basename, .data = envelope });
    const retained = try tmp.dir.realPathFileAlloc(io, basename, alloc);
    defer alloc.free(retained);
    const files = @import("backup_files.zig");
    const report_bytes = try files.verifyDirectoryKey(alloc, io, retained, old.owner, path_a);
    defer alloc.free(report_bytes);
    var report = try std.json.parseFromSlice(std.json.Value, alloc, report_bytes, .{});
    defer report.deinit();
    try std.testing.expectEqualStrings("a", report.value.object.get("wrapping_key_id").?.string);
    const descriptor = report.value.object.get("key_dependency").?.object;
    try std.testing.expectEqualStrings(old.owner, descriptor.get("member").?.string);
    try std.testing.expectEqualStrings("directory", descriptor.get("role").?.string);
    try std.testing.expectEqualStrings(report.value.object.get("envelope_cipher").?.string, descriptor.get("cipher").?.string);
    try std.testing.expectEqualStrings(&std.fmt.bytesToHex(material.store_id, .lower), report.value.object.get("store_id").?.string);
    try std.testing.expect(std.mem.indexOf(u8, report_bytes, &std.fmt.bytesToHex(material.key, .lower)) == null);
    var expected_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(envelope, &expected_digest, .{});
    try std.testing.expectEqualStrings(&std.fmt.bytesToHex(expected_digest, .lower), report.value.object.get("sha256").?.string);
    try std.testing.expectError(error.Unavailable, files.verifyDirectoryKey(alloc, io, retained, old.owner, path_b));
    try std.testing.expectError(error.CorruptInput, files.verifyDirectoryKey(alloc, io, retained, "owner-2", path_a));
    const tampered = try alloc.dupe(u8, envelope);
    defer alloc.free(tampered);
    tampered[tampered.len - 1] ^= 1;
    try std.testing.expectError(error.CorruptInput, open(alloc, old, tampered));
    try tmp.dir.writeFile(io, .{ .sub_path = basename, .data = tampered });
    try std.testing.expectError(error.CorruptInput, files.verifyDirectoryKey(alloc, io, retained, old.owner, path_a));
    var current = try open(alloc, old, envelope);
    defer current.deinit();
    try std.testing.expect(current.index_format == .primary);
    {
        var receipt = blk: {
            const temporary = try alloc.dupe(u8, envelope);
            defer alloc.free(temporary);
            var donor = try open(alloc, old, temporary);
            defer donor.deinit();
            var transferred = try donor.takeRegistration();
            errdefer transferred.deinit();
            try std.testing.expectError(error.MissingDirectoryKeyDependency, donor.takeRegistration());
            break :blk transferred;
        };
        defer receipt.deinit();
        try std.testing.expect(receipt.value.eql(current.registration.?.value));
        try std.testing.expectEqualStrings("a", receipt.value.key_id);
    }
    // Rewrap preserves coverage. Only an indexed owner satisfies a table mount.
    var requested = new;
    requested.index_format = IndexFormat.current;
    requested.minimum_index_format = IndexFormat.current;
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, current.wrap(alloc, io, requested));
    second.index_format = IndexFormat.current;
    const indexed = try second.wrap(alloc, io, requested);
    defer alloc.free(indexed);
    var full = try open(alloc, requested, indexed);
    defer full.deinit();
    try std.testing.expectEqual(IndexFormat.current, full.index_format);

    // Even an authenticated envelope cannot introduce an unassigned role.
    var payload: [pinned_payload_bytes]u8 = @splat(0);
    std.mem.writeInt(u16, payload[payload_bytes + 1 ..][0..2], @backingInt(WalCipher.aes256_gcm), .little);
    for ([_]u8{ 1, 11, 13, 255 }) |tag| {
        payload[payload_bytes] = tag;
        const unknown = (try keyEnvelope(new).wrapTracked(alloc, io, &payload)).encoded;
        defer alloc.free(unknown);
        try std.testing.expectError(error.CorruptInput, open(alloc, new, unknown));
        try std.testing.expectError(error.CorruptInput, verifyRetainedEnvelopeJson(alloc, new, unknown));
    }
    const rotated = try current.wrap(alloc, io, new);
    defer alloc.free(rotated);
    try std.testing.expectEqual(.aes256_gcm, (try record.decode(rotated)).cipher);
    var restored = try open(alloc, new, rotated);
    defer restored.deinit();
    try std.testing.expectEqualSlices(u8, &material.store_id, &restored.store_id);
    try std.testing.expectEqualSlices(u8, &material.key, &restored.key);
    try std.testing.expectError(error.Unavailable, open(alloc, old, rotated));
    current.required_wal_cipher = .aes256_gcm;
    const pinned = try current.wrap(alloc, io, new);
    defer alloc.free(pinned);
    var reopened = try open(alloc, new, pinned);
    defer reopened.deinit();
    try std.testing.expectEqual(IndexFormat.primary, reopened.index_format);
    try std.testing.expectEqual(WalCipher.aes256_gcm, reopened.required_wal_cipher.?);
    try std.testing.expectEqual(current.store_id, reopened.store_id);
    try std.testing.expectEqual(current.key, reopened.key);
    const invalid = try record.seal(alloc, io, old.provider, old.identity(), "short");
    defer alloc.free(invalid);
    try std.testing.expectError(error.CorruptInput, open(alloc, old, invalid));
    try std.testing.expectError(error.EntropyUnavailable, Material.create(std.Io.failing));
}
