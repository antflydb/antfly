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

//! Immutable restore inputs live beside the compact mutable job. Admission
//! writes both in one transaction. Readers authenticate the inputs before use.
const std = @import("std");
pub const version: u32 = 6;
pub const native_backup_job_version: u32 = 7;
pub const signed_native_backup_job_version: u32 = 8;
pub const native_manifest_required_marker = "v1";
pub const suffix = ".inputs";
pub const max_bytes: usize = 64 * 1024 * 1024;

pub fn nativeManifestRequiredKey(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:native-restore-manifest-required", .{group});
}

pub fn isNativeManifestRequiredKey(address: []const u8) bool {
    const head = "metadata:";
    const tail = ":native-restore-manifest-required";
    if (address.len != head.len + 16 + tail.len or !std.mem.startsWith(u8, address, head) or !std.mem.endsWith(u8, address, tail)) return false;
    const group = std.fmt.parseInt(u64, address[head.len..][0..16], 16) catch return false;
    var buf: [96]u8 = undefined;
    return group != 0 and std.mem.eql(u8, address, nativeManifestRequiredKey(&buf, group) catch return false);
}

pub const NativeBackupBinding = struct {
    source: @import("../metadata/native_primary_birth.zig").RestoreSource,
    destination_policy_id: [16]u8,
    retention_owner: ?@import("../storage/backup_repository.zig").SnapshotRetentionOwner = null,
    manifest_policy: ?@import("../storage/backup_manifest_attestation.zig").PolicyPin = null,

    pub fn formatVersion(self: NativeBackupBinding) u32 {
        return if (self.manifest_policy == null) native_backup_job_version else signed_native_backup_job_version;
    }

    pub fn jsonStringify(self: NativeBackupBinding, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("source");
        try writer.write(self.source);
        try writer.objectField("destination_policy_id");
        try writer.write(self.destination_policy_id);
        try writer.objectField("retention_owner");
        try writer.write(self.retention_owner);
        if (self.manifest_policy) |policy| {
            try writer.objectField("manifest_policy");
            try writer.write(policy);
        }
        try writer.endObject();
    }

    pub fn valid(self: NativeBackupBinding) bool {
        self.source.validate() catch return false;
        if (self.manifest_policy) |policy| {
            if (policy.generation == 0 or std.mem.allEqual(u8, &policy.repository_id, 0) or
                std.mem.allEqual(u8, &policy.mldsa_key_sha256, 0) or std.mem.allEqual(u8, &policy.slhdsa_key_sha256, 0)) return false;
        }
        return self.source.job_id == null and !std.mem.allEqual(u8, &self.destination_policy_id, 0) and
            (self.retention_owner == null or self.retention_owner.?.valid());
    }
};

const Header = struct {
    format_version: u32 = 0,
    source_kind: ?[]const u8 = null,
    phase: ?[]const u8 = null,
    cancel_requested: bool = false,
    cluster_binding_sha256: ?[]const u8 = null,
    native_backup: ?NativeBackupBinding = null,
};

pub fn nativeBackupVersion(alloc: std.mem.Allocator, encoded: []const u8) error{OutOfMemory}!?u32 {
    // Inspect the version even when an invalid policy stops the typed reader.
    const Probe = struct {
        format_version: u32 = 0,
        source_kind: ?[]const u8 = null,
        native_backup: ?std.json.Value = null,
    };
    const parsed = std.json.parseFromSlice(Probe, alloc, encoded, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    defer parsed.deinit();
    if (parsed.value.format_version == signed_native_backup_job_version) return signed_native_backup_job_version;
    if (parsed.value.native_backup) |value| {
        if (value == .object) {
            if (value.object.get("manifest_policy")) |policy| {
                if (policy != .null) return signed_native_backup_job_version;
            }
        }
    }
    if (parsed.value.format_version == native_backup_job_version or parsed.value.native_backup != null or
        std.mem.eql(u8, parsed.value.source_kind orelse "", "native_encrypted_table")) return native_backup_job_version;
    return null;
}

pub fn requiresNativeBackupVersion(alloc: std.mem.Allocator, encoded: []const u8) error{OutOfMemory}!bool {
    return (try nativeBackupVersion(alloc, encoded)) != null;
}

pub fn isCompletedNativeBackup(alloc: std.mem.Allocator, encoded: []const u8) error{OutOfMemory}!bool {
    const parsed = std.json.parseFromSlice(Header, alloc, encoded, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return false,
    };
    defer parsed.deinit();
    const binding = parsed.value.native_backup orelse return false;
    return parsed.value.format_version == binding.formatVersion() and
        std.mem.eql(u8, parsed.value.phase orelse "", "succeeded");
}

pub const Split = struct {
    record: []u8,
    inputs: ?[]u8 = null,

    pub fn deinit(self: Split, alloc: std.mem.Allocator) void {
        alloc.free(self.record);
        if (self.inputs) |value| alloc.free(value);
    }
};

pub fn digest(bytes: []const u8) [64]u8 {
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    return std.fmt.bytesToHex(hash, .lower);
}

/// Immutable work prepared once without the mutable job-store lock.
pub const Prepared = struct {
    bytes: []u8,
    hash: [64]u8,
    deflate: ?[]u8 = null,

    pub fn deinit(self: Prepared, alloc: std.mem.Allocator) void {
        alloc.free(self.bytes);
        if (self.deflate) |bytes| alloc.free(bytes);
    }
};

pub fn encodedSize(value: anytype) !usize {
    var buffer: [4096]u8 = undefined;
    var sink = std.Io.Writer.Discarding.init(&buffer);
    try sink.writer.print("{f}", .{std.json.fmt(value, .{ .emit_null_optional_fields = false })});
    const count = sink.fullCount();
    if (count > max_bytes) return error.RestoreJobRecordTooLarge;
    return @intCast(count);
}

pub fn prepare(alloc: std.mem.Allocator, value: anytype, transport_limit: ?usize) !Prepared {
    const bytes = try std.json.Stringify.valueAlloc(alloc, value, .{ .emit_null_optional_fields = false });
    errdefer alloc.free(bytes);
    if (bytes.len > max_bytes) return error.RestoreJobRecordTooLarge;
    return .{ .bytes = bytes, .hash = digest(bytes), .deflate = if (transport_limit) |limit| try compressInput(alloc, bytes, limit) else null };
}

fn compressInput(alloc: std.mem.Allocator, inputs: []const u8, limit: usize) !?[]u8 {
    if (inputs.len < 64 * 1024) return null;
    var compressed = try std.Io.Writer.Allocating.initCapacity(alloc, 4096);
    defer compressed.deinit();
    const history = try alloc.alloc(u8, std.compress.flate.max_window_len);
    defer alloc.free(history);
    var compressor = try std.compress.flate.Compress.init(&compressed.writer, history, .zlib, .default);
    try compressor.writer.writeAll(inputs);
    try compressor.finish();
    const size = std.base64.standard.Encoder.calcSize(compressed.written().len);
    if (size > limit) return error.RestoreJobRecordTooLarge;
    const base64 = try alloc.alloc(u8, size);
    _ = std.base64.standard.Encoder.encode(base64, compressed.written());
    return base64;
}

/// Only the small mutable header is encoded here. Large input compression and
/// hashing have already finished outside the store lock.
pub fn packPrepared(alloc: std.mem.Allocator, record: []const u8, prepared: *const Prepared) ![]u8 {
    var tree = try std.json.parseFromSlice(std.json.Value, alloc, record, .{});
    defer tree.deinit();
    if (prepared.deflate) |bytes| {
        try tree.value.object.put(tree.arena.allocator(), "cluster_binding_deflate", .{ .string = bytes });
        return std.json.Stringify.valueAlloc(alloc, tree.value, .{});
    }
    var binding = try std.json.parseFromSlice(std.json.Value, alloc, prepared.bytes, .{});
    defer binding.deinit();
    try tree.value.object.put(tree.arena.allocator(), "cluster_binding", binding.value);
    return std.json.Stringify.valueAlloc(alloc, tree.value, .{});
}

pub fn packAdmission(alloc: std.mem.Allocator, encoded: []const u8) ![]u8 {
    const parts = try split(alloc, encoded);
    defer parts.deinit(alloc);
    const inputs = parts.inputs orelse return alloc.dupe(u8, encoded);
    const prepared: Prepared = .{ .bytes = @constCast(inputs), .hash = digest(inputs), .deflate = try compressInput(alloc, inputs, max_bytes) };
    defer if (prepared.deflate) |bytes| alloc.free(bytes);
    return packPrepared(alloc, parts.record, &prepared);
}

pub fn split(alloc: std.mem.Allocator, encoded: []const u8) !Split {
    var tree = std.json.parseFromSlice(std.json.Value, alloc, encoded, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return .{ .record = try alloc.dupe(u8, encoded) },
    };
    defer tree.deinit();
    if (tree.value != .object) return .{ .record = try alloc.dupe(u8, encoded) };
    const v = tree.value.object.get("format_version") orelse return .{ .record = try alloc.dupe(u8, encoded) };
    if (v != .integer or v.integer != version) return .{ .record = try alloc.dupe(u8, encoded) };
    if (tree.value.object.get("cluster_binding_deflate")) |compressed_input| {
        if (compressed_input != .string or tree.value.object.get("cluster_binding") != null) return error.CorruptRestoreJobStore;
        const compressed = try alloc.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(compressed_input.string));
        defer alloc.free(compressed);
        try std.base64.standard.Decoder.decode(compressed, compressed_input.string);
        var reader = std.Io.Reader.fixed(compressed);
        const history = try alloc.alloc(u8, std.compress.flate.max_window_len);
        defer alloc.free(history);
        var decoder = std.compress.flate.Decompress.init(&reader, .zlib, history);
        const bytes = try decoder.reader.allocRemaining(alloc, .limited(max_bytes));
        errdefer alloc.free(bytes);
        const expected = tree.value.object.get("cluster_binding_sha256") orelse return error.CorruptRestoreJobStore;
        if (expected != .string or !std.mem.eql(u8, expected.string, &digest(bytes))) return error.CorruptRestoreJobStore;
        _ = tree.value.object.orderedRemove("cluster_binding_deflate");
        return .{ .record = try std.json.Stringify.valueAlloc(alloc, tree.value, .{}), .inputs = bytes };
    }
    const binding = tree.value.object.get("cluster_binding") orelse .null;
    if (binding == .null) return .{ .record = try alloc.dupe(u8, encoded) };
    const bytes = try std.json.Stringify.valueAlloc(alloc, binding, .{ .emit_null_optional_fields = false });
    errdefer alloc.free(bytes);
    if (bytes.len > max_bytes) return error.RestoreJobRecordTooLarge;
    const hash = digest(bytes);
    _ = tree.value.object.orderedRemove("cluster_binding");
    try tree.value.object.put(tree.arena.allocator(), "cluster_binding_sha256", .{ .string = &hash });
    return .{ .record = try std.json.Stringify.valueAlloc(alloc, tree.value, .{}), .inputs = bytes };
}

pub fn validateReference(alloc: std.mem.Allocator, next: []const u8, previous: ?[]const u8) !void {
    const existing = if (previous) |current| std.json.parseFromSlice(Header, alloc, current, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => null,
    } else null;
    defer if (existing) |parsed| parsed.deinit();
    const prior_pin = if (existing) |parsed| parsed.value.native_backup else null;
    var wanted = std.json.parseFromSlice(Header, alloc, next, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => {
            if (prior_pin != null or try requiresNativeBackupVersion(alloc, next)) return error.CorruptRestoreJobStore;
            return;
        },
    };
    defer wanted.deinit();
    const next_pin = wanted.value.native_backup;
    const version_is_native = wanted.value.format_version == native_backup_job_version or wanted.value.format_version == signed_native_backup_job_version;
    if (version_is_native != (next_pin != null) or
        std.mem.eql(u8, wanted.value.source_kind orelse "", "native_encrypted_table") != (next_pin != null))
        return error.CorruptRestoreJobStore;
    if (next_pin) |pin| {
        if (!pin.valid() or wanted.value.format_version != pin.formatVersion() or wanted.value.cluster_binding_sha256 != null)
            return error.CorruptRestoreJobStore;
    }
    if (previous != null and !std.meta.eql(prior_pin, next_pin)) return error.CorruptRestoreJobStore;
    if (prior_pin != null and existing.?.value.cancel_requested and !wanted.value.cancel_requested)
        return error.CorruptRestoreJobStore;
    const hash = wanted.value.cluster_binding_sha256 orelse return;
    const current = if (existing) |parsed| parsed.value.cluster_binding_sha256 else null;
    if (!std.mem.eql(u8, hash, current orelse return error.CorruptRestoreJobStore))
        return error.CorruptRestoreJobStore;
}

pub fn hydrate(alloc: std.mem.Allocator, encoded: []const u8, inputs: ?[]const u8) ![]u8 {
    var header = std.json.parseFromSlice(Header, alloc, encoded, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return alloc.dupe(u8, encoded),
    };
    defer header.deinit();
    const expected = header.value.cluster_binding_sha256 orelse return alloc.dupe(u8, encoded);
    if (header.value.format_version != version) return error.CorruptRestoreJobStore;
    const bytes = inputs orelse return error.CorruptRestoreJobStore;
    if (bytes.len > max_bytes or !std.mem.eql(u8, expected, &digest(bytes))) return error.CorruptRestoreJobStore;
    var tree = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer tree.deinit();
    var binding = try std.json.parseFromSlice(std.json.Value, alloc, bytes, .{});
    defer binding.deinit();
    try tree.value.object.put(tree.arena.allocator(), "cluster_binding", binding.value);
    return std.json.Stringify.valueAlloc(alloc, tree.value, .{});
}

test "restore runtime store persists checkpoints and requeues interrupted work authenticates immutable inputs" {
    const a = std.testing.allocator;
    const original = "{\"format_version\":6,\"cluster_binding\":{\"child_pins\":\"AQ==\"},\"phase\":\"queued\"}";
    const parts = try split(a, original);
    defer parts.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, parts.record, "AQ==") == null);
    try validateReference(a, parts.record, parts.record);
    try std.testing.expectError(error.CorruptRestoreJobStore, validateReference(a, parts.record, null));
    const padding = try a.alloc(u8, 4 * 1024 * 1024);
    defer a.free(padding);
    @memset(padding, 'a');
    const large = try std.json.Stringify.valueAlloc(a, .{ .format_version = version, .cluster_binding = .{ .recovery_manifests_json = padding } }, .{});
    defer a.free(large);
    const compressed_input = try packAdmission(a, large);
    defer a.free(compressed_input);
    try std.testing.expect(compressed_input.len < 64 * 1024);
    const unpacked = try split(a, compressed_input);
    defer unpacked.deinit(a);
    try std.testing.expect(unpacked.inputs.?.len > padding.len);
    const full = try hydrate(a, parts.record, parts.inputs);
    defer a.free(full);
    try std.testing.expect(std.mem.indexOf(u8, full, "AQ==") != null);
    try std.testing.expectError(error.CorruptRestoreJobStore, hydrate(a, parts.record, "{}"));
    try std.testing.expectError(error.CorruptRestoreJobStore, hydrate(a, parts.record, null));
}

test "restore runtime store persists checkpoints and requeues interrupted work retains signed manifest policy" {
    const a = std.testing.allocator;
    const pin: NativeBackupBinding = .{
        .source = .{ .manifest_sha256 = @splat(0x81), .table_id = 18 },
        .destination_policy_id = @splat(0x83),
        .manifest_policy = .{
            .repository_id = @splat(0x84),
            .generation = 9,
            .mldsa_key_sha256 = @splat(0x85),
            .slhdsa_key_sha256 = @splat(0x86),
        },
    };
    const original: Header = .{
        .format_version = signed_native_backup_job_version,
        .source_kind = "native_encrypted_table",
        .phase = "queued",
        .native_backup = pin,
    };
    const queued = try std.json.Stringify.valueAlloc(a, original, .{});
    defer a.free(queued);
    try std.testing.expectEqual(@as(?u32, signed_native_backup_job_version), try nativeBackupVersion(a, queued));
    try validateReference(a, queued, null);
    const malformed = "{\"format_version\":8,\"native_backup\":\"invalid\"}";
    try std.testing.expectEqual(@as(?u32, signed_native_backup_job_version), try nativeBackupVersion(a, malformed));
    try std.testing.expectError(error.CorruptRestoreJobStore, validateReference(a, malformed, null));
    var changed = original;
    changed.phase = "succeeded";
    const completed = try std.json.Stringify.valueAlloc(a, changed, .{});
    defer a.free(completed);
    try validateReference(a, completed, queued);
    try std.testing.expect(try isCompletedNativeBackup(a, completed));

    changed.native_backup.?.manifest_policy.?.generation += 1;
    const replaced = try std.json.Stringify.valueAlloc(a, changed, .{});
    defer a.free(replaced);
    try std.testing.expectError(error.CorruptRestoreJobStore, validateReference(a, replaced, queued));

    changed.native_backup.?.manifest_policy = null;
    const missing = try std.json.Stringify.valueAlloc(a, changed, .{});
    defer a.free(missing);
    try std.testing.expectError(error.CorruptRestoreJobStore, validateReference(a, missing, null));

    changed.format_version = native_backup_job_version;
    const downgraded = try std.json.Stringify.valueAlloc(a, changed, .{});
    defer a.free(downgraded);
    try std.testing.expect(std.mem.indexOf(u8, downgraded, "manifest_policy") == null);
    try std.testing.expectEqual(@as(?u32, native_backup_job_version), try nativeBackupVersion(a, downgraded));
    try validateReference(a, downgraded, null);
    try std.testing.expectError(error.CorruptRestoreJobStore, validateReference(a, downgraded, queued));
}
