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

//! One authenticated dependency in a retained report. Payload, outer file
//! envelope and field value ciphers may differ from the provider envelope.
const local = @import("antfly_local_sources");
const record = local.common_secret_record;
const Dependency = record.KeyDependency;
const Self = @This();

dependency: Dependency,
kind: Dependency.Role,
content: union(enum) {
    single,
    directory: struct { store_id: [16]u8, digest: [32]u8 },
    stream: []const u8,
    file: struct { pages: []const u8, outer: []const u8, digest: [32]u8 },
    field: struct { value: []const u8, digest: [32]u8 },
} = .single,
location: ?struct { role: []const u8, path: []const u8 } = null,

pub fn located(self: Self, role: []const u8, path: []const u8) Self {
    var result = self;
    result.location = .{ .role = role, .path = path };
    return result;
}

/// Call only after the owning authority authenticates the record.
pub fn authenticated(kind: Dependency.Role, view: record.View) Self {
    return .{ .kind = kind, .dependency = .{ .identity = view.identity, .key_id = view.key_id, .cipher = view.cipher } };
}

pub fn stream(kind: Dependency.Role, dependency: Dependency, payload: []const u8) Self {
    return .{ .kind = kind, .dependency = dependency, .content = .{ .stream = payload } };
}

pub fn primary(keys: local.storage_lite_protected_documents.ReplicaKeyEvidence) struct { file: Self, field: Self } {
    return .{
        .file = .{ .kind = .file, .dependency = keys.file, .content = .{ .file = .{ .pages = keys.file_cipher.name(), .outer = keys.file_envelope_cipher.name(), .digest = keys.file_envelope_sha256 } } },
        .field = .{ .kind = .field, .dependency = keys.field, .content = .{ .field = .{ .value = keys.field_value_cipher.name(), .digest = keys.field_envelope_sha256 } } },
    };
}

pub fn jsonStringify(self: Self, writer: anytype) !void {
    const descriptor = self.dependency.describe(self.kind);
    try writer.beginObject();
    try descriptor.writeIdentity(writer);
    if (self.location) |location| {
        try writer.objectField("role");
        try writer.write(location.role);
        try writer.objectField("path");
        try writer.write(location.path);
    }
    try writer.objectField("cipher");
    try writer.write(switch (self.content) {
        .single, .directory, .field => descriptor.cipher,
        .stream => |payload| payload,
        .file => |file| file.pages,
    });
    switch (self.content) {
        .single => {},
        .directory => |directory| {
            try writer.objectField("store_id");
            try writer.write(&@import("std").fmt.bytesToHex(directory.store_id, .lower));
            try writer.objectField("envelope_sha256");
            try writer.write(&@import("std").fmt.bytesToHex(directory.digest, .lower));
        },
        .stream => {
            try writer.objectField("envelope_cipher");
            try writer.write(descriptor.cipher);
        },
        .file => |file| {
            try writer.objectField("envelope_cipher");
            try writer.write(file.outer);
            try writer.objectField("envelope_sha256");
            try writer.write(&@import("std").fmt.bytesToHex(file.digest, .lower));
            try writer.objectField("scope_cipher");
            try writer.write(descriptor.cipher);
        },
        .field => |field| {
            try writer.objectField("envelope_sha256");
            try writer.write(&@import("std").fmt.bytesToHex(field.digest, .lower));
            try writer.objectField("value_cipher");
            try writer.write(field.value);
        },
    }
    try writer.endObject();
}

test "retained primary reports preserve independent payload and wrapping ciphers" {
    const std = @import("std");
    const a = std.testing.allocator;
    const pair = primary(.{
        .file_envelope_sha256 = @splat(0xaa),
        .field_envelope_sha256 = @splat(0xbb),
        .file = .{ .identity = .{ .scope = "file", .key = "file-owner", .revision = 2 }, .key_id = "file-key", .cipher = .aes256_gcm },
        .field = .{ .identity = .{ .scope = "field", .key = "field-owner", .revision = 1 }, .key_id = "field-key", .cipher = .aes256_gcm },
        .file_cipher = .aes256_gcm,
        .file_envelope_cipher = .aes256_gcm,
        .field_value_cipher = .aes256_gcm,
    });
    for ([_]bool{ false, true }) |located_report| {
        inline for (.{ "file", "field" }) |kind| {
            const item = @field(pair, kind);
            const report = if (located_report) item.located("primary_" ++ kind, "primary.aflite") else item;
            const encoded = try std.json.Stringify.valueAlloc(a, report, .{ .emit_null_optional_fields = false });
            defer a.free(encoded);
            const parsed = try std.json.parseFromSlice(std.json.Value, a, encoded, .{});
            defer parsed.deinit();
            const row = parsed.value.object;
            try std.testing.expectEqual(located_report, row.contains("path"));
            try std.testing.expectEqual(located_report, row.contains("role"));
            const expected_digest: [64]u8 = @splat(if (std.mem.eql(u8, kind, "file")) 'a' else 'b');
            try std.testing.expectEqualStrings(&expected_digest, row.get("envelope_sha256").?.string);
            const descriptor = row.get("key_dependency").?.object;
            try std.testing.expect(descriptor.get("key_version").? == .null);
            try std.testing.expectEqualStrings(kind ++ "-key", row.get("wrapping_key_id").?.string);
            try std.testing.expectEqualStrings(kind, descriptor.get("role").?.string);
            try std.testing.expectEqualStrings("aes256-gcm", row.get("cipher").?.string);
            if (item.kind == .file) {
                try std.testing.expectEqualStrings("aes256-gcm", row.get("envelope_cipher").?.string);
                try std.testing.expectEqualStrings("aes256-gcm", row.get("scope_cipher").?.string);
                try std.testing.expectEqualStrings("aes256-gcm", descriptor.get("cipher").?.string);
                try std.testing.expect(!row.contains("value_cipher"));
            } else {
                try std.testing.expectEqualStrings("aes256-gcm", descriptor.get("cipher").?.string);
                try std.testing.expectEqualStrings("aes256-gcm", row.get("value_cipher").?.string);
                try std.testing.expect(!row.contains("scope_cipher") and !row.contains("envelope_cipher"));
            }
        }
    }
}
