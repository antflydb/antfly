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

//! Persisted source-artifact ownership, independent of ANN serving options.
const std = @import("std");
const record_reader = @import("antfly-json").records;

pub const Engine = enum { local, object };

pub const DenseEmbeddings = enum {
    primary_lsm,
    vector_store,
};

/// Nonsecret catalog reference. Nodes resolve it against trusted local policy.
pub const PrimaryKeyPolicyId = struct {
    bytes: [16]u8,

    pub fn parse(text: []const u8) !PrimaryKeyPolicyId {
        if (text.len != 32) return error.InvalidTableStorageSettings;
        for (text) |c| switch (c) {
            'a'...'f', '0'...'9' => {},
            else => return error.InvalidTableStorageSettings,
        };
        var id: PrimaryKeyPolicyId = undefined;
        _ = std.fmt.hexToBytes(&id.bytes, text) catch return error.InvalidTableStorageSettings;
        return id;
    }

    pub const nativeJsonStringify = jsonStringify;

    pub fn jsonStringify(self: PrimaryKeyPolicyId, jw: anytype) !void {
        try jw.write(&std.fmt.bytesToHex(self.bytes, .lower));
    }
};

pub const Settings = struct {
    engine: Engine = .local,

    // Compatibility default for persisted records, not fresh-table admission.
    dense_embeddings: DenseEmbeddings = .primary_lsm,
    primary_key_policy_id: ?PrimaryKeyPolicyId = null,

    /// Keep historical native catalog frames unchanged when the policy is absent.
    pub fn nativeJsonSkipField(self: Settings, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "primary_key_policy_id") and self.primary_key_policy_id == null;
    }

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !Settings {
        // Stream common settings directly. An omitted field selects the legacy
        // default, whereas a present policy reference must contain a valid id.
        const Reference = struct {
            id: ?PrimaryKeyPolicyId = null,

            pub fn jsonParse(alloc: std.mem.Allocator, tokens: anytype, opts: std.json.ParseOptions) !@This() {
                if (try tokens.peekNextTokenType() != .string) return error.UnexpectedToken;
                const value = try std.json.innerParse([]const u8, alloc, tokens, opts);
                return .{ .id = PrimaryKeyPolicyId.parse(value) catch return error.UnexpectedToken };
            }
        };
        const Wire = struct {
            engine: Engine = .local,
            dense_embeddings: DenseEmbeddings = .primary_lsm,
            primary_key_policy_id: Reference = .{},
        };
        var strict = options;
        strict.ignore_unknown_fields = false;
        const wire = try record_reader.innerParse(Wire, a, source, strict);
        if (wire.engine == .object and wire.dense_embeddings == .vector_store) return error.UnexpectedToken;
        return .{ .engine = wire.engine, .dense_embeddings = wire.dense_embeddings, .primary_key_policy_id = wire.primary_key_policy_id.id };
    }

    pub fn jsonParseFromValue(_: std.mem.Allocator, value: std.json.Value, _: std.json.ParseOptions) !Settings {
        return parse(value) catch error.UnexpectedToken;
    }

    /// Server primary owners and data Raft logs need policy-aware open/proposal paths.
    pub fn requireServerPrimaryAvailable(self: Settings) !void {
        if (self.primary_key_policy_id != null) return error.ManagedPrimaryKeyPolicyUnavailable;
    }

    pub fn jsonStringify(self: Settings, jw: anytype) !void {
        try jw.beginObject();
        // Keep legacy table JSON stable when the engine is implicit.
        if (self.engine != .local) {
            try jw.objectField("engine");
            try jw.write(self.engine);
        }
        try jw.objectField("dense_embeddings");
        try jw.write(self.dense_embeddings);
        if (self.primary_key_policy_id) |policy_id| {
            try jw.objectField("primary_key_policy_id");
            try jw.write(policy_id);
        }
        try jw.endObject();
    }

    pub fn resolveStandaloneCreate(requested: ?Settings, num_shards: u32, replicated: bool, external_storage: bool) !Settings {
        const settings = requested orelse if (num_shards == 1 and !replicated and !external_storage)
            Settings{ .dense_embeddings = .vector_store }
        else
            Settings{};
        try settings.validateStandalone(num_shards, replicated, external_storage);
        return settings;
    }

    pub fn parse(value: std.json.Value) !Settings {
        if (value != .object) return error.InvalidTableStorageSettings;
        var result: Settings = .{};
        var fields = value.object.iterator();
        while (fields.next()) |field| {
            if (std.mem.eql(u8, field.key_ptr.*, "engine")) {
                if (field.value_ptr.* != .string) return error.InvalidTableStorageSettings;
                result.engine = std.meta.stringToEnum(Engine, field.value_ptr.string) orelse return error.InvalidTableStorageSettings;
                continue;
            }
            if (std.mem.eql(u8, field.key_ptr.*, "primary_key_policy_id")) {
                if (field.value_ptr.* != .string) return error.InvalidTableStorageSettings;
                result.primary_key_policy_id = try PrimaryKeyPolicyId.parse(field.value_ptr.string);
                continue;
            }
            if (!std.mem.eql(u8, field.key_ptr.*, "dense_embeddings"))
                return error.InvalidTableStorageSettings;
            if (field.value_ptr.* != .string) return error.InvalidTableStorageSettings;
            result.dense_embeddings = std.meta.stringToEnum(DenseEmbeddings, field.value_ptr.string) orelse
                return error.InvalidTableStorageSettings;
        }
        if (result.engine == .object and result.dense_embeddings == .vector_store) return error.InvalidTableStorageSettings;
        return result;
    }

    pub fn validateCreate(self: Settings, num_shards: ?u32, replicated: bool) !void {
        try self.requireServerPrimaryAvailable();
        if (self.engine == .object) {
            if (self.dense_embeddings != .primary_lsm) return error.InvalidTableStorageSettings;
            if (num_shards != null or replicated) return error.ObjectTablePlacementUnsupported;
        }
    }

    pub fn validateStandalone(self: Settings, num_shards: u32, replicated: bool, external_storage: bool) !void {
        try self.requireServerPrimaryAvailable();
        if (self.dense_embeddings == .primary_lsm) return;
        if (num_shards != 1 or replicated or external_storage)
            return error.VectorStoreRequiresLocalSingleShardTable;
    }
};

test "table storage settings reject malformed and unknown ownership" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "null", "[]", "true", "{\"dense_embeddings\":null}", "{\"dense_embeddings\":\"typo\"}", "{\"dense_embedding\":\"vector_store\"}" }) |raw| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.InvalidTableStorageSettings, Settings.parse(parsed.value));
    }
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"dense_embeddings\":\"vector_store\"}", .{});
    defer parsed.deinit();
    const settings = try Settings.parse(parsed.value);
    try std.testing.expectEqual(DenseEmbeddings.vector_store, settings.dense_embeddings);
    try settings.validateStandalone(1, false, false);
    try std.testing.expectError(error.VectorStoreRequiresLocalSingleShardTable, settings.validateStandalone(2, false, false));
    try std.testing.expectError(error.VectorStoreRequiresLocalSingleShardTable, settings.validateStandalone(1, true, false));
    try std.testing.expectError(error.VectorStoreRequiresLocalSingleShardTable, settings.validateStandalone(1, false, true));
}

test "table storage creation policy preserves explicit choices and legacy records" {
    try std.testing.expectEqual(.vector_store, (try Settings.resolveStandaloneCreate(null, 1, false, false)).dense_embeddings);
    try std.testing.expectEqual(.primary_lsm, (try Settings.resolveStandaloneCreate(.{}, 1, false, false)).dense_embeddings);
    try std.testing.expectEqual(.primary_lsm, (try Settings.resolveStandaloneCreate(null, 2, false, false)).dense_embeddings);
    try std.testing.expectEqual(.primary_lsm, (try Settings.resolveStandaloneCreate(null, 1, true, false)).dense_embeddings);
    try std.testing.expectEqual(.primary_lsm, (try Settings.resolveStandaloneCreate(null, 1, false, true)).dense_embeddings);
    const source = Settings{ .dense_embeddings = .vector_store };
    try std.testing.expectError(error.VectorStoreRequiresLocalSingleShardTable, Settings.resolveStandaloneCreate(source, 2, false, false));
    try std.testing.expectError(error.VectorStoreRequiresLocalSingleShardTable, Settings.resolveStandaloneCreate(source, 1, true, false));
    try std.testing.expectError(error.VectorStoreRequiresLocalSingleShardTable, Settings.resolveStandaloneCreate(source, 1, false, true));
    var legacy = try std.json.parseFromSlice(Settings, std.testing.allocator, "{}", .{});
    defer legacy.deinit();
    try std.testing.expectEqual(.primary_lsm, legacy.value.dense_embeddings);
}

test "table storage settings object engine rejects data shard placement and vector ownership" {
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, "{\"engine\":\"object\"}", .{});
    defer parsed.deinit();
    const object = try Settings.parse(parsed.value);
    try std.testing.expectEqual(.object, object.engine);
    try object.validateCreate(null, false);
    try std.testing.expectError(error.ObjectTablePlacementUnsupported, object.validateCreate(1, false));
    try std.testing.expectError(error.ObjectTablePlacementUnsupported, object.validateCreate(null, true));
    try std.testing.expectError(error.InvalidTableStorageSettings, (Settings{ .engine = .object, .dense_embeddings = .vector_store }).validateCreate(null, false));
    const native = try Settings.resolveStandaloneCreate(null, 1, false, false);
    try std.testing.expectEqual(.local, native.engine);
    const explicit = try Settings.resolveStandaloneCreate(object, 1, false, false);
    try std.testing.expectEqual(.primary_lsm, explicit.dense_embeddings);
}

test "table storage local spelling preserves implicit legacy JSON" {
    const a = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, "{\"engine\":\"local\"}", .{});
    defer parsed.deinit();
    const settings = try Settings.parse(parsed.value);
    try std.testing.expectEqual(.local, settings.engine);
    const bytes = try std.json.Stringify.valueAlloc(a, settings, .{});
    defer a.free(bytes);
    try std.testing.expectEqualStrings("{\"dense_embeddings\":\"primary_lsm\"}", bytes);
    var old = try std.json.parseFromSlice(std.json.Value, a, "{\"engine\":\"native\"}", .{});
    defer old.deinit();
    try std.testing.expectError(error.InvalidTableStorageSettings, Settings.parse(old.value));
}

test "managed primary key policy is an opaque canonical id and requires server admission" {
    const a = std.testing.allocator;
    const raw = "{\"dense_embeddings\":\"primary_lsm\",\"primary_key_policy_id\":\"00112233445566778899aabbccddeeff\"}";
    var parsed = try std.json.parseFromSlice(Settings, a, raw, .{});
    defer parsed.deinit();
    try std.testing.expectEqualSlices(u8, &.{ 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff }, &parsed.value.primary_key_policy_id.?.bytes);
    const canonical = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(canonical);
    try std.testing.expectEqualStrings(raw, canonical);
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, parsed.value.validateCreate(3, true));
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, Settings.resolveStandaloneCreate(parsed.value, 1, false, false));
    for ([_][]const u8{ "null", "\"\"", "\"/keys/current\"", "\"00112233445566778899AABBCCDDEEFF\"", "\"00112233445566778899aabbccddeeff00\"", "{}", "[0,0]" }) |invalid| {
        const json = try std.fmt.allocPrint(a, "{{\"primary_key_policy_id\":{s}}}", .{invalid});
        defer a.free(json);
        try std.testing.expectError(error.UnexpectedToken, std.json.parseFromSlice(Settings, a, json, .{}));
    }
}
