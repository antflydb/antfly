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
const public = @import("antfly_public_openapi");
const public_server = @import("antfly_public_server_openapi");
const metadata = @import("antfly_metadata_openapi");
const metadata_server = @import("antfly_metadata_server_openapi");
const usermgr = @import("antfly_usermgr_openapi");
const usermgr_server = @import("antfly_usermgr_server_openapi");

test "server parsers use the same schema types as embedded code" {
    const public_result = @TypeOf(public_server.server.parseQueryBuilderAgentBody(undefined, undefined));
    try std.testing.expect(@typeInfo(public_result).error_union.payload == std.json.Parsed(public.QueryBuilderRequest));
    try std.testing.expect(!@hasDecl(public, "server"));
    try std.testing.expect(!@hasDecl(metadata, "server"));
    try std.testing.expect(!@hasDecl(usermgr, "server"));
    const metadata_result = @TypeOf(metadata_server.server.parseQueryTableBody(undefined, undefined));
    const usermgr_result = @TypeOf(usermgr_server.server.parseCreateUserBody(undefined, undefined));
    try std.testing.expect(@typeInfo(metadata_result).error_union.payload == std.json.Parsed(metadata.QueryRequest));
    try std.testing.expect(@typeInfo(usermgr_result).error_union.payload == std.json.Parsed(usermgr.CreateUserRequest));
}

const package_wire = @import("extension_client_types.zig");

fn expectNativeSQLPackageEnum(comptime Generated: type, comptime declaration: []const u8) !void {
    // Embed native bytes without importing the physical catalog graph.
    const source = @embedFile("sql_routine_records_source.zig");
    const start = (std.mem.indexOf(u8, source, declaration) orelse return error.TestNativeEnumMissing) + declaration.len;
    const end = start + (std.mem.indexOf(u8, source[start..], "};") orelse return error.TestNativeEnumMissing);
    var fields = std.mem.tokenizeAny(u8, source[start..end], ", \t\r\n");
    var count: usize = 0;
    while (fields.next()) |field| {
        const name = if (std.mem.startsWith(u8, field, "@\"") and std.mem.endsWith(u8, field, "\"")) field[2 .. field.len - 1] else field;
        try std.testing.expect(std.meta.stringToEnum(Generated, name) != null);
        count += 1;
    }
    try std.testing.expectEqual(count, @typeInfo(Generated).@"enum".field_names.len);
}

test "generated SQL package enums preserve every native scalar and volatility domain" {
    try expectNativeSQLPackageEnum(package_wire.SQLPackageScalarType, "pub const Scalar = enum {");
    try expectNativeSQLPackageEnum(package_wire.SQLPackageVolatility, "pub const Volatility = enum {");
}

test "generated package models roundtrip native SQL controls and construct typed exports" {
    const a = std.testing.allocator;
    const native =
        \\{"manifest_api_version":"extensions/v1","name":"configured_sql","version":"2","kind":"extension","digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111","install":{"scopes_supported":["embedded_db"],"runtimes":[{"name":"sql","mode":"wasm","artifact":"module.wasm"}]},"artifacts":[{"kind":"wasm","path":"module.wasm","digest":"sha256:2222222222222222222222222222222222222222222222222222222222222222"}],"sql":{"default_version":"2","schema":null,"exports":[{"name":"marker","runtime":"sql","export_name":"marker","arguments":[{"name":null,"type":{"scalar":"int64","array":false}}],"result":{"scalar":"int64","array":false},"strict":true,"volatility":"immutable"}],"updates_from":["1"]}}
    ;
    var parsed = try std.json.parseFromSlice(package_wire.PackageManifest, a, native, .{});
    defer parsed.deinit();
    const control = parsed.value.sql orelse return error.TestExpectedSQLControl;
    try std.testing.expectEqualStrings("2", control.default_version);
    try std.testing.expectEqual(@as(usize, 1), control.exports.len);
    try std.testing.expectEqual(package_wire.SQLPackageScalarType.int64, control.exports[0].result.scalar);
    const encoded = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(encoded);
    var decoded = try std.json.parseFromSlice(package_wire.PackageManifest, a, encoded, .{});
    defer decoded.deinit();
    try std.testing.expectEqualDeep(parsed.value, decoded.value);
    var created = parsed.value;
    created.version = "3";
    created.sql = .{ .default_version = "3", .schema = .null_value, .exports = &.{.{ .name = "next_marker", .runtime = "sql", .export_name = "next_marker", .result = .{ .scalar = .numeric, .array = true }, .strict = true, .volatility = .stable }}, .updates_from = &.{"2"} };
    const created_json = try std.json.Stringify.valueAlloc(a, created, .{});
    defer a.free(created_json);
    var roundtrip = try std.json.parseFromSlice(package_wire.PackageManifest, a, created_json, .{});
    defer roundtrip.deinit();
    try std.testing.expectEqualDeep(created, roundtrip.value);
    if (std.json.parseFromSlice(package_wire.SQLPackageType, a, "{\"scalar\":\"invented_domain\",\"array\":false}", .{})) |invalid_| {
        var invalid = invalid_;
        defer invalid.deinit();
        return error.TestUnexpectedResult;
    } else |_| {}
}

test "generated server readers agree with standard decoding on owned request bodies" {
    const a = std.testing.allocator;
    inline for (.{
        .{
            @import("antfly_admin_openapi").server.parseBeginHABaseBackupBody,
            \\{"slot_name":"local","manifest_id":"a\\b","extra":[null,{"ok":true}]}
        },
        .{
            @import("antfly_internal_openapi").server.parseAccessInternalChangefeedStateBody,
            \\{"version":1,"action":"read","metadata_group_id":7,"metadata_incarnation":"group","id":[2,3]}
        },
        .{
            usermgr_server.server.parseCreateUserBody,
            \\{"password":"example","metadata":null,"initial_policies":[]}
        },
        .{
            metadata_server.server.parseQueryTableBody,
            \\{"remote_snapshot":"x","unknown":{"a":1}}
        },
    }) |case| {
        const actual = try case[0](a, case[1]);
        defer actual.deinit();
        const expected = try std.json.parseFromSlice(@TypeOf(actual.value), a, case[1], .{ .ignore_unknown_fields = true });
        defer expected.deinit();
        try std.testing.expectEqualDeep(expected.value, actual.value);
    }
    try std.testing.expectError(error.MissingField, usermgr_server.server.parseCreateUserBody(a, "{}"));
}

test "generated readers preserve absent, null, duplicate and missing fields" {
    const a = std.testing.allocator;
    const types = @import("antfly_admin_openapi").types;
    const raw =
        \\{"required_lsn":null,"metadata_applied_lsn":12}
    ;
    const source = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer source.deinit();
    const scanned = try std.json.parseFromSlice(types.ReadCheckRequest, a, raw, .{});
    defer scanned.deinit();
    const parsed = try std.json.parseFromValue(types.ReadCheckRequest, a, source.value, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(scanned.value, parsed.value);
    try std.testing.expect(scanned.value.consistency == null);
    try std.testing.expect(scanned.value.required_lsn == .null_value);
    try std.testing.expect(scanned.value.required_metadata_lsn == .absent);
    try std.testing.expectEqual(12, scanned.value.metadata_applied_lsn.value);
    try std.testing.expectError(error.MissingField, std.json.parseFromSlice(types.StandbySyncPolicy, a, "{}", .{}));
    try std.testing.expectError(error.MissingField, std.json.parseFromValue(types.StandbySyncPolicy, a, .{ .object = .{} }, .{}));
    try std.testing.expectError(error.DuplicateField, std.json.parseFromSlice(types.ReadCheckRequest, a,
        \\{"required_lsn":1,"required_lsn":null}
    , .{}));
}

test "wide generated object indexes preserve unknown keys, duplicates and null checks" {
    const a = std.testing.allocator;
    const T = public.VectorSourceStorageStatus;
    // These two real keys and the unknown typo have the same length,
    // first and last bytes. All three start at the same index bucket.
    const raw =
        \\{"collection_max_setup_ns":1,"checkpoint_receipt_hits":2,"checkpoint_receipt_hats":9,"unresolved_primary_commits":8,"":{"unknown":true},"directory_publications":3,"wal_bytes_written":7}
    ;
    const opts: std.json.ParseOptions = .{ .ignore_unknown_fields = true };
    const parsed = try std.json.parseFromSlice(T, a, raw, opts);
    defer parsed.deinit();
    const tree = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer tree.deinit();
    const from_tree = try std.json.parseFromValue(T, a, tree.value, opts);
    defer from_tree.deinit();
    try std.testing.expectEqualDeep(parsed.value, from_tree.value);
    try std.testing.expectEqual(1, parsed.value.collection_max_setup_ns.?);
    try std.testing.expectEqual(2, parsed.value.checkpoint_receipt_hits.?);
    try std.testing.expectEqual(8, parsed.value.unresolved_primary_commits.?);
    try std.testing.expectEqual(3, parsed.value.directory_publications.?);
    try std.testing.expectEqual(7, parsed.value.wal_bytes_written.?);
    try std.testing.expectError(error.UnknownField, std.json.parseFromValue(T, a, tree.value, .{}));
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(T, a, raw, .{}));
    try std.testing.expectError(error.UnexpectedToken, std.json.parseFromSlice(T, a,
        \\{"directory_publications":null}
    , .{}));
    try std.testing.expectError(error.DuplicateField, std.json.parseFromSlice(T, a,
        \\{"wal_bytes_written":1,"wal_bytes_written":2}
    , .{}));
}
