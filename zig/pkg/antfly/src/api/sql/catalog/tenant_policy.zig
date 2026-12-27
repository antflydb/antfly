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

//! HTTP JSON form of the restrictive tenant boundary. Identifiers are the
//! only variable pieces of DDL. No expression or claim comes from user text.
const std = @import("std");
const Value = std.json.Value;

pub const statement = "CREATE TENANT POLICY $1 ON $2";

pub fn identifier(value: Value) ![]const u8 {
    if (value != .string or value.string.len == 0 or value.string.len > 63) return error.InvalidTenantPolicy;
    for (value.string, 0..) |c, i| {
        if (c != '_' and !std.ascii.isLower(c) and !(i != 0 and std.ascii.isDigit(c))) return error.InvalidTenantPolicy;
    }
    return value.string;
}

fn member(object: Value, name: []const u8) !Value {
    if (object != .object) return error.InvalidTenantPolicy;
    return object.object.get(name) orelse error.InvalidTenantPolicy;
}

fn only(object: Value, name: []const u8) !Value {
    const value = try member(object, name);
    if (object.object.count() != 1) return error.InvalidTenantPolicy;
    return value;
}

fn equal(value: Value, expected: []const u8) bool {
    return value == .string and std.mem.eql(u8, value.string, expected);
}

pub fn compile(alloc: std.mem.Allocator, parameters: []const Value) ![]u8 {
    if (parameters.len != 2) return error.InvalidTenantPolicy;
    const policy = parameters[0];
    const table = try identifier(parameters[1]);
    const name = try identifier(try member(policy, "name"));
    if (policy.object.count() != 5 or !equal(try member(policy, "mode"), "restrictive")) return error.InvalidTenantPolicy;
    const ops = try member(policy, "operations");
    const commands = [_][]const u8{ "select", "insert", "update", "delete" };
    if (ops != .array or ops.array.items.len != commands.len) return error.InvalidTenantPolicy;
    for (commands) |command| {
        for (ops.array.items) |op| {
            if (equal(op, command)) break;
        } else return error.InvalidTenantPolicy;
    }
    var column: ?[]const u8 = null;
    for ([_][]const u8{ "using", "with_check" }) |key| {
        const term = try only(try member(policy, key), "term");
        if (term != .object or term.object.count() != 1) return error.InvalidTenantPolicy;
        const field = try identifier(.{ .string = term.object.keys()[0] });
        if (column) |prior| if (!std.mem.eql(u8, prior, field)) return error.InvalidTenantPolicy;
        column = field;
        const attribute = try only(try only(term, field), "$auth");
        if (!equal(attribute, "metadata.tenant_id")) return error.InvalidTenantPolicy;
    }
    const field = column orelse return error.InvalidTenantPolicy;
    const check = if (std.mem.eql(u8, field, "tenant_id")) "tenant_id = auth_attribute('tenant_id')" else try std.fmt.allocPrint(alloc, "\"{s}\" = auth_attribute('tenant_id')", .{field});
    defer if (!std.mem.eql(u8, field, "tenant_id")) alloc.free(check);
    return std.fmt.allocPrint(alloc, "CREATE POLICY \"{s}\" ON \"{s}\" AS RESTRICTIVE FOR ALL TO PUBLIC USING ({s}) WITH CHECK ({s})", .{ name, table, check, check });
}

test "tenant policy JSON only defines the complete restrictive boundary" {
    const input =
        \\[{"name":"guard","mode":"restrictive","operations":["insert","update","delete","select"],
        \\ "using":{"term":{"tenant_id":{"$auth":"metadata.tenant_id"}}},
        \\ "with_check":{"term":{"tenant_id":{"$auth":"metadata.tenant_id"}}}},"docs"]
    ;
    const a = std.testing.allocator;
    var data = try std.json.parseFromSlice([]Value, a, input, .{});
    defer data.deinit();
    const sql = try compile(a, data.value);
    defer a.free(sql);
    try std.testing.expectEqualStrings("CREATE POLICY \"guard\" ON \"docs\" AS RESTRICTIVE FOR ALL TO PUBLIC USING (tenant_id = auth_attribute('tenant_id')) WITH CHECK (tenant_id = auth_attribute('tenant_id'))", sql);
    for ([_][2][]const u8{
        .{ "guard", "user-generated SQL" },       .{ "docs", "docs; SELECT" },
        .{ "metadata.tenant_id", "metadata.id" }, .{ "select", "insert" },
        .{ "restrictive", "permissive" },         .{ "with_check", "optional" },
        .{ "term", "terms" },                     .{ "tenant_id\"", "tenant_id2\"" },
    }) |case| {
        const invalid = try std.mem.replaceOwned(u8, a, input, case[0], case[1]);
        defer a.free(invalid);
        var parsed = try std.json.parseFromSlice([]Value, a, invalid, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.InvalidTenantPolicy, compile(a, parsed.value));
    }
}
