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

//! Admission for the bounded, exact-term subset of stored document filters.
//! The normal primary lookup evaluates the admitted JSON on its own snapshot.
const std = @import("std");
const definition = @import("protected_table_definition.zig");

pub const max_bytes = @import("../../usermgr/row_policy_authority.zig").maximum_document_filter_bytes;
const max_terms = 16;
const Value = std.json.Value;

pub const Plan = struct {
    /// Borrows the authenticated proof only until the owner lookup completes.
    json: []const u8,

    pub fn bind(a: std.mem.Allocator, json: []const u8, policy: definition.Policy) !Plan {
        try validate(a, json, policy.paths());
        return .{ .json = json };
    }
};

/// Reject unsupported shapes at the HTTP boundary. The file owner repeats
/// validation with the actual policy before observing even a missing key.
pub fn validateRequest(a: std.mem.Allocator, json: []const u8) !void {
    return validate(a, json, &.{});
}

fn validate(a: std.mem.Allocator, json: []const u8, protected: []const []const u8) !void {
    if (json.len == 0 or json.len > max_bytes) return error.InvalidQueryRequest;
    var parsed = std.json.parseFromSlice(Value, a, json, .{ .duplicate_field_behavior = .@"error", .max_value_len = max_bytes }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidQueryRequest,
    };
    defer parsed.deinit();
    const root = parsed.value;
    if (root != .object or root.object.count() != 1) return error.InvalidQueryRequest;
    const terms: []const Value = if (root.object.get("conjuncts")) |list| blk: {
        if (list != .array or list.array.items.len == 0 or list.array.items.len > max_terms) return error.InvalidQueryRequest;
        break :blk list.array.items;
    } else &.{root};
    var seen: [max_terms][]const u8 = undefined;
    for (terms, 0..) |node, i| {
        const path = try termPath(node);
        for (seen[0..i]) |other| if (std.mem.eql(u8, path, other)) return error.InvalidQueryRequest;
        seen[i] = path;
        for (protected) |private| {
            if (std.mem.eql(u8, path, private) or definition.ancestorPath(path, private) or
                definition.ancestorPath(private, path)) return error.Forbidden;
        }
    }
}

fn termPath(node: Value) ![]const u8 {
    if (node != .object or node.object.count() != 1) return error.InvalidQueryRequest;
    const term = node.object.get("term") orelse return error.InvalidQueryRequest;
    if (term != .object) return error.InvalidQueryRequest;
    const path, const scalar = switch (term.object.count()) {
        1 => blk: {
            const name = term.object.keys()[0];
            // Reserved members need the explicit shape. A missing operand
            // must never be reinterpreted as a shorthand field name.
            for ([_][]const u8{ "path", "field", "value", "term" }) |reserved|
                if (std.mem.eql(u8, name, reserved)) return error.InvalidQueryRequest;
            break :blk .{ name, term.object.values()[0] };
        },
        2 => blk: {
            const name = term.object.get("path") orelse return error.InvalidQueryRequest;
            if (name != .string) return error.InvalidQueryRequest;
            const value = term.object.get("value") orelse return error.InvalidQueryRequest;
            break :blk .{ name.string, value };
        },
        else => return error.InvalidQueryRequest,
    };
    if (!definition.validPath(path, true)) return error.InvalidQueryRequest;
    switch (scalar) {
        .string, .integer, .bool => return path,
        else => return error.InvalidQueryRequest,
    }
}

test "managed document term binding rejects ambiguous and protected filters before lookup" {
    const a = std.testing.allocator;
    const private = &[_][]const u8{ "patient.notes", "diagnosis" };
    try validate(a,
        \\{"conjuncts":[{"term":{"visits":7}},{"term":{"path":"patient.ward","value":true}},{"term":{"name":"visit"}}]}
    , private);
    for ([_][]const u8{
        \\{"term":{"diagnosis":1}}
        ,
        \\{"term":{"path":"patient","value":"x"}}
        ,
        \\{"term":{"patient.notes.detail":true}}
        ,
        \\{"conjuncts":[{"term":{"unknown":false}},{"term":{"patient.notes":"x"}}]}
        ,
    }) |bad| try std.testing.expectError(error.Forbidden, validate(a, bad, private));
    for ([_][]const u8{
        "", "null", "[]", "{}",
        \\{"term":{"path":"visits"}}
        ,
        \\{"term":{"field":"name","path":"visits","value":7}}
        ,
        \\{"term":{"path":"name","path":"visits","value":7}}
        ,
        \\{"term":{"path":"visits","value":7,"value":8}}
        ,
        \\{"term":{"name":"x"},"term":{"visits":7}}
        ,
        \\{"term":{"patient..ward":"x"}}
        ,
        \\{"term":{"patient.*":1}}
        ,
        \\{"term":{"/patient/notes":1}}
        ,
        \\{"term":{"_embeddings":true}}
        ,
        \\{"term":{"visits":null}}
        ,
        \\{"term":{"visits":[1,2]}}
        ,
        \\{"term":{"visits":1.5}}
        ,
        \\{"term":{"visits":9223372036854775808}}
        ,
        \\{"conjuncts":[]}
        ,
        \\{"conjuncts":[{"term":{"visits":7}},{"term":{"path":"visits","value":8}}]}
        ,
        \\{"conjuncts":[{"conjuncts":[{"term":{"visits":7}}]}]}
        ,
    }) |bad| try std.testing.expectError(error.InvalidQueryRequest, validateRequest(a, bad));
    const oversized: [max_bytes + 1]u8 = @splat(' ');
    try std.testing.expectError(error.InvalidQueryRequest, validateRequest(a, &oversized));
    try std.testing.expectError(error.InvalidQueryRequest, validateRequest(a,
        \\{"conjuncts":[{"term":{"a":1}},{"term":{"b":1}},{"term":{"c":1}},{"term":{"d":1}},
        \\{"term":{"e":1}},{"term":{"f":1}},{"term":{"g":1}},{"term":{"h":1}},
        \\{"term":{"i":1}},{"term":{"j":1}},{"term":{"k":1}},{"term":{"l":1}},
        \\{"term":{"m":1}},{"term":{"n":1}},{"term":{"o":1}},{"term":{"p":1}},{"term":{"q":1}}]}
    ));
}
