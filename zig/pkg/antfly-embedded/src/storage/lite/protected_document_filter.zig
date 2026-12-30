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

const wire = @import("antfly_public_limits").managed_document;

pub const Plan = struct {
    /// Borrows the authenticated proof only until the owner lookup completes.
    json: []const u8,

    pub fn bind(a: std.mem.Allocator, json: []const u8, policy: definition.Policy) !Plan {
        try validate(a, json, policy.paths());
        return .{ .json = json };
    }
};

/// The logical output mask is applied only after role checks and reveal.
/// For a bounded list of positive paths the primary can discard unrelated
/// public branches first. Retain all envelope paths for shape and framing
/// validation, even when none of them may be opened. A filter may read
/// other public operands directly on the primary before projection.
pub const SourceProjection = struct {
    const max_selected = 64;
    fields: [max_selected + definition.max_protected_fields][]const u8 = undefined,
    count: usize = 0,

    /// The returned slice borrows this workspace and the authenticated
    /// request. An empty slice asks the primary for the original document.
    pub fn bind(self: *SourceProjection, selected: []const []const u8, envelopes: []const []const u8) []const []const u8 {
        self.count = 0;
        if (selected.len == 0 or selected.len > max_selected or envelopes.len > definition.max_protected_fields) return &.{};
        for (selected) |field| {
            if (!wire.validPath(field, true)) return &.{};
        }
        for (selected) |field| self.include(field);
        for (envelopes) |field| self.include(field);
        return self.fields[0..self.count];
    }

    fn include(self: *SourceProjection, field: []const u8) void {
        var i: usize = 0;
        while (i < self.count) {
            const prior = self.fields[i];
            if (std.mem.eql(u8, prior, field) or definition.ancestorPath(prior, field)) return;
            if (definition.ancestorPath(field, prior)) {
                self.count -= 1;
                self.fields[i] = self.fields[self.count];
            } else i += 1;
        }
        self.fields[self.count] = field;
        self.count += 1;
    }
};

test "managed document term binding preserves mandatory envelope paths in narrow primary projections" {
    var projection: SourceProjection = .{};
    const paths = [_][]const u8{ "patient.notes", "account" };
    const exact = projection.bind(&.{ "patient.visits", "patient.visits", "account" }, &paths);
    try std.testing.expectEqual(3, exact.len);
    try std.testing.expectEqualStrings("patient.visits", exact[0]);
    try std.testing.expectEqualStrings("account", exact[1]);
    try std.testing.expectEqualStrings("patient.notes", exact[2]);
    const parent = projection.bind(&.{ "patient.visits", "patient.ward", "patient" }, &paths);
    try std.testing.expectEqual(2, parent.len);
    try std.testing.expectEqualStrings("patient", parent[0]);
    try std.testing.expectEqualStrings("account", parent[1]);
    try std.testing.expectEqual(0, projection.bind(&.{}, &paths).len);
    for ([_][]const u8{ "-account", "*", "patient.*", "_embeddings", "patient..ward", "" }) |pattern|
        try std.testing.expectEqual(0, projection.bind(&.{ "visits", pattern }, &paths).len);
    const wide: [SourceProjection.max_selected + 1][]const u8 = @splat("visits");
    try std.testing.expectEqual(0, projection.bind(&wide, &paths).len);
}

fn validate(a: std.mem.Allocator, json: []const u8, protected: []const []const u8) !void {
    var filter = try wire.parseFilter(a, json);
    defer filter.deinit();
    for (filter.referencedPaths()) |path| {
        for (protected) |private| {
            if (std.mem.eql(u8, path, private) or definition.ancestorPath(path, private) or
                definition.ancestorPath(private, path)) return error.Forbidden;
        }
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
    }) |bad| try std.testing.expectError(error.InvalidQueryRequest, wire.validateFilter(a, bad));
    const oversized: [wire.max_filter_bytes + 1]u8 = @splat(' ');
    try std.testing.expectError(error.InvalidQueryRequest, wire.validateFilter(a, &oversized));
    try std.testing.expectError(error.InvalidQueryRequest, wire.validateFilter(a,
        \\{"conjuncts":[{"term":{"a":1}},{"term":{"b":1}},{"term":{"c":1}},{"term":{"d":1}},
        \\{"term":{"e":1}},{"term":{"f":1}},{"term":{"g":1}},{"term":{"h":1}},
        \\{"term":{"i":1}},{"term":{"j":1}},{"term":{"k":1}},{"term":{"l":1}},
        \\{"term":{"m":1}},{"term":{"n":1}},{"term":{"o":1}},{"term":{"p":1}},{"term":{"q":1}}]}
    ));
}
