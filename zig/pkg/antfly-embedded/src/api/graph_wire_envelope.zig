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

//! Owns the admitted graph operations used for worker forwarding and response validation.

const std = @import("std");
const ant_json = @import("antfly-json");
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;

/// Capture an immutable, normalized transport sidecar once at public admission.
/// The exact operation set is checked against the canonical execution plan here
/// so proxy and response boundaries can validate it without rebuilding a JSON
/// tree for every remote shard and execution phase.
pub fn captureRequestTransportAlloc(
    alloc: std.mem.Allocator,
    body: []const u8,
    expected_operations: anytype,
) !db_mod.types.GraphQueryTransport {
    // This sidecar is forwarded verbatim to storage. Preserve predicate number
    // tokens so transport cannot change the canonical execution plan's values.
    var parsed = ant_json.parseFromSlice(std.json.Value, alloc, body, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidGraphWireEnvelope,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGraphWireEnvelope;

    if (parsed.value.object.contains("graph_searches") or parsed.value.object.contains("expand_strategy")) return error.InvalidGraphWireEnvelope;
    const operations = parsed.value.object.get("graph_queries") orelse return error.InvalidGraphWireEnvelope;
    return captureCanonicalOperationsAlloc(alloc, operations, expected_operations);
}

/// Capture an already-parsed canonical operation map. Callers must preserve
/// predicate number tokens with parse_numbers=false when parsing that map.
pub fn captureCanonicalOperationsAlloc(
    alloc: std.mem.Allocator,
    operations: std.json.Value,
    expected_operations: anytype,
) !db_mod.types.GraphQueryTransport {
    if (operations != .object or operations.object.count() != expected_operations.len)
        return error.InvalidGraphWireEnvelope;
    for (expected_operations) |operation| {
        if (operations.object.get(operation.name) == null)
            return error.InvalidGraphWireEnvelope;
    }
    const operations_json = try std.json.Stringify.valueAlloc(alloc, operations, .{});
    errdefer alloc.free(operations_json);

    return .{
        .operations_json = operations_json,
        .admitted_operations_ptr = @ptrCast(expected_operations.ptr),
        .admitted_operations_len = expected_operations.len,
    };
}

/// Capture the typed, losslessly parsed canonical contract without building a
/// second JSON tree. Raw routing envelopes may have already rounded numbers.
pub fn captureTypedCanonicalOperationsAlloc(
    alloc: std.mem.Allocator,
    operations: anytype,
    expected_operations: anytype,
) !db_mod.types.GraphQueryTransport {
    if (operations.map.count() != expected_operations.len) return error.InvalidGraphWireEnvelope;
    for (expected_operations) |operation| {
        if (operations.map.get(operation.name) == null) return error.InvalidGraphWireEnvelope;
    }
    const operations_json = try std.json.Stringify.valueAlloc(alloc, operations, .{ .emit_null_optional_fields = false });
    return .{
        .operations_json = operations_json,
        .admitted_operations_ptr = @ptrCast(expected_operations.ptr),
        .admitted_operations_len = expected_operations.len,
    };
}

test "graph wire envelope validates canonical and removed fields" {
    const alloc = std.testing.allocator;
    const Named = struct { name: []const u8 };
    const expected = [_]Named{.{ .name = "walk" }};
    var canonical = try captureRequestTransportAlloc(
        alloc,
        "{\"graph_queries\":{\"walk\":{}},\"limit\":1}",
        &expected,
    );
    defer canonical.deinit(alloc);
    try std.testing.expectEqualStrings("{\"walk\":{}}", canonical.operations_json);
    try std.testing.expectEqual(
        @as(*const anyopaque, @ptrCast(expected[0..].ptr)),
        canonical.admitted_operations_ptr,
    );
    try std.testing.expectEqual(expected.len, canonical.admitted_operations_len);

    try std.testing.expectError(error.InvalidGraphWireEnvelope, captureRequestTransportAlloc(
        alloc,
        "{\"graph_\\u0073earches\":{\"walk\":{}}}",
        &expected,
    ));

    try std.testing.expectError(
        error.InvalidGraphWireEnvelope,
        captureRequestTransportAlloc(
            alloc,
            "{\"graph_queries\":{},\"graph_searches\":{}}",
            &expected,
        ),
    );
}

test "graph wire envelope validates exact operation set once" {
    const Named = struct { name: []const u8 };
    const expected = [_]Named{.{ .name = "walk" }};

    var canonical = try captureRequestTransportAlloc(
        std.testing.allocator,
        "{ \n \t\"graph_queries\" : {\"walk\":{}} }",
        &expected,
    );
    defer canonical.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("{\"walk\":{}}", canonical.operations_json);

    try std.testing.expectError(
        error.InvalidGraphWireEnvelope,
        captureRequestTransportAlloc(
            std.testing.allocator,
            "{\"graph_queries\":{}}",
            &expected,
        ),
    );
    try std.testing.expectError(
        error.InvalidGraphWireEnvelope,
        captureRequestTransportAlloc(
            std.testing.allocator,
            "{\"graph_queries\":{\"walk\":{}},\"graph_searches\":{}}",
            &expected,
        ),
    );
}

fn expectEnvelopeCaptureAllocationSafe(alloc: std.mem.Allocator) !void {
    const Named = struct { name: []const u8 };
    const expected = [_]Named{.{ .name = "walk" }};
    var captured = try captureRequestTransportAlloc(
        alloc,
        "{\"graph_queries\":{\"walk\":{}},\"limit\":1}",
        &expected,
    );
    defer captured.deinit(alloc);
}

test "graph wire envelope preserves allocator failures" {
    try std.testing.checkAllAllocationFailures(
        std.testing.allocator,
        expectEnvelopeCaptureAllocationSafe,
        .{},
    );
}
