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

//! Execute the common native receiver contracts from the API consumer test
//! root; dependency-module tests are not registered in this linked root.
const std = @import("std");
const native = @import("antfly_local_sources").sql_catalog.trigger_native_admission_tests;

test "trigger native preparation fences user authority owner body preimages and no-refire ordered replay" {
    try native.checkPreparationAuthority(std.testing.allocator);
}

test "trigger native v3 wire owns receipt program and proof and forbids public or downgraded admission" {
    try native.checkNativeWireOwnership(std.testing.allocator);
}

test "trigger native integrity-only FK participants retain no row receipts and uncaptured effects fail closed" {
    const raw = @import("../triggers/raw.zig");
    try raw.checkIntegrityReceiptSelection(std.testing.allocator);
    var cut: @import("../../../system_catalog/trigger_snapshot.zig").Snapshot = .{
        .revision = 7,
        .epoch = undefined,
        .source = undefined,
        .record = undefined,
        .incoming_records = &.{},
        .incoming_tables = &.{},
        .incoming_stamp = .{ .revision = 0, .count = 0, .active_count = 0 },
        .coverage_revision = 1,
    };
    try std.testing.expect(try raw.provesNoIncoming(cut, 7));
    try std.testing.expectError(error.CatalogGenerationChanged, raw.provesNoIncoming(cut, 8));
    cut.coverage_revision = 0;
    try std.testing.expectError(error.InvalidCatalogRecord, raw.provesNoIncoming(cut, 7));
    cut.coverage_revision = 2;
    cut.incoming_tables = &.{5};
    try std.testing.expect(!try raw.provesNoIncoming(cut, 7));
    cut.incoming_tables = &.{};
    cut.incoming_stamp = .{ .revision = 1, .count = 1, .active_count = 1 };
    try std.testing.expect(!try raw.provesNoIncoming(cut, 7));
}

test "trigger native TRUNCATE metadata transport binds empty generation cohort custody and unknown admission" {
    try @import("../../../metadata/query_population_job.zig").checkTruncateTransport(std.testing.allocator);
}

test "graph preparation raw writes resolve released catalog bindings at one revision" {
    const raw = @import("../triggers/raw.zig");
    const Catalog = struct {
        revision: u64 = 7,
        name: []const u8 = "table:storage",
        reverse_name: ?[]const u8 = "users",
        failure: anyerror = error.InvalidCatalogName,
        calls: usize = 0,

        pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, _: anytype, input: anytype) ![]u8 {
            self.calls += 1;
            const request = input.resolve_many;
            if (request.include_storage_bindings) return self.failure;
            if (request.storage_names.len != 0) {
                try std.testing.expectEqualStrings("table:storage", request.storage_names[0]);
                return std.json.Stringify.valueAlloc(a, .{ .revision = 7, .tables = [0]u32{}, .logical_names = .{self.reverse_name} }, .{});
            }
            try std.testing.expectEqual(@as(?u64, 7), request.expected_revision);
            try std.testing.expectEqualStrings(self.reverse_name orelse "table:storage", request.targets[0].table);
            try std.testing.expect(request.include_query_definitions);
            return std.json.Stringify.valueAlloc(a, .{ .revision = self.revision, .tables = .{.{ .table_id = 9, .name = self.name, .sql_trigger_functions_active = true }} }, .{});
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var catalog: Catalog = .{};
    const physical = &.{"table:storage"};
    const result = try raw.resolvePhysicalBindings(&catalog, a, .{}, physical);
    try std.testing.expect(result.storage_tables[0].?.sql_trigger_functions_active);
    try std.testing.expectEqual(@as(usize, 3), catalog.calls);
    catalog.reverse_name = null;
    const unbound = try raw.resolvePhysicalBindings(&catalog, a, .{}, physical);
    try std.testing.expectEqualStrings("table:storage", unbound.storage_tables[0].?.name);
    catalog.name = "table:replacement";
    try std.testing.expectError(error.InvalidSqlBackendResponse, raw.resolvePhysicalBindings(&catalog, a, .{}, physical));
    catalog.revision += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, raw.resolvePhysicalBindings(&catalog, a, .{}, physical));
    catalog = .{ .failure = error.Forbidden };
    try std.testing.expectError(error.Forbidden, raw.resolvePhysicalBindings(&catalog, a, .{}, physical));
    try std.testing.expectEqual(@as(usize, 1), catalog.calls);
}
