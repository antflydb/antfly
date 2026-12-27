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
const Allocator = std.mem.Allocator;

/// One typed column per distinct field of an already visible page.
/// The plan and columns live in the statement arena. No row data or
/// borrowed views survive project(), so callers can reset row scratch.
pub fn ScalarBatch(comptime Scalar: type, comptime decode: fn (std.json.Value) ?Scalar, comptime arrays: enum { skip, decline }) type {
    return struct {
        const View = @import("json_view.zig").View;
        const Selector = @import("json_projection_plan.zig").Selector;
        pub const capacity = 64;
        selector: *const Selector,
        paths: []const @import("json_projection_plan.zig").Path,
        slots: []const usize,
        columns: [][capacity]?Scalar,
        workspace: View.PreparationWorkspace,
        used: usize = 0,

        pub fn init(a: Allocator, arena: Allocator, requests: anytype, filters: anytype) !?@This() {
            // Bound column memory independently of the output cell budget.
            if (requests.len > 32) return null;
            var fields: std.StringArrayHashMapUnmanaged(void) = .empty;
            const slots = try arena.alloc(usize, requests.len);
            for (requests, slots) |h, *slot| {
                slot.* = (try fields.getOrPut(arena, h.field)).index;
            }
            // Split once per distinct column. Predicates and aggregates
            // share the selector even when they share nested objects.
            const paths = try arena.alloc(@import("json_projection_plan.zig").Path, fields.count());
            for (fields.keys(), paths, 0..) |name, *path, i| {
                const depth = 1 + std.mem.countScalar(u8, name, '.');
                if (depth > 64 or name.len == 0) return null;
                if (depth == 1) {
                    path.* = .{ .parts = fields.keys()[i..][0..1] };
                    continue;
                }
                const parts = try arena.alloc([]const u8, depth);
                var tokens = std.mem.splitScalar(u8, name, '.');
                for (parts) |*part| {
                    part.* = tokens.next().?;
                    if (part.len == 0) return null;
                }
                path.* = .{ .parts = parts };
            }
            const selector = try filters.projectionWithPaths(arena, paths) orelse return null;
            return .{
                .selector = selector,
                .paths = paths,
                .slots = slots,
                .columns = try arena.alloc([capacity]?Scalar, fields.count()),
                .workspace = .init(a),
            };
        }

        pub fn deinit(self: *@This()) void {
            self.workspace.deinit();
        }

        /// Null asks for the ordinary exact path for this row. Decline
        /// without publishing a partially decoded row.
        pub fn project(self: *@This(), filters: anytype, scratch: Allocator, id: []const u8, stored: []const u8) !?bool {
            const raw = std.mem.trim(u8, stored, " \r\n\t");
            if (raw.len == 0 or raw[0] != '{') return null;
            var view = View.init(scratch, raw);
            view.parse_numbers = true;
            var scanner = std.json.Scanner.initCompleteInput(scratch, raw);
            defer scanner.deinit();
            view.prepareProjectionValueWithWorkspace(self.selector, .all, .object_only, .{ .defer_fanout = true }, &scanner, raw, &self.workspace) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return null,
            };
            if ((scanner.next() catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return null,
            }) != .end_of_document) return null;
            if (!try filters.matchesView(scratch, id, &view)) return false;
            std.debug.assert(self.used < capacity);
            columns: for (self.paths, self.columns) |path, *column| {
                // Aggregate fields only traverse objects. A filter may use
                // array fanout in the same projection.
                var node = &view.root;
                for (path.parts) |part| {
                    if (node.kind() == '{') {
                        if (try view.field(node, part)) |child| {
                            node = child;
                            continue;
                        }
                    }
                    column[self.used] = null;
                    continue :columns;
                }
                // Numeric arrays require recursive reduction. Decline
                // before constructing a duplicate DOM in projection scratch.
                column[self.used] = switch (node.kind()) {
                    '[' => if (arrays == .decline) return null else null,
                    '{' => null,
                    else => decode(try view.materialize(node)),
                };
            }
            self.used += 1;
            return true;
        }
    };
}
